//! The deployment's one clock. decisions/024: time is the deployment's.
//!
//! Every component reads the time through [`Clock`], handed to it by the
//! process that wires it up, and nothing reads the wall clock itself. Five
//! components once each defined a `Clock` of their own and the bus and the
//! sidecar read the wall clock directly, so the times in one journal came from
//! as many sources as there were components, and none of it could be replayed.
//!
//! [`SystemClock`] is the only place in the workspace that asks the operating
//! system the time; `make check-one-clock` refuses a second, and refuses a
//! component that constructs one rather than taking the clock it is given.
//! [`ManualClock`] is a test's, and [`ReplayClock`] answers with times that
//! were recorded, so what happened can be run again at the times it happened.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

/// Wait `for_` on the runtime's timer: a pause between asks of the same
/// request (M5 5.4, "no responders" held), never a reading of the time. Here
/// so the one clock stays the one place a component waits on time.
pub async fn wait(for_: std::time::Duration) {
    tokio::time::sleep(for_).await;
}

/// Wait `for_` on a thread of the caller's own, one no runtime runs tasks
/// on: the thread is held for all of it. A task takes [`wait`].
pub fn wait_on_own_thread(for_: std::time::Duration) {
    std::thread::sleep(for_);
}

/// Now on the runtime's timer: a moment to measure what passes from, never
/// a time of day. A test's paused time moves it.
pub fn moment() -> tokio::time::Instant {
    tokio::time::Instant::now()
}

/// Now on the operating system's steady clock, which a lease's holder is
/// watched on (the member's `Elector`): what [`moment`] reads, but for a
/// test's paused time, which does not move it.
pub fn steady_moment() -> std::time::Instant {
    std::time::Instant::now()
}

/// `future`, given up once `for_` has passed since this was called.
pub fn within<F: std::future::Future>(
    for_: std::time::Duration,
    future: F,
) -> tokio::time::Timeout<F> {
    tokio::time::timeout(for_, future)
}

/// `future`, given up at `until`, a [`moment`] its caller shares with it.
pub fn by<F: std::future::Future>(
    until: tokio::time::Instant,
    future: F,
) -> tokio::time::Timeout<F> {
    tokio::time::timeout_at(until, future)
}

/// A turn at once and then one each `period`, for a loop that does
/// something else between them. A turn missed is taken late, and the next
/// is a whole `period` after it: never every one missed at once.
pub fn every(period: std::time::Duration) -> tokio::time::Interval {
    every_from(moment(), period)
}

/// [`every`], its first turn at `first`.
pub fn every_from(
    first: tokio::time::Instant,
    period: std::time::Duration,
) -> tokio::time::Interval {
    let mut turns = tokio::time::interval_at(first, period);
    turns.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    turns
}

/// A request's deadline on the runtime's timer (M5 5.4: the whole rule
/// inside the caller's deadline, the time left travelling with each
/// attempt): taken once when the request is first asked, and what is left
/// of it read as it is spent. Never a time of day; here beside [`wait`] so
/// the one clock stays the one place a component reads time.
#[derive(Debug, Clone, Copy)]
pub struct Deadline(tokio::time::Instant);

impl Deadline {
    /// The deadline `wait` from now.
    pub fn after(wait: std::time::Duration) -> Self {
        Self(tokio::time::Instant::now() + wait)
    }

    /// The deadline another took as `at`.
    pub fn at(at: std::time::Instant) -> Self {
        Self(tokio::time::Instant::from_std(at))
    }

    /// What is left of it: zero once it has passed.
    pub fn left(&self) -> std::time::Duration {
        self.0
            .saturating_duration_since(tokio::time::Instant::now())
    }

    /// Over once it has passed: the end of a wait, on the runtime polling it.
    pub fn passed(&self) -> tokio::time::Sleep {
        tokio::time::sleep_until(self.0)
    }
}

/// Where the time comes from: nanoseconds since the Unix epoch.
pub trait Clock: Send + Sync {
    fn now_ns(&self) -> i64;

    /// The running reading, nanoseconds from an origin of the clock's own:
    /// it never steps, and it goes on counting while the process is stopped
    /// (SIGSTOP, the cgroup freezer, CPU starvation, a node's suspend). What
    /// M2 section 5 rule 5's bound is counted on, never a time of day; the
    /// wall reading steps. None where the clock has none, and a bound
    /// counted on none is never within.
    fn running_ns(&self) -> Option<i64> {
        None
    }
}

/// The wall clock.
///
/// Constructed once per process, by the process's composition root, and
/// handed to everything in it.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ns(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|since| since.as_nanos() as i64)
            .unwrap_or_default()
    }

    /// CLOCK_BOOTTIME on Linux, which counts a suspend; Rust's `Instant` is
    /// CLOCK_MONOTONIC there and does not. Darwin's CLOCK_MONOTONIC counts
    /// sleep. None on any other platform, and on a 32-bit one.
    fn running_ns(&self) -> Option<i64> {
        running()
    }
}

#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    target_pointer_width = "64"
))]
fn running() -> Option<i64> {
    #[cfg(target_os = "linux")]
    const COUNTS_SUSPEND: libc::clockid_t = libc::CLOCK_BOOTTIME;
    #[cfg(target_os = "macos")]
    const COUNTS_SUSPEND: libc::clockid_t = libc::CLOCK_MONOTONIC;
    let mut read = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `read` is a valid timespec for the call to write, and the
    // clock is one the platform defines.
    let failed = unsafe { libc::clock_gettime(COUNTS_SUSPEND, &mut read) } != 0;
    if failed {
        return None;
    }
    read.tv_sec
        .checked_mul(1_000_000_000)?
        .checked_add(read.tv_nsec)
}

#[cfg(not(all(
    any(target_os = "linux", target_os = "macos"),
    target_pointer_width = "64"
)))]
fn running() -> Option<i64> {
    None
}

/// A clock that moves only when told to, so a test of a bound does not wait
/// for it.
#[derive(Debug, Default)]
pub struct ManualClock {
    now: AtomicI64,
    /// Its running reading, from 0: moved by time passing, never by a step.
    running: AtomicI64,
}

impl ManualClock {
    pub fn at(now_ns: i64) -> Self {
        Self {
            now: AtomicI64::new(now_ns),
            running: AtomicI64::new(0),
        }
    }

    /// The wall reading stepped to `now_ns`: no time passed.
    pub fn set(&self, now_ns: i64) {
        self.now.store(now_ns, Ordering::SeqCst);
    }

    /// `by_ns` passed: both readings move.
    pub fn advance(&self, by_ns: i64) {
        self.now.fetch_add(by_ns, Ordering::SeqCst);
        self.running.fetch_add(by_ns, Ordering::SeqCst);
    }

    /// `by_ns` passed while the wall reading stood still: the process
    /// stopped, its running reading counting on.
    pub fn run(&self, by_ns: i64) {
        self.running.fetch_add(by_ns, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ns(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }

    fn running_ns(&self) -> Option<i64> {
        Some(self.running.load(Ordering::SeqCst))
    }
}

/// A clock that answers with recorded times, one per reading, in order.
///
/// For running a recording again: each reading the recording made is answered
/// with the time it got then. Once the recording is used up it holds at its
/// last time rather than inventing one, and before any time was recorded it
/// answers zero, which no real reading ever is.
#[derive(Debug, Default)]
pub struct ReplayClock {
    recorded: Mutex<VecDeque<i64>>,
    last: AtomicI64,
}

impl ReplayClock {
    pub fn new(recorded: impl IntoIterator<Item = i64>) -> Self {
        Self {
            recorded: Mutex::new(recorded.into_iter().collect()),
            last: AtomicI64::new(0),
        }
    }

    /// Recorded times not yet read. A replay that ends with some left read
    /// the clock fewer times than the recording did, which is a divergence.
    pub fn remaining(&self) -> usize {
        self.recorded.lock().expect("replay clock poisoned").len()
    }
}

impl Clock for ReplayClock {
    fn now_ns(&self) -> i64 {
        let mut recorded = self.recorded.lock().expect("replay clock poisoned");
        match recorded.pop_front() {
            Some(at) => {
                self.last.store(at, Ordering::SeqCst);
                at
            }
            None => self.last.load(Ordering::SeqCst),
        }
    }
}

/// An RFC 3339 time (`2026-10-16T12:00:00.123456+00:00`, `...Z`) as
/// nanoseconds since the epoch.
pub fn rfc3339_ns(text: &str) -> Option<i64> {
    let text = text.trim();
    let (date, rest) = text.split_once(['T', ' '])?;
    let mut parts = date.splitn(3, '-');
    let year: i64 = parts.next()?.parse().ok()?;
    let month: i64 = parts.next()?.parse().ok()?;
    let day: i64 = parts.next()?.parse().ok()?;
    let (clock, offset_seconds) = if let Some(clock) = rest.strip_suffix(['Z', 'z']) {
        (clock, 0)
    } else {
        let at = rest.rfind(['+', '-'])?;
        let (clock, offset) = rest.split_at(at);
        let sign = if offset.starts_with('-') { -1 } else { 1 };
        let (h, m) = offset[1..]
            .split_once(':')
            .unwrap_or((&offset[1..3], &offset[3..]));
        (
            clock,
            sign * (h.parse::<i64>().ok()? * 3600 + m.parse::<i64>().ok()? * 60),
        )
    };
    let (hms, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let mut hms = hms.splitn(3, ':');
    let hour: i64 = hms.next()?.parse().ok()?;
    let minute: i64 = hms.next()?.parse().ok()?;
    let second: i64 = hms.next().unwrap_or("0").parse().ok()?;
    let nanos: i64 = if fraction.is_empty() {
        0
    } else {
        let digits: String = fraction.chars().take(9).collect();
        digits.parse::<i64>().ok()? * 10i64.pow(9 - digits.len() as u32)
    };
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second - offset_seconds;
    Some(seconds * 1_000_000_000 + nanos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn the_system_clock_reads_the_wall_clock() {
        let read = SystemClock.now_ns();
        // 2020-01-01T00:00:00Z: anything earlier is not a reading of today.
        assert!(read > 1_577_836_800_000_000_000, "{read}");
        assert!(SystemClock.now_ns() >= read);
    }

    /// M2 section 5 rule 5's bound is counted on a reading that never
    /// steps and goes on counting while the process is stopped: the system
    /// clock has one where the platform gives it, and it never goes back.
    #[test]
    fn the_system_clock_has_a_running_reading_that_never_goes_back() {
        let first = SystemClock.running_ns();
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            let first = first.expect("a running reading on this platform");
            let second = SystemClock.running_ns().expect("read again");
            assert!(second >= first, "{first} then {second}");
        } else {
            assert_eq!(first, None, "none where the platform gives none");
        }
    }

    /// A manual clock's running reading moves with its time, never with a
    /// step of the wall reading; a replay's is none, so a bound counted on
    /// it is never within.
    #[test]
    fn a_manual_clocks_running_reading_moves_when_time_passes_not_when_the_wall_steps() {
        let clock = ManualClock::at(1_000);
        assert_eq!(clock.running_ns(), Some(0));
        clock.advance(500);
        assert_eq!(clock.running_ns(), Some(500));
        clock.set(7);
        assert_eq!(
            clock.running_ns(),
            Some(500),
            "a step of the wall is not time passing"
        );
        clock.run(250);
        assert_eq!(
            (clock.now_ns(), clock.running_ns()),
            (7, Some(750)),
            "stopped, still counting"
        );
        assert_eq!(ReplayClock::new([1]).running_ns(), None);
    }

    /// The waits and turns are the runtime's timer's, so a test's paused
    /// time steers them; the steady moment is the operating system's, and
    /// is not steered.
    #[tokio::test(start_paused = true)]
    async fn paused_time_steers_every_wait_and_turn_but_not_the_steady_moment() {
        use std::time::Duration;
        const SECOND: Duration = Duration::from_secs(1);
        let (began, steady) = (moment(), steady_moment());
        let mut turns = every(SECOND);
        turns.tick().await;
        assert_eq!(began.elapsed(), Duration::ZERO, "the first turn at once");
        // Three turns missed: one late, the next a whole period after it.
        wait(3 * SECOND + SECOND / 2).await;
        turns.tick().await;
        assert_eq!(began.elapsed(), 3 * SECOND + SECOND / 2);
        turns.tick().await;
        assert_eq!(began.elapsed(), 4 * SECOND + SECOND / 2);
        let mut later = every_from(began + 6 * SECOND, SECOND);
        later.tick().await;
        assert_eq!(began.elapsed(), 6 * SECOND, "the first turn where asked");
        assert!(within(SECOND, std::future::pending::<()>()).await.is_err());
        assert_eq!(began.elapsed(), 7 * SECOND);
        let until = began + 9 * SECOND;
        assert!(by(until, std::future::pending::<()>()).await.is_err());
        assert_eq!(began.elapsed(), 9 * SECOND);
        assert_eq!(within(SECOND, async { 7 }).await, Ok(7));
        assert!(
            steady.elapsed() < 9 * SECOND,
            "the steady moment is not steered"
        );
    }

    #[test]
    fn a_manual_clock_moves_only_when_told() {
        let clock = ManualClock::at(1_000);
        assert_eq!(clock.now_ns(), 1_000);
        assert_eq!(clock.now_ns(), 1_000);
        clock.advance(500);
        assert_eq!(clock.now_ns(), 1_500);
        clock.set(7);
        assert_eq!(clock.now_ns(), 7);
    }

    #[test]
    fn a_replay_clock_answers_with_what_was_recorded_then_holds() {
        let clock = ReplayClock::new([10, 20, 30]);
        assert_eq!(clock.now_ns(), 10);
        assert_eq!(clock.remaining(), 2);
        assert_eq!(clock.now_ns(), 20);
        assert_eq!(clock.now_ns(), 30);
        assert_eq!(clock.remaining(), 0);
        assert_eq!(
            clock.now_ns(),
            30,
            "a used-up recording holds its last time"
        );
    }

    #[test]
    fn an_empty_replay_answers_zero() {
        assert_eq!(ReplayClock::new([]).now_ns(), 0);
    }

    #[test]
    fn one_clock_serves_many_holders() {
        // What a composition root does: one clock, shared. Every holder sees
        // the same time because there is only one.
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::at(42));
        let held = [Arc::clone(&clock), Arc::clone(&clock)];
        assert!(held.iter().all(|c| c.now_ns() == 42));
    }
}
