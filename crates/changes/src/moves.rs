//! A partition's move to another writer group, as every store makes one
//! (step 3d; spec/a-deployment-scales-out-and-fails-over-by-configuration
//! section 6.8): its bounds from the chart, CI's injections, and who asked.
//! The book's moves (`bor`) and the lake's ranges' (`lake`) each keep their
//! own warm, gate, hold and switch.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub mod looks;

/// The retry-after a write held past the hold is answered with.
pub const HELD_RETRY_SECONDS: u32 = 1;

/// The hold's default, `moves.holdSeconds` (section 6.8).
pub const HOLD_SECONDS: u64 = 5;

/// The variable the chart sets from `moves.holdSeconds` (approved
/// 2026-11-14).
pub const HOLD_SECONDS_VAR: &str = "MERIDIAN_MOVES_HOLD_SECONDS";

/// How long a write held by a move waits for its switch (section 6.8, the
/// hold): `moves.holdSeconds` as the chart sets it, else its default.
pub fn hold() -> Duration {
    static HOLD: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *HOLD.get_or_init(|| {
        Duration::from_secs(
            std::env::var(HOLD_SECONDS_VAR)
                .ok()
                .and_then(|said| said.trim().parse().ok())
                .unwrap_or(HOLD_SECONDS),
        )
    })
}

/// How often a writer group's follower looks at what the record gives it,
/// for requests that wait `hold`: a third of it, so at least two looks are
/// made within it, whenever it begins. A deployment that holds nothing
/// looks as often as at the default.
pub fn follow_every(hold: Duration) -> Duration {
    match hold.is_zero() {
        true => Duration::from_secs(HOLD_SECONDS) / 3,
        false => hold / 3,
    }
}

/// How long before its caller stops waiting a held write is answered: its
/// refusal has to reach the caller, which otherwise hears nothing.
pub const ANSWERED_BEFORE: Duration = Duration::from_millis(500);

/// How long a write held by a move waits, as of now (section 6.8, the
/// hold): `moves.holdSeconds`, and never past its caller's
/// `Meridian-Timeout-Ms` -- it is answered OVERLOADED with a retry-after
/// [`ANSWERED_BEFORE`] the caller's deadline, where that comes first (PR CI
/// 43675491409, ha: a partition's switch between databases held its writes
/// 5.4 s; an order whose caller waited 5 s was held the hold's 5 s, and
/// its caller timed out with no answer), nor past a drain under way
/// ([`draining`]). A batch of several waits for no one caller's
/// ([`crate::answering::for_others`]). Every store's hold is this one: the
/// book's and the lake's.
pub fn hold_now() -> Duration {
    let now = Instant::now();
    let left = |ends: Instant| {
        ends.saturating_duration_since(now)
            .saturating_sub(ANSWERED_BEFORE)
    };
    let ends = [meridian_bus::read_after::deadline(), drain_ends()];
    ends.into_iter()
        .flatten()
        .map(left)
        .fold(hold(), Duration::min)
}

/// When the drain of this process's writer ends, while one is under way.
static DRAIN_ENDS: Mutex<Option<Instant>> = Mutex::new(None);

fn drain_ends() -> Option<Instant> {
    *DRAIN_ENDS.lock().expect("a drain's end poisoned")
}

/// This process's writer lets its seat go (M5 5.5): what it holds is
/// answered before `ends`, [`ANSWERED_BEFORE`] it. `None`: its drain is over.
// INTERIM(v33): a batch already waiting at its database for its partition's lock as the drain begins waits out the hold it began with, so with moves.holdSeconds set past the drain's bound (5 s, the default hold) its caller may be told nothing until its deadline; ended when that wait is asked again in steps, as every other hold is
pub fn draining(ends: Option<Instant>) {
    *DRAIN_ENDS.lock().expect("a drain's end poisoned") = ends;
}

/// Until when a request held until `until` is held, as of now: a drain
/// begun since ends it sooner.
pub fn held_until(until: Instant) -> Instant {
    drain_ends().map_or(until, |ends| until.min(ends - ANSWERED_BEFORE))
}

/// `moves.switchSeconds`'s default (section 6.8, Vitess's `--timeout`).
pub const SWITCH_SECONDS: u64 = 30;

/// The variable the chart sets from `moves.switchSeconds` (approved
/// 2026-11-14).
pub const SWITCH_SECONDS_VAR: &str = "MERIDIAN_MOVES_SWITCH_SECONDS";

/// CI's injected lag (approved 2026-11-14, CI only): a file whose presence
/// is a lag -- its number of milliseconds, else one past every bound.
pub const LAG_FILE_VAR: &str = "MERIDIAN_MOVE_LAG_FILE";

/// CI's injected digest mismatch (approved 2026-11-14, CI only): a file
/// whose presence makes the target's digest at the switch differ.
pub const DIGEST_FILE_VAR: &str = "MERIDIAN_MOVE_DIGEST_FILE";

/// A move's bounds, from the chart.
#[derive(Debug, Clone)]
pub struct Settings {
    /// `moves.switchSeconds`: the gate's and the switch's bound each.
    pub switch: Duration,
    /// `<store>.readyLagMs`: the lag the gate opens under.
    pub ready_lag: Duration,
    /// CI's injected lag, where set.
    pub lag_file: Option<PathBuf>,
    /// CI's injected digest mismatch, where set.
    pub digest_file: Option<PathBuf>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            switch: Duration::from_secs(SWITCH_SECONDS),
            ready_lag: Duration::from_millis(5_000),
            lag_file: None,
            digest_file: None,
        }
    }
}

impl Settings {
    /// As the chart sets them; each default where unset.
    pub fn from_env() -> Self {
        let number = |name: &str| {
            std::env::var(name)
                .ok()
                .and_then(|said| said.trim().parse::<u64>().ok())
        };
        let file = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|said| !said.trim().is_empty())
                .map(PathBuf::from)
        };
        let fallback = Self::default();
        Self {
            switch: number(SWITCH_SECONDS_VAR)
                .map(Duration::from_secs)
                .unwrap_or(fallback.switch),
            ready_lag: number("MERIDIAN_READY_LAG_MS")
                .map(Duration::from_millis)
                .unwrap_or(fallback.ready_lag),
            lag_file: file(LAG_FILE_VAR),
            digest_file: file(DIGEST_FILE_VAR),
        }
    }

    /// The lag CI injects, where its file is there.
    pub fn injected_lag(&self) -> Option<Duration> {
        let path = self.lag_file.as_ref()?;
        let said = std::fs::read_to_string(path).ok()?;
        Some(
            said.trim()
                .parse::<u64>()
                .map(Duration::from_millis)
                .unwrap_or(Duration::MAX),
        )
    }

    /// Whether CI makes the digests differ.
    pub fn digest_differs(&self) -> bool {
        self.digest_file.as_ref().is_some_and(|path| path.exists())
    }
}

/// Who asked, and why: empty for a move by a changed count.
#[derive(Debug, Clone, Default)]
pub struct Asked {
    pub by_hand: bool,
    pub moved_by: String,
    pub reason: String,
}

/// A digest's first bytes, as a finding names it.
pub fn short(digest: &[u8]) -> String {
    digest.iter().take(6).map(|b| format!("{b:02x}")).collect()
}

/// Points inside a move where a crate test stops or fails it (step 3d; the
/// correctness review of 2026-11-14): each named by its step and the
/// partition it moves. Nothing is armed outside a test, and an unarmed point
/// costs one atomic load.
pub mod points {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, OnceLock, RwLock};

    /// What a point does when reached: `Err` fails the step there.
    pub type Point = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

    static ARMED: AtomicBool = AtomicBool::new(false);

    fn points() -> &'static RwLock<HashMap<(String, String), Point>> {
        static POINTS: OnceLock<RwLock<HashMap<(String, String), Point>>> = OnceLock::new();
        POINTS.get_or_init(Default::default)
    }

    /// `point` armed for `partition`: run where a move of it reaches it.
    pub fn arm(point: &str, partition: &str, then: Point) {
        points()
            .write()
            .expect("points poisoned")
            .insert((point.to_string(), partition.to_string()), then);
        ARMED.store(true, Ordering::SeqCst);
    }

    /// `point` disarmed for `partition`.
    pub fn disarm(point: &str, partition: &str) {
        points()
            .write()
            .expect("points poisoned")
            .remove(&(point.to_string(), partition.to_string()));
    }

    /// `point` reached by a move of `partition`: what it was armed with,
    /// else nothing.
    pub fn reached(point: &str, partition: &str) -> Result<(), String> {
        if !ARMED.load(Ordering::Relaxed) {
            return Ok(());
        }
        let then = points()
            .read()
            .expect("points poisoned")
            .get(&(point.to_string(), partition.to_string()))
            .cloned();
        then.map_or(Ok(()), |then| then(partition))
    }
}

/// The state of a head a move let go (spec M2 3.3, 4.2 step 2; `let-go` a
/// candidate name, M2 11): nothing commits under it, whatever token is
/// presented, and it keeps the token it was let go under. The book and the
/// lake keep it in each head row's `state`, beside `open`.
pub const LET_GO: &str = "let-go";

/// Why an item a move let go is not served yet (M2 4.2 step 5 and Abort;
/// DL 2026-12-19, "an act needing a moved-in item its member has not
/// opened"): from its source's let-go until its target opens it, or until
/// its source is opened again after an abort. An act needing it is held as
/// a request is through a move ([`hold`]), then refused naming it.
pub const OPENED_NOT_YET: &str = "its move let it go and has not opened it yet";

/// Whether a refusal's words say an item is held by a move not yet opened
/// ([`OPENED_NOT_YET`]): the one not-served refusal an act waits on.
pub fn is_opened_not_yet(detail: &str) -> bool {
    detail.contains(OPENED_NOT_YET)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever the hold and whenever it begins, two of a follower's looks
    /// begin and one more third of it is left for their work.
    #[test]
    fn a_follower_looks_twice_within_the_hold() {
        for hold in [1, HOLD_SECONDS, 30].map(Duration::from_secs) {
            let every = follow_every(hold);
            assert!(!every.is_zero() && every * 2 < hold, "{hold:?}: {every:?}");
        }
        assert!(
            !follow_every(Duration::ZERO).is_zero(),
            "never without a pause"
        );
    }
}
