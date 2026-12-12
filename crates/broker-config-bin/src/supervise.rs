//! The broker's supervisor (spec/the-broker-restarts-within-a-bound, section
//! 3, the core layer): `serve` starts its `nats-server` child again when it
//! stops, counts what it did, and gives up to the kubelet only at a cap.
//!
//! Before it, a child that stopped ended `serve`, and with it the container,
//! so every crash waited on the kubelet's crash-loop backoff, which grows with
//! each one: the fourth and fifth of five crashes in a row passed the
//! tolerant broker bound (60 s) by construction, not because the server was
//! slow to start.
//!
//! This is the supervisor's arithmetic and its words, read from no clock:
//! `serve`'s loop passes each time in (S12) and does the waiting.

use std::collections::VecDeque;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::time::Duration;

/// The first wait before a stopped child is started again (spec section 3.1,
/// a candidate). It doubles with each restart in a row.
pub const RESTART_AFTER: Duration = Duration::from_millis(500);
/// The most a wait doubles to (Q5: doubling to a low ceiling).
pub const RESTART_AFTER_MOST: Duration = Duration::from_secs(5);
/// The most a wait's random part adds, so three servers that stop together
/// don't start together.
pub const RESTART_JITTER: Duration = Duration::from_secs(1);
/// The most supervised restarts within [`RESTARTS_WITHIN`]: a stop past it
/// ends `serve` (section 3.3). Above five, so `broker-crash-loop`'s five
/// crashes are all supervised (R-e).
pub const RESTARTS_MOST: usize = 10;
// R-e: a cap at five or below hands a crash of the five back to the kubelet.
const _: () = assert!(RESTARTS_MOST > 5, "RESTARTS_MOST must be above five");
/// The window the cap counts in, and how long a child stays up before the
/// wait goes back to [`RESTART_AFTER`].
pub const RESTARTS_WITHIN: Duration = Duration::from_secs(600);

/// Where the kubelet reads a container's last words from: the pod's status
/// shows them, beside its own reason (section 4).
pub const TERMINATION_LOG: &str = "/dev/termination-log";

/// The container's count of memory kills, where the platform shows it to the
/// container (cgroup v2, then v1): read when a child starts and when it
/// stops (section 3.4).
pub const MEMORY_EVENTS: [&str; 2] = [
    "/sys/fs/cgroup/memory.events",
    "/sys/fs/cgroup/memory/memory.oom_control",
];

/// The supervisor's bounds: the constants above, or a test's.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub after: Duration,
    pub after_most: Duration,
    pub jitter: Duration,
    pub most: usize,
    pub within: Duration,
}

pub const BOUNDS: Bounds = Bounds {
    after: RESTART_AFTER,
    after_most: RESTART_AFTER_MOST,
    jitter: RESTART_JITTER,
    most: RESTARTS_MOST,
    within: RESTARTS_WITHIN,
};

/// How a child ended, as the operating system says it (section 3.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reason {
    Exited(i32),
    Killed(i32),
    /// A kill with the container's memory-kill count risen since the child
    /// started: a defect, never a recovery (R-l).
    KilledForMemory,
}

impl Reason {
    /// `status`, and whether the container's memory kills rose while the
    /// child ran.
    pub fn of(status: ExitStatus, memory_kills_rose: bool) -> Reason {
        match (status.code(), status.signal()) {
            (Some(code), _) => Reason::Exited(code),
            (None, Some(libc::SIGKILL)) if memory_kills_rose => Reason::KilledForMemory,
            (None, Some(signal)) => Reason::Killed(signal),
            (None, None) => Reason::Exited(status.into_raw()),
        }
    }

    /// The report's words for it.
    pub fn words(&self) -> String {
        match self {
            Reason::Exited(code) => format!("exited {code}"),
            Reason::Killed(signal) => format!("killed by {}", signal_name(*signal)),
            Reason::KilledForMemory => "killed for memory".into(),
        }
    }
}

/// A signal by its name, as the kernel's headers give it.
fn signal_name(signal: i32) -> String {
    let named = [
        (libc::SIGHUP, "SIGHUP"),
        (libc::SIGINT, "SIGINT"),
        (libc::SIGQUIT, "SIGQUIT"),
        (libc::SIGILL, "SIGILL"),
        (libc::SIGTRAP, "SIGTRAP"),
        (libc::SIGABRT, "SIGABRT"),
        (libc::SIGBUS, "SIGBUS"),
        (libc::SIGFPE, "SIGFPE"),
        (libc::SIGKILL, "SIGKILL"),
        (libc::SIGUSR1, "SIGUSR1"),
        (libc::SIGSEGV, "SIGSEGV"),
        (libc::SIGUSR2, "SIGUSR2"),
        (libc::SIGPIPE, "SIGPIPE"),
        (libc::SIGALRM, "SIGALRM"),
        (libc::SIGTERM, "SIGTERM"),
        (libc::SIGXCPU, "SIGXCPU"),
        (libc::SIGXFSZ, "SIGXFSZ"),
        (libc::SIGSYS, "SIGSYS"),
    ];
    named
        .iter()
        .find(|(number, _)| *number == signal)
        .map(|(_, name)| name.to_string())
        .unwrap_or_else(|| format!("signal {signal}"))
}

/// The container's memory kills so far, from the first of `paths` that says
/// them (`oom_kill <n>`); none where the platform shows none.
pub fn memory_kills(paths: &[&str]) -> Option<u64> {
    paths.iter().find_map(|path| {
        std::fs::read_to_string(path)
            .ok()?
            .lines()
            .find_map(|line| {
                let (key, count) = line.split_once(' ')?;
                (key == "oom_kill").then(|| count.trim().parse().ok())?
            })
    })
}

/// What the supervisor does about a child that stopped.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    /// Start another at `due_ns`, after `wait`: the `restarts`th since this
    /// container started.
    RestartAt {
        due_ns: i64,
        wait: Duration,
        restarts: u32,
        reason: Reason,
    },
    /// The cap: the report, for the termination message and the log.
    GiveUp { report: String },
}

/// The supervisor's working state: never a record (section 3.2). A container
/// restart starts it again at zero.
pub struct Supervisor {
    bounds: Bounds,
    /// Supervised restarts since this container started.
    restarts: u32,
    /// Each stop answered with a restart within the window: when, and why.
    recent: VecDeque<(i64, Reason)>,
    /// Restarts in a row with no child staying up for the window between.
    in_a_row: u32,
    /// When the child running now, or the last one, started.
    started_ns: i64,
    /// The container's memory kills when it started.
    memory_kills: Option<u64>,
    /// The last stop: when, and why.
    last: Option<(i64, Reason)>,
}

impl Supervisor {
    pub fn new(bounds: Bounds) -> Self {
        Supervisor {
            bounds,
            restarts: 0,
            recent: VecDeque::new(),
            in_a_row: 0,
            started_ns: 0,
            memory_kills: None,
            last: None,
        }
    }

    /// A child started at `now_ns`, the container's memory kills as they
    /// stood.
    pub fn started(&mut self, now_ns: i64, memory_kills: Option<u64>) {
        self.started_ns = now_ns;
        self.memory_kills = memory_kills;
    }

    /// A child stopped at `now_ns`, unasked. `random` spreads its wait.
    pub fn stopped(
        &mut self,
        now_ns: i64,
        status: ExitStatus,
        memory_kills: Option<u64>,
        random: u64,
    ) -> Next {
        let rose =
            matches!((self.memory_kills, memory_kills), (Some(then), Some(now)) if now > then);
        let reason = Reason::of(status, rose);
        let within = nanos(self.bounds.within);
        if now_ns.saturating_sub(self.started_ns) >= within {
            self.in_a_row = 0;
        }
        self.recent
            .retain(|(at, _)| now_ns.saturating_sub(*at) < within);
        self.last = Some((now_ns, reason.clone()));
        if self.recent.len() + 1 > self.bounds.most {
            return Next::GiveUp {
                report: self.report(true),
            };
        }
        let doubled = 1u32.checked_shl(self.in_a_row).unwrap_or(u32::MAX);
        let jitter = Duration::from_nanos(random % (nanos(self.bounds.jitter) as u64 + 1));
        let wait = self
            .bounds
            .after
            .saturating_mul(doubled)
            .min(self.bounds.after_most)
            + jitter;
        self.in_a_row = self.in_a_row.saturating_add(1);
        self.restarts += 1;
        self.recent.push_back((now_ns, reason.clone()));
        Next::RestartAt {
            due_ns: now_ns.saturating_add(nanos(wait)),
            wait,
            restarts: self.restarts,
            reason,
        }
    }

    /// The supervisor's report: the count, the last exit reason and its time,
    /// whether the cap ended it, and each stop within the window.
    pub fn report(&self, gave_up: bool) -> String {
        let last = match &self.last {
            Some((at, reason)) => format!("{} at {}", reason.words(), time(*at)),
            None => "none".into(),
        };
        let stops: Vec<String> = self
            .recent
            .iter()
            .map(|(at, reason)| format!("{} {}", time(*at), reason.words()))
            .collect();
        let window = self.bounds.within.as_secs();
        if gave_up {
            format!(
                "gave up: its server stopped {} times within {window} s, the last {last}; supervised \
                 restarts since this container started: {}; each restart within the window: {}",
                self.recent.len() + 1,
                self.restarts,
                stops.join(", ")
            )
        } else {
            format!(
                "supervised restarts since this container started: {}; the last stop {last}",
                self.restarts
            )
        }
    }
}

fn nanos(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

fn time(at_ns: i64) -> String {
    meridian_member::lease::micro_time(at_ns)
}

/// A random number, from the standard library's per-process random keys.
pub fn random() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exited(code: i32) -> ExitStatus {
        ExitStatus::from_raw(code << 8)
    }

    fn killed(signal: i32) -> ExitStatus {
        ExitStatus::from_raw(signal)
    }

    const S: i64 = 1_000_000_000;

    /// Section 3.3's constraints, as the constants stand (R-e, that the
    /// class's five crashes are all supervised, is a constant assertion
    /// beside `RESTARTS_MOST`): a child that exits at once
    /// reaches the cap well before the startup probe (180 s) and the
    /// liveness bound (300 s) end the container with no reason; and the
    /// largest wait leaves the server's start and its clients' reconnect most
    /// of the tolerant bound (60 s, section 3.1's constraint).
    #[test]
    fn the_bounds_meet_the_specs_constraints() {
        let mut supervisor = Supervisor::new(BOUNDS);
        let mut now = 0i64;
        supervisor.started(now, None);
        let most_random = u64::MAX;
        let mut restarts = 0;
        while let Next::RestartAt { due_ns, wait, .. } =
            supervisor.stopped(now, exited(1), None, most_random)
        {
            assert!(
                wait <= Duration::from_secs(10),
                "a wait of {wait:?} leaves the server less than 50 s of 60"
            );
            restarts += 1;
            now = due_ns;
            supervisor.started(now, None);
        }
        assert_eq!(restarts, RESTARTS_MOST);
        assert!(
            now < 120 * S,
            "the cap at {} s, with no room before the startup probe's 180 s",
            now / S
        );
    }

    /// T2's arithmetic: the cap is reached at the stop that would make one
    /// restart more than `most` within the window, and not before.
    #[test]
    fn the_cap_ends_it_at_one_past_the_most_restarts_within_the_window() {
        let bounds = Bounds { most: 3, ..BOUNDS };
        let mut supervisor = Supervisor::new(bounds);
        supervisor.started(0, None);
        for n in 1..=3 {
            let next = supervisor.stopped(n * S, exited(1), None, 0);
            assert!(
                matches!(next, Next::RestartAt { restarts, .. } if restarts == n as u32),
                "{next:?}"
            );
            supervisor.started(n * S + S / 2, None);
        }
        let Next::GiveUp { report } = supervisor.stopped(4 * S, killed(libc::SIGSEGV), None, 0)
        else {
            panic!("no cap");
        };
        assert!(
            report.starts_with("gave up: its server stopped 4 times within 600 s"),
            "{report}"
        );
        assert!(
            report.contains("the last killed by SIGSEGV at 1970-01-01T00:00:04"),
            "{report}"
        );
        assert!(
            report.contains("supervised restarts since this container started: 3"),
            "{report}"
        );
        assert_eq!(report.matches("exited 1").count(), 3, "{report}");
        assert!(report.len() < 4096, "the kubelet keeps 4096 bytes of it");

        // Stops spread past the window never reach it.
        let mut spread = Supervisor::new(bounds);
        spread.started(0, None);
        for n in 1..=20 {
            let at = n * 601 * S;
            assert!(matches!(
                spread.stopped(at, exited(1), None, 0),
                Next::RestartAt { .. }
            ));
            spread.started(at + 1, None);
        }
    }

    /// Section 3.1 item 2: the wait doubles to its ceiling, has a random part
    /// of at most the jitter, and goes back to its start once a child stayed
    /// up for the window.
    #[test]
    fn the_wait_doubles_to_its_ceiling_with_jitter_and_starts_again_after_a_child_stayed_up() {
        let mut supervisor = Supervisor::new(BOUNDS);
        supervisor.started(0, None);
        let mut now = 0;
        let mut waits = Vec::new();
        for _ in 0..6 {
            now += S;
            let Next::RestartAt { wait, due_ns, .. } = supervisor.stopped(now, exited(1), None, 0)
            else {
                panic!("capped");
            };
            waits.push(wait.as_millis());
            supervisor.started(due_ns, None);
        }
        assert_eq!(waits, [500, 1000, 2000, 4000, 5000, 5000]);
        let jittered = |random| {
            let mut fresh = Supervisor::new(BOUNDS);
            fresh.started(0, None);
            match fresh.stopped(S, exited(1), None, random) {
                Next::RestartAt { wait, .. } => wait,
                capped => panic!("{capped:?}"),
            }
        };
        assert_eq!(jittered(1_000_000_000), Duration::from_millis(1500));
        assert_eq!(jittered(1_000_000_001), Duration::from_millis(500));
        // Up for the whole window: back to the first wait.
        let started = now + 1;
        supervisor.started(started, None);
        let Next::RestartAt { wait, .. } =
            supervisor.stopped(started + 600 * S, exited(1), None, 0)
        else {
            panic!("capped");
        };
        assert_eq!(wait, RESTART_AFTER);
    }

    /// T5: the exit reason in the report's words: an exit code as a number,
    /// a signal by name, and a kill with the container's memory-kill count
    /// risen since the child started as a memory kill. It tests the words
    /// only: on the cluster measured, a memory kill takes the whole
    /// container and the supervisor never sees it (section 3.4).
    #[test]
    fn the_exit_reason_is_a_code_a_signal_by_name_or_a_memory_kill() {
        assert_eq!(Reason::of(exited(3), false).words(), "exited 3");
        assert_eq!(
            Reason::of(killed(libc::SIGKILL), false).words(),
            "killed by SIGKILL"
        );
        assert_eq!(
            Reason::of(killed(libc::SIGTERM), false).words(),
            "killed by SIGTERM"
        );
        assert_eq!(Reason::of(killed(64), false).words(), "killed by signal 64");
        assert_eq!(
            Reason::of(killed(libc::SIGKILL), true).words(),
            "killed for memory"
        );
        // A memory kill is SIGKILL: another signal is still itself.
        assert_eq!(
            Reason::of(killed(libc::SIGSEGV), true).words(),
            "killed by SIGSEGV"
        );

        let dir = std::env::temp_dir().join(format!("broker-memory-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let events = dir.join("memory.events");
        let path = events.to_str().unwrap();
        std::fs::write(&events, "low 0\nhigh 0\nmax 4\noom 1\noom_kill 1\n").unwrap();
        assert_eq!(memory_kills(&["/nowhere/memory.events", path]), Some(1));
        assert_eq!(memory_kills(&["/nowhere/memory.events"]), None);

        let mut supervisor = Supervisor::new(BOUNDS);
        supervisor.started(0, memory_kills(&[path]));
        std::fs::write(&events, "low 0\nhigh 0\nmax 9\noom 2\noom_kill 2\n").unwrap();
        let next = supervisor.stopped(S, killed(libc::SIGKILL), memory_kills(&[path]), 0);
        assert!(
            matches!(
                &next,
                Next::RestartAt {
                    reason: Reason::KilledForMemory,
                    ..
                }
            ),
            "{next:?}"
        );
        // Counted toward the cap, as any stop the supervisor sees (Q4).
        assert!(supervisor
            .report(false)
            .contains("restarts since this container started: 1"));
        assert!(supervisor.report(false).contains("killed for memory"));
        // Not risen: a kill is a kill.
        supervisor.started(2 * S, memory_kills(&[path]));
        let next = supervisor.stopped(3 * S, killed(libc::SIGKILL), memory_kills(&[path]), 0);
        assert!(
            matches!(
                &next,
                Next::RestartAt {
                    reason: Reason::Killed(9),
                    ..
                }
            ),
            "{next:?}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
