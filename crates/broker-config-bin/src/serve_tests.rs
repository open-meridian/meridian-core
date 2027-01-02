//! `serve`'s loop with a fake child (spec/the-broker-restarts-within-a-bound,
//! section 8, T1 to T4): a shell script in the server's place, which writes
//! what it was started with and does as each test says.

use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use tokio::sync::watch;

use crate::serve::{supervise, Configuration, Server};
use crate::supervise::{Bounds, BOUNDS, RESTARTS_MOST};

/// The waits short, the cap and its window as they ship.
pub(crate) const QUICK: Bounds = Bounds {
    after: Duration::from_millis(10),
    after_most: Duration::from_millis(40),
    jitter: Duration::from_millis(5),
    ..BOUNDS
};

pub(crate) struct Scratch(PathBuf);

impl Scratch {
    pub(crate) fn new(name: &str) -> Scratch {
        let dir = std::env::temp_dir().join(format!("broker-serve-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }

    pub(crate) fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_string()
    }

    /// The fake server: `body` after a line naming its pid and the
    /// configuration it was started with (its `-c` argument's contents) in
    /// `started`.
    pub(crate) fn child(&self, before: &str, body: &str) -> String {
        let script = self.path("nats-server");
        let started = self.path("started");
        std::fs::write(
            &script,
            format!("#!/bin/sh\n{before}\necho \"$$ $(cat \"$2\")\" >> {started}\n{body}\n"),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        script
    }

    pub(crate) fn lines(&self, name: &str) -> Vec<String> {
        std::fs::read_to_string(self.0.join(name))
            .unwrap_or_default()
            .lines()
            .map(String::from)
            .collect()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The configuration as `say` says it each time it is read.
pub(crate) struct Said<F: FnMut() -> String>(pub(crate) F);

impl<F: FnMut() -> String> Configuration for Said<F> {
    async fn now(&mut self) -> Result<String, String> {
        Ok((self.0)())
    }
}

pub(crate) fn server<'a>(
    nats: &'a str,
    out: &'a str,
    log: &'a str,
    bounds: Bounds,
    every_ms: u64,
    said: &'a watch::Sender<String>,
) -> Server<'a> {
    Server {
        nats,
        out,
        every: Duration::from_millis(every_ms),
        bounds,
        termination_log: log,
        memory_events: &[],
        said,
    }
}

pub(crate) fn on_runtime<F: Future>(work: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(work)
}

/// Until `ready` says so, for at most `seconds`.
pub(crate) async fn until(seconds: u64, mut ready: impl FnMut() -> bool) -> bool {
    for _ in 0..seconds * 50 {
        if ready() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ready()
}

/// T1: a child that exits is started again after the wait, and `serve` goes
/// on: before the supervisor it ended with "the broker stopped".
#[test]
fn a_child_that_exits_is_started_again_and_serve_goes_on() {
    let scratch = Scratch::new("t1");
    let started = scratch.path("started");
    let nats = scratch.child(
        "",
        &format!("[ \"$(wc -l < {started})\" -lt 2 ] && exit 3\nexec sleep 30"),
    );
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let (said, _) = watch::channel(String::new());
    let server = server(&nats, &out, &log, QUICK, 50, &said);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut configuration = Said(|| "port: 4222\n".to_string());
    let (served, restarted) = on_runtime(async {
        tokio::join!(
            supervise(
                &server,
                "port: 4222\n".into(),
                &mut configuration,
                &mut terminated
            ),
            async {
                let restarted = until(10, || scratch.lines("started").len() == 2).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                let _ = stop.send(());
                restarted
            }
        )
    });
    assert!(restarted, "{:?}", scratch.lines("started"));
    assert_eq!(served, Ok(()));
    assert_eq!(scratch.lines("started").len(), 2);
    assert!(scratch.lines("termination-log").is_empty());
}

/// T2: a child that always exits ends `serve` non-zero after RESTARTS_MOST
/// supervised restarts and not before, its termination message the count
/// and each stop's reason. A supervisor with no cap never ends here, and the
/// test's own limit fails it.
#[test]
fn a_child_that_always_exits_ends_serve_at_the_cap_and_not_before() {
    let scratch = Scratch::new("t2");
    let nats = scratch.child("", "exit 1");
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let (said, _) = watch::channel(String::new());
    let server = server(&nats, &out, &log, QUICK, 50, &said);
    let (_stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut configuration = Said(|| "port: 4222\n".to_string());
    let served = on_runtime(async {
        tokio::time::timeout(
            Duration::from_secs(60),
            supervise(
                &server,
                "port: 4222\n".into(),
                &mut configuration,
                &mut terminated,
            ),
        )
        .await
    })
    .expect("serve never reached its cap");
    let failed = served.unwrap_err();
    assert_eq!(scratch.lines("started").len(), RESTARTS_MOST + 1);
    let message = std::fs::read_to_string(&log).unwrap();
    assert!(
        failed.starts_with(
            "the broker's supervisor gave up: its server stopped 11 times within 600 s"
        ),
        "{failed}"
    );
    assert!(
        message.starts_with("gave up: its server stopped 11 times"),
        "{message}"
    );
    assert!(
        message.contains(&format!(
            "supervised restarts since this container started: {RESTARTS_MOST}"
        )),
        "{message}"
    );
    assert_eq!(
        message.matches("exited 1").count(),
        RESTARTS_MOST + 1,
        "{message}"
    );
}

/// T3, the first half: a termination signal during a wait ends the wait,
/// `serve` exits 0 and starts no further child.
#[test]
fn a_termination_during_a_wait_ends_serve_with_no_further_child() {
    let scratch = Scratch::new("t3-wait");
    let nats = scratch.child("", "exit 1");
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let long = Bounds {
        after: Duration::from_secs(30),
        after_most: Duration::from_secs(30),
        ..QUICK
    };
    let (said, _) = watch::channel(String::new());
    let server = server(&nats, &out, &log, long, 50, &said);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut configuration = Said(|| "port: 4222\n".to_string());
    let served = on_runtime(async {
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                supervise(
                    &server,
                    "port: 4222\n".into(),
                    &mut configuration,
                    &mut terminated
                ),
                async {
                    until(10, || scratch.lines("started").len() == 1).await;
                    // Its stop seen, and the wait begun.
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    let _ = stop.send(());
                }
            )
            .0
        })
        .await
    })
    .expect("a termination did not end the wait");
    assert_eq!(served, Ok(()));
    assert_eq!(scratch.lines("started").len(), 1);
}

/// T3, the second half: with a child running, a termination is passed to it
/// and waited for, and `serve` exits 0.
#[test]
fn a_termination_with_a_child_running_ends_both() {
    let scratch = Scratch::new("t3-running");
    let ended = scratch.path("ended");
    let nats = scratch.child(
        &format!("trap 'echo $$ >> {ended}; exit 0' TERM"),
        "while :; do sleep 0.05; done",
    );
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let (said, _) = watch::channel(String::new());
    let server = server(&nats, &out, &log, QUICK, 50, &said);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut configuration = Said(|| "port: 4222\n".to_string());
    let served = on_runtime(async {
        tokio::join!(
            supervise(
                &server,
                "port: 4222\n".into(),
                &mut configuration,
                &mut terminated
            ),
            async {
                until(10, || scratch.lines("started").len() == 1).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = stop.send(());
            }
        )
        .0
    });
    assert_eq!(served, Ok(()));
    let pid = scratch.lines("started")[0]
        .split(' ')
        .next()
        .unwrap()
        .to_string();
    assert_eq!(scratch.lines("ended"), [pid]);
}

/// T4, the first half: a configuration change after a supervised restart is
/// signalled to the new child, never to the pid that is gone.
#[test]
fn a_change_after_a_restart_is_signalled_to_the_new_child() {
    let scratch = Scratch::new("t4-after");
    let (started, hups) = (scratch.path("started"), scratch.path("hups"));
    let nats = scratch.child(
        &format!("trap 'echo \"$$ $(cat \"$2\")\" >> {hups}' HUP"),
        &format!("[ \"$(wc -l < {started})\" -lt 2 ] && exit 3\nwhile :; do sleep 0.05; done"),
    );
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let (said, _) = watch::channel(String::new());
    let server = server(&nats, &out, &log, QUICK, 50, &said);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    let lines = |name: &str| scratch.lines(name);
    let mut configuration = Said(|| {
        if lines("started").len() >= 2 {
            "port: 4223\n".to_string()
        } else {
            "port: 4222\n".to_string()
        }
    });
    let served = on_runtime(async {
        tokio::join!(
            supervise(
                &server,
                "port: 4222\n".into(),
                &mut configuration,
                &mut terminated
            ),
            async {
                until(10, || scratch.lines("hups").len() == 1).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                let _ = stop.send(());
            }
        )
        .0
    });
    assert_eq!(served, Ok(()));
    let started = scratch.lines("started");
    assert_eq!(started.len(), 2, "{started:?}");
    let new = started[1].split(' ').next().unwrap();
    assert_eq!(scratch.lines("hups"), [format!("{new} port: 4223")]);
}

/// T4, the second half: a change during a wait signals nothing, and the next
/// child starts from it.
#[test]
fn a_change_during_a_wait_signals_nothing_and_the_next_child_starts_from_it() {
    let scratch = Scratch::new("t4-during");
    let (started, hups) = (scratch.path("started"), scratch.path("hups"));
    let nats = scratch.child(
        &format!("trap 'echo \"$$ $(cat \"$2\")\" >> {hups}' HUP"),
        &format!("[ \"$(wc -l < {started})\" -lt 2 ] && exit 3\nwhile :; do sleep 0.05; done"),
    );
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let waits = Bounds {
        after: Duration::from_millis(800),
        after_most: Duration::from_millis(800),
        ..QUICK
    };
    let (said, _) = watch::channel(String::new());
    let server = server(&nats, &out, &log, waits, 300, &said);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    // Changed once the first child has read its own, which a slow machine
    // can take longer over than a read's 300 ms; it stops at once, so the
    // read that says so is during the 800 ms wait.
    let lines = |name: &str| scratch.lines(name);
    let mut configuration = Said(|| {
        if lines("started").is_empty() {
            "port: 4222\n".to_string()
        } else {
            "port: 4223\n".to_string()
        }
    });
    let served = on_runtime(async {
        tokio::join!(
            supervise(
                &server,
                "port: 4222\n".into(),
                &mut configuration,
                &mut terminated
            ),
            async {
                until(10, || scratch.lines("started").len() == 2).await;
                tokio::time::sleep(Duration::from_millis(300)).await;
                let _ = stop.send(());
            }
        )
        .0
    });
    assert_eq!(served, Ok(()));
    let started = scratch.lines("started");
    assert_eq!(started.len(), 2, "{started:?}");
    assert!(started[0].ends_with(" port: 4222"), "{started:?}");
    assert!(started[1].ends_with(" port: 4223"), "{started:?}");
    assert!(
        scratch.lines("hups").is_empty(),
        "{:?}",
        scratch.lines("hups")
    );
}
