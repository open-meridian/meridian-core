//! What a writer waits for around its Lease, in place and saying so: a
//! connection made before the Lease is asked for, and a step after its
//! take that time settles (M2 4.1.1; DL 2026-12-24, "from its Lease take
//! until it serves ... its process doesn't end"). Nothing of the take
//! itself is here ([`crate::member`]).

use std::fmt::Display;
use std::future::Future;
use std::time::Duration;

use tokio::sync::watch::Receiver;

use crate::member::asked::NOT_READY_NO_CONNECTION;
use crate::{wait_until_unless, Wait, Waiting};

/// `connect` until it answers: tried again every [`crate::WAIT_AGAIN_AFTER`],
/// said at once and as any wait is. How the bus's first connection is
/// waited for, and every connection made beside it.
pub async fn reached<T, E, F, Fut>(what: &str, mut connect: F) -> T
where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut waiting = Waiting::new(what);
    loop {
        match connect().await {
            Ok(reached) => {
                waiting.over();
                return reached;
            }
            Err(failed) => waiting.not_yet(&format!("it could not be reached: {failed}")),
        }
        crate::again_after().await;
    }
}

/// [`reached`], unless `told` -- to stop ([`crate::stopping`]) -- says so
/// first: none then.
pub async fn reached_unless<T, E, F, Fut>(
    what: &str,
    told: &mut Receiver<bool>,
    connect: F,
) -> Option<T>
where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    tokio::select! {
        biased;
        _ = told.wait_for(|told| *told) => {
            tracing::info!("told to stop while waiting for {what}: no longer waiting");
            None
        }
        reached = reached(what, connect) => Some(reached),
    }
}

/// [`reached_unless`], for a connection a member writes by, made before it
/// asks for its Lease ([`first_then_lease`]). It is not ready meanwhile
/// -- it has not stood by, and its readiness file is not written -- and
/// says why in a standby's own word, once, at its first try that fails.
///
/// A wait at start only, never a gate: a connection lost after it was
/// made is the client library's to make again, and a writer without one
/// keeps its Lease as before (M2 4.1.2's registered limit).
pub async fn reached_before_lease<T, E, F, Fut>(
    what: &str,
    told: &mut Receiver<bool>,
    mut connect: F,
) -> Option<T>
where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut said = false;
    let saying = || {
        let trying = connect();
        let first = !std::mem::replace(&mut said, true);
        async move {
            let tried = trying.await;
            if tried.is_err() && first {
                tracing::info!(what, "{NOT_READY_NO_CONNECTION}");
            }
            tried
        }
    };
    reached_unless(what, told, saying).await
}

/// `first`, where there is one, and only once it has answered, `lease`:
/// a member that is still waiting for a connection it writes by asks for
/// no Lease, so it never holds one it cannot serve under (M2 4.1.1 (a),
/// applied to the broker: DL 2026-12-23, "no connection to the broker
/// now: not ready, takes no Lease"). None where either was told to stop.
pub async fn first_then_lease<C, H>(
    first: Option<impl Future<Output = Option<C>>>,
    lease: impl Future<Output = Result<Option<H>, String>>,
) -> Result<Option<(Option<C>, H)>, String> {
    let reached = match first {
        Some(first) => match first.await {
            Some(reached) => Some(reached),
            None => return Ok(None),
        },
        None => None,
    };
    Ok(lease.await?.map(|holding| (reached, holding)))
}

/// How a step waited for in place ended, short of a stop or a refusal.
#[derive(Debug, PartialEq, Eq)]
pub enum Settled<T> {
    /// It came through.
    Done(T),
    /// No attempt came through within the bound; the last one's words.
    /// A writer that holds a Lease steps down on this
    /// ([`crate::member::SteppingDown::now`]): its Lease given back.
    OutPast(String),
}

/// A step a writer makes once between its take and its first serve,
/// tried again in place every [`crate::WAIT_AGAIN_AFTER`] while time may settle
/// it, hearing `told`, and saying what it waits for in its log and its
/// report. Which failures time settles is the caller's to say, by type:
/// [`Wait::NotYet`] is tried again, [`Wait::Refused`] ends as before.
///
/// `within`, for a writer that holds a Lease, is one lease duration,
/// counted from the step's first try that failed and looked at between
/// tries, never under one in flight: with no try through by then,
/// [`Settled::OutPast`], never a wait for ever holding a Lease another
/// member could serve under. So the whole is bounded by the first failed
/// try, one lease duration, the pause before the last try and that try:
/// each try's own bound is its caller's, and a stop is heard only between
/// tries, so within one. None for a writer with
/// no Lease, which waits as any start does. None returned where told to
/// stop. Blocking.
///
/// Its report's `waiting` carries the step's words from its first failed
/// try until it comes through, the last thing before it serves; stepping
/// down, it keeps them to its end.
pub fn settled_unless<T>(
    what: &str,
    told: &Receiver<bool>,
    within: Option<Duration>,
    mut attempt: impl FnMut() -> Result<T, Wait>,
) -> Result<Option<Settled<T>>, String> {
    // By the steady clock, as the take's own bound is (taking.rs): the
    // deployment's clock set back would lengthen the hold.
    let mut failing_since: Option<tokio::time::Instant> = None;
    let settled = wait_until_unless(what, told, || match attempt() {
        Ok(done) => Ok(Settled::Done(done)),
        Err(Wait::NotYet(why)) => {
            let out_for = failing_since
                .get_or_insert_with(meridian_clock::moment)
                .elapsed();
            crate::member::said().set_waiting(format!("waiting for {what}: {why}"));
            match within {
                Some(within) if out_for >= within => Ok(Settled::OutPast(why)),
                _ => Err(Wait::NotYet(why)),
            }
        }
        Err(refused) => Err(refused),
    });
    if failing_since.is_some() && !matches!(settled, Ok(Some(Settled::OutPast(_)))) {
        crate::member::said().done_waiting();
    }
    settled
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WAIT_AGAIN_AFTER;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    /// The stream's connection, with nothing answering: neither made nor
    /// failed, and waited for; made once something answers; none once
    /// told to stop (PR 254's ha upgrade job, run 51675426015: one
    /// attempt, and the process ended holding its Lease).
    #[tokio::test(start_paused = true)]
    async fn a_connection_nothing_answers_is_waited_for_and_made_once_one_does() {
        let tries = AtomicU32::new(0);
        let connect = || {
            let tried = tries.fetch_add(1, Ordering::SeqCst);
            async move {
                if tried < 2 {
                    Err("DNS error")
                } else {
                    Ok("connected")
                }
            }
        };
        let (_tell, mut told) = tokio::sync::watch::channel(false);
        let reached = reached_unless("the write-ahead stream's broker", &mut told, connect).await;
        assert_eq!(reached, Some("connected"));
        assert_eq!(tries.load(Ordering::SeqCst), 3, "tried again in place");

        let (tell, mut told) = tokio::sync::watch::channel(false);
        let never = || async { Err::<(), _>("DNS error") };
        let waiting = reached_unless("the write-ahead stream's broker", &mut told, never);
        tokio::pin!(waiting);
        let still = tokio::time::timeout(WAIT_AGAIN_AFTER * 2, &mut waiting).await;
        assert!(still.is_err(), "neither made nor failed: {still:?}");
        tell.send(true).expect("told");
        assert_eq!(waiting.await, None, "told to stop, it stops");
    }

    /// No Lease is asked for while the stream's broker is not reached.
    #[tokio::test(start_paused = true)]
    async fn no_lease_is_asked_for_while_its_connection_is_not_made() {
        let asked = AtomicBool::new(false);
        let lease = async {
            asked.store(true, Ordering::SeqCst);
            Ok::<_, String>(Some("the Lease"))
        };
        let unreached = std::future::pending::<Option<&str>>();
        let waiting = first_then_lease(Some(unreached), lease);
        let still = tokio::time::timeout(Duration::from_secs(60), waiting).await;
        assert!(still.is_err(), "it waits");
        assert!(!asked.load(Ordering::SeqCst), "no Lease asked for");

        let lease = async { Ok::<_, String>(Some("the Lease")) };
        let made = first_then_lease(Some(async { Some("connected") }), lease).await;
        assert_eq!(made, Ok(Some((Some("connected"), "the Lease"))));
        let lease = async { Ok::<_, String>(Some("the Lease")) };
        let none = first_then_lease(None::<std::future::Ready<Option<&str>>>, lease).await;
        assert_eq!(none, Ok(Some((None, "the Lease"))));
        let asked = AtomicBool::new(false);
        let lease = async {
            asked.store(true, Ordering::SeqCst);
            Ok::<_, String>(Some("the Lease"))
        };
        let stopped = first_then_lease(Some(async { None::<&str> }), lease).await;
        assert_eq!(stopped, Ok(None));
        assert!(
            !asked.load(Ordering::SeqCst),
            "told to stop first: no Lease"
        );
    }

    /// A step after the take that its database did not answer once: tried
    /// again in place and through, no error; out past its bound, said so
    /// for the step-down; a failure time does not settle ends as before;
    /// told to stop, none.
    #[test]
    fn a_step_after_the_take_is_tried_again_until_its_bound() {
        let (_tell, told) = tokio::sync::watch::channel(false);
        let mut tries = 0;
        let lease = Some(Duration::from_secs(6));
        let through = settled_unless("the plugin shards' epochs", &told, lease, || {
            tries += 1;
            if tries < 2 {
                Err(Wait::NotYet("57P01".into()))
            } else {
                Ok(tries)
            }
        });
        assert_eq!(through, Ok(Some(Settled::Done(2))));
        assert!(crate::member::said().waiting().is_empty(), "no longer said");

        // Counted from its first failed try, not from its start: a first
        // try that took long and failed is not out at once.
        let mut tries = 0;
        let within = Some(Duration::from_millis(500));
        let out = settled_unless("the plugin shards' epochs", &told, within, || {
            tries += 1;
            if tries == 1 {
                std::thread::sleep(Duration::from_millis(600));
            }
            Err::<(), _>(Wait::NotYet("57P01".into()))
        });
        assert_eq!(out, Ok(Some(Settled::OutPast("57P01".into()))));
        assert_eq!(tries, 2, "out at the try after its bound, between tries");
        assert_eq!(
            crate::member::said().waiting(),
            "waiting for the plugin shards' epochs: 57P01",
            "stepping down, its report still says why"
        );
        crate::member::said().done_waiting();

        let refused = settled_unless("the plugin shards' epochs", &told, None, || {
            Err::<(), _>(Wait::Refused("a newer schema".into()))
        });
        assert_eq!(refused, Err("a newer schema".into()));

        let (tell, told) = tokio::sync::watch::channel(false);
        tell.send(true).expect("told");
        let stopped = settled_unless("the plugin shards' epochs", &told, None, || {
            Err::<(), _>(Wait::NotYet("57P01".into()))
        });
        assert_eq!(stopped, Ok(None));
    }

    /// The bound is counted on the steady clock, as the take's is
    /// (taking.rs), never on the deployment's: one set back between tries
    /// lengthens no hold (the review of PR 254's two waits, finding 5).
    #[test]
    fn a_clock_set_back_between_tries_lengthens_no_hold() {
        struct SetBack(std::sync::atomic::AtomicI64);
        impl meridian_clock::Clock for SetBack {
            fn now_ns(&self) -> i64 {
                // An hour earlier at every look.
                self.0.fetch_sub(3_600_000_000_000, Ordering::SeqCst)
            }
        }
        let back: std::sync::Arc<dyn meridian_clock::Clock> = std::sync::Arc::new(SetBack(
            std::sync::atomic::AtomicI64::new(1_800_000_000_000_000_000),
        ));
        crate::STEPPED.with(|stepped| *stepped.borrow_mut() = Some(back));
        let (_tell, told) = tokio::sync::watch::channel(false);
        let mut tries = 0;
        let within = Some(Duration::from_millis(300));
        let out = settled_unless("the plugin shards' epochs", &told, within, || {
            tries += 1;
            assert!(tries < 3, "a clock set back lengthened the hold");
            Err::<(), _>(Wait::NotYet("57P01".into()))
        });
        crate::STEPPED.with(|stepped| *stepped.borrow_mut() = None);
        crate::member::said().done_waiting();
        assert_eq!(out, Ok(Some(Settled::OutPast("57P01".into()))));
        assert_eq!(tries, 2);
    }

    /// A stop sent under a try in flight is heard as that try ends, within
    /// its own bound, and the wait is over: none, for its caller to
    /// release its Lease (finding 2).
    #[test]
    fn a_stop_under_a_try_in_flight_ends_the_wait_as_the_try_ends() {
        let (tell, told) = tokio::sync::watch::channel(false);
        let one_try = Duration::from_millis(400);
        let telling = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            tell.send(true).expect("told");
            tell
        });
        let began = std::time::Instant::now();
        let stopped = settled_unless("the plugin shards' epochs", &told, None, || {
            std::thread::sleep(one_try);
            Err::<(), _>(Wait::NotYet("57P01".into()))
        });
        assert_eq!(stopped, Ok(None));
        assert!(
            began.elapsed() < one_try + Duration::from_millis(300),
            "{:?}",
            began.elapsed()
        );
        drop(telling.join());
    }
}
