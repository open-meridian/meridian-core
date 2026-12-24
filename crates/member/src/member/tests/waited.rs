//! What a writer does with its Lease around a step it waits for
//! ([`crate::waited`]): the lake's raise of its plugin shards' epochs
//! after its take, and its stream's connection before it.

use super::super::asked::NOT_READY_NO_CONNECTION;
use super::refused::SECOND;
use super::*;
use crate::waited::{reached_before_lease, settled_unless, Settled};
use crate::Wait;

/// What a raise its login may not make is told, as the store words it.
const NO_RIGHT: &str = "permission denied for table lake_shard_fence [sqlstate 42501]";

fn logging(logged: &Warned) -> tracing::subscriber::DefaultGuard {
    let logged = logged.clone();
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer(move || logged.clone())
            .finish(),
    )
}

/// A step after the take with nothing through for its bound, whatever the
/// error: the writer steps down saying the database's own words, and its
/// Lease is left free, not to lapse (the CTO, 2026-12-24, batches g and h).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_whose_step_after_its_take_is_out_past_its_bound_leaves_its_lease_free() {
    let (api, mut elector, _tell, told) = standing_by(Duration::ZERO);
    assert_eq!(
        elector.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let out = tokio::task::block_in_place(|| {
        settled_unless("the plugin shards' epochs", &told, Some(SECOND), || {
            Err::<(), _>(Wait::NotYet(NO_RIGHT.into()))
        })
    });
    assert_eq!(out, Ok(Some(Settled::OutPast(NO_RIGHT.into()))));
    let held = || api.held.lock().unwrap().clone().unwrap().holder;
    assert_eq!(held(), "bor-b_1", "held until it steps down");
    let stepping = SteppingDown {
        elector: Some(Arc::new(tokio::sync::Mutex::new(elector))),
        component: "lake",
        serving_on: ServingOn::default(),
    };
    stepping.before_stepping_down().await;
    assert_eq!(held(), "", "left to lapse, not given back");
}

/// With no Lease to give back it waits, its log saying the same words, and
/// goes on once the step comes through.
#[test]
fn a_writer_with_no_lease_waits_for_its_step_saying_the_databases_words() {
    let logged = Warned::default();
    let _logging = logging(&logged);
    let (_tell, told) = tokio::sync::watch::channel(false);
    let mut tries = 0;
    let out = settled_unless("the plugin shards' epochs", &told, None, || {
        tries += 1;
        match tries {
            1 => Err(Wait::NotYet(NO_RIGHT.into())),
            _ => Ok(tries),
        }
    });
    assert_eq!(out, Ok(Some(Settled::Done(2))));
    assert!(logged.count(NO_RIGHT) >= 1, "it waited without saying why");
}

/// Why it is not ready is said once, at the first try that fails, however
/// many fail; never where the first answers.
#[tokio::test(start_paused = true)]
async fn a_connection_waited_for_before_the_lease_says_why_it_is_not_ready_once() {
    let logged = Warned::default();
    let _logging = logging(&logged);
    let (_tell, mut told) = tokio::sync::watch::channel(false);
    let tries = AtomicU64::new(0);
    let answering_after = |failures: u64| {
        let tried = tries.fetch_add(1, Ordering::SeqCst);
        async move {
            if tried < failures {
                Err("DNS error")
            } else {
                Ok("connected")
            }
        }
    };
    let what = "the write-ahead stream's broker";
    let made = reached_before_lease(what, &mut told, || answering_after(0)).await;
    assert_eq!(made, Some("connected"));
    assert_eq!(logged.count(NOT_READY_NO_CONNECTION), 0);
    tries.store(0, Ordering::SeqCst);
    let made = reached_before_lease(what, &mut told, || answering_after(3)).await;
    assert_eq!(made, Some("connected"));
    assert_eq!(logged.count(NOT_READY_NO_CONNECTION), 1, "said once");
}
