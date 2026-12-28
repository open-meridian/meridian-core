//! A standby is ready while it could take its Lease, whether or not its
//! writer answers it, and a reader by its lag (M2 2.5; DL 2026-12-23, "The
//! roll across the grammar, third round"). What the broker refuses it is
//! in `tests/refused.rs`, on a broker that refuses.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use meridian_bus::Bus;
use prost::Message as _;

use super::super::tests::follow_as;
use super::super::{follow, Apply, Followed, Following};
use super::Asked;

/// The lag a member is ready under here: a third of a second, so two asks
/// unanswered, a second apart, are past it.
const READY_LAG: Duration = Duration::from_millis(300);

fn a_bus(named: &str) -> Arc<Bus> {
    Arc::new(Bus::single(
        named,
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ))
}

/// The book's writer on `bus`, answering its change log while `answers`.
fn a_writer_answering_while(bus: &Bus, answers: &Arc<AtomicBool>) {
    let answers = Arc::clone(answers);
    bus.serve(&meridian_changes::read_changes_topic("book"), move |_| {
        if !answers.load(Ordering::SeqCst) {
            return Err("this writer does not answer".to_string());
        }
        let reply = meridian_changes::ReadChangesReply {
            epoch: 2,
            ..Default::default()
        };
        Ok((
            "meridian.v1.ReadChangesReply".to_string(),
            reply.encode_to_vec(),
        ))
    });
}

/// A standby of the book on `bus`: its verdict and its following.
fn a_standby(bus: &Arc<Bus>) -> (Arc<Asked>, tokio::task::JoinHandle<()>) {
    let seen = Arc::new(Asked::default());
    let following = tokio::spawn(follow_as(
        Arc::clone(bus),
        "book",
        READY_LAG,
        None,
        Some(Arc::clone(&seen)),
    ));
    (seen, following)
}

/// How long past the bound a member is watched: three asks.
const PAST_ITS_BOUND: Duration = Duration::from_millis(2_600);

/// PR 254's stall (run 51472980591): across the bus's grammar change the
/// writer holding the Lease cannot be asked. Nothing serves its change log
/// here, its server takes the ask, and the standby is ready well past its
/// bound: it could take the Lease. Before, it was ready for its bound and
/// never again, and its Deployment kept the old writer for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_the_leases_holder_never_answered_is_ready_past_its_bound() {
    let bus = a_bus("asked-never-answered");
    let (seen, following) = a_standby(&bus);
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(
        seen.is_ready(),
        "its writer never answered it, {PAST_ITS_BOUND:?} on: ready while it waits"
    );
    following.abort();
}

/// Whether the writer answers is no part of a standby's readiness (DL
/// 2026-12-23, third round): it applies nothing it hears, and its lag is
/// reported, not judged. Answered by one holder and then left silent past
/// its bound -- that holder frozen, or the Lease passed to one that cannot
/// answer it, which the reply never told apart -- it is ready, and says
/// its lag. Before, it was ready beside the next holder and not beside a
/// silent one, by a rule keyed on who had answered it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_answered_by_one_holder_is_ready_beside_the_next_that_never_answers() {
    let bus = a_bus("asked-answered-then-silent");
    let answers = Arc::new(AtomicBool::new(true));
    a_writer_answering_while(&bus, &answers);
    let (seen, following) = a_standby(&bus);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(seen.is_ready(), "answered: ready");
    answers.store(false, Ordering::SeqCst);
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(
        seen.is_ready(),
        "its writer is silent past its bound, and it could take the Lease: ready"
    );
    let lag = super::super::said().lag_ms();
    assert!(
        lag >= READY_LAG.as_millis() as u64,
        "its lag is reported as before: {lag} ms"
    );
    following.abort();
}

struct Nothing;

impl Apply for Nothing {
    fn let_go(&self, _: &str, _: &[meridian_changes::Change]) {}
    fn apply(&self, _: &str, _: &[meridian_changes::Change]) {}
    fn reset(&self, _: &str) {}
}

impl meridian_bus::read_after::Position for Nothing {
    fn heads(&self, _: &[String]) -> Result<std::collections::HashMap<String, u64>, String> {
        Ok(Default::default())
    }
}

/// A reader keeps today's rule: it serves from what it applied, so never
/// answered is not fresh, and it is not ready past its bound. It has no
/// verdict: its following says its readiness, the process's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_its_writer_never_answered_is_not_ready() {
    let bus = a_bus("asked-reader");
    crate::mark_ready(true);
    let following = tokio::spawn(follow(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        Some(Following {
            followed: Followed::from_heads::<u64>([]),
            apply: Arc::new(Nothing),
            primary: Arc::new(Nothing),
        }),
    ));
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(
        !super::super::SERVING.load(Ordering::SeqCst),
        "a reader never answered is not ready"
    );
    following.abort();
}
