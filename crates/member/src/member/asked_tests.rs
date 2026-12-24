//! A standby's readiness by its Lease's holder (M2 2.5; DL 2026-12-23, "A
//! leased component's roll across a grammar change", point 1): the four of
//! the CTO's list.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use meridian_bus::Bus;
use prost::Message as _;

use super::super::{follow_as, Apply, Followed, Following};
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

/// A standby of the book following on `bus`, its Lease naming `holder`.
fn a_standby(bus: &Arc<Bus>, holder: &str) -> (Arc<Asked>, tokio::task::JoinHandle<()>) {
    let seen = Arc::new(Asked::default());
    seen.see(holder);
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
/// here, and the standby is ready well past its bound: the member now
/// holding the Lease has never answered it. Before, it was ready for its
/// bound and never again, and its Deployment kept the old writer for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_the_leases_holder_never_answered_is_ready_past_its_bound() {
    let bus = a_bus("asked-never-answered");
    let (seen, following) = a_standby(&bus, "bor-old-writer_1");
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(
        seen.is_ready(),
        "its writer never answered it, {PAST_ITS_BOUND:?} on: ready while it waits"
    );
    following.abort();
}

/// Once the holder has answered, today's rule: silent for longer than the
/// bound, the standby is not ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_its_holder_answered_and_then_left_silent_is_not_ready() {
    let bus = a_bus("asked-answered-then-silent");
    let answers = Arc::new(AtomicBool::new(true));
    a_writer_answering_while(&bus, &answers);
    let (seen, following) = a_standby(&bus, "bor-writer_1");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(seen.is_ready(), "answered: ready");
    answers.store(false, Ordering::SeqCst);
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(
        !seen.is_ready(),
        "the holder that answered it is silent past its bound: not ready"
    );
    following.abort();
}

/// The CTO's amendment: answered by holder A, then the Lease names B, who
/// never answers. Ready: B has never answered it. Keyed on the standby's
/// start ("answered once"), it turned not ready for good here, and the
/// Deployment kept B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_answered_by_one_holder_is_ready_beside_the_next_that_never_answers() {
    let bus = a_bus("asked-next-holder");
    let answers = Arc::new(AtomicBool::new(true));
    a_writer_answering_while(&bus, &answers);
    let (seen, following) = a_standby(&bus, "bor-a_1");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(seen.is_ready(), "answered by A: ready");
    // A is gone, and the Lease names B, of the release before.
    answers.store(false, Ordering::SeqCst);
    seen.see("bor-b_2");
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(
        seen.is_ready(),
        "B, now holding the Lease, has never answered it: ready"
    );
    // And B answering once, then silent, is today's rule again.
    answers.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    answers.store(false, Ordering::SeqCst);
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(!seen.is_ready(), "B answered, and is silent: not ready");
    following.abort();
}

struct Nothing;

impl Apply for Nothing {
    fn apply(&self, _: &str, _: &[meridian_changes::Change]) {}
    fn reset(&self, _: &str) {}
}

impl meridian_bus::read_after::Position for Nothing {
    fn heads(&self, _: &[String]) -> Result<std::collections::HashMap<String, u64>, String> {
        Ok(Default::default())
    }
}

/// A reader keeps today's rule: it serves from what it applied, so never
/// answered is not fresh, and it is not ready past its bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_its_writer_never_answered_is_not_ready() {
    let bus = a_bus("asked-reader");
    let seen = Arc::new(Asked::default());
    seen.see("bor-old-writer_1");
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        Some(Following {
            followed: Followed::from_heads([]),
            apply: Arc::new(Nothing),
            primary: Arc::new(Nothing),
        }),
        Some(Arc::clone(&seen)),
    ));
    tokio::time::sleep(PAST_ITS_BOUND).await;
    assert!(!seen.is_ready(), "a reader never answered is not ready");
    following.abort();
}
