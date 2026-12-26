//! What each member of a store answers at its owner values, against a real
//! broker with the generated grants (M5 4.2, 5.5): the in-process backend
//! drops the owner a request is addressed, so nothing less shows it.
//!
//! The store is the lake's own, over memory, serving as its binary does; the
//! book's is shown the same way where the book is linked already
//! (crates/conductor-bin/tests/it/broker/book.rs,
//! `the_books_writer_answers_at_its_groups_owner_value_every_row_it_serves`).
//! The asker is the tests' credential.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::bus_tables::REQUESTS;
use meridian_bus::routing::ANY;
use meridian_bus::{Backend as _, Bus, BusError, Envelope, MessageMeta, NatsBackend};
use meridian_changes::groups::Groups;

use super::as_the_runtime::{held, runtime_bus};
use super::what_answers::{answered_at, asker, is_no_change_log};

/// The lake's rows the contract gives to its readers.
fn readers_rows() -> BTreeSet<&'static str> {
    REQUESTS
        .iter()
        .filter(|row| row.queue_group == Some("lake") && row.owner_form == "r<n>")
        .map(|row| row.topic)
        .collect()
}

fn lake_store() -> Arc<dyn meridian_lake::Store> {
    Arc::new(meridian_lake::MemoryStore::new())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_member_of_the_lake_answers_its_own_owner_values_and_no_others() {
    let asker = asker().await;
    let none = BTreeSet::new();

    // Writer group 1's writer: what it registers, at g1 alone.
    let first = Arc::new(runtime_bus("lake", "lake").await);
    first.serve_only(|topic| {
        let split = topic == meridian_lake::service::SPLIT_PARTITION;
        (meridian_lake::service::is_record_write(topic) || split) && is_no_change_log(topic)
    });
    let _first = meridian_lake::service::serve_grouped(
        Arc::clone(&first),
        lake_store(),
        meridian_member::clock(),
        Groups::new(1, 2).unwrap(),
    );
    first.serve_as_writer_of(1).unwrap();
    held(&first).await;
    let at_g1 = answered_at(&asker, "lake", "g1").await;
    assert!(at_g1.contains("platform.lake.command.record-prices"));
    assert!(at_g1.contains(meridian_lake::service::SPLIT_PARTITION));
    assert_eq!(at_g1, answered_at(&asker, "lake", ANY).await);
    for other in ["g0", "r0", "r1"] {
        assert_eq!(answered_at(&asker, "lake", other).await, none, "at {other}");
    }

    // A reader of both groups' databases: the readers' rows, at each.
    let reading = Arc::new(runtime_bus("lake", "lake").await);
    reading.serve_only(|topic| meridian_bus::read_after::is_read(topic) && is_no_change_log(topic));
    let _reading =
        meridian_lake::service::serve(Arc::clone(&reading), lake_store(), meridian_member::clock());
    for group in 0..2 {
        reading.serve_as_reader_of(group).unwrap();
    }
    held(&reading).await;
    for owner in ["r0", "r1"] {
        assert_eq!(answered_at(&asker, "lake", owner).await, readers_rows());
    }
    assert_eq!(answered_at(&asker, "lake", "g0").await, none);
    assert_eq!(answered_at(&asker, "lake", "g1").await, at_g1);

    // Group 0's writer: at g0 every row it answers `any`, and the readers'
    // rows at r0, with no reader left to answer them.
    let zero = Arc::new(runtime_bus("lake", "lake").await);
    zero.serve_only(is_no_change_log);
    let _zero = meridian_lake::service::serve_grouped(
        Arc::clone(&zero),
        lake_store(),
        meridian_member::clock(),
        Groups::new(0, 2).unwrap(),
    );
    zero.serve_as_writer_of(0).unwrap();
    held(&zero).await;
    reading.leave_owners();
    held(&reading).await;
    let at_g0 = answered_at(&asker, "lake", "g0").await;
    assert!(at_g0.is_superset(&readers_rows()), "{at_g0:?}");
    assert_eq!(at_g0, answered_at(&asker, "lake", ANY).await);
    assert_eq!(answered_at(&asker, "lake", "r0").await, readers_rows());
    assert_eq!(answered_at(&asker, "lake", "r1").await, none);
    assert_eq!(answered_at(&asker, "lake", "g1").await, at_g1);
}

/// A topic no component serves, so the store above does not answer it.
const WRITE: &str = "platform.stopping-test.command.record";

/// A writer of group 1 in `component`, keeping the name of each write its
/// handler had and of each it takes; its fence stopped, it refuses
/// as a store whose fence stopped does.
struct Writer {
    bus: Arc<Bus>,
    stopped: Arc<AtomicBool>,
    had: Arc<Mutex<Vec<String>>>,
    took: Arc<Mutex<Vec<String>>>,
}

async fn writer() -> Writer {
    writer_taking(Duration::ZERO).await
}

/// One whose handler takes `each` to reach its commit, and is refused there
/// where its fence stopped meanwhile.
async fn writer_taking(each: Duration) -> Writer {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL").unwrap();
    let backend = NatsBackend::connect(&url).await.unwrap();
    let writer = Writer {
        bus: Arc::new(Bus::single(
            "stopping-test",
            Arc::new(backend),
            meridian_member::clock(),
        )),
        stopped: Arc::default(),
        had: Arc::default(),
        took: Arc::default(),
    };
    writer.bus.hand_writes_on(1, |topic| topic == WRITE);
    let (stopped, had, took) = (
        Arc::clone(&writer.stopped),
        Arc::clone(&writer.had),
        Arc::clone(&writer.took),
    );
    writer.bus.serve(WRITE, move |envelope| {
        let named = String::from_utf8(envelope.payload).unwrap();
        had.lock().unwrap().push(named.clone());
        if !each.is_zero() {
            std::thread::sleep(each);
        }
        if stopped.load(Ordering::SeqCst) {
            let fenced = meridian_changes::Fenced::epochs(meridian_changes::Fenced::STOPPED, 5);
            return Err(fenced.on_the_bus());
        }
        took.lock().unwrap().push(named);
        Ok(("ok".to_string(), Vec::new()))
    });
    writer.bus.serve_as_writer_of(1).unwrap();
    held(&writer.bus).await;
    writer
}

impl Writer {
    /// Told to stop, with no lease.
    async fn stop(&self) {
        let stopped = Arc::clone(&self.stopped);
        let holding = meridian_member::member::Holding::sole("lake");
        holding.stops_by(true, move || stopped.store(true, Ordering::SeqCst));
        holding.stop_writing(&self.bus).await;
    }

    /// Told to stop, a store that does nothing then but let its lease go:
    /// the conductor's, launcher's, instrument's and street's.
    async fn release(&self) {
        let stopped = Arc::clone(&self.stopped);
        let holding = meridian_member::member::Member::sole("street")
            .wait_to_write(&self.bus)
            .await
            .unwrap();
        holding.stops_by(true, move || stopped.store(true, Ordering::SeqCst));
        holding.release().await;
    }

    /// Told to stop, serving on until another writer group's writer serves,
    /// as it does already: its last drain, its process ending next.
    async fn serve_on_and_end(&self) {
        let stopped = Arc::clone(&self.stopped);
        let holding = meridian_member::member::Holding::sole("lake");
        holding.stops_by(true, move || stopped.store(true, Ordering::SeqCst));
        holding
            .serve_on_until_another_group_serves(1, 2, 0, |_, _| Ok(true), &self.bus)
            .await;
    }
}

/// A write on `any`, in its handler as its writer's serving on ends: its
/// answer is at the broker by then, so before the process and its connection
/// end. An order of a cluster run was recorded and its answer lost there,
/// by a book with no drain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_any_in_its_handler_as_the_serving_on_ends_is_answered_before_it_does() {
    let old = writer_taking(Duration::from_secs(1)).await;
    let asker = asker().await;
    let asked = tokio::spawn(async move {
        let envelope = Envelope {
            payload_type: "write".to_string(),
            payload: b"0000".to_vec(),
            ..Default::default()
        };
        asker.request(WRITE, envelope, ASKED_WITHIN).await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(old.had.lock().unwrap().len(), 1, "in its handler");
    old.serve_on_and_end().await;
    assert_eq!(*old.took.lock().unwrap(), ["0000"], "taken");
    let answered = tokio::time::timeout(Duration::from_millis(200), asked).await;
    let answered = answered.expect("its answer had not been sent");
    answered.unwrap().expect("its caller is answered");
}

/// F2 of the review of b2-part2b: a write in its handler as the stop comes
/// is taken, and its caller told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_in_its_handler_as_the_writer_stops_is_taken_and_its_caller_told() {
    let old = writer_taking(Duration::from_secs(1)).await;
    let asker = asker().await;
    let asked = tokio::spawn(async move { write(&asker, 0).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(old.had.lock().unwrap().len(), 1, "in its handler");
    old.stop().await;
    assert_eq!(
        *old.took.lock().unwrap(),
        ["0000"],
        "taken before its fence"
    );
    asked.await.unwrap().expect("its caller is answered");
}

/// F1 of part 4's review: the same of a writer that does nothing at its stop
/// but let its lease go. Its process ends next, so its answer is sent by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_in_its_handler_as_its_writers_lease_is_let_go_is_answered_first() {
    let old = writer_taking(Duration::from_secs(1)).await;
    let asker = asker().await;
    let asked = tokio::spawn(async move { write(&asker, 0).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(old.had.lock().unwrap().len(), 1, "in its handler");
    old.release().await;
    assert_eq!(*old.took.lock().unwrap(), ["0000"], "taken");
    let answered = tokio::time::timeout(Duration::from_millis(200), asked).await;
    let answered = answered.expect("its answer had not been sent");
    answered.unwrap().expect("its caller is answered");
}

/// F5: writes sent all through a stop, its replacement beside it. None is
/// refused as fenced, and each a handler had is answered; what the client
/// dropped as the writer left ([`Through::before`]) is said, not judged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_write_sent_through_a_stop_is_refused_and_each_a_handler_had_is_answered() {
    let through = writes_through_a_stop().await;
    println!("unanswered, by when each was sent: {through:?}");
    let silent: Vec<_> = (through.before.iter().map(|(at, _, had)| (at, had)))
        .chain(through.after.iter().map(|(at, had)| (at, had)))
        .filter_map(|(at, had)| had.then_some(at))
        .collect();
    assert!(
        silent.is_empty(),
        "had by a handler, unanswered: {silent:?}"
    );
}

/// F5 whole: nor is any sent before the leaving unanswered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the v33 interim at the bus's leave (crates/bus/src/nats.rs): the client drops what the broker sends it as it leaves; run it to see the gap ended"]
async fn no_write_sent_through_a_stop_is_refused_and_none_sent_before_it_is_unanswered() {
    let through = writes_through_a_stop().await;
    println!("sent as it left, unanswered: {:?}", through.after);
    let before = through.before;
    assert!(before.is_empty(), "sent before it left: {before:?}");
}

/// The writes no answer came to, each with whether a handler had it.
#[derive(Debug)]
struct Through {
    /// Sent before the writer was told to stop, and by how long.
    before: Vec<(usize, Duration, bool)>,
    after: Vec<(usize, bool)>,
}

/// Writes sent to two writers of a group, one told to stop meanwhile. A
/// refusal fails, as does one the stopped writer had after its drain.
async fn writes_through_a_stop() -> Through {
    let each = Duration::from_millis(10);
    let (old, new) = (writer_taking(each).await, writer_taking(each).await);
    let asker = Arc::new(asker().await);
    let sending = tokio::spawn(async move {
        let mut asks = tokio::task::JoinSet::new();
        for at in 0..600 {
            let asker = Arc::clone(&asker);
            asks.spawn(async move {
                let sent = std::time::Instant::now();
                (at, sent, write(&asker, at).await)
            });
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        asks.join_all().await
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let left = std::time::Instant::now();
    old.stop().await;
    let had = |writer: &Writer| writer.had.lock().unwrap().clone();
    let old_had = had(&old);
    let mut silent = Vec::new();
    for (at, sent, answer) in sending.await.unwrap() {
        match answer {
            Ok(_) => {}
            Err(BusError::Timeout { .. }) => silent.push((at, sent)),
            Err(other) => panic!("write {at}: {other:?}"),
        }
    }
    assert_eq!(had(&old), old_had, "had after its drain");
    assert!(
        !old_had.is_empty() && !had(&new).is_empty(),
        "both had some"
    );
    let handled = [old_had, had(&new)].concat();
    let handled = |at: usize| handled.contains(&format!("{at:04}"));
    let (before, after): (Vec<_>, Vec<_>) = silent.into_iter().partition(|(_, sent)| *sent < left);
    Through {
        before: (before.into_iter())
            .map(|(at, sent)| (at, left - sent, handled(at)))
            .collect(),
        after: (after.into_iter())
            .map(|(at, _)| (at, handled(at)))
            .collect(),
    }
}

/// Review b2-part2b F4: a writer told to stop with its replacement beside
/// it, writes addressed to their group all the while. Each is taken once,
/// by one re-send at most; from when the broker has heard it leave, none
/// reaches the one stopping.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_addressed_to_a_stopping_writers_group_are_its_replacements_and_none_is_lost() {
    let old = writer().await;
    let new = writer().await;
    let asker = Arc::new(asker().await);
    let ask = |from: usize, count: usize| {
        let asker = Arc::clone(&asker);
        async move {
            let mut asks = tokio::task::JoinSet::new();
            for at in from..from + count {
                let asker = Arc::clone(&asker);
                asks.spawn(async move { ask_until_taken(&asker, at).await });
                // Bursts, so some are always in flight as it stops.
                if at % 20 == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            asks.join_all().await;
        }
    };
    ask(0, 100).await;
    assert!(!old.took.lock().unwrap().is_empty(), "both share the group");
    assert!(!new.took.lock().unwrap().is_empty(), "both share the group");

    // Stopped with asks in flight.
    let through = tokio::spawn(ask(100, 4000));
    tokio::time::sleep(Duration::from_millis(60)).await;
    old.stop().await;
    let old_took = old.took.lock().unwrap().len();
    held(&old.bus).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let old_asked = old.had.lock().unwrap().len();
    through.await.unwrap();
    ask(4100, 100).await;

    assert_eq!(
        old.had.lock().unwrap().len(),
        old_asked,
        "asked of the writer that had left"
    );
    // One its handler had begun as the fence stopped is still its own.
    let took_after = old.took.lock().unwrap().len() - old_took;
    assert!(took_after <= 4, "{took_after} taken by the one stopping");
    let mut taken = old.took.lock().unwrap().clone();
    taken.extend(new.took.lock().unwrap().clone());
    taken.sort();
    let mut each: Vec<String> = (0..4200).map(|at| format!("{at:04}")).collect();
    each.sort();
    assert_eq!(taken, each, "each write taken once, none lost");
}

/// Write `at` asked of g1: one re-send where it is refused as fenced, as an
/// asker re-sends it, or not known at its deadline, as its caller does (M5
/// 5.5: the client drops what the broker sends it as it leaves). A second
/// refusal or silence fails. A writer with no room for it has not taken it:
/// its retry-after waited and asked again, inside the ask's own deadline
/// (5.4).
async fn ask_until_taken(asker: &NatsBackend, at: usize) {
    for attempt in 0..2 {
        let by = tokio::time::Instant::now() + ASKED_WITHIN;
        let answered = loop {
            let left = by.saturating_duration_since(tokio::time::Instant::now());
            let answered = write_within(asker, at, left).await;
            let wait = match &answered {
                Err(BusError::HandlerFailed { detail, .. }) => {
                    meridian_bus::refusal_retry_after(detail)
                        .filter(|_| no_room(detail))
                        .map(|seconds| Duration::from_secs(seconds.into()))
                }
                _ => None,
            };
            match wait {
                Some(wait) if tokio::time::Instant::now() + wait < by => {
                    tokio::time::sleep(wait).await;
                }
                _ => break answered,
            }
        };
        match answered {
            Ok(_) => return,
            Err(BusError::Timeout { .. }) if attempt == 0 => {}
            Err(BusError::HandlerFailed { detail, .. })
                if attempt == 0 && meridian_bus::routing::is_ownership_refusal(&detail) => {}
            Err(other) => panic!("write {at}, attempt {attempt}: {other:?}"),
        }
    }
}

fn no_room(detail: &str) -> bool {
    let overloaded = meridian_pb::v1::RefusalReason::Overloaded as i32;
    meridian_bus::read_refusal(detail).is_some_and(|(reason, _)| reason == overloaded)
}

/// An asker's deadline.
const ASKED_WITHIN: Duration = Duration::from_secs(2);

/// Write `at`, asked of g1 once.
async fn write(asker: &NatsBackend, at: usize) -> Result<Envelope, BusError> {
    write_within(asker, at, ASKED_WITHIN).await
}

async fn write_within(
    asker: &NatsBackend,
    at: usize,
    within: Duration,
) -> Result<Envelope, BusError> {
    let envelope = Envelope {
        meta: Some(MessageMeta {
            message_id: format!("{at}-{:?}", std::time::Instant::now()),
            topic: WRITE.to_string(),
            ..Default::default()
        }),
        payload_type: "write".to_string(),
        payload: format!("{at:04}").into_bytes(),
    };
    asker.request_to(WRITE, "g1", envelope, within).await
}
