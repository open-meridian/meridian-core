//! What each member of a store answers at its owner values, against a real
//! broker with the generated grants (M5 4.2, 5.5): the in-process backend
//! drops the owner a request is addressed, so nothing less shows it.
//!
//! The stores are the lake's and the book's own, over memory, each serving
//! as its binary does. The asker is the tests' credential.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::bus_tables::REQUESTS;
use meridian_bus::routing::ANY;
use meridian_bus::{Backend as _, Bus, BusError, Envelope, MessageMeta, NatsBackend};
use meridian_changes::groups::Groups;

use super::runtime_bus;

/// The change logs, which the test beside this one asks of its own servers:
/// not served here, so none of its asks is answered by these stores.
fn is_no_change_log(topic: &str) -> bool {
    !topic.ends_with(".read-changes")
}

async fn asker() -> NatsBackend {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL")
        .expect("MERIDIAN_TEST_BROKER_URL is not set; run `make test-broker`.");
    NatsBackend::connect(&url).await.unwrap()
}

/// The rows of `store` answered at `owner`: an answer or a refusal, not "no
/// responders".
async fn answered_at(asker: &NatsBackend, store: &str, owner: &str) -> BTreeSet<&'static str> {
    let mut answered = BTreeSet::new();
    for row in REQUESTS.iter().filter(|row| row.queue_group == Some(store)) {
        let envelope = Envelope {
            meta: Some(MessageMeta {
                message_id: row.name.to_string(),
                topic: row.topic.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let asked = asker.request_to(row.topic, owner, envelope, Duration::from_secs(5));
        match asked.await {
            Err(BusError::NoHandler(_)) => {}
            Ok(_) | Err(BusError::HandlerFailed { .. }) => {
                answered.insert(row.topic);
            }
            Err(other) => panic!("{} at {owner}: {other:?}", row.topic),
        }
    }
    answered
}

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

/// Every subscription held by the broker, none refused by a grant.
async fn held(bus: &Bus) {
    bus.subscribed()
        .await
        .expect("the runtime's grants hold every subscription, each owner value's among them");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_member_of_the_lake_answers_its_own_owner_values_and_no_others() {
    let asker = asker().await;
    let none = BTreeSet::new();

    // Writer group 1's writer: what it registers, at g1 alone.
    let first = Arc::new(runtime_bus("lake", "lake").await);
    first.serve_only(|topic| {
        meridian_lake::service::is_record_write(topic) && is_no_change_log(topic)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_books_writer_answers_at_its_groups_owner_value_every_row_it_serves() {
    let asker = asker().await;
    let book = Arc::new(runtime_bus("bor", "bor").await);
    book.serve_only(is_no_change_log);
    meridian_bor::service::serve(
        Arc::clone(&book),
        Arc::new(meridian_bor::MemoryStore::new()),
        meridian_member::clock(),
    );
    book.serve_as_writer_of(0).unwrap();
    held(&book).await;
    let at_g0 = answered_at(&asker, "bor", "g0").await;
    assert!(at_g0.contains("platform.book.command.record-order"));
    assert_eq!(at_g0, answered_at(&asker, "bor", ANY).await);
    for other in ["g1", "r0"] {
        let answered = answered_at(&asker, "bor", other).await;
        assert_eq!(answered, BTreeSet::new(), "at {other}");
    }
}

/// A topic no component serves, so neither store above answers it.
const WRITE: &str = "platform.stopping-test.command.record";

/// A writer of group 1 in `component`, counting what it is asked and
/// keeping the name of each write it takes; its fence stopped, it refuses
/// as a store whose fence stopped does.
struct Writer {
    bus: Bus,
    stopped: Arc<AtomicBool>,
    asked: Arc<AtomicUsize>,
    took: Arc<Mutex<Vec<String>>>,
}

async fn writer() -> Writer {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL").unwrap();
    let backend = NatsBackend::connect(&url).await.unwrap();
    let writer = Writer {
        bus: Bus::single("stopping-test", Arc::new(backend), meridian_member::clock()),
        stopped: Arc::default(),
        asked: Arc::default(),
        took: Arc::default(),
    };
    let internal = "platform.stopping-test.internal.command";
    writer
        .bus
        .hand_writes_on(internal, 1, |topic| topic == WRITE);
    let (stopped, asked, took) = (
        Arc::clone(&writer.stopped),
        Arc::clone(&writer.asked),
        Arc::clone(&writer.took),
    );
    writer.bus.serve(WRITE, move |envelope| {
        asked.fetch_add(1, Ordering::SeqCst);
        if stopped.load(Ordering::SeqCst) {
            let fenced = meridian_changes::Fenced::epochs(meridian_changes::Fenced::STOPPED, 5);
            return Err(fenced.on_the_bus());
        }
        let named = String::from_utf8(envelope.payload).unwrap();
        took.lock().unwrap().push(named);
        Ok(("ok".to_string(), Vec::new()))
    });
    writer.bus.serve_as_writer_of(1).unwrap();
    held(&writer.bus).await;
    writer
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
    let stopped = Arc::clone(&old.stopped);
    meridian_member::member::stop_writing(&old.bus, || stopped.store(true, Ordering::SeqCst));
    let old_took = old.took.lock().unwrap().len();
    held(&old.bus).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let old_asked = old.asked.load(Ordering::SeqCst);
    through.await.unwrap();
    ask(4100, 100).await;

    assert_eq!(
        old.asked.load(Ordering::SeqCst),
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
/// refusal or silence fails.
async fn ask_until_taken(asker: &NatsBackend, at: usize) {
    for attempt in 0..2 {
        let envelope = Envelope {
            meta: Some(MessageMeta {
                message_id: format!("{at}-{attempt}"),
                topic: WRITE.to_string(),
                ..Default::default()
            }),
            payload_type: "write".to_string(),
            payload: format!("{at:04}").into_bytes(),
        };
        let asked = asker.request_to(WRITE, "g1", envelope, Duration::from_secs(2));
        match asked.await {
            Ok(_) => return,
            Err(BusError::Timeout { .. }) if attempt == 0 => {}
            Err(BusError::HandlerFailed { detail, .. })
                if attempt == 0 && meridian_bus::routing::is_ownership_refusal(&detail) => {}
            Err(other) => panic!("write {at}, attempt {attempt}: {other:?}"),
        }
    }
}
