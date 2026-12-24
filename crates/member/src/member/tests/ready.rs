//! A standby's readiness is the process's own, what Kubernetes reads: the
//! readiness file and `SERVING`, never only what its following last said
//! ([`Asked::is_ready`]). The review of ebbdb1e5..c2c7e322, F1, F5 and F7.

use super::super::asked::NotTaking;
use super::refused::{a_broker, a_standby_looking, holder, SECOND};
use super::*;

/// The lag a member is ready under here: a third of a second.
const READY_LAG: Duration = Duration::from_millis(300);

/// The review's F1. A standby whose ask is taken, with a page missed and
/// the read of it slow: behind past its bound, it stays ready, since it
/// could take the Lease, and says its lag. Before, the read was minded by
/// the lag's rule whoever followed: the process turned not ready at its
/// bound while its following's last word, and its log, still said ready,
/// and the tests that read that word saw nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_behind_past_its_bound_through_a_slow_read_stays_ready_and_says_its_lag() {
    let record = Record::of(&[("P0", 3)]);
    let bus = Arc::new(Bus::single(
        "ready-behind",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    meridian_changes::serve(&bus, "book", record.clone());
    let seen = Arc::new(Asked::default());
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        None,
        Some(Arc::clone(&seen)),
    ));
    until("the standby's interest", || {
        meridian_changes::followed(&bus, "book")
    })
    .await;
    until("ready", ready).await;
    // P0 first heard at 4; then 5's page lost and 6's heard, the read of
    // the gap answered too late.
    record.head("P0", 4);
    meridian_changes::publish(&bus, "book", 3, &[record.change("P0", 4)]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    record.shape(|shape| {
        shape.heads.insert("P0".into(), 6);
        shape.hang.insert("P0".into());
    });
    meridian_changes::publish(&bus, "book", 5, &[record.change("P0", 6)]);
    until("the gap's read begun", || {
        !record.shape.lock().unwrap().hung.is_empty()
    })
    .await;
    let behind = Instant::now();
    let mut lag = 0;
    while behind.elapsed() < Duration::from_secs(4) {
        assert!(
            ready(),
            "the process is not ready {} ms into a slow read, behind past its bound of {} ms: \
             its ask was taken, it could take the Lease",
            behind.elapsed().as_millis(),
            READY_LAG.as_millis()
        );
        assert!(seen.is_ready(), "and its following says so too");
        lag = lag.max(said().lag_ms());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        lag >= 1_000,
        "its lag is reported while the read goes on: {lag} ms at most"
    );
    following.abort();
}

/// The review's F5: ready and the take are one predicate. A standby whose
/// ask the broker takes and whose change log's tail it does not hold,
/// beside a Lease left free by a writer that died: it is not ready, and it
/// takes nothing. The tail held, it is ready and takes the seat, within
/// the broker's settling of it, the second its following waits before
/// asking the broker again, and a look. Before, ready needed the tail and
/// the take did not: never ready, it took the Lease at its first look.
#[tokio::test(start_paused = true)]
async fn a_standby_whose_tail_the_broker_does_not_hold_is_not_ready_and_takes_no_free_lease_until_it_is(
) {
    let (broker, bus) = a_broker("ready-tail");
    // The broker refuses its subscription.
    broker.subscriptions.store(1, Ordering::SeqCst);
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        None,
        Some(Arc::clone(&seen)),
    ));
    let api = Unreliable::default();
    let looking = a_standby_looking(&api, "bor-b_1", &seen);
    // Past a lease duration of looks and asks.
    tokio::time::sleep(8 * SECOND).await;
    assert_eq!(
        seen.not_taking(),
        Some(NotTaking::TailNotHeld),
        "its ask taken, its tail not held"
    );
    assert!(!ready(), "the tail not held: the process is not ready");
    assert_eq!(
        holder(&api),
        None,
        "and what is not ready takes no free Lease: one predicate"
    );
    // The broker holds it now, settling in 300 ms.
    *broker.settles_in.lock().unwrap() = Duration::from_millis(300);
    broker.subscriptions.store(0, Ordering::SeqCst);
    let held = tokio::time::Instant::now();
    assert!(
        tokio::time::timeout(3 * SECOND, looking)
            .await
            .expect("a dead writer's seat is taken once the tail is held")
            .expect("its look"),
        "it holds the lease"
    );
    let took = held.elapsed();
    println!("the tail held to the take: {} ms", took.as_millis());
    assert!(
        took <= Duration::from_millis(300) + 2 * SECOND,
        "taken {took:?} after the broker held the tail: its settling, a second, a look"
    );
    assert_eq!(holder(&api), Some("bor-b_1".into()));
    until("ready", ready).await;
    following.abort();
}

/// F5, by connection: the tail held on one connection says nothing of the
/// next. A standby ready on its connection, its connection made again at a
/// server that takes its ask and has not settled its tail: not ready, and
/// no free Lease taken, until the broker holds the tail there. Before, the
/// tail was asked of the broker once, at the member's start.
#[tokio::test(start_paused = true)]
async fn a_connection_made_again_holds_no_tail_until_the_broker_holds_it_there() {
    let (broker, bus) = a_broker("ready-tail-again");
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        None,
        Some(Arc::clone(&seen)),
    ));
    tokio::time::sleep(3 * SECOND).await;
    assert_eq!(seen.not_taking(), None, "asked and held on its connection");
    assert!(ready());
    // Made again, at a server that refuses its tail's subscription.
    broker.made_again(1, false);
    let api = Unreliable::default();
    let looking = a_standby_looking(&api, "bor-b_1", &seen);
    tokio::time::sleep(8 * SECOND).await;
    assert_eq!(seen.not_taking(), Some(NotTaking::TailNotHeld));
    assert!(!ready(), "the tail was held on the connection before only");
    assert_eq!(holder(&api), None, "and no free Lease is taken on this one");
    broker.subscriptions.store(0, Ordering::SeqCst);
    assert!(
        tokio::time::timeout(3 * SECOND, looking)
            .await
            .expect("taken once the tail is held on this connection")
            .expect("its look"),
        "it holds the lease"
    );
    following.abort();
}

/// The review's F7. A standby's look takes the Lease only on an ask taken
/// on its connection, and only its follow loop asks: so a read-back of
/// many partitions whose reads hang must leave the loop for an ask. Four
/// partitions to read back, each read answered too late: the loop asks
/// again after a second's pass and the one read begun in it, and the next
/// pass begins at the partition after. Before, the pass read every
/// partition, 5 s each, and nothing was asked for 20 s: a connection made
/// again meanwhile had no verdict, and a lapsed Lease waited that long.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_whose_reads_hang_leaves_the_loop_for_an_ask_after_one_read() {
    let partitions = ["P0", "P1", "P2", "P3"];
    let record = Record::of(&partitions.map(|partition| (partition, 3)));
    let bus = Arc::new(Bus::single(
        "ready-read-back",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    meridian_changes::serve(&bus, "book", record.clone());
    let seen = Arc::new(Asked::default());
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        None,
        Some(Arc::clone(&seen)),
    ));
    until("the standby's interest", || {
        meridian_changes::followed(&bus, "book")
    })
    .await;
    for partition in partitions {
        meridian_changes::publish(&bus, "book", 2, &[record.change(partition, 3)]);
    }
    until("each partition heard", || {
        said().partitions().len() == partitions.len()
    })
    .await;
    // The writer's epoch rises, and its reads of one change hang.
    record.shape(|shape| {
        shape.control_epoch = 3;
        shape.hang_read_backs = true;
    });
    until("the read-back begun", || {
        !record.shape.lock().unwrap().hung.is_empty()
    })
    .await;
    let begun = Instant::now();
    let asked = record.shape.lock().unwrap().controls;
    tokio::time::sleep(Duration::from_secs(13)).await;
    let asks = record.shape.lock().unwrap().controls - asked;
    println!("asks in 13 s of a read-back that hangs: {asks}");
    assert!(
        asks >= 2,
        "{asks} ask(s) in {:?} of a read-back of four partitions, 5 s a read: an ask after each \
         read was wanted",
        begun.elapsed()
    );
    assert!(ready(), "and its lag turns no standby not ready meanwhile");
    following.abort();
}

/// The review's F6, its words: a standby that leaves a free Lease to a
/// member at the ownership record's writer-group count stays ready (the
/// register's line in `asked.rs`), and its log does not say it could take
/// the Lease.
#[test]
fn a_deferring_standbys_log_does_not_say_it_could_take_the_lease() {
    use super::super::asked::{READY, READY_DEFERRING};
    let logged = Warned::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    tracing::dispatcher::with_default(&dispatch, || {
        let seen = Asked::default();
        let now = meridian_bus::Refusals::default();
        seen.asked(now, now, true);
        assert!(seen.tail_held(now, now));
        seen.defers(true);
        assert!(seen.ready(true, false), "ready, as registered");
        assert_eq!(logged.count(READY), 0, "it could not: its look defers");
        assert_eq!(logged.count(READY_DEFERRING), 1);
        seen.defers(false);
        assert!(seen.ready(true, false));
        assert_eq!(logged.count(READY), 1, "its look defers no longer");
    });
}
