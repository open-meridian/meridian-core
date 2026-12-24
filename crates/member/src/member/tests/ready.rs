//! A standby's readiness is the process's own, what Kubernetes reads: the
//! readiness file and `SERVING`, never only what its verdict last said
//! ([`Asked::is_ready`]). The review of ebbdb1e5..c2c7e322, F1 and F5; and
//! its verdict on a task of its own, beside its following and its look
//! (DL 2026-12-23, "PR 254, a standby's verdict on a task of its own"; the
//! review of c2c7e322..b925dfdd, findings 6 to 8).

use super::super::asked::{verdict, NotTaking};
use super::refused::{a_broker, a_member, a_standby_looking, holder, Broker, Says, SECOND};
use super::standing::named;
use super::*;

/// The lag a member is ready under here: a third of a second.
const READY_LAG: Duration = Duration::from_millis(300);

/// The lease's duration here (`a_member`).
const LEASE: Duration = Duration::from_secs(6);

/// A store's standby as [`StandingBy::until_held_seeing`] starts one, its
/// look aside: its tail subscribed to, then its verdict and its following,
/// both ended with this, for a test that drives its look itself. Named as
/// the follow loop was while it made the verdict. `at_a_broker.rs` starts
/// its standbys as a member does, not by this.
pub(in super::super) async fn follow_as(
    bus: Arc<Bus>,
    domain: &'static str,
    bound: Duration,
    following: Option<Following>,
    seen: Option<Arc<Asked>>,
) {
    assert!(following.is_none(), "a reader has no verdict");
    let seen = seen.expect("a standby's verdict");
    let tail = bus.subscribe_every(&meridian_changes::every_changes_topic(domain));
    tokio::join!(
        verdict(Arc::clone(&bus), domain, seen),
        follow_tail(bus, domain, bound, None, false, tail)
    );
}

/// The book's standby `named` on the lease of `api` and on `bus`, as a
/// member runs one ([`StandingBy::until_held_seeing`]), looking every
/// second: its task, ended when it holds the lease or stands by no longer.
fn standing_by_on(
    api: &Unreliable,
    named: &str,
    bus: &Arc<Bus>,
    seen: &Arc<Asked>,
    newer: Option<Arc<NewerLook>>,
) -> tokio::task::JoinHandle<bool> {
    let standing_by = StandingBy {
        bus: Arc::clone(bus),
        component: "bor",
        domain: Some("book"),
        ready_lag: READY_LAG,
        look_every: SECOND,
        newer,
    };
    let (mut elector, seen) = (a_member(api, named), Arc::clone(seen));
    tokio::spawn(async move {
        // Never told to stop.
        let (_never, mut told) = tokio::sync::watch::channel(false);
        standing_by
            .until_held_seeing(&mut elector, &mut told, Some(seen))
            .await
    })
}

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
/// ask the broker takes and whose change log's tail it has not settled,
/// beside a Lease left free by a writer that died: it is not ready, and it
/// takes nothing. The tail held, it is ready and takes the seat, within
/// the broker's settling of it, the second before its verdict asks the
/// broker again, and a look. Before, ready needed the tail and the take
/// did not: never ready, it took the Lease at its first look.
#[tokio::test(start_paused = true)]
async fn a_standby_whose_tail_the_broker_does_not_hold_is_not_ready_and_takes_no_free_lease_until_it_is(
) {
    let (broker, bus) = a_broker("ready-tail");
    // The broker does not settle its subscription.
    broker.unsettled.store(true, Ordering::SeqCst);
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
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        0,
        "not settled is no refusal: its connection is not made again for it"
    );
    // The broker holds it now, settling in 300 ms.
    *broker.settles_in.lock().unwrap() = Duration::from_millis(300);
    broker.unsettled.store(false, Ordering::SeqCst);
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
/// no free Lease taken, until the broker holds the tail there. Not settled
/// is no refusal, and its connection is not made again for it. Before F5,
/// the tail was asked of the broker once, at the member's start.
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
    // Made again, at a server that has not settled its tail's subscription.
    broker.unsettled.store(true, Ordering::SeqCst);
    broker.made_again(0, false);
    let api = Unreliable::default();
    let looking = a_standby_looking(&api, "bor-b_1", &seen);
    tokio::time::sleep(8 * SECOND).await;
    assert_eq!(seen.not_taking(), Some(NotTaking::TailNotHeld));
    assert!(!ready(), "the tail was held on the connection before only");
    assert_eq!(holder(&api), None, "and no free Lease is taken on this one");
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        0,
        "not settled for a lease duration and more: no refusal, nothing moved"
    );
    broker.unsettled.store(false, Ordering::SeqCst);
    assert!(
        tokio::time::timeout(3 * SECOND, looking)
            .await
            .expect("taken once the tail is held on this connection")
            .expect("its look"),
        "it holds the lease"
    );
    following.abort();
}

/// The review of c2c7e322..b925dfdd, finding 2: a refused tail moves the
/// connection, as a refused ask does. A standby at a server that takes its
/// ask and refuses its tail's subscription, its Lease free, while another
/// server would hold it: not ready, saying the tail is refused, it makes
/// its connection again after one lease duration, and takes the Lease
/// there within two looks. Before, a refusal read as "not held yet": it
/// asked the same server each second for good, and the seat stayed free
/// (the test here waited 8 s and then cleared the refusal by hand).
#[tokio::test(start_paused = true)]
async fn a_standby_whose_tail_is_refused_makes_its_connection_again_and_takes_the_free_lease() {
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (broker, bus) = a_broker("ready-tail-refused");
    // Its server refuses its tail's subscription; the next holds it.
    broker.subscriptions.store(1, Ordering::SeqCst);
    broker.next.lock().unwrap().push_back((0, false));
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    let began = tokio::time::Instant::now();
    tokio::time::sleep(5 * SECOND).await;
    assert!(!ready(), "its tail refused: not ready");
    assert_eq!(holder(&api), None, "and it takes no free Lease");
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        0,
        "refused for under a lease duration: it stays"
    );
    // A look to count it refused from, the lease duration, a look to
    // take it: asked for a second past that.
    let took = tokio::time::timeout(LEASE - 5 * SECOND + 3 * SECOND, standing).await;
    let after = began.elapsed();
    println!(
        "a refused tail to the take: {} ms, {} connection(s) made again",
        after.as_millis(),
        broker.reconnects.load(Ordering::SeqCst)
    );
    assert!(
        matches!(took, Ok(Ok(true))),
        "no Lease taken {after:?} on, past a lease duration and two looks: its look says {:?}, and it \
         made its connection again {} time(s)",
        seen.not_taking(),
        broker.reconnects.load(Ordering::SeqCst)
    );
    assert!(
        after <= LEASE + 2 * SECOND,
        "taken {after:?} on: a look, a lease duration and a look were wanted"
    );
    assert_eq!(broker.reconnects.load(Ordering::SeqCst), 1, "moved once");
    assert_eq!(holder(&api), Some("bor-b_1".into()));
    assert_eq!(
        logged.count(" WARN meridian_member::member::asked: a standby: not ready, the broker refused its change log's tail on this connection connection=1"),
        1,
        "a refused tail is said in its own words, a warning, once"
    );
}

/// What a standby's log says of a writer-group count that is not the
/// ownership record's, and of a record not read (`asked.rs`).
const ANOTHER_COUNT: &str =
    "a standby: not ready, the ownership record's writer-group count is not this member's";
const NOT_READ: &str =
    "a standby: ready, the ownership record was not read: a free lease is left one lease duration";

/// F6, settled (DL 2026-12-23, "a task of its own", 5). A standby whose
/// look at the ownership record answers a writer-group count that is not
/// its own never takes the Lease while it does, so it is not ready, and
/// its log says why: its ask taken and its tail held all the while. Read
/// as ready, a roll beside a migrate Job that had not written the new
/// count yet removed the members at the record's count on that word, and
/// left a free Lease to members that never take it. Once the record
/// answers its count it takes the Lease, here at its next look: it has
/// seen it free a lease duration.
#[tokio::test(start_paused = true)]
async fn a_standby_at_a_count_the_record_answers_as_another_is_not_ready_and_says_why() {
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (_broker, bus) = a_broker("ready-another-count");
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let another = Arc::new(AtomicBool::new(true));
    let read = Arc::clone(&another);
    let newer: Arc<NewerLook> = Arc::new(move || Ok(read.load(Ordering::SeqCst)));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    let began = tokio::time::Instant::now();
    while began.elapsed() < 10 * SECOND {
        tokio::time::sleep(Duration::from_millis(250)).await;
        // Its first look and its first ask are within the first second.
        if began.elapsed() < 2 * SECOND {
            continue;
        }
        assert!(
            !ready(),
            "ready {:?} on, at a count the record answers as another: it takes no Lease, and a \
             roll removes a member at the record's count on this word",
            began.elapsed()
        );
    }
    assert_eq!(seen.not_taking(), None, "its ask taken and its tail held");
    assert_eq!(holder(&api), None, "it leaves the free Lease");
    assert_eq!(
        logged.count(ANOTHER_COUNT),
        1,
        "said once, in its own words"
    );
    assert_eq!(logged.count("a standby: ready"), 0, "and never ready");
    // The migrate Job writes its count.
    another.store(false, Ordering::SeqCst);
    let written = tokio::time::Instant::now();
    assert_eq!(
        tokio::time::timeout(LEASE + 2 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "at the record's count: it takes the free Lease"
    );
    println!(
        "the record's count its own to the take: {} ms",
        written.elapsed().as_millis()
    );
}

/// And where its look at the record fails it stays ready, as registered
/// (`asked.rs`): it leaves a free Lease one lease duration and then takes
/// it at its own count, and its log says the record was not read, not
/// that it could take the Lease. Not ready here, every standby of a store
/// would turn not ready at each failed read of the control database.
#[tokio::test(start_paused = true)]
async fn a_standby_whose_look_at_the_record_fails_stays_ready_and_says_the_record_was_not_read() {
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (_broker, bus) = a_broker("ready-not-read");
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let failing: Arc<NewerLook> =
        Arc::new(|| Err("the read of the seat (SELECT ownership_seat_now): refused".into()));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(failing));
    tokio::time::sleep(3 * SECOND).await;
    assert!(ready(), "the record not read: ready, as registered");
    assert_eq!(holder(&api), None, "leaving the free Lease meanwhile");
    assert_eq!(logged.count(NOT_READ), 1);
    assert_eq!(
        logged.count(super::super::asked::READY),
        0,
        "it could not take the Lease yet, and does not say so"
    );
    assert_eq!(logged.count(ANOTHER_COUNT), 0);
    assert_eq!(
        tokio::time::timeout(LEASE, standing).await.map(Result::ok),
        Ok(Some(true)),
        "it takes the Lease at its own count after a lease duration"
    );
}

/// What a standby's log says before its look has first read the record's
/// count (`asked.rs`).
const NOT_READ_YET: &str =
    "a standby: not ready, the ownership record's writer-group count has not been read yet";

/// Before its look has first read the ownership record's count a standby
/// is not ready, and its log says why, once (DL 2026-12-24, "three rulings
/// on the verdict task as built", 1). Its ask is taken and its tail held
/// before that read returns, and "ready" said then was said by a member
/// the record's count may forbid; said in no words, what reads its log
/// held it to no reason. Here the read is held until the word is seen:
/// while a read is out the paused clock does not move, so nothing else is
/// said meanwhile.
#[tokio::test(start_paused = true)]
async fn a_standby_whose_look_has_not_read_the_record_yet_is_not_ready_and_says_why() {
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (_broker, bus) = a_broker("ready-not-read-yet");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held),
        "its writer holds the Lease"
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let (answer, answers) = std::sync::mpsc::channel::<bool>();
    let answers = Mutex::new(answers);
    // Its first read waits to be answered; the record's count is its own.
    let newer: Arc<NewerLook> =
        Arc::new(move || Ok(answers.lock().unwrap().recv().unwrap_or(false)));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    let began = std::time::Instant::now();
    while logged.count(NOT_READ_YET) == 0 && began.elapsed() < 2 * SECOND {
        tokio::task::yield_now().await;
        assert!(!ready(), "ready before its look read the record's count");
    }
    assert_eq!(seen.not_taking(), None, "its ask taken and its tail held");
    assert!(!ready(), "the record's count not read yet: not ready");
    assert_eq!(
        logged.count(NOT_READ_YET),
        1,
        "not ready with its ask taken and its tail held, and its log does not say why"
    );
    assert_eq!(logged.count("a standby: ready"), 0, "and never ready yet");
    // The read answers: its own count.
    answer.send(false).expect("its look is reading");
    drop(answer);
    tokio::time::sleep(2 * SECOND).await;
    assert!(ready(), "the record's count read, and its own: ready");
    assert_eq!(logged.count(super::super::asked::READY), 1);
    assert_eq!(logged.count(NOT_READ_YET), 1, "said once");
    assert_eq!(holder(&api).as_deref(), Some("bor-old_1"));
    standing.abort();
}

/// The book's standby `bor-b_1` beside its writer `bor-old_1`, ready, as
/// its following's reads begin to hang: four partitions to read back, the
/// writer's epoch risen, each read answered too late. Its follow loop is
/// in those reads for 20 s, 5 s a read.
async fn a_standby_whose_followings_reads_hang(
    named: &str,
) -> (
    Arc<Broker>,
    Unreliable,
    Arc<Record>,
    Arc<Asked>,
    tokio::task::JoinHandle<bool>,
) {
    let partitions = ["P0", "P1", "P2", "P3"];
    let record = Record::of(&partitions.map(|partition| (partition, 3)));
    let (broker, bus) = a_broker(named);
    meridian_changes::serve(&bus, "book", record.clone());
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    until("the standby's interest", || {
        meridian_changes::followed(&bus, "book")
    })
    .await;
    until("ready", ready).await;
    for partition in partitions {
        meridian_changes::publish(&bus, "book", 2, &[record.change(partition, 3)]);
    }
    until("each partition heard", || {
        said().partitions().len() == partitions.len()
    })
    .await;
    record.shape(|shape| {
        shape.control_epoch = 3;
        shape.hang_read_backs = true;
    });
    until("the read-back begun", || {
        !record.shape.lock().unwrap().hung.is_empty()
    })
    .await;
    (broker, api, record, seen, standing)
}

/// The review of c2c7e322..b925dfdd, findings 6 and 7: a standby's verdict
/// waits on none of its following's reads. Its follow loop in a read-back
/// that hangs, its writer renews its Lease a last time and is gone, and
/// the standby's connection is made again: it asks each second all the
/// same, on the connection made too, and takes the Lease as it lapses,
/// within a lease duration and two looks of that last renewal. Before, the
/// follow loop made the verdict between its reads: nothing was asked for
/// the 20 s of the read-back, the connection made had no verdict, and the
/// lapsed Lease no taker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_standby_whose_followings_reads_hang_asks_each_second_and_takes_a_lapsed_lease() {
    let (broker, api, record, seen, standing) =
        a_standby_whose_followings_reads_hang("ready-hang").await;
    // Its writer's last renewal; its own connection made again.
    named(&api, "bor-old_1");
    let renewed = Instant::now();
    let asked = record.shape.lock().unwrap().controls;
    broker.made_again(0, false);
    let took = tokio::time::timeout(LEASE + 2 * SECOND, standing).await;
    let asks = record.shape.lock().unwrap().controls - asked;
    println!(
        "its following's reads hanging: {asks} ask(s) and the take in {:?}",
        renewed.elapsed()
    );
    assert!(
        matches!(took, Ok(Ok(true))),
        "no Lease taken {:?} after its writer's last renewal, a lease duration and two looks: \
         {asks} ask(s) were made meanwhile, and its look says {:?}",
        renewed.elapsed(),
        seen.not_taking()
    );
    assert_eq!(holder(&api), Some("bor-b_1".into()));
    assert!(
        asks >= 5,
        "{asks} ask(s) in the {:?} its following's reads hung: one a second was wanted",
        renewed.elapsed()
    );
}

/// The review of c2c7e322..b925dfdd, finding 8: "no connection to the
/// broker now: not ready" holds while a read goes on. The same standby,
/// its follow loop in a read-back that hangs, loses its connection: the
/// process is not ready within two seconds. Before, its readiness was said
/// at the end of the follow loop's turn alone, and it stayed ready, with
/// no connection, until the reads returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_standby_whose_connection_is_lost_while_its_followings_reads_hang_is_not_ready_within_two_seconds(
) {
    let (broker, _api, _record, seen, standing) =
        a_standby_whose_followings_reads_hang("ready-hang-lost").await;
    assert!(ready(), "ready beside its writer, its reads hanging");
    broker.lost.store(true, Ordering::SeqCst);
    let lost = Instant::now();
    while ready() && lost.elapsed() < 2 * SECOND {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("its connection lost to not ready: {:?}", lost.elapsed());
    assert!(
        !ready(),
        "the process is still ready {:?} after its connection was lost: its look says {:?}",
        lost.elapsed(),
        seen.not_taking()
    );
    assert_eq!(seen.not_taking(), Some(NotTaking::NoConnection));
    standing.abort();
}

/// The review of c2c7e322..b925dfdd, finding 6: on a connection made again
/// the tail is asked for beside the first ask, not after it. A standby
/// ready beside its writer; its connection is made again at a server whose
/// first ask hears nothing for its second and which settles the tail in
/// 950 ms, as the writer gives its Lease up. It takes the Lease within the
/// tenth of a second in which it finds the connection, the ask's second,
/// and a look. Before, the tail was asked for once the first ask on the
/// connection had returned, and only between the follow loop's asks, each
/// a second of hearing nothing: 6.95 s here.
#[tokio::test(start_paused = true)]
async fn a_connection_made_again_asks_for_its_tail_beside_its_first_ask() {
    let (broker, bus) = a_broker("ready-beside");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    // A twentieth of a second past its third turn and look.
    tokio::time::sleep(3 * SECOND + Duration::from_millis(50)).await;
    assert!(ready(), "ready beside its writer");
    *broker.says.lock().unwrap() = Says::Never;
    *broker.settles_in.lock().unwrap() = Duration::from_millis(950);
    broker.made_again(0, true);
    named(&api, "");
    let made = tokio::time::Instant::now();
    let took = tokio::time::timeout(20 * SECOND, standing).await;
    let after = made.elapsed();
    println!(
        "a connection made again to the take: {} ms",
        after.as_millis()
    );
    assert!(matches!(took, Ok(Ok(true))), "it takes the free Lease");
    assert!(
        after <= Duration::from_millis(100) + 2 * SECOND,
        "taken {after:?} after its connection was made again: the tenth of a second to find \
         it, its ask's second beside the tail's 950 ms, and a look were wanted"
    );
    assert_eq!(holder(&api), Some("bor-b_1".into()));
}

/// The tail's subscription is made before the broker is first asked
/// whether it holds it: a broker answers "held" of a subject nobody has
/// subscribed to (the bus's `nats/subscribing.rs`), and the standby would
/// read ready, and take the Lease, on a tail it never subscribed to. The
/// follow loop subscribed on the line before it asked; with the verdict on
/// a task of its own, the standing-by subscribes before it starts either.
#[tokio::test(start_paused = true)]
async fn a_standbys_tail_is_subscribed_to_before_the_broker_is_asked_whether_it_holds_it() {
    let (broker, bus) = a_broker("ready-subscribed-first");
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    assert_eq!(
        tokio::time::timeout(3 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "it takes the free Lease"
    );
    assert!(
        !broker.asked_for_one_not_subscribed.load(Ordering::SeqCst),
        "the broker was asked whether it holds a tail nobody had subscribed to yet: it says \
         \"held\" of that, and the standby is ready on it"
    );
}

/// A standby that took the Lease is a writer not yet serving, and nothing
/// says "ready" after that: its verdict's task is stopped, and waited for,
/// before the member says anything as a writer. Left running, or stopped
/// and not waited for, it said the standby ready a turn later, over the
/// writer's own word (a local run: the street's writer served, said
/// "standby", and the takeover's member set never settled).
#[tokio::test(start_paused = true)]
async fn nothing_says_ready_after_a_standby_takes_its_lease() {
    let (_broker, bus) = a_broker("ready-stopped");
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    assert_eq!(
        tokio::time::timeout(3 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "it takes the free Lease"
    );
    let took = tokio::time::Instant::now();
    while took.elapsed() < 3 * SECOND {
        assert!(
            !ready(),
            "ready {} ms after it took the Lease: a writer not yet serving",
            took.elapsed().as_millis()
        );
        assert_eq!(said().mode(), Mode::Writer.as_str());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A task of a standing-by that ends by itself is never silent: the
/// standing-by ends with it, not ready. A standby whose tail's
/// subscription ends -- its following returns -- stands by no longer and
/// is not ready, and its log says which task ended. Left standing by, its
/// verdict said "ready" on a tail nobody heard, and its lag stayed at its
/// last value.
#[tokio::test(start_paused = true)]
async fn a_standing_by_whose_following_ends_by_itself_ends_not_ready() {
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (broker, bus) = a_broker("ready-ended");
    broker.ends_subscriptions.store(true, Ordering::SeqCst);
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    assert_eq!(
        tokio::time::timeout(3 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(false)),
        "its following ended: it stands by no longer, holding nothing"
    );
    assert_eq!(logged.count("a task of its standing-by ended by itself"), 1);
    assert_eq!(logged.count("ended=\"following\""), 1);
    let ended = tokio::time::Instant::now();
    while ended.elapsed() < 3 * SECOND {
        assert!(!ready(), "and nothing says it ready after");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(holder(&api), Some("bor-old_1".into()));
}

/// A stop heard while its look is taking the Lease (the handover of
/// 19d5d6f6, "what a reviewer should look at hardest", 1). The look is
/// never dropped where it stands: the write that takes the Lease lands,
/// and the look, which hears a stop through its standing-by, gives the
/// Lease up before the standing-by ends, and its log says ready no more.
/// Not held here: what the process's own readiness reads once it stands by
/// no longer. A stop leaves it as its verdict last said, so this test
/// cannot tell a verdict left running from one stopped.
#[tokio::test(start_paused = true)]
async fn a_standby_told_to_stop_while_its_look_takes_the_lease_gives_it_up_and_says_ready_no_more()
{
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (_broker, bus) = a_broker("ready-stopped-taking");
    // Each read and each write of the Lease takes 400 ms.
    let api = Unreliable {
        latency: Duration::from_millis(400),
        ..Unreliable::default()
    };
    // Its Lease is there and free: its writer took it and gave it up.
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    writer.release(now_ns()).await;
    assert_eq!(holder(&api).as_deref(), Some(""), "the Lease is free");
    let (written, landed) = (
        api.writes_begun.load(Ordering::SeqCst),
        api.landed.lock().unwrap().len(),
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing_by = StandingBy {
        bus: Arc::clone(&bus),
        component: "bor",
        domain: Some("book"),
        ready_lag: READY_LAG,
        look_every: SECOND,
        newer: None,
    };
    let (stop, mut told) = tokio::sync::watch::channel(false);
    let (mut elector, gate) = (a_member(&api, "bor-b_1"), Arc::clone(&seen));
    let standing = tokio::spawn(async move {
        standing_by
            .until_held_seeing(&mut elector, &mut told, Some(gate))
            .await
    });
    // Until its take's write is begun, and not yet landed.
    let began = tokio::time::Instant::now();
    while api.writes_begun.load(Ordering::SeqCst) == written {
        assert!(
            began.elapsed() < 10 * SECOND,
            "it never began to take the free Lease: {:?}",
            seen.not_taking()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        (holder(&api).as_deref(), api.landed.lock().unwrap().len()),
        (Some(""), landed),
        "its take is out, and has not landed"
    );
    stop.send_replace(true);
    assert_eq!(
        tokio::time::timeout(10 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(false)),
        "told to stop: it stands by no longer, and holds nothing"
    );
    assert_eq!(
        api.landed.lock().unwrap().len(),
        landed + 2,
        "its take landed, and its release after"
    );
    assert_eq!(
        holder(&api).as_deref(),
        Some(""),
        "the Lease it took is given up"
    );
    assert_eq!(
        logged.count("told to stop as it took the lease: giving it up"),
        1
    );
    let said_ready = logged.count("a standby: ready");
    tokio::time::sleep(5 * SECOND).await;
    assert_eq!(
        logged.count("a standby: ready"),
        said_ready,
        "its verdict said ready after it stood by no longer"
    );
    assert_eq!(
        holder(&api).as_deref(),
        Some(""),
        "and nothing took it since"
    );
}
