//! A standby's readiness is the process's own, what Kubernetes reads: the
//! readiness file and `SERVING`, never only what its verdict last said
//! ([`Asked::is_ready`]). The review of ebbdb1e5..c2c7e322, F1 and F5; and
//! its verdict on a task of its own, beside its following and its look
//! (DL 2026-12-23, "PR 254, a standby's verdict on a task of its own"; the
//! review of c2c7e322..b925dfdd, findings 6 to 8).

use super::super::asked::{verdict, Defers, NotTaking};
use super::super::standing::Answered;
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
    // Its server refuses its tail's subscription, and no other of its
    // own; the next holds it.
    broker.tails.store(1, Ordering::SeqCst);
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

/// The review of b925dfdd..19d5d6f6, finding 7 (DL 2026-12-24, "what the
/// third review found, ruled", 3): a tail's refusal counted late is read
/// from the bus's own count at each verdict. A standby ready beside its
/// writer, the broker having answered that it holds its tail; its server's
/// refusal of that subscription is counted only then (the client's event
/// read after the 50 ms the tail's check gives it). Within a turn it is
/// not ready, saying the tail is refused; it takes no Lease its writer
/// gives up, and makes its connection again after a lease duration.
/// Before, a tail once read "held" was never asked of again on that
/// connection: ready, it took the Lease on a tail it does not hear.
#[tokio::test(start_paused = true)]
async fn a_tails_refusal_counted_after_the_broker_said_held_is_read_at_the_next_verdict() {
    let (broker, bus) = a_broker("ready-tail-refused-late");
    broker.next.lock().unwrap().push_back((0, false));
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    tokio::time::sleep(3 * SECOND).await;
    assert!(ready(), "ready beside its writer, its tail held");
    // Counted now, on the connection it has.
    broker.tails.store(1, Ordering::SeqCst);
    tokio::time::sleep(SECOND + Duration::from_millis(100)).await;
    assert!(
        !ready(),
        "ready a turn after its tail's refusal was counted: its look says {:?}",
        seen.not_taking()
    );
    assert_eq!(seen.not_taking(), Some(NotTaking::Refused));
    // Its writer gives the Lease up.
    named(&api, "");
    tokio::time::sleep(3 * SECOND).await;
    assert_eq!(
        holder(&api),
        Some(String::new()),
        "it took the Lease on a connection that refuses its tail"
    );
    assert_eq!(
        tokio::time::timeout(LEASE + 2 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "refused a lease duration, its connection made again at a server that holds its tail"
    );
    assert_eq!(broker.reconnects.load(Ordering::SeqCst), 1, "moved once");
}

/// The record's answer to a member at a count that is `another`'s, or its
/// own.
pub(in super::super) fn count(another: bool) -> Count {
    if another {
        Count::Another
    } else {
        Count::Own
    }
}

/// What a standby's log says of a writer-group count that is not the
/// ownership record's, and of a record not read (`asked.rs`).
const ANOTHER_COUNT: &str =
    "a standby: not ready, the ownership record's writer-group count is not this member's";
const NO_COUNT: &str = "a standby: ready, the ownership record holds no writer-group count for its store yet: it takes no lease until it does";
const NOT_READ: &str =
    "a standby: ready, the ownership record was not read: a free lease is left until one lease duration after its last answer";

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
    let newer: Arc<NewerLook> = Arc::new(move || Ok(count(read.load(Ordering::SeqCst))));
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

/// The review of b925dfdd..19d5d6f6, finding 1 (DL 2026-12-24, "what the
/// third review found, ruled", 1; M2 2.5 and 10.13: "a v32 leased member is
/// Ready as a standby while it waits for the seed. If its readiness waits
/// for the seed, the roll deadlocks"). A standby of a store the record
/// holds no writer-group count for yet -- its migrate has not seeded it --
/// beside the writer of the release before, which holds the Lease: its ask
/// taken and its tail held, it is ready, and says so in words of its own.
/// The writer gone and the Lease free, it still takes nothing, for three
/// lease durations here. Before, no count read as another count: not ready,
/// so a roll at maxSurge 1 and maxUnavailable 0 kept the old writer, and a
/// seed that waits for the old members to go never ran.
#[tokio::test(start_paused = true)]
async fn a_standby_of_a_store_the_record_has_not_seeded_is_ready_and_takes_no_lease() {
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
    let (_broker, bus) = a_broker("ready-no-count");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let seeded = Arc::new(AtomicBool::new(false));
    let read = Arc::clone(&seeded);
    let newer: Arc<NewerLook> =
        Arc::new(move || Ok(Count::of(read.load(Ordering::SeqCst).then_some(2), 2)));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    // Its first look and its first ask are within the first second.
    tokio::time::sleep(2 * SECOND).await;
    assert!(
        ready(),
        "not ready beside the old writer, the record holding no count for its store yet: its \
         look says {:?}, and the roll that brings the seed stops at it",
        seen.not_taking()
    );
    assert_eq!(logged.count(NO_COUNT), 1, "said once, in its own words");
    assert_eq!(logged.count(ANOTHER_COUNT), 0, "none is not another");
    assert_eq!(logged.count(super::super::asked::READY), 0);
    // The roll stops the old writer: its Lease released.
    named(&api, "");
    let freed = tokio::time::Instant::now();
    while freed.elapsed() < 3 * LEASE {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(ready(), "ready as it waits for the seed");
        assert_eq!(
            holder(&api),
            Some(String::new()),
            "it took the free Lease {:?} on, with no count to take a seat at",
            freed.elapsed()
        );
    }
    // The seed passes: its count is the record's, and it takes the Lease.
    seeded.store(true, Ordering::SeqCst);
    assert_eq!(
        tokio::time::timeout(2 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "at the record's count: it takes the free Lease, within two looks"
    );
    assert_eq!(logged.count(ANOTHER_COUNT), 0);
}

/// What the record's count for a store is to a member at 2: none is not
/// another.
#[test]
fn no_count_in_the_record_is_not_another_count() {
    assert_eq!(Count::of(None, 2), Count::NoneYet);
    assert_eq!(Count::of(Some(2), 2), Count::Own);
    assert_eq!(Count::of(Some(1), 2), Count::Another);
}

/// And where its look at the record fails once the record has answered it,
/// it stays ready, as registered (`asked.rs`; one never answered is not
/// ready: the test below): it leaves a free Lease until one lease duration after the
/// record's last answer, then takes it at its own count, and its log says
/// the record was not read, not that it could take the Lease. Not ready
/// here, every standby of a store would turn not ready at each failed read
/// of the control database.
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
    // Its own count at its first look, its writer there; then not read, and
    // the Lease given up.
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let newer = answering(&[Some(Count::Own), None]);
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    tokio::time::sleep(SECOND + SECOND / 2).await;
    let could_take = logged.count(super::super::asked::READY);
    assert!(could_take <= 1, "said once at most");
    named(&api, "");
    tokio::time::sleep(SECOND + SECOND / 2).await;
    assert!(ready(), "the record not read: ready, as registered");
    assert_eq!(
        holder(&api).as_deref(),
        Some(""),
        "leaving the free Lease meanwhile"
    );
    assert_eq!(logged.count(NOT_READ), 1);
    assert_eq!(
        logged.count(super::super::asked::READY),
        could_take,
        "the record not read, it could not take the Lease yet, and does not say so"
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
    let (answer, answers) = std::sync::mpsc::channel::<Count>();
    let answers = Mutex::new(answers);
    // Its first read waits to be answered; the record's count is its own.
    let newer: Arc<NewerLook> =
        Arc::new(move || Ok(answers.lock().unwrap().recv().unwrap_or(Count::Own)));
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
    answer.send(Count::Own).expect("its look is reading");
    drop(answer);
    tokio::time::sleep(2 * SECOND).await;
    assert!(ready(), "the record's count read, and its own: ready");
    assert_eq!(logged.count(super::super::asked::READY), 1);
    assert_eq!(logged.count(NOT_READ_YET), 1, "said once");
    assert_eq!(holder(&api).as_deref(), Some("bor-old_1"));
    standing.abort();
}

/// The ruling's words over the whole of what a standby's looks found, one
/// each `every`, the last of them now (DL 2026-12-24, "PR 254: what the
/// fourth review found, ruled").
fn ruled(looks: &[Option<Count>], every: Duration) -> Defers {
    if looks.iter().all(Option::is_none) {
        return Defers::NotLooked;
    }
    if let Some(told) = looks.iter().rposition(|look| *look == Some(Count::Another)) {
        let own_since = looks[told..].contains(&Some(Count::Own));
        let since = every * (looks.len() - 1 - told) as u32;
        if !own_since || since < LEASE {
            return Defers::AnotherCount;
        }
    }
    match looks[looks.len() - 1] {
        None => Defers::NotRead,
        Some(Count::NoneYet) => Defers::NoCountYet,
        Some(_) => Defers::No,
    }
}

/// Why a standby defers is worked out at each look of the record's last
/// answer and of when it last answered another count, and of nothing else.
/// Every order of up to four looks -- another count, its own, none yet, a
/// look that failed -- a second apart, two, three and a lease duration: at
/// each look what the ruling says of all of them, which the two facts must
/// carry. The three orders the fourth review found are written out.
#[test]
fn why_a_standby_defers_is_worked_out_of_the_records_answers_for_every_order_of_them() {
    let (another, own) = (Some(Count::Another), Some(Count::Own));
    let none_yet = Some(Count::NoneYet);
    let at_the_last = |looks: &[Option<Count>], every: Duration| {
        let mut at = tokio::time::Instant::now();
        let mut answered = Answered::default();
        for look in looks {
            at += every;
            answered = answered.after(*look, at, LEASE);
        }
        answered.defers(at)
    };
    let mut judged = 0;
    for every in [SECOND, 2 * SECOND, 3 * SECOND, LEASE] {
        for looks in 1..=4 {
            for order in 0..4_usize.pow(looks) {
                let order: Vec<_> = (0..looks)
                    .map(|n| [another, own, none_yet, None][order / 4_usize.pow(n) % 4])
                    .collect();
                assert_eq!(
                    at_the_last(&order, every),
                    ruled(&order, every),
                    "{order:?}, a look each {every:?}"
                );
                judged += 1;
            }
        }
    }
    assert_eq!(judged, 4 * (4 + 16 + 64 + 256));
    for (looks, every, defers) in [
        (vec![None, None], SECOND, Defers::NotLooked),
        (vec![another, own, None], SECOND, Defers::AnotherCount),
        (vec![another, own, None], 3 * SECOND, Defers::NotRead),
        (vec![another, own, none_yet], 3 * SECOND, Defers::NoCountYet),
        (vec![another, none_yet, None], LEASE, Defers::AnotherCount),
        (vec![own, None], SECOND, Defers::NotRead),
        (vec![none_yet], SECOND, Defers::NoCountYet),
        (vec![None, own], SECOND, Defers::No),
    ] {
        assert_eq!(at_the_last(&looks, every), defers, "{looks:?} {every:?}");
    }
}

/// A look at the record whose n-th answer is the n-th of `answers`, and the
/// last of them from then on; none is a read that failed.
fn answering(answers: &[Option<Count>]) -> Arc<NewerLook> {
    let (answers, looks) = (answers.to_vec(), AtomicU64::new(0));
    Arc::new(move || {
        let look = looks.fetch_add(1, Ordering::SeqCst) as usize;
        answers[look.min(answers.len() - 1)]
            .ok_or_else(|| "the read of the seat (SELECT ownership_seat_now): refused".into())
    })
}

/// The review of 19d5d6f6..f2867b78, finding 1 (DL 2026-12-24, "PR 254:
/// what the fourth review found, ruled", 1): a standby the record has never
/// answered is not ready, whether its look has not returned or has failed.
/// Beside a writer that holds the Lease, its first two looks fail and every
/// one after answers another count: never ready, and its log says why.
/// Before, the first look that failed made it ready, and a roll that raises
/// the count removed a member at the record's count on that word.
#[tokio::test(start_paused = true)]
async fn a_standby_the_record_has_never_answered_is_not_ready_though_its_looks_fail() {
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
    let (_broker, bus) = a_broker("ready-never-answered");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let newer = answering(&[None, None, Some(Count::Another)]);
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    let began = tokio::time::Instant::now();
    while began.elapsed() < 3 * LEASE {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !ready(),
            "ready {:?} on: the record had not answered it, and then answered another count",
            began.elapsed()
        );
    }
    assert_eq!(seen.not_taking(), None, "its ask taken and its tail held");
    assert_eq!(logged.count(NOT_READ_YET), 1, "it says why, once");
    assert_eq!(logged.count(ANOTHER_COUNT), 1, "and then the other reason");
    assert_eq!(holder(&api).as_deref(), Some("bor-old_1"));
    standing.abort();
}

/// Finding 3 of the same review (the same ruling, 3): told another count,
/// a standby is not ready until the record has answered its own and one
/// lease duration has passed since that other, whatever a look in between
/// says or fails to say. Another count at its looks at 0, 1 and 2 s, its
/// own at 3 s, a look that fails at 4 s and its own from then: not ready
/// before 8 s, ready within a look and a turn after. Before, the look that
/// failed made it ready, which one that answered did not.
#[tokio::test(start_paused = true)]
async fn a_look_that_fails_after_another_count_makes_no_standby_ready_early() {
    let (_broker, bus) = a_broker("ready-another-own-unread");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let (another, own) = (Some(Count::Another), Some(Count::Own));
    let newer = answering(&[another, another, another, own, None, own]);
    let began = tokio::time::Instant::now();
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    while !ready() {
        assert!(
            began.elapsed() < 2 * SECOND + LEASE + 2 * SECOND + SECOND / 2,
            "not ready {:?} on: the record answers its own count, and a lease duration has passed",
            began.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        began.elapsed() >= 2 * SECOND + LEASE,
        "ready {:?} on, the record having last answered another count at 2 s: under a lease \
         duration after",
        began.elapsed()
    );
    assert_eq!(holder(&api).as_deref(), Some("bor-old_1"));
    standing.abort();
}

/// Finding 5 of the same review (the same ruling, 3): "none yet" after
/// another count clears nothing. The record answers another count, then
/// none yet, and is then not read for four lease durations beside a free
/// Lease: never taken, and never ready. It answers its own count: taken.
/// Before, the Lease was taken one lease duration after "none yet", by a
/// member the record had never answered its own count.
#[tokio::test(start_paused = true)]
async fn a_standby_told_another_count_and_then_none_yet_takes_no_lease_until_its_own() {
    let (_broker, bus) = a_broker("ready-another-none-yet");
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    // Its own count from its thirtieth look, a look a second.
    let mut answers = vec![None; 30];
    (answers[0], answers[1]) = (Some(Count::Another), Some(Count::NoneYet));
    answers.push(Some(Count::Own));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(answering(&answers)));
    let began = tokio::time::Instant::now();
    while began.elapsed() < SECOND + 4 * LEASE {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            holder(&api),
            None,
            "it took the free Lease {:?} on: told another count, and never its own since",
            began.elapsed()
        );
        assert!(
            !ready(),
            "ready {:?} on: it takes no Lease",
            began.elapsed()
        );
    }
    assert_eq!(seen.not_taking(), None, "its ask taken and its tail held");
    assert_eq!(
        tokio::time::timeout(2 * LEASE, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "the record answers its own count: it takes the free Lease"
    );
}

/// The review of b925dfdd..19d5d6f6, finding 2 (DL 2026-12-24, "what the
/// third review found, ruled", 2): a member last told "another count"
/// never falls through to a take on a look that failed. A standby beside a
/// free Lease, the record answering another count for ten seconds and then
/// not read for three lease durations: not ready throughout, and the Lease
/// never taken. Before, the first look that failed took the Lease at once
/// -- it had been free a lease duration -- at a count the record refuses,
/// while the member said it was not ready.
#[tokio::test(start_paused = true)]
async fn a_standby_last_told_another_count_takes_no_lease_on_a_look_that_fails() {
    let (_broker, bus) = a_broker("ready-another-then-unread");
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "book"));
    // 0: another count; 1: not read; 2: its own.
    let answers = Arc::new(AtomicU64::new(0));
    let read = Arc::clone(&answers);
    let newer: Arc<NewerLook> = Arc::new(move || match read.load(Ordering::SeqCst) {
        0 => Ok(Count::Another),
        1 => Err("the read of the seat (SELECT ownership_seat_now): refused".into()),
        _ => Ok(Count::Own),
    });
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, Some(newer));
    let began = tokio::time::Instant::now();
    while began.elapsed() < 10 * SECOND + 3 * LEASE {
        tokio::time::sleep(Duration::from_millis(250)).await;
        if began.elapsed() >= 10 * SECOND {
            answers.store(1, Ordering::SeqCst);
        }
        assert_eq!(
            holder(&api),
            None,
            "it took the free Lease {:?} on, last told another count and the record not read \
             since {:?}: at a count the record refuses",
            began.elapsed(),
            began.elapsed().saturating_sub(10 * SECOND)
        );
        // Its first look and its first ask are within the first second.
        assert!(
            began.elapsed() < 2 * SECOND || !ready(),
            "ready {:?} on: it takes no Lease",
            began.elapsed()
        );
    }
    assert_eq!(seen.not_taking(), None, "its ask taken and its tail held");
    // The record answers its count: the Lease is its to take.
    answers.store(2, Ordering::SeqCst);
    assert_eq!(
        tokio::time::timeout(LEASE + 2 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "at the record's count: it takes the free Lease"
    );
}

/// And for a member never told so, the lease duration runs from the
/// record's last answer, not from when the Lease became free. A standby
/// whose looks at the record fail, but for one at 5 s that answers its own
/// count, its writer releasing the Lease half a second after that answer:
/// it takes the Lease a lease duration after the answer, and a look.
/// Before, it counted from when it saw the Lease free, a second later. (The
/// Lease is held at the answer since the take-over's handover, (a): an own
/// count answered beside a free Lease takes it at that look.)
#[tokio::test(start_paused = true)]
async fn a_look_that_fails_leaves_a_free_lease_a_lease_duration_from_the_records_last_answer() {
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let mut elector = a_member(&api, "bor-b_1");
    let (_tell, mut told) = tokio::sync::watch::channel(false);
    let looks = Arc::new(AtomicU64::new(0));
    let looked = Arc::clone(&looks);
    // A look a second: the sixth, at 5 s, answers.
    let newer: Arc<NewerLook> = Arc::new(move || match looked.fetch_add(1, Ordering::SeqCst) {
        5 => Ok(Count::Own),
        _ => Err("the read of the seat (SELECT ownership_seat_now): refused".into()),
    });
    let began = tokio::time::Instant::now();
    let waiting =
        tokio::spawn(
            async move { stand_by(&mut elector, SECOND, "bor", &mut told, Some(newer)).await },
        );
    tokio::time::sleep(5 * SECOND + SECOND / 2).await;
    named(&api, "");
    let early = tokio::time::timeout(LEASE - SECOND, async {
        while api.holder() != "bor-b_1" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        early.is_err(),
        "it took the free Lease {:?} in, the record last read at 5 s: under a lease duration \
         after its last answer",
        began.elapsed()
    );
    assert!(waiting.await.unwrap(), "it takes the lease at the bound");
    let waited = began.elapsed();
    assert!(
        waited <= 5 * SECOND + LEASE + SECOND / 2,
        "it took the lease after {waited:?}: 5 s, one lease duration and a look were wanted"
    );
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

/// The review of b925dfdd..19d5d6f6, finding 3(a): "stopped and not waited
/// for", where it can be told from "stopped". On several threads, the
/// verdict's task is inside a poll -- its ask holding its thread for two
/// and a half seconds before its server takes it -- while the look, on
/// another, takes the Lease its writer gave up: the task is stopped in
/// that poll, and the poll still ends by saying the standby ready. The
/// standing-by waits for it to have stopped before the member says
/// anything as a writer, so nothing says ready after. On the one thread of
/// the test above a stopped task is never inside a poll, and that test
/// passes with the wait taken out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_says_ready_after_a_standby_takes_its_lease_with_its_verdict_inside_a_poll() {
    let (broker, bus) = a_broker("ready-stopped-in-a-poll");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    until("ready", ready).await;
    // Its verdict's next ask holds its task's thread; once it does, its
    // writer gives the Lease up, for a look within the second.
    *broker.holds_the_verdicts_ask.lock().unwrap() = Duration::from_millis(2_500);
    until("the verdict's ask holding its thread", || {
        broker.holding.load(Ordering::SeqCst)
    })
    .await;
    named(&api, "");
    assert_eq!(
        tokio::time::timeout(4 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "it takes the Lease given up"
    );
    let took = Instant::now();
    while took.elapsed() < 3 * SECOND {
        assert!(
            !ready(),
            "ready {} ms after it took the Lease: said by a verdict stopped inside its poll and \
             not waited for, over the writer's own word",
            took.elapsed().as_millis()
        );
        assert_eq!(said().mode(), Mode::Writer.as_str());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A task of a standing-by that ends by itself is never silent: the
/// standing-by ends with it, not ready. A standby whose tail's
/// subscription ends -- its following returns -- stands by no longer and
/// is not ready, and its log says which task ended. Left standing by, its
/// verdict said "ready" on a tail nobody heard, and its lag stayed at its
/// last value. The subscription ends once the standby has said ready (the
/// review of b925dfdd..19d5d6f6, finding 3(c)): ended at its first poll,
/// nothing had said ready yet, and the test passed with nothing saying
/// "not ready" as the standing-by ended.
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
    *broker.ending.lock().unwrap() = Some(meridian_bus::MemoryBackend::new());
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    until("ready", ready).await;
    drop(broker.ending.lock().unwrap().take());
    assert_eq!(
        tokio::time::timeout(3 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(false)),
        "its following ended: it stands by no longer, holding nothing"
    );
    assert!(!ready(), "not ready as it ends, having been ready");
    assert_eq!(logged.count("a task of its standing-by ended by itself"), 1);
    assert_eq!(logged.count("ended=\"following\""), 1);
    let ended = tokio::time::Instant::now();
    while ended.elapsed() < 3 * SECOND {
        assert!(!ready(), "and nothing says it ready after");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(holder(&api), Some("bor-old_1".into()));
}

/// The review of b925dfdd..19d5d6f6, finding 3(d): a verdict that panics
/// is a task that ended by itself. A standby ready beside its writer, its
/// verdict's task then panicking at an ask: the standing-by ends with it,
/// not ready, its log naming the task, and nothing says ready after. Left
/// standing by, the last word of a verdict nobody makes any more -- ready
/// -- stood for good.
#[tokio::test(start_paused = true)]
async fn a_standing_by_whose_verdict_panics_ends_not_ready() {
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
    let (broker, bus) = a_broker("ready-panicked");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = standing_by_on(&api, "bor-b_1", &bus, &seen, None);
    until("ready", ready).await;
    broker.panics_asks.store(true, Ordering::SeqCst);
    assert_eq!(
        tokio::time::timeout(3 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(false)),
        "its verdict panicked: it stands by no longer, holding nothing"
    );
    assert_eq!(logged.count("a task of its standing-by ended by itself"), 1);
    assert_eq!(logged.count("ended=\"verdict\""), 1);
    let ended = tokio::time::Instant::now();
    while ended.elapsed() < 3 * SECOND {
        assert!(!ready(), "and nothing says it ready after");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(holder(&api), Some("bor-old_1".into()));
}

/// A standing-by told to stop says not ready as it returns (the
/// coordinator's ruling, 2026-12-24, found by the join's session). A
/// standby ready beside its writer is told to stop: it stands by no
/// longer, holding nothing, its verdict stopped with it, and the process
/// is not ready then or after. Before, nothing said so on that path: the
/// verdict's last word stood, and the process read ready until it exited.
#[tokio::test(start_paused = true)]
async fn a_standing_by_told_to_stop_is_not_ready_as_it_returns() {
    let (_broker, bus) = a_broker("ready-told-to-stop");
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-old_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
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
    until("ready", ready).await;
    stop.send_replace(true);
    assert_eq!(
        tokio::time::timeout(3 * SECOND, standing)
            .await
            .map(Result::ok),
        Ok(Some(false)),
        "told to stop: it stands by no longer, and holds nothing"
    );
    let ready_at_the_stop = ready();
    tokio::time::sleep(5 * SECOND).await;
    assert!(
        !ready_at_the_stop && !ready(),
        "standing by no longer, and the process reads ready (as it stopped: \
         {ready_at_the_stop}; 5 s on: {})",
        ready()
    );
    assert_eq!(holder(&api), Some("bor-old_1".into()));
}

/// A stop heard while its look is taking the Lease (the handover of
/// 19d5d6f6, "what a reviewer should look at hardest", 1). The look is
/// never dropped where it stands: the write that takes the Lease lands,
/// and the look, which hears a stop through its standing-by, gives the
/// Lease up before the standing-by ends. And nothing says ready after: not
/// its log, and not the process (DL 2026-12-24, "the join's four choices
/// and its finding", 1).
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
    assert!(ready(), "its verdict said ready before it was told to stop");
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
    let ready_at_the_stop = ready();
    tokio::time::sleep(5 * SECOND).await;
    assert_eq!(
        logged.count("a standby: ready"),
        said_ready,
        "its verdict said ready after it stood by no longer"
    );
    assert!(
        !ready_at_the_stop && !ready(),
        "standing by no longer, the Lease given up, and the process reads ready (as it stopped: \
         {ready_at_the_stop}; 5 s on: {})",
        ready()
    );
    assert_eq!(
        holder(&api).as_deref(),
        Some(""),
        "and nothing took it since"
    );
}
