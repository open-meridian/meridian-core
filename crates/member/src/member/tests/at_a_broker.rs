//! The seat's one property at a real broker (DL 2026-12-23, "The roll
//! across the grammar, third round"): a member takes or holds a store's
//! seat only on a connection where the broker takes its change log's
//! traffic. `refused.rs` beside this proves the member's rules on a broker
//! that says what it is told to; these prove what that broker stands in
//! for, on the client library and a server's own words: that a refusal is
//! counted before the ask that met it stops waiting, that a connection
//! made again has its new number within the wait, and that the count
//! begins again on it.
//!
//! On the bus's three-server test cluster (docker-compose.yaml, nats-a to
//! nats-c; crates/bus/tests/cluster): its first server refuses `moved` its
//! subscriptions and `asks` its publishes, which the other two take, and
//! all three refuse `refused` its subscriptions. A member's change log is
//! its user's own domain there (`platform.moved.internal.read-changes`),
//! so a writer as `moved` is a writer of one release at a broker's server
//! of another, and a standby as `asks` is its standby. The Leases are the
//! fake ones: no Kubernetes is in it.
//!
//! Run by `make test-broker`, which starts the cluster. Which server the
//! client library picks when a connection is made again is its own choice
//! among the three, so each test that needs one outcome makes members
//! until it has seen it, and holds the other outcome to its rule too.

use meridian_bus::NatsBackend;

use super::super::asked::NotTaking;
use super::super::refused::{while_writing, REFUSED_BY_THE_BROKER};
use super::super::standing::stand_by_seeing;
use super::*;

/// The server of the test cluster whose grants are behind the others'.
const REFUSES: &str = "core-test-nats-a";
const SECOND: Duration = Duration::from_secs(1);
/// A lease's duration here, as the chart's default: 2 s a renew, 6 s.
const LEASE: Duration = Duration::from_secs(6);
/// How many connections a test makes for the server it needs: the
/// library picks one of three each time, and a library test is ended at
/// two minutes (.config/nextest.toml).
const MEMBERS: usize = 18;
/// How many writers are made at once for one that lands elsewhere.
const WRITERS: usize = 10;

/// `user`'s bus on a connection of its own to the test cluster, at its
/// first server, the one that refuses.
async fn at_the_cluster(user: &str) -> (Arc<NatsBackend>, Arc<Bus>) {
    let urls = std::env::var("MERIDIAN_TEST_BROKER_CLUSTER_URLS").expect(
        "MERIDIAN_TEST_BROKER_CLUSTER_URLS is not set: these need the three-server test \
         cluster; run them with `make test-broker`.",
    );
    let first = urls.split(',').next().unwrap_or_default().trim();
    let url = first.replacen("://", &format!("://{user}:{user}-dev-only@"), 1);
    let backend =
        Arc::new(NatsBackend::connect(&url).await.unwrap_or_else(|failed| {
            panic!("could not reach the test cluster as `{user}`: {failed}")
        }));
    assert_eq!(
        backend.connection().1,
        REFUSES,
        "it starts where it is refused"
    );
    let bus = Arc::new(Bus::single(
        user,
        Arc::clone(&backend) as Arc<dyn meridian_bus::Backend>,
        Arc::new(meridian_clock::SystemClock),
    ));
    (backend, bus)
}

/// A member `named` on the lease of `api`, a lease lasting `duration`.
fn a_member(api: &Unreliable, named: &str, duration: Duration) -> Elector<Unreliable> {
    Elector::new(
        api.clone(),
        crate::lease::Settings {
            name: "release-test".into(),
            holder: named.into(),
            renew: duration / 3,
            duration,
        },
    )
}

fn holder(api: &Unreliable) -> Option<String> {
    api.held.lock().unwrap().as_ref().map(|r| r.holder.clone())
}

fn transitions(api: &Unreliable) -> u64 {
    api.held
        .lock()
        .unwrap()
        .as_ref()
        .map_or(0, |r| r.transitions)
}

/// Until `holds` does, looked at every 50 ms for `within`: whether it did.
async fn happens(within: Duration, mut holds: impl FnMut() -> bool) -> bool {
    let until = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < until {
        if holds() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    holds()
}

/// A store's writer as `user`, holding its Lease, its change log served
/// and its look at what the broker refuses it running
/// ([`while_writing`]), at the server that refuses.
struct Writer {
    backend: Arc<NatsBackend>,
    api: Unreliable,
    named: String,
    downs: Arc<std::sync::Mutex<Vec<String>>>,
    began: tokio::time::Instant,
}

async fn a_writer_as(user: &'static str, count: usize) -> Writer {
    let (backend, bus) = at_the_cluster(user).await;
    // Its change log, as a store's writer offers it: the subscription the
    // first server refuses `moved`, and every server `refused`.
    bus.serve(&meridian_changes::read_changes_topic(user), |_| {
        Ok(("meridian.v1.ReadChangesReply".to_string(), Vec::new()))
    });
    let api = Unreliable::default();
    let named = format!("{user}-a_{count}");
    let mut elector = a_member(&api, &named, LEASE);
    assert_eq!(
        elector.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let downs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let said = Arc::clone(&downs);
    let began = tokio::time::Instant::now();
    tokio::spawn(while_writing(
        Asked::asking(&bus, user),
        Arc::new(tokio::sync::Mutex::new(elector)),
        ("bor", ServingOn::default()),
        move |_, why| said.lock().unwrap().push(why.to_string()),
    ));
    Writer {
        backend,
        api,
        named,
        downs,
        began,
    }
}

impl Writer {
    fn downs(&self) -> Vec<String> {
        self.downs.lock().unwrap().clone()
    }

    /// Waits for the writer to make its connection again by itself, as it
    /// does refused for a lease duration, and never before one: the
    /// server the connection made is at.
    async fn made_its_connection_again(&self) -> String {
        let (first, _) = self.backend.connection();
        assert!(
            happens(LEASE + 6 * SECOND, || self.backend.connection().0 > first).await,
            "{}: refused its change log's subscription for a lease duration, it never made its \
             connection again (refusals now: the connection's number did not change in {:?})",
            self.named,
            self.began.elapsed()
        );
        let took = self.began.elapsed();
        assert!(
            took >= LEASE - SECOND,
            "{}: it made its connection again {took:?} after it began, before a lease duration",
            self.named
        );
        assert!(
            self.downs().is_empty(),
            "{}: it stepped down before its connection was made again",
            self.named
        );
        // The server's name is the connection's INFO, read once it is made.
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.backend.connection().1
    }
}

/// What became of one writer as `moved`: the server that held it on the
/// connection it made again, its Lease kept; or nothing, where it landed
/// at the refusing server again. Each is held to its rule here.
async fn kept_where_held(writer: Writer) -> Option<String> {
    let taken = transitions(&writer.api);
    let (first, _) = writer.backend.connection();
    let server = writer.made_its_connection_again().await;
    if server == REFUSES {
        // Refused on both: it steps down. (Or the subscription did not
        // settle there, which is no verdict: it then makes its connection
        // again a lease duration on, and this writer shows nothing. The
        // next test holds the step-down itself.)
        assert!(
            happens(2 * LEASE + 6 * SECOND, || {
                !writer.downs().is_empty() || writer.backend.connection().0 > first + 1
            })
            .await,
            "{}: refused at {REFUSES} on the connection it made again too, it neither stepped \
             down nor made its connection again",
            writer.named
        );
        if writer.downs().is_empty() {
            println!(
                "{}: no verdict at {REFUSES} on its second connection",
                writer.named
            );
            return None;
        }
        assert_eq!(writer.downs(), [REFUSED_BY_THE_BROKER]);
        assert_ne!(
            holder(&writer.api),
            Some(writer.named.clone()),
            "refused on both: its Lease is given up"
        );
        return None;
    }
    // Past another lease duration and the wait for the subscription to
    // settle: it writes on.
    tokio::time::sleep(LEASE + 6 * SECOND).await;
    assert!(
        writer.downs().is_empty(),
        "{}: held at {server}, it stepped down: {:?}",
        writer.named,
        writer.downs()
    );
    assert_eq!(
        (holder(&writer.api), transitions(&writer.api)),
        (Some(writer.named.clone()), taken),
        "held at {server}: no seat moved"
    );
    assert_eq!(
        writer.backend.connection().0,
        first + 1,
        "held at {server}: it made its connection again once, and not again"
    );
    println!(
        "{}: refused at {REFUSES}, held at {server} on the connection it made again; kept its lease",
        writer.named
    );
    Some(server)
}

/// F2 and the third round's rule at a real server: a writer refused its
/// change log's subscription by one server makes its connection again
/// after one lease duration, and held by the server it lands at keeps its
/// Lease: nothing stepped down, the Lease's holder and its transitions as
/// they were. One that lands at the refusing server again is refused on
/// both and gives the Lease up, once. Ten writers at once, each on a
/// connection and a Lease of its own, so that one at least lands
/// elsewhere inside a test's two minutes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the test broker's three-server cluster: make test-broker runs it"]
async fn a_writer_refused_at_one_server_and_held_at_the_next_keeps_its_lease() {
    let mut writers = Vec::new();
    for count in 1..=WRITERS {
        writers.push(tokio::spawn(kept_where_held(
            a_writer_as("moved", count).await,
        )));
    }
    let mut held = Vec::new();
    for writer in writers {
        held.extend(writer.await.expect("a writer's rule"));
    }
    assert!(
        !held.is_empty(),
        "{WRITERS} writers each landed at {REFUSES} again: none was held elsewhere"
    );
}

/// The release itself at a real broker: a writer every server refuses its
/// change log's subscription makes its connection again after one lease
/// duration, is refused there too as the subscription settles, and gives
/// its Lease up, once, saying why. How long that took is asserted: the
/// design's "about 7 to 8 s" at a 6 s lease -- refused for one lease
/// duration, then its connection made again and the subscription settled
/// there, a second each at the most -- and the second after it begins in
/// which its first refusal is said: 9 s, and never under a lease duration
/// (the review of ebbdb1e5..c2c7e322, F10: 18 s passed, the figure only
/// printed).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the test broker's three-server cluster: make test-broker runs it"]
async fn a_writer_every_server_refuses_gives_its_lease_up_once() {
    let writer = a_writer_as("refused", 1).await;
    let (first, _) = writer.backend.connection();
    let server = writer.made_its_connection_again().await;
    assert!(
        happens(2 * LEASE + 6 * SECOND, || !writer.downs().is_empty()).await,
        "refused at {server} too, it never stepped down"
    );
    let took = writer.began.elapsed();
    assert_eq!(writer.downs(), [REFUSED_BY_THE_BROKER]);
    assert_ne!(
        holder(&writer.api),
        Some(writer.named.clone()),
        "its Lease is given up"
    );
    assert!(
        took >= LEASE && took <= LEASE + 3 * SECOND,
        "released {took:?} after it began: a lease duration, then at most a second each for its \
         first refusal, its connection made again and the subscription settling there"
    );
    println!(
        "refused at {REFUSES} and at {server}: its lease released {took:?} after it began, on \
         connection {}",
        first + 1
    );
    // Once: its look ended with the step-down.
    tokio::time::sleep(LEASE + 2 * SECOND).await;
    assert_eq!(writer.downs().len(), 1, "it steps down once");
    assert_eq!(
        writer.backend.connection().0,
        first + 1,
        "and makes no connection after"
    );
}

/// A standby as `asks`, following its writer's change log and looking at
/// the free Lease of `api` every second: what its following and its look
/// tell each other, and its look's task, ended when it holds the Lease.
struct Standby {
    backend: Arc<NatsBackend>,
    seen: Arc<Asked>,
    looking: tokio::task::JoinHandle<bool>,
    following: tokio::task::JoinHandle<()>,
}

async fn a_standby_as_asks(api: &Unreliable, named: &str, duration: Duration) -> Standby {
    let (backend, bus) = at_the_cluster("asks").await;
    let seen = Arc::new(Asked::asking(&bus, "asks"));
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "asks",
        Duration::from_secs(5),
        None,
        Some(Arc::clone(&seen)),
    ));
    let mut elector = a_member(api, named, duration);
    let gate = Arc::clone(&seen);
    let looking = tokio::spawn(async move {
        let (_never, mut told) = tokio::sync::watch::channel(false);
        stand_by_seeing(&mut elector, SECOND, "bor", &mut told, None, Some(&gate)).await
    });
    Standby {
        backend,
        seen,
        looking,
        following,
    }
}

/// `member`'s connection given up and made again until it is at a server
/// other than the one that refuses.
async fn moved_off_the_refusing_server(member: &NatsBackend) -> String {
    for _ in 0..MEMBERS {
        let (before, _) = member.connection();
        member.reconnect().await.expect("the client is still there");
        assert!(
            happens(10 * SECOND, || member.connection().0 > before).await,
            "no connection was made again within 10 s"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let server = member.connection().1;
        if server != REFUSES {
            return server;
        }
    }
    panic!("never moved off {REFUSES} in {MEMBERS} connections");
}

/// The gate and its timing at a real server (the review's F1 and F3, and
/// the register's "one ask's second"): two standbys at the server that
/// refuses their asks, their Lease free. Over twelve seconds of asks, one
/// a second each, neither is ever read as taken or ready, each refusal is
/// counted before its ask stops waiting, and the Lease stays free. (Their
/// lease lasts a minute here, so neither makes its connection again in
/// that time.) The first whose connection is then made at a server that
/// takes its ask is ready and takes the Lease; the other stands by.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the test broker's three-server cluster: make test-broker runs it"]
async fn standbys_one_server_refuses_take_no_free_lease_and_no_ask_of_theirs_reads_as_taken() {
    let api = Unreliable::default();
    let minute = Duration::from_secs(60);
    let first = a_standby_as_asks(&api, "asks-b_1", minute).await;
    let second = a_standby_as_asks(&api, "asks-c_1", minute).await;
    for standby in [&first, &second] {
        assert!(
            happens(5 * SECOND, || standby.seen.not_taking()
                == Some(NotTaking::Refused))
            .await,
            "its first ask at {REFUSES} was not read as refused: {:?}, {:?}",
            standby.seen.not_taking(),
            standby.seen.refusals()
        );
    }
    let on = [&first, &second].map(|standby| standby.seen.refusals().connection);
    let mut looks = 0;
    let until = tokio::time::Instant::now() + 12 * SECOND;
    while tokio::time::Instant::now() < until {
        for (standby, on) in [&first, &second].into_iter().zip(on) {
            let (why, now) = (standby.seen.not_taking(), standby.seen.refusals());
            assert_eq!(
                (why, now.connection),
                (Some(NotTaking::Refused), on),
                "look {looks}: an ask at the refusing server read as taken, or its connection \
                 changed: {now:?}"
            );
            assert!(!standby.seen.is_ready(), "look {looks}: refused, and ready");
        }
        assert_eq!(
            holder(&api),
            None,
            "look {looks}: both refused, the Lease taken"
        );
        looks += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for standby in [&first, &second] {
        let counted = standby.seen.refusals().publishes;
        assert!(
            counted >= 4,
            "twelve seconds of asks at the refusing server, each waiting its second out: \
             {counted} counted refused"
        );
    }
    // The first's connection made at a server that takes its ask.
    let server = moved_off_the_refusing_server(&first.backend).await;
    assert!(
        happens(5 * SECOND, || first.seen.not_taking().is_none()
            && first.seen.is_ready())
        .await,
        "at {server}, which takes its ask, it is not ready: {:?}, {:?}",
        first.seen.not_taking(),
        first.seen.refusals()
    );
    assert_eq!(
        first.seen.refusals().publishes,
        0,
        "nothing is counted refused on the connection made at {server}"
    );
    assert!(
        tokio::time::timeout(5 * SECOND, first.looking)
            .await
            .expect("it takes the free Lease within its next looks")
            .expect("its look"),
        "it holds the lease"
    );
    assert_eq!(holder(&api), Some("asks-b_1".into()));
    assert_eq!(second.seen.not_taking(), Some(NotTaking::Refused));
    assert!(
        !second.looking.is_finished(),
        "the other, refused, stands by"
    );
    for task in [first.following, second.following] {
        task.abort();
    }
    second.looking.abort();
}

/// The review of b925dfdd..19d5d6f6, finding 3(b): a refused tail at a real
/// server, where a refusal is counted against the subject the server
/// named, not, as on the stand-in before, against every topic alike. A
/// standby as `moved`, started as a member starts one
/// ([`StandingBy::until_held_seeing`]), at the server that takes its asks
/// and refuses its change log's tail: refused by the tail's own count,
/// with no publish counted refused, it is never ready there and leaves the
/// free Lease; after a lease duration it makes its connection again, and
/// again where it lands at that server, and takes the Lease at a server
/// that holds its tail, never at the one that refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the test broker's three-server cluster: make test-broker runs it"]
async fn a_standby_whose_tail_one_server_refuses_takes_the_lease_only_where_its_tail_is_held() {
    let (backend, bus) = at_the_cluster("moved").await;
    let api = Unreliable::default();
    let seen = Arc::new(Asked::asking(&bus, "moved"));
    let standing_by = StandingBy {
        bus: Arc::clone(&bus),
        component: "bor",
        domain: Some("moved"),
        ready_lag: 5 * SECOND,
        look_every: SECOND,
        newer: None,
    };
    let (mut elector, gate) = (a_member(&api, "moved-b_1", LEASE), Arc::clone(&seen));
    let began = Instant::now();
    let standing = tokio::spawn(async move {
        let (_never, mut told) = tokio::sync::watch::channel(false);
        standing_by
            .until_held_seeing(&mut elector, &mut told, Some(gate))
            .await
    });
    let tail = meridian_changes::every_changes_topic("moved");
    let asked = meridian_changes::read_changes_topic("moved");
    assert!(
        happens(5 * SECOND, || seen.not_taking() == Some(NotTaking::Refused)).await,
        "its tail at {REFUSES} was not read as refused: {:?}, its tail's count {:?}",
        seen.not_taking(),
        bus.refused(&tail)
    );
    let first = seen.refusals().connection;
    // Under a lease duration from its start: on its first connection yet.
    while began.elapsed() < LEASE - SECOND {
        let (of_the_tail, of_its_asks) = (bus.refused(&tail), bus.refused(&asked));
        assert_eq!(of_the_tail.connection, first, "its connection changed");
        assert!(
            of_the_tail.subscriptions > 0,
            "refused, and not by its tail's own count: {of_the_tail:?}"
        );
        assert_eq!(
            of_its_asks.publishes, 0,
            "its asks are taken at {REFUSES}: {of_its_asks:?}"
        );
        assert_eq!(seen.not_taking(), Some(NotTaking::Refused));
        assert!(!ready(), "its tail refused, and the process ready");
        assert_eq!(holder(&api), None, "its tail refused, the Lease taken");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // A lease duration refused at each landing at the refusing server, a
    // third of them by the library's choice: fourteen at the most here.
    let took = tokio::time::timeout(90 * SECOND, standing).await;
    let (connection, server) = backend.connection();
    println!(
        "a tail refused at {REFUSES} to the take at {server}: {:?}, {} connection(s) made again",
        began.elapsed(),
        connection - first
    );
    assert!(
        matches!(took, Ok(Ok(true))),
        "no Lease taken {:?} on: its look says {:?} at {server}",
        began.elapsed(),
        seen.not_taking()
    );
    assert_ne!(
        server, REFUSES,
        "it took the Lease where its tail is refused"
    );
    assert!(connection > first, "it made its connection again");
    assert!(
        began.elapsed() >= LEASE,
        "taken {:?} in: under a lease duration refused",
        began.elapsed()
    );
    assert_eq!(holder(&api), Some("moved-b_1".into()));
}

/// The second pass's finding 6, read then and shown here: the client's
/// `force_reconnect` returns when the command is queued, and the member
/// waits a lease duration for the connection's number to change. A
/// refused standby that makes its connection again
/// ([`Asked::connect_again`]) has a new number within that wait; at the
/// refusing server again its next asks are counted refused on the new
/// connection, and at no look in four seconds is it read as taken; at
/// another server nothing is counted and its ask is taken. Made again
/// until both are seen. (The writer's half -- refused by one server, held by another, it
/// keeps its seat -- is
/// `a_writer_refused_at_one_server_and_held_at_the_next_keeps_its_lease`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the test broker's three-server cluster: make test-broker runs it"]
async fn a_connection_made_again_has_its_number_within_the_wait_and_a_refusal_is_counted_on_it() {
    let api = Unreliable::default();
    let standby = a_standby_as_asks(&api, "asks-b_1", Duration::from_secs(600)).await;
    let seen = &standby.seen;
    assert!(
        happens(5 * SECOND, || seen.not_taking() == Some(NotTaking::Refused)).await,
        "its first ask at {REFUSES} was not read as refused"
    );
    let (mut refused_again, mut taken_elsewhere) = (0, 0);
    let mut slowest = Duration::ZERO;
    for _ in 0..MEMBERS {
        if refused_again > 0 && taken_elsewhere > 0 {
            break;
        }
        let asked = tokio::time::Instant::now();
        let left = seen
            .connect_again("bor")
            .await
            .expect("the client took the asking");
        assert!(
            happens(LEASE, || seen.refusals().connection != left).await,
            "the connection's number did not change within a lease duration of the member \
             making it again: {:?}",
            seen.refusals()
        );
        slowest = slowest.max(asked.elapsed());
        let made = seen.refusals().connection;
        assert!(made > left, "a connection made after the one it left");
        // Every look from the connection made, for four seconds of asks:
        // whether it was read as taken.
        let mut taken_at = None;
        let until = tokio::time::Instant::now() + 4 * SECOND;
        while tokio::time::Instant::now() < until {
            if seen.not_taking().is_none() && taken_at.is_none() {
                taken_at = Some((asked.elapsed(), seen.refusals()));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let (server, now) = (standby.backend.connection().1, seen.refusals());
        assert_eq!(
            now.connection, made,
            "no other connection was made meanwhile"
        );
        if server == REFUSES {
            assert_eq!(
                taken_at, None,
                "at {REFUSES} again on connection {made}: an ask read as taken"
            );
            assert!(
                now.publishes >= 1,
                "at {REFUSES} again: its refused ask is counted on connection {made}: {now:?}"
            );
            assert_eq!(seen.not_taking(), Some(NotTaking::Refused));
            refused_again += 1;
        } else {
            assert!(
                taken_at.is_some() && seen.not_taking().is_none(),
                "at {server}, which takes its ask, on connection {made}: {:?}, {now:?}",
                seen.not_taking()
            );
            assert_eq!(now.publishes, 0, "nothing counted at {server}");
            // Its lease names nobody: at the first such server it takes
            // it, as it should, and its look ends; its asks go on.
            taken_elsewhere += 1;
        }
    }
    assert!(
        refused_again > 0 && taken_elsewhere > 0,
        "{MEMBERS} connections made: {refused_again} at {REFUSES} again, {taken_elsewhere} elsewhere"
    );
    println!(
        "a connection made again had its number within {slowest:?} at the slowest; \
         {refused_again} landed at {REFUSES} again, {taken_elsewhere} elsewhere"
    );
    standby.following.abort();
    standby.looking.abort();
}
