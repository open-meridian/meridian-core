//! A writer the broker refuses releases its Lease, and its gate: a standby
//! whose ask the broker refused takes none (M2 4.1.2; DL 2026-12-23, "A
//! leased component's roll across a grammar change", point 2 and its
//! conditions A to C). On a broker that says what it refuses when told to;
//! the count it stands in for is tested at a real broker in
//! crates/bus/tests/nats/refused_publish.rs.

use std::sync::atomic::AtomicBool;

use meridian_bus::Refusals;

use super::super::asked::NotTaking;
use super::super::refused::{while_writing, REFUSED_BY_THE_BROKER};
use super::super::standing::stand_by_seeing;
use super::*;

/// A broker's server as one member's bus sees it: the connection the
/// member has now, the refusals counted on it of its subscriptions -- a
/// change log's tail apart from every other, as the bus counts each
/// subject's alone -- and whether it refuses the member's asks. An ask it refuses is dropped, so
/// its asker hears nothing for as long as it waits, as at a real server;
/// the refusal is counted when `says` says.
pub(super) struct Broker {
    inner: meridian_bus::MemoryBackend,
    connection: AtomicU64,
    /// The refusals of its subscription to any topic but a change log's
    /// tail: `read-changes`, which a writer serves.
    pub(super) subscriptions: AtomicU64,
    /// And of its subscription to a change log's tail, which a standby
    /// follows ([`is_a_tail`]). None on a connection just made.
    pub(super) tails: AtomicU64,
    pub(super) refuses_asks: AtomicBool,
    publishes: Arc<AtomicU64>,
    pub(super) says: std::sync::Mutex<Says>,
    /// How many times the member made its connection again itself, and
    /// the servers those land on, in order: what each refuses of its
    /// change log's subscription, and whether its asks. With none left,
    /// the same server again.
    pub(super) reconnects: AtomicU64,
    pub(super) next: std::sync::Mutex<std::collections::VecDeque<(u64, bool)>>,
    /// Whether the broker fails to settle a subscription asked of it: the
    /// connection gone again.
    pub(super) unsettled: AtomicBool,
    /// How long the broker takes to settle a subscription asked of it.
    pub(super) settles_in: std::sync::Mutex<Duration>,
    /// Whether the member's connection is lost, the next not made yet: its
    /// asks hear nothing, and nothing is said of them.
    pub(super) lost: AtomicBool,
    /// Whether a server refused the member's login since that loss, what
    /// every server answers of it when asked, in how long, and how many
    /// times they were.
    pub(super) login: AtomicBool,
    pub(super) answers: std::sync::Mutex<meridian_bus::LoginAnswer>,
    pub(super) answers_in: std::sync::Mutex<Duration>,
    pub(super) rounds: AtomicU64,
    /// The subjects subscribed to, and whether the broker was asked for
    /// one nobody had subscribed to yet: it answers "held" of it, as a
    /// real one does (the bus's `nats/subscribing.rs`, `made`).
    subscribed: std::sync::Mutex<std::collections::HashSet<String>>,
    pub(super) asked_for_one_not_subscribed: AtomicBool,
    /// Where a subscription made while this holds one is made: it ends
    /// when this is taken out and dropped.
    pub(super) ending: std::sync::Mutex<Option<meridian_bus::MemoryBackend>>,
    /// How long the verdict's next ask holds the thread that polls it
    /// before its server takes it, and whether it has begun to: the
    /// verdict's task is inside that poll meanwhile, and what it does as
    /// the ask returns is done in the same poll. The following asks the
    /// same topic in the same second, so the verdict's ask is known by its
    /// task ([`Self::verdicts_task`]): the review of 19d5d6f6..f2867b78,
    /// finding 4.
    pub(super) holds_the_verdicts_ask: std::sync::Mutex<Duration>,
    pub(super) holding: AtomicBool,
    /// The task that last asked the broker whether it holds a tail, which
    /// of a standby's tasks its verdict alone does.
    verdicts_task: std::sync::Mutex<Option<tokio::task::Id>>,
    /// Whether an ask panics in the task that makes it.
    pub(super) panics_asks: AtomicBool,
}

/// Whether `topic` is a change log's tail, every partition's.
fn is_a_tail(topic: &str) -> bool {
    topic.ends_with(".internal.changes.*")
}

/// When a server's refusal of an ask is counted.
#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum Says {
    /// As the ask is made: before its asker stops waiting.
    #[default]
    AtOnce,
    /// A quarter of a second after its asker stopped waiting.
    Late,
    /// Never: the client dropped the event.
    Never,
}

impl meridian_bus::Backend for Broker {
    fn publish(
        &self,
        topic: &str,
        envelope: meridian_bus::Envelope,
    ) -> Result<u64, meridian_bus::BusError> {
        self.inner.publish(topic, envelope)
    }
    fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
        self.subscribed.lock().unwrap().insert(pattern.to_string());
        match &*self.ending.lock().unwrap() {
            Some(ending) => ending.subscribe(pattern),
            None => self.inner.subscribe(pattern),
        }
    }
    fn subscribe_shared(&self, pattern: &str, group: &str) -> meridian_bus::Subscription {
        self.inner.subscribe_shared(pattern, group)
    }
    fn dropped(&self) -> u64 {
        self.inner.dropped()
    }
    fn request<'a>(
        &'a self,
        topic: &'a str,
        _: meridian_bus::Envelope,
        timeout: Duration,
    ) -> meridian_bus::Answer<'a> {
        Box::pin(async move {
            assert!(
                !self.panics_asks.load(Ordering::SeqCst),
                "an ask that panics in its asker's task"
            );
            let asker = tokio::task::try_id();
            let held = if asker.is_some() && asker == *self.verdicts_task.lock().unwrap() {
                std::mem::take(&mut *self.holds_the_verdicts_ask.lock().unwrap())
            } else {
                Duration::ZERO
            };
            if !held.is_zero() {
                self.holding.store(true, Ordering::SeqCst);
                // The poll holds its thread, and the tasks queued behind it on
                // that worker go to another: the look, woken by the same
                // tick, else waited the poll out there.
                tokio::task::block_in_place(|| std::thread::sleep(held));
            }
            if self.lost.load(Ordering::SeqCst) {
                tokio::time::sleep(timeout).await;
                return Err(meridian_bus::BusError::Timeout {
                    topic: topic.to_string(),
                    timeout_ms: timeout.as_millis() as u64,
                });
            }
            if !self.refuses_asks.load(Ordering::SeqCst) {
                // Taken, and nobody serves it.
                return Err(meridian_bus::BusError::NoHandler(topic.to_string()));
            }
            let says = *self.says.lock().unwrap();
            if says == Says::AtOnce {
                self.publishes.fetch_add(1, Ordering::SeqCst);
            }
            tokio::time::sleep(timeout).await;
            if says == Says::Late {
                let publishes = Arc::clone(&self.publishes);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    publishes.fetch_add(1, Ordering::SeqCst);
                });
            }
            Err(meridian_bus::BusError::Timeout {
                topic: topic.to_string(),
                timeout_ms: timeout.as_millis() as u64,
            })
        })
    }
    fn refused(&self, topic: &str) -> Refusals {
        Refusals {
            connection: self.connection.load(Ordering::SeqCst),
            subscriptions: self.refused_of(topic),
            publishes: self.publishes.load(Ordering::SeqCst),
            lost: self.lost.load(Ordering::SeqCst),
            login: self.login.load(Ordering::SeqCst),
        }
    }
    fn login_refused(&self) -> meridian_bus::LoginAsked<'_> {
        self.rounds.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let answers_in = *self.answers_in.lock().unwrap();
            tokio::time::sleep(answers_in).await;
            *self.answers.lock().unwrap()
        })
    }
    fn reconnect(&self) -> meridian_bus::Settled<'_> {
        self.reconnects.fetch_add(1, Ordering::SeqCst);
        let next = self.next.lock().unwrap().pop_front();
        let (subscriptions, asks) = next.unwrap_or((
            self.subscriptions.load(Ordering::SeqCst),
            self.refuses_asks.load(Ordering::SeqCst),
        ));
        self.made_again(subscriptions, asks);
        Box::pin(async { Ok(()) })
    }
    fn subscribed_to<'a>(&'a self, topic: &'a str) -> meridian_bus::Settled<'a> {
        Box::pin(async move {
            if is_a_tail(topic) {
                *self.verdicts_task.lock().unwrap() = tokio::task::try_id();
            }
            if !self.subscribed.lock().unwrap().contains(topic) {
                self.asked_for_one_not_subscribed
                    .store(true, Ordering::SeqCst);
            }
            let settles_in = *self.settles_in.lock().unwrap();
            tokio::time::sleep(settles_in).await;
            if self.unsettled.load(Ordering::SeqCst) {
                return Err(meridian_bus::BusError::Unsettled {
                    detail: "the connection is gone".into(),
                });
            }
            match self.refused_of(topic) {
                0 => Ok(()),
                _ => Err(meridian_bus::BusError::HandlerFailed {
                    topic: topic.to_string(),
                    detail: "the broker refused its subscription on this connection".into(),
                }),
            }
        })
    }
}

impl Broker {
    /// The refusals counted of the member's subscription to `topic`.
    fn refused_of(&self, topic: &str) -> u64 {
        if is_a_tail(topic) {
            self.tails.load(Ordering::SeqCst)
        } else {
            self.subscriptions.load(Ordering::SeqCst)
        }
    }

    /// The member's connection made again, at a server that refuses
    /// `subscriptions` of its change log's and, where `asks`, its asks.
    pub(super) fn made_again(&self, subscriptions: u64, asks: bool) {
        self.connection.fetch_add(1, Ordering::SeqCst);
        self.lost.store(false, Ordering::SeqCst);
        self.login.store(false, Ordering::SeqCst);
        self.subscriptions.store(subscriptions, Ordering::SeqCst);
        self.tails.store(0, Ordering::SeqCst);
        self.publishes.store(0, Ordering::SeqCst);
        self.refuses_asks.store(asks, Ordering::SeqCst);
    }
}

/// A member's bus on a broker of its own, on its first connection, nothing
/// refused.
pub(super) fn a_broker(named: &str) -> (Arc<Broker>, Arc<Bus>) {
    let broker = Arc::new(Broker {
        inner: meridian_bus::MemoryBackend::new(),
        connection: AtomicU64::new(1),
        subscriptions: AtomicU64::new(0),
        tails: AtomicU64::new(0),
        refuses_asks: AtomicBool::new(false),
        publishes: Arc::default(),
        says: std::sync::Mutex::default(),
        reconnects: AtomicU64::new(0),
        next: std::sync::Mutex::default(),
        unsettled: AtomicBool::new(false),
        settles_in: std::sync::Mutex::default(),
        lost: AtomicBool::new(false),
        login: AtomicBool::new(false),
        answers: std::sync::Mutex::new(meridian_bus::LoginAnswer::NoAnswer),
        answers_in: std::sync::Mutex::default(),
        rounds: AtomicU64::new(0),
        subscribed: std::sync::Mutex::default(),
        asked_for_one_not_subscribed: AtomicBool::new(false),
        ending: std::sync::Mutex::default(),
        holds_the_verdicts_ask: std::sync::Mutex::default(),
        holding: AtomicBool::new(false),
        verdicts_task: std::sync::Mutex::default(),
        panics_asks: AtomicBool::new(false),
    });
    let bus = Arc::new(Bus::single(
        named,
        Arc::clone(&broker) as Arc<dyn meridian_bus::Backend>,
        Arc::new(meridian_clock::SystemClock),
    ));
    (broker, bus)
}

pub(super) type Downs = Arc<std::sync::Mutex<Vec<String>>>;

/// The book's writer `bor-a_1` holding its lease (2 s a renew, 6 s), its
/// look at what the broker refuses it running: the broker, the Lease's
/// API, the elector, its serve-on, and each step-down's cause.
pub(super) async fn a_writer_watched(
    named: &str,
) -> (
    Arc<Broker>,
    Unreliable,
    Arc<tokio::sync::Mutex<Elector<Unreliable>>>,
    ServingOn,
    Downs,
) {
    let api = Unreliable::default();
    let elector = Arc::new(tokio::sync::Mutex::new(holding_on(&api).await));
    let (broker, bus) = a_broker(named);
    let downs = Downs::default();
    let serving_on = ServingOn::default();
    let said = Arc::clone(&downs);
    tokio::spawn(while_writing(
        Asked::asking(&bus, "book"),
        Arc::clone(&elector),
        ("bor", serving_on.clone()),
        move |_, why| said.lock().unwrap().push(why.to_string()),
    ));
    (broker, api, elector, serving_on, downs)
}

pub(super) fn holder(api: &Unreliable) -> Option<String> {
    api.held.lock().unwrap().as_ref().map(|r| r.holder.clone())
}

pub(super) const SECOND: Duration = Duration::from_secs(1);

/// PR 254's rollback (run 51472980591): the conductor's, the lake's and
/// the street store's upgraded writers, each refused its subscriptions by
/// the rolled-back broker, kept their Leases to the end, and their
/// Deployments stood for good. A leased writer refused its change log's
/// subscription on one connection for its lease's duration makes its
/// connection again and, refused there too, gives the Lease up and steps
/// down, with this cause -- and not before: a writer not refused, however
/// long, and one refused for less, keep it.
#[tokio::test(start_paused = true)]
async fn a_leased_writer_the_broker_refuses_for_a_lease_duration_gives_its_lease_up_and_not_before()
{
    let (broker, api, _elector, _serving_on, downs) = a_writer_watched("refused-writer").await;
    tokio::time::sleep(20 * SECOND).await;
    assert!(
        downs.lock().unwrap().is_empty(),
        "not refused: it writes on"
    );
    broker.made_again(3, true);
    tokio::time::sleep(5 * SECOND).await;
    assert!(
        downs.lock().unwrap().is_empty(),
        "refused for under its lease's 6 s: it keeps its lease"
    );
    assert_eq!(holder(&api), Some("bor-a_1".into()));
    assert_eq!(broker.reconnects.load(Ordering::SeqCst), 0);
    tokio::time::sleep(5 * SECOND / 2).await;
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        1,
        "refused for a lease duration: it made its connection again, once"
    );
    assert_eq!(
        *downs.lock().unwrap(),
        vec![REFUSED_BY_THE_BROKER.to_string()],
        "refused on the connection made too: it steps down, once"
    );
    assert_eq!(
        holder(&api),
        Some(String::new()),
        "its lease given up first"
    );
}

/// A member that took its seat at a server that grants is never stepped
/// down by a refusal said on an earlier connection, and a broker that is
/// down or restarting is no refusal: the lease duration is counted on one
/// connection, and begins again with each made.
#[tokio::test(start_paused = true)]
async fn a_refusal_said_on_an_earlier_connection_never_steps_a_writer_down() {
    let (broker, api, _elector, _serving_on, downs) = a_writer_watched("refused-earlier").await;
    broker.made_again(3, true);
    tokio::time::sleep(4 * SECOND).await;
    // Its server restarts, and it is at one that grants: nothing refused.
    broker.made_again(0, false);
    tokio::time::sleep(30 * SECOND).await;
    assert!(
        downs.lock().unwrap().is_empty(),
        "refused 4 s, on an earlier connection"
    );
    // Refused at one server for 4 s and then at another for 4 s: 8 s
    // refused, and on neither connection for its lease's 6 s.
    broker.made_again(3, true);
    tokio::time::sleep(4 * SECOND).await;
    broker.made_again(3, true);
    tokio::time::sleep(4 * SECOND).await;
    assert!(
        downs.lock().unwrap().is_empty(),
        "counted again from each connection"
    );
    assert_eq!(holder(&api), Some("bor-a_1".into()));
    tokio::time::sleep(7 * SECOND / 2).await;
    assert_eq!(downs.lock().unwrap().len(), 1, "6 s on the one connection");
}

/// The review of ebbdb1e5..13e80b34, F4: a refusal said on the connection
/// before, read after this one was made with both of the client's events
/// dropped, is counted on a connection whose server refuses nothing. The
/// writer makes its connection again after a lease duration; the broker
/// holds its subscription there, it writes on, and no seat has moved.
/// Before, it stepped down, healthy.
#[tokio::test(start_paused = true)]
async fn a_writer_whose_refusal_is_stale_makes_its_connection_again_and_keeps_its_lease() {
    let (broker, api, _elector, _serving_on, downs) = a_writer_watched("refused-stale").await;
    let taken = api.held.lock().unwrap().clone().unwrap().transitions;
    // A count left from the connection before; the server it would land
    // on holds its subscription.
    broker.made_again(3, false);
    broker.next.lock().unwrap().push_back((0, false));
    tokio::time::sleep(60 * SECOND).await;
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        1,
        "its connection made again once, after a lease duration"
    );
    assert!(
        downs.lock().unwrap().is_empty(),
        "held on the connection made: it writes on"
    );
    assert_eq!(holder(&api), Some("bor-a_1".into()), "no seat moved");
    let now = api.held.lock().unwrap().clone().unwrap().transitions;
    assert_eq!(now, taken, "and its Lease never changed hands");
}

/// A connection made again on which the subscription does not settle --
/// the connection gone again, the broker down -- gives no verdict: the
/// writer keeps its Lease, and the lease duration is counted again on the
/// next connection. A broker that is down is no refusal (M5 7.2).
#[tokio::test(start_paused = true)]
async fn a_connection_made_again_that_does_not_settle_steps_no_writer_down() {
    let (broker, api, _elector, _serving_on, downs) = a_writer_watched("refused-unsettled").await;
    broker.unsettled.store(true, Ordering::SeqCst);
    broker.made_again(3, true);
    tokio::time::sleep(5 * SECOND / 2 + 5 * SECOND).await;
    assert_eq!(broker.reconnects.load(Ordering::SeqCst), 1);
    assert!(downs.lock().unwrap().is_empty(), "not settled: no verdict");
    assert_eq!(holder(&api), Some("bor-a_1".into()));
    // Counted again from the connection made: not before a lease duration
    // on it does it try once more, and the broker settling it, refused,
    // it steps down.
    tokio::time::sleep(3 * SECOND).await;
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        1,
        "under a lease duration on the connection made"
    );
    broker.unsettled.store(false, Ordering::SeqCst);
    tokio::time::sleep(4 * SECOND).await;
    assert_eq!(broker.reconnects.load(Ordering::SeqCst), 2);
    assert_eq!(
        *downs.lock().unwrap(),
        vec![REFUSED_BY_THE_BROKER.to_string()],
        "settled and refused there: it steps down"
    );
}

/// A drain at the same moment ends the writer by its stop: told to stop
/// and serving on, or its lease already given up, a refused writer is not
/// stepped down under it.
#[tokio::test(start_paused = true)]
async fn a_writer_told_to_stop_is_not_stepped_down_by_a_refusal() {
    let (broker, _api, _elector, serving_on, downs) = a_writer_watched("refused-serving-on").await;
    serving_on.0.at.send_replace(SERVING_ON);
    broker.made_again(3, true);
    tokio::time::sleep(30 * SECOND).await;
    assert!(downs.lock().unwrap().is_empty(), "serving on, told to stop");

    let (broker, api, elector, _serving_on, downs) = a_writer_watched("refused-released").await;
    release_on_stop(&elector, "bor").await;
    assert_eq!(holder(&api), Some(String::new()));
    broker.made_again(3, true);
    tokio::time::sleep(30 * SECOND).await;
    assert!(
        downs.lock().unwrap().is_empty(),
        "its lease given up on its stop"
    );
}

/// A stop that lands while a refused writer waits on the connection it
/// made again ends it by its stop: it is not stepped down under it, and
/// its Lease is its stop's to release (the review of ebbdb1e5..13e80b34,
/// "Stop at the same moment"). Before, the stop was looked for once,
/// before the connection was made again, and a stop after that look ended
/// the process stepped down, with 75 in place of 0.
#[tokio::test(start_paused = true)]
async fn a_stop_landing_while_a_refused_writer_makes_its_connection_again_ends_it_by_its_stop() {
    let (broker, api, _elector, serving_on, downs) = a_writer_watched("refused-stop-between").await;
    *broker.settles_in.lock().unwrap() = 3 * SECOND;
    broker.made_again(3, true);
    // Refused a lease duration, it makes its connection again a little
    // after 6 s, and waits 3 s on the broker: told to stop inside that.
    tokio::time::sleep(8 * SECOND).await;
    assert_eq!(broker.reconnects.load(Ordering::SeqCst), 1);
    assert!(downs.lock().unwrap().is_empty());
    serving_on.0.at.send_replace(SERVING_ON);
    tokio::time::sleep(30 * SECOND).await;
    assert!(
        downs.lock().unwrap().is_empty(),
        "told to stop before it stepped down: it ends by its stop"
    );
    assert_eq!(
        holder(&api),
        Some("bor-a_1".into()),
        "and its Lease is its stop's to release"
    );
}

/// A Lease that names a refused member -- by a take whose answer was lost,
/// its ask refused since -- is released there, not kept: no seat is held
/// on a connection that refuses its change log (the review's "Lost-answer
/// take while refused"). Before, the member looked at it as its own, took
/// the seat, and stepped down a lease duration later.
#[tokio::test(start_paused = true)]
async fn a_lease_that_names_a_refused_member_is_released_and_not_kept() {
    let api = Unreliable::default();
    // Its take landed and its answer was lost: the Lease names it.
    let mut taker = a_member(&api, "bor-b_1");
    assert_eq!(
        taker.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let (_broker, bus) = a_broker("refused-named");
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let refused = Refusals {
        connection: 1,
        publishes: 1,
        ..Refusals::default()
    };
    seen.asked(
        Refusals {
            publishes: 0,
            ..refused
        },
        refused,
        false,
    );
    let looking = a_standby_looking(&api, "bor-b_1", &seen);
    tokio::time::sleep(3 * SECOND).await;
    assert_eq!(
        holder(&api),
        Some(String::new()),
        "refused on its connection: the Lease that names it is released"
    );
    assert!(!looking.is_finished(), "and it stands by, holding nothing");
    // Not refused, a Lease that names it is its own, as before.
    let now = seen.refusals().connection;
    let taken = Refusals {
        connection: now,
        ..Refusals::default()
    };
    seen.asked(taken, taken, true);
    assert!(seen.tail_held(taken, taken));
    assert!(
        tokio::time::timeout(5 * SECOND, looking).await.is_ok(),
        "its ask taken: it takes the free Lease"
    );
}

/// A standby that only watched its Lease while it was gated still knows
/// whom it took a released Lease from: its takeover's record names that
/// member. Before, a watch kept no name, and a take after a gated stretch
/// recorded nobody (the first build's handover, point 3).
#[tokio::test(start_paused = true)]
async fn a_take_after_a_gated_stretch_names_the_member_it_watched_release_the_lease() {
    let api = Unreliable::default();
    let mut old = a_member(&api, "bor-old_1");
    assert_eq!(old.look(Instant::now(), now_ns()).await, Ok(Standing::Held));
    let (_broker, bus) = a_broker("refused-watched");
    // Nothing asked yet on its connection: it watches, and takes nothing.
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let standing = {
        let (mut elector, seen) = (a_member(&api, "bor-b_1"), Arc::clone(&seen));
        tokio::spawn(async move {
            let (_never, mut told) = tokio::sync::watch::channel(false);
            stand_by_seeing(&mut elector, SECOND, "bor", &mut told, None, Some(&seen)).await;
            elector
        })
    };
    tokio::time::sleep(3 * SECOND).await;
    super::standing::named(&api, "");
    tokio::time::sleep(3 * SECOND).await;
    let now = seen.refusals();
    seen.asked(now, now, true);
    assert!(seen.tail_held(now, now));
    let elector = tokio::time::timeout(5 * SECOND, standing)
        .await
        .expect("its ask taken: it takes the free Lease")
        .unwrap();
    assert_eq!(
        elector.took_from(),
        Some(Some("bor-old_1".to_string())),
        "taken released, from the member it watched hold it"
    );
}

/// The book's member `named` on the lease of `api`: 2 s a renew, 6 s.
pub(super) fn a_member(api: &Unreliable, named: &str) -> Elector<Unreliable> {
    Elector::new(
        api.clone(),
        crate::lease::Settings {
            name: "release-bor".into(),
            holder: named.into(),
            renew: Duration::from_secs(2),
            duration: Duration::from_secs(6),
        },
    )
}

/// A standby `named` on the free lease of `api`, its look every second
/// gated by `seen`: its task, ended when it holds the lease.
pub(super) fn a_standby_looking(
    api: &Unreliable,
    named: &str,
    seen: &Arc<Asked>,
) -> tokio::task::JoinHandle<bool> {
    let mut elector = a_member(api, named);
    let seen = Arc::clone(seen);
    tokio::spawn(async move {
        let (_never, mut told) = tokio::sync::watch::channel(false);
        stand_by_seeing(&mut elector, SECOND, "bor", &mut told, None, Some(&seen)).await
    })
}

/// The gate, and condition C: with every member refused the Lease stays
/// free -- nobody takes it, so no seat moves and no takeover is recorded --
/// and the first member whose connection reaches a server that takes its
/// ask takes it. A connection made again on which nothing has been asked
/// yet takes nothing either: a writer stepped down refused comes back on
/// one, its own Lease free before it. Without the gate both standbys took
/// the Lease at their first look, were refused as writers, and stepped
/// down again, for ever.
#[tokio::test(start_paused = true)]
async fn standbys_the_broker_refuses_take_no_free_lease_and_the_first_whose_ask_is_taken_takes_it()
{
    let api = Unreliable::default();
    let on = |connection: u64, publishes: u64| Refusals {
        connection,
        publishes,
        ..Refusals::default()
    };
    let mut members = Vec::new();
    for named in ["bor-b_1", "bor-c_1"] {
        let (broker, bus) = a_broker(named);
        let seen = Arc::new(Asked::asking(&bus, "book"));
        // Nothing asked yet on its first connection; then its ask refused.
        assert_eq!(seen.not_taking(), Some(NotTaking::NotAskedYet));
        let looking = a_standby_looking(&api, named, &seen);
        members.push((broker, seen, looking));
    }
    tokio::time::sleep(5 * SECOND).await;
    assert_eq!(holder(&api), None, "nothing asked yet: nobody took it");
    for (_, seen, _) in &members {
        seen.asked(on(1, 0), on(1, 1), false);
        assert_eq!(seen.not_taking(), Some(NotTaking::Refused));
    }
    tokio::time::sleep(60 * SECOND).await;
    assert_eq!(
        holder(&api),
        None,
        "every member refused: the Lease stays free"
    );
    // The first's connection is made again, at a server that takes its
    // ask: nothing asked on it yet.
    let (broker, seen, _) = &members[0];
    broker.made_again(0, false);
    assert_eq!(seen.not_taking(), Some(NotTaking::NotAskedYet));
    tokio::time::sleep(5 * SECOND).await;
    assert_eq!(
        holder(&api),
        None,
        "a new connection, nothing asked on it yet"
    );
    // (Refused a minute, it made its connection again itself meanwhile.)
    let now = seen.refusals().connection;
    seen.asked(on(now, 0), on(now, 0), false);
    assert!(seen.tail_held(on(now, 0), on(now, 0)));
    assert_eq!(seen.not_taking(), None);
    tokio::time::sleep(2 * SECOND).await;
    assert_eq!(
        holder(&api),
        Some("bor-b_1".into()),
        "its ask taken: it takes it"
    );
    let (_, _, first) = members.remove(0);
    assert!(first.await.expect("the first's look"), "it holds the lease");
    assert!(
        !members[0].2.is_finished(),
        "the other, still refused, stands by"
    );
}

/// The review of b925dfdd..19d5d6f6, finding 4 (DL 2026-12-24, "what the
/// third review found, ruled", 3; third round, F3: "a timeout leaves the
/// verdict"): a refusal counts against what was counted at the last ask
/// taken on that connection, never the connection's whole count. An ask
/// refused on a connection, the broker's grants then widened on it and an
/// ask answered, and then the writer frozen and an ask that hears nothing:
/// still taken, nothing newly refused. Before, the one refusal counted on
/// the connection came back at that timeout: a refused standby, a free
/// Lease left a lease duration and a reconnect, and a Lease naming the
/// member given up. A refusal counted after the ask taken is one all the
/// same, said late or not.
#[test]
fn a_refusal_cleared_by_an_answer_does_not_come_back_at_the_next_ask_that_hears_nothing() {
    // On connection 0, where a test tells each ask itself.
    let on = |publishes: u64| Refusals {
        publishes,
        ..Refusals::default()
    };
    let seen = Asked::default();
    assert!(seen.tail_held(on(0), on(0)));
    seen.asked(on(0), on(1), false);
    assert_eq!(seen.not_taking(), Some(NotTaking::Refused), "refused");
    seen.asked(on(1), on(1), true);
    assert_eq!(seen.not_taking(), None, "answered: taken");
    for _ in 0..3 {
        seen.asked(on(1), on(1), false);
        assert_eq!(
            seen.not_taking(),
            None,
            "an ask that heard nothing, and nothing refused since the ask taken: a timeout \
             leaves the verdict"
        );
    }
    // One refused since, counted after its ask stopped waiting: the next
    // ask that hears nothing reads it.
    seen.asked(on(1), on(1), false);
    seen.asked(on(2), on(2), false);
    assert_eq!(
        seen.not_taking(),
        Some(NotTaking::Refused),
        "a refusal counted since the last ask taken"
    );
}

/// The review of ebbdb1e5..13e80b34, F2: two standbys at one server that
/// refuses them, their Lease free, while another server would take either.
/// Each, refused for a lease duration, makes its connection again, once a
/// lease duration; the first whose connection lands at a server that takes
/// its ask takes the Lease. Before, nothing moved a member from a server
/// that answers its heartbeats and refuses it, and the store had no writer
/// until that server restarted.
#[tokio::test(start_paused = true)]
async fn standbys_refused_at_one_server_make_their_connections_again_and_the_first_taken_takes_the_lease(
) {
    let api = Unreliable::default();
    let (_never, told) = tokio::sync::watch::channel(false);
    let mut members = Vec::new();
    for named in ["bor-b_1", "bor-c_1"] {
        let (broker, bus) = a_broker(named);
        broker.made_again(0, true);
        let standing_by = StandingBy {
            bus: Arc::clone(&bus),
            component: "bor",
            domain: Some("book"),
            ready_lag: Duration::from_secs(5),
            look_every: SECOND,
            newer: None,
        };
        let seen = Arc::new(Asked::asking(&bus, "book"));
        let (mut elector, mut told) = (a_member(&api, named), told.clone());
        let standing = tokio::spawn(async move {
            standing_by
                .until_held_seeing(&mut elector, &mut told, Some(seen))
                .await
        });
        members.push((broker, standing));
    }
    tokio::time::sleep(5 * SECOND).await;
    for (broker, _) in &members {
        assert_eq!(
            broker.reconnects.load(Ordering::SeqCst),
            0,
            "refused for under a lease duration: it stays"
        );
    }
    tokio::time::sleep(16 * SECOND).await;
    for (broker, _) in &members {
        let moved = broker.reconnects.load(Ordering::SeqCst);
        assert!(
            (2..=3).contains(&moved),
            "refused 21 s, the same server each time: its connection made again once a lease \
             duration, {moved} times"
        );
    }
    assert_eq!(holder(&api), None, "both refused: the Lease stays free");
    // The second's next connection lands at a server that takes its ask.
    members[1].0.next.lock().unwrap().push_back((0, false));
    let (_, second) = members.remove(1);
    assert_eq!(
        tokio::time::timeout(10 * SECOND, second)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "the first whose ask is taken takes the Lease"
    );
    assert_eq!(holder(&api), Some("bor-c_1".into()));
    assert!(!members[0].1.is_finished(), "the other stands by");
}

/// A standby's following tells its look what became of each ask, by the
/// bus's count of refused publishes read around it, and is ready by the
/// same verdict (the review of ebbdb1e5..13e80b34, F1). Refused, it takes
/// nothing and is not ready, though the broker holds its tail: before, it
/// was ready and gated at once, and its Deployment removed the last writer
/// that could serve. Its connection made again, nothing is asked on it
/// yet, and it is not ready then either. Its ask taken there, it may take
/// the Lease and is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_the_broker_refuses_is_not_ready_and_is_once_its_ask_is_taken() {
    let (broker, bus) = a_broker("refused-ask");
    broker.refuses_asks.store(true, Ordering::SeqCst);
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        Duration::from_secs(5),
        None,
        Some(Arc::clone(&seen)),
    ));
    // Past the first ask's second and the next: refused.
    tokio::time::sleep(Duration::from_millis(2_600)).await;
    assert_eq!(seen.not_taking(), Some(NotTaking::Refused));
    assert!(!seen.is_ready(), "refused on its connection: not ready");
    broker.made_again(0, false);
    assert_eq!(seen.not_taking(), Some(NotTaking::NotAskedYet));
    assert!(
        !seen.ready(),
        "nothing asked on the connection it has now: not ready"
    );
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    assert_eq!(
        seen.not_taking(),
        None,
        "asked on this connection, and taken"
    );
    assert!(seen.is_ready(), "its ask taken, nobody answering: ready");
    following.abort();
}

/// The review of ebbdb1e5..13e80b34, F3, its two cases. On one connection
/// only an answer, or the broker saying nobody serves the topic, clears a
/// refusal: an ask that hears nothing leaves the last verdict standing,
/// and one that hears nothing with a refusal counted on this connection is
/// refused. Before, the verdict was "the count rose across this ask", so:
/// a connection dropped under a refused member (its count cleared, its
/// number the same until the next is made) read as taken at the next ask,
/// and so did every ask whose refusal was counted after it returned.
#[test]
fn an_ask_that_hears_nothing_never_clears_a_refusal_on_its_connection() {
    let on = |connection: u64, publishes: u64| Refusals {
        connection,
        publishes,
        ..Refusals::default()
    };
    // Refused; then the connection drops and the count with it.
    let seen = Asked::default();
    seen.asked(on(0, 0), on(0, 1), false);
    seen.asked(on(0, 0), on(0, 0), false);
    assert_eq!(
        seen.not_taking(),
        Some(NotTaking::Refused),
        "nothing heard, on the connection it was refused on: still refused"
    );
    // A first ask hears nothing and nothing is counted; its refusal is
    // counted after it returned, and the next ask reads it on both sides.
    let seen = Asked::default();
    assert!(seen.tail_held(on(0, 0), on(0, 0)));
    seen.asked(on(0, 0), on(0, 0), false);
    assert_eq!(seen.not_taking(), None, "never refused: taken");
    seen.asked(on(0, 1), on(0, 1), false);
    assert_eq!(
        seen.not_taking(),
        Some(NotTaking::Refused),
        "nothing heard, a refusal counted on this connection: refused"
    );
    // An answer, or nobody serving it, clears it; a member never refused
    // keeps "taken" through asks that hear nothing (a frozen writer, a
    // broker that is down: neither blocks a takeover).
    seen.asked(on(0, 1), on(0, 1), true);
    assert_eq!(seen.not_taking(), None, "shown taken: cleared");
    let seen = Asked::default();
    assert!(seen.tail_held(on(0, 0), on(0, 0)));
    for _ in 0..3 {
        seen.asked(on(0, 0), on(0, 0), false);
    }
    assert_eq!(seen.not_taking(), None);
}

/// F3 by a standby's own following, at a server that says each refusal a
/// quarter of a second after the ask stopped waiting: from its second ask
/// on it is refused, and stays so. Before, every ask read as taken and the
/// gate stood open: the member took the Lease, stepped down refused, and
/// came back to take it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_whose_refusals_are_said_late_is_refused_from_its_second_ask() {
    let (broker, bus) = a_broker("refused-late");
    broker.refuses_asks.store(true, Ordering::SeqCst);
    *broker.says.lock().unwrap() = Says::Late;
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        Duration::from_secs(5),
        None,
        Some(Arc::clone(&seen)),
    ));
    // Its second ask ends three seconds on: each waits its second out.
    for at_ms in [3_500, 4_500, 5_500] {
        let wait = if at_ms == 3_500 { 3_500 } else { 1_000 };
        tokio::time::sleep(Duration::from_millis(wait)).await;
        assert_eq!(
            seen.not_taking(),
            Some(NotTaking::Refused),
            "{at_ms} ms on, each refusal counted after its ask returned"
        );
    }
    following.abort();
}

/// F3 by a standby's own following, its connection lost under it: refused,
/// then its count cleared with the connection, its asks hearing nothing
/// and nothing more counted. It stays refused until a connection is made
/// on which an ask is taken. Before, the gate opened in the gap, and a
/// member took the Lease, raised the epoch and wrote a `change` row, to
/// step down a lease duration later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_standby_whose_connection_drops_stays_refused_through_the_gap() {
    let (broker, bus) = a_broker("refused-gap");
    broker.refuses_asks.store(true, Ordering::SeqCst);
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        Duration::from_secs(5),
        None,
        Some(Arc::clone(&seen)),
    ));
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    assert_eq!(seen.not_taking(), Some(NotTaking::Refused));
    // The connection drops: the count is cleared, the connection's number
    // stays until the next is made, and nothing is said of an ask.
    *broker.says.lock().unwrap() = Says::Never;
    broker.publishes.store(0, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(3_100)).await;
    assert_eq!(
        seen.not_taking(),
        Some(NotTaking::Refused),
        "its connection down: no ask was taken, and the gate stays shut"
    );
    assert!(!seen.is_ready());
    following.abort();
}

/// The coordinator's ruling of 2026-12-23, from the one property: a member
/// with no connection to the broker now could not take the seat, so it is
/// not ready and takes no free Lease, and its last verdict does not stand
/// through the gap. Its connection made again, nothing is asked on it yet;
/// its ask taken there, it is ready and takes the Lease. No seat moved
/// because the connection dropped (M5 7.2): the Lease was free before it
/// and is taken once, after. Before, "taken" stood through every ask that
/// heard nothing, and the member read ready and took the Lease with no
/// connection at all.
#[tokio::test(start_paused = true)]
async fn a_standby_with_no_connection_to_the_broker_is_not_ready_and_takes_no_free_lease() {
    use super::super::asked::NOT_READY_NO_CONNECTION;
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
    let (broker, bus) = a_broker("no-connection");
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let on = |connection: u64| Refusals {
        connection,
        ..Refusals::default()
    };
    // Its ask taken on its first connection: it could take the Lease.
    seen.asked(on(1), on(1), true);
    assert!(seen.tail_held(on(1), on(1)));
    assert_eq!(seen.not_taking(), None);
    assert!(seen.ready());
    // The connection is lost, the next not made: at once it takes nothing,
    // whatever its last ask said.
    broker.lost.store(true, Ordering::SeqCst);
    assert_eq!(
        seen.not_taking(),
        Some(NotTaking::NoConnection),
        "no connection now: it could not take the seat"
    );
    let api = Unreliable::default();
    let looking = a_standby_looking(&api, "bor-b_1", &seen);
    // Three asks that hear nothing, as its following makes them.
    for _ in 0..3 {
        let lost = Refusals {
            lost: true,
            ..on(1)
        };
        seen.asked(lost, lost, false);
        assert!(!seen.ready(), "no connection now: not ready");
        tokio::time::sleep(Duration::from_millis(1_100)).await;
    }
    assert_eq!(logged.count(NOT_READY_NO_CONNECTION), 1, "said once");
    assert_eq!(
        holder(&api),
        None,
        "no connection for three looks: the free Lease is not taken"
    );
    // Made again, at a server that takes its ask: nothing asked on it yet.
    broker.made_again(0, false);
    assert_eq!(seen.not_taking(), Some(NotTaking::NotAskedYet));
    assert!(!seen.ready());
    seen.asked(on(2), on(2), true);
    assert!(
        !seen.ready(),
        "the tail was held on the connection before, not on this one"
    );
    assert!(seen.tail_held(on(2), on(2)));
    assert!(seen.ready(), "its ask taken on the connection made: ready");
    assert!(
        tokio::time::timeout(3 * SECOND, looking)
            .await
            .expect("it takes the Lease within its next looks")
            .expect("its look"),
        "it holds the lease"
    );
    assert_eq!(
        holder(&api),
        Some("bor-b_1".into()),
        "one take, of a Lease free throughout: no seat moved for the lost connection"
    );
}

/// A connection lost and made again with no ask between is the same: the
/// verdict of the connection before does not stand on the one made, by
/// its number, and the Lease that names a member with no connection --
/// by a take whose answer was lost -- stays its own: a writer's seat does
/// not move because the broker's connection dropped (M5 7.2).
#[tokio::test(start_paused = true)]
async fn a_lease_that_names_a_member_with_no_connection_stays_its_own() {
    let api = Unreliable::default();
    let mut taker = a_member(&api, "bor-b_1");
    assert_eq!(
        taker.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let taken = api.held.lock().unwrap().clone().unwrap().transitions;
    let (broker, bus) = a_broker("named-no-connection");
    let seen = Arc::new(Asked::asking(&bus, "book"));
    broker.lost.store(true, Ordering::SeqCst);
    assert_eq!(seen.not_taking(), Some(NotTaking::NoConnection));
    let looking = a_standby_looking(&api, "bor-b_1", &seen);
    assert!(
        tokio::time::timeout(3 * SECOND, looking)
            .await
            .expect("it finds the Lease its own")
            .expect("its look"),
        "the Lease names it: it holds it"
    );
    assert_eq!(holder(&api), Some("bor-b_1".into()));
    assert_eq!(
        api.held.lock().unwrap().clone().unwrap().transitions,
        taken,
        "kept, never released and taken again"
    );
}

/// A standby's log says why it is or is not ready once each time that
/// changes, with its connection's number, and never again at each ask:
/// what reads a pod's log holds a standby not ready to one of these lines
/// (the coordinator, 2026-12-23). Refused is a warning; the rest are not.
#[test]
fn a_standbys_log_says_why_it_is_not_ready_once_each_time_it_changes() {
    use super::super::asked::{NOT_READY_NOT_ASKED, NOT_READY_REFUSED, NOT_READY_TAIL, READY};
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
    let on = |connection: u64, publishes: u64| Refusals {
        connection,
        publishes,
        ..Refusals::default()
    };
    tracing::dispatcher::with_default(&dispatch, || {
        let (broker, bus) = a_broker("refused-said");
        let seen = Asked::asking(&bus, "book");
        let counts = |lines: [&str; 4]| lines.map(|line| logged.count(line));
        // Lines at `level` that say `line` of `connection`.
        let said = |level: &str, line: &str, connection: u64| {
            String::from_utf8_lossy(&logged.0.lock().unwrap())
                .lines()
                .filter(|said| {
                    said.contains(&format!(" {level} "))
                        && said.contains(&format!("{line} connection={connection}"))
                })
                .count()
        };
        let all = [
            NOT_READY_NOT_ASKED,
            NOT_READY_REFUSED,
            NOT_READY_TAIL,
            READY,
        ];
        // Nothing asked yet; then refused, three asks running.
        assert!(!seen.ready());
        for _ in 0..3 {
            seen.asked(on(1, 0), on(1, 1), false);
            assert!(!seen.ready());
        }
        assert_eq!(counts(all), [1, 1, 0, 0]);
        assert_eq!(
            said("WARN", NOT_READY_REFUSED, 1),
            1,
            "refused is a warning, naming its connection"
        );
        // Its connection made again: nothing asked on it; then its ask
        // taken, the tail not held yet; then held: ready, said once.
        broker.made_again(0, false);
        assert!(!seen.ready());
        assert_eq!(said("INFO", NOT_READY_NOT_ASKED, 2), 1);
        seen.asked(on(2, 0), on(2, 0), true);
        for _ in 0..3 {
            assert!(!seen.ready());
        }
        assert!(seen.tail_held(on(2, 0), on(2, 0)));
        for _ in 0..3 {
            assert!(seen.ready());
        }
        assert_eq!(counts(all), [2, 1, 1, 1]);
        assert_eq!(said("INFO", READY, 2), 1);
        // Refused again on the same connection: said again, it changed.
        seen.asked(on(2, 0), on(2, 1), false);
        assert!(!seen.ready());
        assert_eq!(counts(all), [2, 2, 1, 1]);
    });
}

/// The whole of it, by the loops a member runs (the review of
/// ebbdb1e5..13e80b34, "Could each named test pass with its fault still
/// in": three passed with their wiring removed): a store's writer keeping
/// its lease ([`super::super::kept::leased`], which `Holding::keep` runs)
/// and standing by on it ([`StandingBy::until_held`]'s body), on one
/// broker and one Lease.
///
/// A writer the broker refuses steps down, its Lease given up. The same
/// member comes back a standby at the server that refuses it, takes
/// nothing and is not ready. Its connection made at a server that takes
/// its ask, it is ready, and takes the Lease once it is free.
#[tokio::test(start_paused = true)]
async fn a_refused_writer_steps_down_comes_back_a_standby_that_takes_nothing_and_takes_its_lease_once_its_ask_is_taken(
) {
    let api = Unreliable::default();
    let (broker, bus) = a_broker("refused-wired");
    let standing_by = StandingBy {
        bus: Arc::clone(&bus),
        component: "bor",
        domain: Some("book"),
        ready_lag: Duration::from_secs(5),
        look_every: SECOND,
        newer: None,
    };
    let (_never, told) = tokio::sync::watch::channel(false);
    let member = |named: &str| a_member(&api, named);
    // Its first start: its server takes its ask, nobody serves it, and it
    // takes the free Lease.
    let mut elector = member("bor-a_1");
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let held = tokio::time::timeout(
        10 * SECOND,
        standing_by.until_held_seeing(&mut elector, &mut told.clone(), Some(seen)),
    )
    .await;
    assert_eq!(held, Ok(true), "its ask taken: it takes the free Lease");
    let downs = Downs::default();
    let said = Arc::clone(&downs);
    super::super::kept::leased(
        Arc::new(tokio::sync::Mutex::new(elector)),
        false,
        Some((Arc::clone(&bus), "book")),
        ("bor", ServingOn::default()),
        || 5,
        Arc::new(|| Ok(5)),
        move |_, why| said.lock().unwrap().push(why.to_string()),
    );
    tokio::time::sleep(20 * SECOND).await;
    assert!(downs.lock().unwrap().is_empty(), "not refused: it writes");
    // Its broker's server rolls to one that refuses it, and so does the
    // one its next connection lands at.
    broker.made_again(3, true);
    tokio::time::sleep(9 * SECOND).await;
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        1,
        "refused for a lease duration: it makes its connection again"
    );
    assert_eq!(
        downs.lock().unwrap().first().map(String::as_str),
        Some(REFUSED_BY_THE_BROKER),
        "refused there too: it steps down"
    );
    assert_eq!(holder(&api), Some(String::new()), "its Lease given up");
    // Its pod starts it again: a standby, on a new connection to the
    // server that refuses it, its own Lease free before it.
    broker.made_again(3, true);
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let back = {
        let (standing_by, seen) = (standing_by.clone(), Arc::clone(&seen));
        let (mut elector, mut told) = (member("bor-a_2"), told.clone());
        tokio::spawn(async move {
            standing_by
                .until_held_seeing(&mut elector, &mut told, Some(seen))
                .await
        })
    };
    tokio::time::sleep(30 * SECOND).await;
    assert_eq!(
        holder(&api),
        Some(String::new()),
        "back a standby, refused: it takes nothing"
    );
    assert!(!seen.is_ready(), "and is not ready");
    let moved = broker.reconnects.load(Ordering::SeqCst);
    assert!(
        moved >= 4,
        "and has made its connection again once a lease duration: {moved} times in all"
    );
    // A standby of the release before takes the free Lease, and this
    // member's next connection lands at a server that takes its ask: it is
    // ready beside a writer that never answers it.
    super::standing::named(&api, "bor-old_1");
    broker.next.lock().unwrap().push_back((0, false));
    tokio::time::sleep(10 * SECOND).await;
    assert!(seen.is_ready(), "its ask taken on its connection: ready");
    assert!(!back.is_finished(), "the Lease is another's");
    // That writer is removed by the roll, its Lease released.
    super::standing::named(&api, "");
    assert_eq!(
        tokio::time::timeout(10 * SECOND, back)
            .await
            .map(Result::ok),
        Ok(Some(true)),
        "its ask taken on the connection it has: it takes its Lease"
    );
    assert_eq!(holder(&api), Some("bor-a_2".into()));
}
