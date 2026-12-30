//! The order a store's writer stops in (M5 5.5; review b2-part2b F4): its
//! owner values left before its fence stops, on each of the ways it stops.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use meridian_bus::{Backend, Bus, MemoryBackend};

use crate::member::{Holding, ServingOn};

const WRITE: &str = "platform.book.command.record-order";

/// What the bus and the fence were told, in order.
#[derive(Default)]
struct Told {
    said: Mutex<Vec<String>>,
    bus: OnceLock<std::sync::Weak<Bus>>,
    /// How many delivered requests stay unanswered, for as long as it is
    /// waited.
    unanswered: std::sync::atomic::AtomicUsize,
    /// How long a request held for a move is held, as its drain waits.
    holds: Mutex<Vec<Duration>>,
    inner: MemoryBackend,
}

impl Told {
    fn say(&self, what: &str) {
        let bus = self.bus.get().and_then(std::sync::Weak::upgrade).unwrap();
        let any = match (bus.refuses_from_here(), bus.writes_nothing_here()) {
            (true, _) => "refused",
            (_, true) => "handed on",
            _ => "served",
        };
        self.said
            .lock()
            .unwrap()
            .push(format!("{what}, `any` {any}"));
    }

    fn said(&self) -> Vec<String> {
        self.said.lock().unwrap().clone()
    }
}

impl Backend for Told {
    fn publish(
        &self,
        topic: &str,
        envelope: meridian_bus::Envelope,
    ) -> Result<u64, meridian_bus::BusError> {
        self.inner.publish(topic, envelope)
    }
    fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
        self.inner.subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, group: &str) -> meridian_bus::Subscription {
        self.inner.subscribe_shared(pattern, group)
    }
    fn request<'a>(
        &'a self,
        topic: &'a str,
        envelope: meridian_bus::Envelope,
        timeout: Duration,
    ) -> meridian_bus::Answer<'a> {
        self.inner.request(topic, envelope, timeout)
    }
    fn leave_owner(&self, owner: &str) {
        self.say(&format!("left {owner}"));
    }
    fn answered(&self, at_most: Duration) -> meridian_bus::Unanswered<'_> {
        self.holds
            .lock()
            .unwrap()
            .push(meridian_changes::moves::hold_now());
        Box::pin(async move {
            let mut unanswered = self.unanswered.load(Ordering::SeqCst);
            let _ = meridian_clock::within(at_most, async {
                while unanswered > 0 {
                    meridian_clock::wait(Duration::from_millis(100)).await;
                    unanswered = self.unanswered.load(Ordering::SeqCst);
                }
            })
            .await;
            self.say(&format!("{unanswered} unanswered"));
            unanswered
        })
    }
    fn dropped(&self) -> u64 {
        0
    }
}

/// Writer group 1's writer, serving, no lease fencing it.
fn a_writer() -> (Arc<Told>, Arc<Bus>) {
    let told = Arc::new(Told::default());
    let bus = Arc::new(Bus::single(
        "bor",
        Arc::clone(&told) as Arc<dyn Backend>,
        Arc::new(meridian_clock::SystemClock),
    ));
    told.bus.set(Arc::downgrade(&bus)).unwrap();
    bus.hand_writes_on(1, |topic| topic == WRITE);
    bus.serve(WRITE, |_| Ok(("R".into(), vec![])));
    bus.serve_as_writer_of(1).unwrap();
    (told, bus)
}

/// Its fence, told in order with the rest; `any` left at its last drain
/// where `leaves_any`, as the lake's is.
fn stops(holding: &Holding, told: &Arc<Told>, leaves_any: bool) {
    let stopping = Arc::clone(told);
    holding.stops_by(leaves_any, move || stopping.say("stopped"));
}

/// The lake's with no lease: it leaves `any` in its last drain alone.
#[tokio::test(start_paused = true)]
async fn a_writer_told_to_stop_leaves_its_owner_values_then_stops_its_fence_then_hands_on() {
    let (told, bus) = a_writer();
    let holding = Holding::sole_of("lake");
    stops(&holding, &told, true);
    holding.stop_writing(&bus).await;
    let first = [
        "left g1, `any` served",
        "left r1, `any` served",
        "0 unanswered, `any` served",
        "stopped, `any` served",
    ];
    assert_eq!(told.said(), first);
    assert!(bus.writes_nothing_here());
    holding
        .serve_on_saying(1, 2, 42, |_, _| Ok(true), &bus, || {}, || {})
        .await;
    let last = ["left any, `any` handed on", "0 unanswered, `any` handed on"];
    assert_eq!(told.said(), [&first[..], &last[..]].concat());
}

/// A handler that never returns: the drains of one stop wait
/// [`super::DRAINS_AT_MOST`] in all, and its fence stops and its lease is
/// let go all the same.
#[tokio::test(start_paused = true)]
async fn a_drain_ends_at_its_bound_whatever_is_unanswered() {
    let (told, _, elector, serving_on) = a_leased_writer().await;
    told.unanswered.store(1, Ordering::SeqCst);
    let began = meridian_clock::moment();
    super::super::let_go_stepping_down(&serving_on, &elector, "bor").await;
    assert_eq!(
        told.said(),
        [&LEFT[..], &["1 unanswered, `any` served", STOPPED, LET_GO]].concat()
    );
    serving_on.drain().await;
    assert_eq!(began.elapsed(), super::DRAINS_AT_MOST);
    // What it held is held less than what each drain had left: all, none.
    let holds = told.holds.lock().unwrap().clone();
    assert!(holds[0] < super::DRAINS_AT_MOST, "{holds:?}");
    assert!(holds[0] > super::DRAINS_AT_MOST / 2, "{holds:?}");
    assert_eq!(holds[1], Duration::ZERO, "{holds:?}");
}

/// A drain whose task is dropped as it waits is over: what is held after it
/// is held for its whole hold (the review of the landing's members, F1).
#[tokio::test(start_paused = true)]
async fn a_drain_dropped_as_it_waits_ends_no_later_hold() {
    let (told, _, _, serving_on) = a_leased_writer().await;
    told.unanswered.store(1, Ordering::SeqCst);
    let draining = tokio::spawn(async move { serving_on.drain().await });
    meridian_clock::wait(Duration::from_millis(50)).await;
    let until = meridian_clock::steady_moment() + super::DRAINS_AT_MOST;
    let held = meridian_changes::moves::held_until;
    assert!(held(until) < until, "its drain is under way");
    draining.abort();
    assert!(draining.await.unwrap_err().is_cancelled());
    assert_eq!(held(until), until);
}

/// A handler that never returns, the next renewal due as the drain begins,
/// and a standby beside it, all at the chart's default durations: the
/// lease is renewed through the whole drain, and its standby takes nothing.
#[tokio::test(start_paused = true)]
async fn the_lease_is_still_its_own_as_a_drain_of_its_whole_bound_ends() {
    let (told, api, elector, serving_on) = a_leased_writer().await;
    told.unanswered.store(1, Ordering::SeqCst);
    let settings = crate::lease::Settings {
        holder: "bor-b".into(),
        ..elector.lock().await.settings().clone()
    };
    let mut standby = crate::lease::Elector::new(api.clone(), settings);
    let standing_by = tokio::spawn(async move {
        loop {
            let now = meridian_clock::moment().into_std();
            let looked = standby.look(now, super::super::now_ns()).await;
            assert_ne!(looked, Ok(crate::lease::Standing::Held), "taken");
            meridian_clock::wait(Duration::from_millis(100)).await;
        }
    });
    let renewals =
        super::super::taking::Renewals::stepping_down_with("bor", serving_on.clone(), |_, why| {
            panic!("{why}")
        });
    renewals.begin(&elector);
    meridian_clock::wait(Duration::from_millis(1_900)).await;
    let began = meridian_clock::moment();
    serving_on.drain().await;
    assert_eq!(began.elapsed(), super::DRAINS_AT_MOST);
    assert!(!standing_by.is_finished(), "its standby took its lease");
    assert!(renewals.running());
    let holder = api.held.lock().unwrap().clone().unwrap().holder;
    assert_eq!(holder, "bor-a");
}

/// Serving on, told to stop, over a head `raised` from the epoch it holds
/// after three seconds, or never.
async fn served_on(raised: bool) -> (Vec<String>, Vec<String>) {
    let (told, bus) = a_writer();
    let holding = Holding::sole_of("bor");
    stops(&holding, &told, false);
    let head = Arc::new(AtomicU64::new(5));
    let reading = Arc::clone(&head);
    holding.keep_or(|| 5, move || Ok(reading.load(Ordering::SeqCst)), |_, _| {});
    let serving = tokio::spawn(async move {
        holding
            .serve_on_saying(1, 2, 42, |_, _| Ok(false), &bus, || {}, || {})
            .await;
        bus
    });
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = told.said();
    if raised {
        head.store(6, Ordering::SeqCst);
    }
    let _bus = serving.await.unwrap();
    (before, told.said())
}

#[tokio::test(start_paused = true)]
async fn a_writer_fenced_while_it_serves_on_leaves_its_owner_values_first() {
    let (before, said) = served_on(true).await;
    assert_eq!(before, Vec::<String>::new());
    assert_eq!(
        said,
        vec![
            "left g1, `any` served",
            "left r1, `any` served",
            "stopped, `any` refused",
            // Its fence's task and its serving on, each before it ends.
            "0 unanswered, `any` refused",
            "0 unanswered, `any` refused"
        ]
    );
}

/// One no fence stopped answers its owner values until its serving on ends,
/// and leaves them there: what was delivered is answered and it commits
/// nothing more, its lease given up after.
#[tokio::test(start_paused = true)]
async fn a_writer_that_served_on_leaves_its_owner_values_before_its_lease_is_given_up() {
    let (before, said) = served_on(false).await;
    assert_eq!(before, Vec::<String>::new());
    assert_eq!(
        said,
        [&LEFT[..], &["0 unanswered, `any` served", STOPPED]].concat()
    );
}

/// Its lease is never given up with its fence open, nor before what was
/// delivered is answered, whoever calls for it.
#[tokio::test(start_paused = true)]
async fn a_writer_giving_its_lease_up_on_a_stop_has_stopped_its_fence() {
    let (told, bus) = a_writer();
    let holding = Holding::sole_of("bor").on(&bus);
    stops(&holding, &told, false);
    holding.release().await;
    assert_eq!(told.said(), [&LEFT[..], &[ANSWERED, STOPPED]].concat());
}

/// F1 of part 4's review: the conductor's, launcher's, instrument's and
/// street's writers do nothing at their stop but give their lease up. A
/// write in its handler then is answered first, `any` left before it.
#[tokio::test(start_paused = true)]
async fn a_writer_whose_release_is_its_whole_stop_is_drained_by_it() {
    let (told, bus) = a_writer();
    let holding = Holding::sole_of("street").on(&bus);
    stops(&holding, &told, true);
    told.unanswered.store(1, Ordering::SeqCst);
    let answering = Arc::clone(&told);
    tokio::spawn(async move {
        meridian_clock::wait(Duration::from_secs(1)).await;
        answering.unanswered.store(0, Ordering::SeqCst);
    });
    let began = meridian_clock::moment();
    holding.release().await;
    let any = "left any, `any` served";
    assert_eq!(told.said(), [&LEFT[..], &[any, ANSWERED, STOPPED]].concat());
    let took = began.elapsed();
    assert!(took >= Duration::from_secs(1), "{took:?}");
    assert!(took < Duration::from_secs(2), "{took:?}");
}

/// Its lease is let go after its drain, and not before.
#[tokio::test(start_paused = true)]
async fn a_leased_writer_told_to_stop_is_drained_before_its_lease_goes() {
    let (told, _, elector, serving_on) = a_leased_writer().await;
    super::let_go_on_a_stop(&serving_on, Some(&elector), "bor").await;
    let said = [&LEFT[..], &[ANSWERED, STOPPED, LET_GO]].concat();
    assert_eq!(told.said(), said);
}

/// One fenced as it is told to stop: its lease waits for no drain.
#[tokio::test(start_paused = true)]
async fn a_fenced_writer_told_to_stop_lets_its_lease_go_before_its_drain() {
    let (told, _, elector, serving_on) = a_leased_writer().await;
    told.unanswered.store(1, Ordering::SeqCst);
    serving_on.fence("bor");
    super::let_go_on_a_stop(&serving_on, Some(&elector), "bor").await;
    let said = [&LEFT[..], &[STOPPED, LET_GO, "1 unanswered, `any` served"]];
    assert_eq!(told.said(), said.concat());
}

/// The lake's and the book's, drained as they serve on: letting go adds no
/// wait, even over a handler that never returns.
#[tokio::test(start_paused = true)]
async fn a_writer_drained_already_gives_its_lease_up_with_no_wait() {
    let (told, bus) = a_writer();
    let holding = Holding::sole_of("lake").on(&bus);
    stops(&holding, &told, true);
    told.unanswered.store(1, Ordering::SeqCst);
    holding
        .serve_on_saying(1, 2, 42, |_, _| Ok(true), &bus, || {}, || {})
        .await;
    let began = meridian_clock::moment();
    holding.release().await;
    assert_eq!(began.elapsed(), Duration::ZERO);
}

/// A Lease whose holder letting it go is told, in order with the rest.
#[derive(Clone)]
struct Lets {
    told: Arc<Told>,
    held: Arc<Mutex<Option<crate::lease::Record>>>,
}

impl crate::lease::Leases for Lets {
    async fn get(&self, _: &str) -> Result<Option<crate::lease::Record>, String> {
        Ok(self.held.lock().unwrap().clone())
    }
    async fn create(
        &self,
        _: &str,
        record: &crate::lease::Record,
    ) -> Result<crate::lease::Wrote, String> {
        *self.held.lock().unwrap() = Some(record.clone());
        Ok(crate::lease::Wrote::Done("1".into()))
    }
    async fn update(
        &self,
        _: &str,
        record: &crate::lease::Record,
    ) -> Result<crate::lease::Wrote, String> {
        if record.holder.is_empty() {
            self.told.say("lease let go");
        }
        *self.held.lock().unwrap() = Some(record.clone());
        Ok(crate::lease::Wrote::Done("2".into()))
    }
}

/// A leased writer answering group 1's owner values, not told to stop.
async fn a_leased_writer() -> (
    Arc<Told>,
    Lets,
    Arc<tokio::sync::Mutex<crate::lease::Elector<Lets>>>,
    ServingOn,
) {
    let (told, bus) = a_writer();
    let api = Lets {
        told: Arc::clone(&told),
        held: Arc::default(),
    };
    let mut elector = crate::lease::Elector::new(
        api.clone(),
        crate::lease::Settings {
            name: "release-test".into(),
            holder: "bor-a".into(),
            renew: Duration::from_secs(2),
            duration: Duration::from_secs(6),
        },
    );
    let at = std::time::Instant::now();
    assert_eq!(
        elector.look(at, super::super::now_ns()).await,
        Ok(crate::lease::Standing::Held)
    );
    let holding = Holding::sole_of("bor").on(&bus);
    stops(&holding, &told, false);
    let serving_on = holding.serving_on.clone();
    (
        told,
        api,
        Arc::new(tokio::sync::Mutex::new(elector)),
        serving_on,
    )
}

const LEFT: [&str; 2] = ["left g1, `any` served", "left r1, `any` served"];
const STOPPED: &str = "stopped, `any` served";
const ANSWERED: &str = "0 unanswered, `any` served";
const LET_GO: &str = "lease let go, `any` served";

/// Review B, F3: fenced while it is not serving on, it is in its owner's
/// queue group no longer, and commits nothing, once its Lease can be taken;
/// what was delivered to it is answered after. Its other tasks' step-downs
/// after it leave nothing twice.
#[tokio::test(start_paused = true)]
async fn a_writer_fenced_while_it_is_not_serving_on_leaves_its_owner_values_first() {
    let (told, _, elector, serving_on) = a_leased_writer().await;
    super::super::fenced_stepping_down(&serving_on, Some(&elector), "bor").await;
    let said = [&LEFT[..], &[STOPPED, LET_GO, ANSWERED]].concat();
    assert_eq!(told.said(), said);
    let stepping = super::super::SteppingDown {
        elector: Some(elector),
        component: "bor",
        serving_on,
    };
    stepping.before_stepping_down().await;
    assert_eq!(told.said(), [&said[..], &[ANSWERED]].concat());
}

/// No fence: a task of its own that failed, a step-down all the same.
#[tokio::test(start_paused = true)]
async fn a_writer_stepping_down_of_itself_leaves_its_owner_values_first() {
    let (told, _, elector, serving_on) = a_leased_writer().await;
    let stepping = super::super::SteppingDown {
        elector: Some(elector),
        component: "bor",
        serving_on,
    };
    stepping.before_stepping_down().await;
    assert_eq!(
        told.said(),
        [&LEFT[..], &[ANSWERED, STOPPED, LET_GO]].concat()
    );
}

/// Its Lease another's already: none to let go, and its owner values left
/// before it ends.
#[tokio::test(start_paused = true)]
async fn a_writer_whose_lease_is_anothers_leaves_its_owner_values_before_it_ends() {
    let (told, api, elector, serving_on) = a_leased_writer().await;
    if let Some(record) = api.held.lock().unwrap().as_mut() {
        record.holder = "bor-b".into();
    }
    let ending = Arc::clone(&told);
    let down = move |_, _: &str| ending.say("ended");
    super::super::renew_while_writing(elector, "bor", serving_on, down).await;
    assert_eq!(
        told.said(),
        [&LEFT[..], &[STOPPED, ANSWERED, "ended, `any` served"]].concat()
    );
}
