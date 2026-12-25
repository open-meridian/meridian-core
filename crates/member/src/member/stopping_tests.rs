//! The order a store's writer stops in (M5 5.5; review b2-part2b F4): its
//! owner values left before its fence stops, on each of the ways it stops.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use meridian_bus::{Backend, Bus, MemoryBackend};

use crate::member::Holding;

const WRITE: &str = "platform.book.command.record-order";

/// What the bus and the fence were told, in order.
#[derive(Default)]
struct Told {
    said: Mutex<Vec<String>>,
    bus: OnceLock<std::sync::Weak<Bus>>,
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
    bus.hand_writes_on("platform.book.internal.command", 1, |topic| topic == WRITE);
    bus.serve(WRITE, |_| Ok(("R".into(), vec![])));
    bus.serve_as_writer_of(1).unwrap();
    (told, bus)
}

#[test]
fn a_writer_told_to_stop_leaves_its_owner_values_then_stops_its_fence_then_hands_on() {
    let (told, bus) = a_writer();
    super::stop_writing(&bus, || told.say("stopped"));
    assert_eq!(
        told.said(),
        vec![
            "left g1, `any` served",
            "left r1, `any` served",
            "stopped, `any` served"
        ]
    );
    assert!(bus.writes_nothing_here());
}

/// Serving on, told to stop, over a head `raised` from the epoch it holds
/// after three seconds, or never.
async fn served_on(raised: bool) -> (Vec<String>, Vec<String>) {
    let (told, bus) = a_writer();
    let holding = Holding::sole_of("bor");
    let head = Arc::new(AtomicU64::new(5));
    let reading = Arc::clone(&head);
    holding.keep_or(|| 5, move || Ok(reading.load(Ordering::SeqCst)), |_, _| {});
    let stopping = Arc::clone(&told);
    let serving = tokio::spawn(async move {
        let stop = move || stopping.say("stopped");
        holding
            .serve_on_saying(1, 2, 42, |_, _| Ok(false), &bus, stop, || {})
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
            "stopped, `any` refused"
        ]
    );
}

/// One no fence stopped answers its owner values until its serving on ends,
/// and leaves them there: its lease is given up after.
#[tokio::test(start_paused = true)]
async fn a_writer_that_served_on_leaves_its_owner_values_before_its_lease_is_given_up() {
    let (before, said) = served_on(false).await;
    assert_eq!(before, Vec::<String>::new());
    assert_eq!(said, vec!["left g1, `any` served", "left r1, `any` served"]);
}
