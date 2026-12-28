//! Each hop stamps a fresh pair of times, `published_at_ns` and
//! `deadline_ns`, from its own local deadline, never later (M3 4.4).

use super::*;

const SECOND: i64 = 1_000_000_000;
/// The time by the clock of the bus that sends.
const NOW: i64 = 1_900_000_000 * SECOND;

/// The request as its sender's envelope names it: when it was sent, and when
/// its caller stops waiting.
type Pair = (i64, i64);

/// A fake broker: g1 answers after 900 ms, by the runtime's time and the
/// bus's clock alike, naming g2; any other owner answers at once. What it is
/// asked, and each question's pair.
struct Clocked {
    clock: Arc<ManualClock>,
    asked: Arc<Mutex<Vec<Pair>>>,
}

impl Backend for Clocked {
    fn publish(&self, _: &str, _: Envelope) -> Result<u64, BusError> {
        Ok(0)
    }
    fn subscribe(&self, pattern: &str) -> Subscription {
        crate::MemoryBackend::new().subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, _: &str) -> Subscription {
        self.subscribe(pattern)
    }
    fn request<'a>(&'a self, topic: &'a str, envelope: Envelope, timeout: Duration) -> Answer<'a> {
        self.request_to(topic, ANY, envelope, timeout)
    }
    fn request_to<'a>(
        &'a self,
        _: &'a str,
        owner: &'a str,
        envelope: Envelope,
        _: Duration,
    ) -> Answer<'a> {
        let meta = envelope.meta.unwrap_or_default();
        let pair = (meta.published_at_ns, meta.deadline_ns);
        self.asked.lock().unwrap().push(pair);
        Box::pin(async move {
            if owner == "g1" {
                tokio::time::sleep(Duration::from_millis(900)).await;
                self.clock.advance(SECOND * 9 / 10);
                return not_the_owner("g2", 6);
            }
            answered()
        })
    }
    fn dropped(&self) -> u64 {
        0
    }
}

fn clocked() -> (Bus, Arc<Mutex<Vec<Pair>>>) {
    let (clock, asked) = (Arc::new(ManualClock::at(NOW)), Arc::default());
    let backend = Clocked {
        clock: Arc::clone(&clock),
        asked: Arc::clone(&asked),
    };
    (Bus::single("sidecar-a", Arc::new(backend), clock), asked)
}

/// A re-route is sent 900 ms after the first attempt and says so: a receiver
/// whose clock is behind gives it what is left, never the whole wait again.
#[tokio::test(start_paused = true)]
async fn a_re_route_carries_a_fresh_pair_that_ends_no_later() {
    let (bus, asked) = clocked();
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g1", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    bus.call(WANTS, "t", Vec::new(), None, Some(Duration::from_secs(2)))
        .await
        .expect("answered by g2");
    let asked = asked.lock().unwrap().clone();
    let ends = NOW + 2 * SECOND;
    let [first, second] = asked[..] else {
        panic!("asked twice: {asked:?}");
    };
    assert_eq!(first, (NOW, ends));
    assert_eq!(second.0, NOW + SECOND * 9 / 10, "sent when it was sent");
    // The runtime's timer counts whole milliseconds.
    assert!(
        (ends - SECOND / 100..=ends).contains(&second.1),
        "{asked:?}"
    );
}

/// A write a member hands to its owner says when the member sent it, by the
/// member's own clock, and ends with what the member's own deadline leaves
/// less its answer's way back: never what its first asker's clock said.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_handed_to_its_owner_carries_the_members_own_pair() {
    let (bus, asked) = clocked();
    const WRITE: &str = "platform.lake.command.record-prices";
    bus.hand_writes_on(1, |topic| topic == WRITE);
    // Of an asker whose clock is 40 s ahead, and which gave it 5 s.
    let ahead = NOW + 40 * SECOND;
    let envelope = Envelope {
        meta: Some(MessageMeta {
            topic: WRITE.into(),
            message_id: "m-1".into(),
            published_at_ns: ahead,
            deadline_ns: ahead + 5 * SECOND,
            ..Default::default()
        }),
        ..Default::default()
    };
    let bus = Arc::new(bus);
    tokio::task::spawn_blocking(move || {
        let ends = std::time::Instant::now() + Duration::from_secs(2);
        crate::read_after::within_deadline(Some(ends), || {
            bus.hand_to_owner(0, WRITE, envelope).expect("answered")
        })
    })
    .await
    .unwrap();
    let asked = asked.lock().unwrap().clone();
    let [(sent, ends)] = asked[..] else {
        panic!("handed once: {asked:?}");
    };
    assert_eq!(sent, NOW);
    let most = SECOND * 7 / 4;
    assert!((1..=most).contains(&(ends - sent)), "{asked:?}");
}
