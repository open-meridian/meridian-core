//! What a request asks of the owner map on its way (M5 5.1, 5.4): its
//! account looked up on a miss, the map read first where a refusal says to.

use meridian_domain::v1::{ReadOwnerMapReply, ReadOwnerMapRequest};
use prost::Message;

use super::*;
use crate::routing::READ_OWNER_MAP;

const SECOND: Duration = Duration::from_secs(1);

/// The conductor's answer to a read of the map; none where it is silent.
type Reading = Box<dyn Fn(&ReadOwnerMapRequest) -> Option<ReadOwnerMapReply> + Send + Sync>;

/// How an owner answers the request it is addressed; none where it is
/// silent.
type Owning = Box<dyn Fn(&str) -> Option<Result<Envelope, BusError>> + Send + Sync>;

/// A broker with the conductor and the owners behind it. Whoever is silent
/// is waited for as long as the request gives.
struct Broker {
    conductor: Reading,
    owners: Owning,
    /// What each was asked, in order: an owner with the routed token's item
    /// and epoch, `look up <account>`, or `read <position>`.
    asked: Mutex<Vec<String>>,
    /// What each request to an owner was given.
    given: Mutex<Vec<Duration>>,
}

impl Backend for Broker {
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
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        let (said, answered) = if topic == READ_OWNER_MAP {
            let request = ReadOwnerMapRequest::decode(envelope.payload.as_slice()).unwrap();
            let said = match request.account_id.as_str() {
                "" => format!("read {}", request.after_map_position),
                account => format!("look up {account}"),
            };
            let reply = (self.conductor)(&request).map(|reply| {
                Ok(Envelope {
                    meta: None,
                    payload_type: "meridian.v1.ReadOwnerMapReply".into(),
                    payload: reply.encode_to_vec(),
                })
            });
            (said, reply)
        } else {
            self.given.lock().unwrap().push(timeout);
            let routed = envelope.meta.unwrap_or_default().routed_tokens;
            let routed: String = routed
                .iter()
                .map(|token| format!(" {}@{}", token.item, token.epoch))
                .collect();
            (format!("{owner}{routed}"), (self.owners)(owner))
        };
        self.asked.lock().unwrap().push(said);
        Box::pin(async move {
            if let Some(answered) = answered {
                // Long enough for others to miss the same meanwhile.
                meridian_clock::wait(Duration::from_millis(10)).await;
                return answered;
            }
            meridian_clock::wait(timeout).await;
            Err(BusError::Timeout {
                topic: topic.to_string(),
                timeout_ms: timeout.as_millis() as u64,
            })
        })
    }
    fn dropped(&self) -> u64 {
        0
    }
}

/// An asker of the book for ACC-1, its map with its reader.
struct Asker {
    bus: Arc<Bus>,
    reader: Arc<OwnerMapReader>,
    map: Arc<OwnerMap>,
    broker: Arc<Broker>,
}

impl Asker {
    fn new(
        conductor: impl Fn(&ReadOwnerMapRequest) -> Option<ReadOwnerMapReply> + Send + Sync + 'static,
        owners: impl Fn(&str) -> Option<Result<Envelope, BusError>> + Send + Sync + 'static,
    ) -> Self {
        let broker = Arc::new(Broker {
            conductor: Box::new(conductor),
            owners: Box::new(owners),
            asked: Mutex::default(),
            given: Mutex::default(),
        });
        let bus = Arc::new(Bus::single(
            "sidecar-a",
            Arc::clone(&broker) as Arc<dyn Backend>,
            Arc::new(ManualClock::at(1)),
        ));
        let map = Arc::new(OwnerMap::new());
        let reader = Arc::new(OwnerMapReader::new(
            Arc::clone(&bus),
            Arc::clone(&map),
            Box::new(|| vec!["bor".to_string()]),
        ));
        bus.route_by(Arc::clone(&reader), items(&["ACC-1"]))
            .unwrap();
        Self {
            bus,
            reader,
            map,
            broker,
        }
    }

    async fn order(&self) -> crate::Result<(String, Vec<u8>)> {
        self.bus
            .call(ORDER, "t", Vec::new(), None, Some(SECOND))
            .await
    }

    /// What was asked since the last look.
    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut *self.broker.asked.lock().unwrap())
    }
}

/// `entries`, the record at `position` of `generation`; nothing new to an
/// asker already there.
fn at(
    request: &ReadOwnerMapRequest,
    position: u64,
    generation: u32,
    entries: &[OwnerMapEntry],
) -> Option<ReadOwnerMapReply> {
    let there = (request.after_map_position, request.after_generation) == (position, generation);
    let of_generation = |entry: &OwnerMapEntry| OwnerMapEntry {
        generation,
        ..entry.clone()
    };
    Some(ReadOwnerMapReply {
        entries: if there {
            Vec::new()
        } else {
            entries.iter().map(of_generation).collect()
        },
        map_position: position,
        generation,
        ..Default::default()
    })
}

/// 5.1: an account the map doesn't hold is looked up before its request is
/// sent, to its partition's owner under that partition's token; and the
/// next about it asks nothing first.
#[tokio::test(start_paused = true)]
async fn an_account_missed_is_looked_up_then_asked_of_its_partitions_owner() {
    let asker = Asker::new(
        |request| at(request, 40, 1, &[entry("bor", "P1", "g1", 4)]),
        |_| Some(answered()),
    );
    asker.order().await.unwrap();
    assert_eq!(asker.asked(), ["look up ACC-1", "g1 P1@4"]);
    asker.order().await.unwrap();
    assert_eq!(asker.asked(), ["g1 P1@4"]);
    // An item that is no account is not looked up.
    let split = asker.bus.call(SPLIT, "t", Vec::new(), None, None);
    split.await.unwrap();
    assert_eq!(asker.asked(), [ANY]);
}

#[tokio::test(start_paused = true)]
async fn twenty_requests_for_one_account_at_once_make_one_lookup() {
    let asker = Arc::new(Asker::new(
        |request| at(request, 40, 1, &[entry("bor", "P1", "g1", 4)]),
        |_| Some(answered()),
    ));
    let orders: Vec<_> = (0..20)
        .map(|_| {
            let asker = Arc::clone(&asker);
            tokio::spawn(async move { asker.order().await.map(|_| ()) })
        })
        .collect();
    for order in orders {
        order.await.unwrap().unwrap();
    }
    let mut expected = vec!["g1 P1@4".to_string(); 20];
    expected.insert(0, "look up ACC-1".into());
    assert_eq!(asker.asked(), expected);
}

/// A lookup nobody answers leaves the request the time an answer needs to
/// get back, spent on `any`: answered inside its deadline, or by it where
/// `any` is silent too, as it would have been with no lookup.
#[tokio::test(start_paused = true)]
async fn a_silent_lookup_never_takes_a_request_past_its_deadline() {
    for any_answers in [true, false] {
        let asker = Asker::new(|_| None, move |_| any_answers.then(answered));
        let start = meridian_clock::moment();
        let ended = asker.order().await;
        let took = meridian_clock::moment() - start;
        assert_eq!(ended.is_ok(), any_answers, "{ended:?}");
        assert!(took <= SECOND, "{took:?}");
        assert_eq!(asker.asked(), ["look up ACC-1", ANY]);
        let given = asker.broker.given.lock().unwrap().clone();
        assert_eq!(given, [SECOND / 4], "ANSWER_BACK");
    }
}

/// Placed nowhere by the record, or its lookup refused: `any`, and nothing
/// is kept, so the next looks again.
#[tokio::test(start_paused = true)]
async fn an_account_placed_nowhere_or_not_learned_is_asked_of_any() {
    let nowhere = Asker::new(|request| at(request, 40, 1, &[]), |_| Some(answered()));
    // An answer that says no generation is not taken.
    let unread = Asker::new(|_| Some(ReadOwnerMapReply::default()), |_| Some(answered()));
    for asker in [nowhere, unread] {
        for _ in 0..2 {
            asker.order().await.unwrap();
            assert_eq!(asker.asked(), ["look up ACC-1", ANY]);
        }
    }
}

/// A whole listing of the same generation clears the items and keeps the
/// accounts: one filed under a partition no longer held is a miss.
#[tokio::test(start_paused = true)]
async fn an_account_whose_partition_the_map_lost_is_looked_up_again() {
    let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let is_gone = Arc::clone(&gone);
    let asker = Asker::new(
        move |request| {
            let (one, two) = (entry("bor", "P1", "g1", 4), entry("bor", "P2", "g2", 6));
            match is_gone.load(std::sync::atomic::Ordering::SeqCst) {
                true => at(request, 41, 1, &[two]),
                false => at(request, 40, 1, &[one]),
            }
        },
        |_| Some(answered()),
    );
    asker.reader.read().await.unwrap();
    asker.order().await.unwrap();
    gone.store(true, std::sync::atomic::Ordering::SeqCst);
    asker.reader.scope_changed();
    asker.reader.read().await.unwrap();
    assert_eq!(asker.map.account("bor", "ACC-1").as_deref(), Some("P1"));
    asker.asked();
    asker.order().await.unwrap();
    assert_eq!(asker.asked(), ["look up ACC-1", "g2 P2@6"]);
}
