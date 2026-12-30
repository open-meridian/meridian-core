//! What a request asks of the owner map on its way (M5 5.1, 5.4): its
//! account looked up on a miss, the map read first where a refusal says to.

use meridian_domain::v1::{ReadOwnerMapReply, ReadOwnerMapRequest};
use prost::Message;

use super::*;
use crate::routing::READ_OWNER_MAP;

const SECOND: Duration = Duration::from_secs(1);

/// How long an answer takes here: long enough for others to miss the same
/// meanwhile.
const ANSWERED_IN: Duration = Duration::from_millis(10);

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
                meridian_clock::wait(ANSWERED_IN).await;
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
        self.order_within(SECOND).await
    }

    async fn order_within(&self, deadline: Duration) -> crate::Result<(String, Vec<u8>)> {
        self.bus
            .call(ORDER, "t", Vec::new(), None, Some(deadline))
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

/// A lookup nobody answers is given up after 750 ms, or half of what the
/// request has left where that is less, and the request is asked of `any`
/// with the rest: answered inside its deadline, or by it where `any` is
/// silent too, as it would have been with no lookup.
#[tokio::test(start_paused = true)]
async fn a_silent_lookup_is_given_up_and_leaves_its_request_most_of_its_deadline() {
    for (deadline, looked_up) in [
        (10 * SECOND, routing::LOOK_UP_WITHIN),
        (SECOND, SECOND / 2),
        (SECOND / 5, SECOND / 10),
    ] {
        for any_answers in [true, false] {
            let asker = Asker::new(|_| None, move |_| any_answers.then(answered));
            // Not remembered: the next looks again.
            for _ in 0..2 {
                let start = meridian_clock::moment();
                let ended = asker.order_within(deadline).await;
                let took = meridian_clock::moment() - start;
                assert_eq!(ended.is_ok(), any_answers, "{ended:?}");
                assert!(took <= deadline, "{took:?}");
                assert_eq!(asker.asked(), ["look up ACC-1", ANY]);
                let given = std::mem::take(&mut *asker.broker.given.lock().unwrap());
                assert_eq!(given, [deadline - looked_up]);
            }
        }
    }
    assert_eq!(routing::LOOK_UP_WITHIN, Duration::from_millis(750));
}

/// However short the deadline, a silent lookup and a silent `any` together end
/// by it.
#[tokio::test(start_paused = true)]
async fn a_silent_lookup_never_takes_a_request_past_its_deadline() {
    for deadline in [10 * SECOND, SECOND, SECOND / 100] {
        let asker = Asker::new(|_| None, |_| None);
        let start = meridian_clock::moment();
        asker.order_within(deadline).await.unwrap_err();
        assert!(meridian_clock::moment() - start <= deadline);
    }
}

/// Nobody serving the conductor's read ends the lookup at once: nothing of
/// the request's time is spent on it.
#[tokio::test]
async fn a_lookup_no_conductor_serves_ends_at_once() {
    let heard = Heard::default();
    let bus = Arc::new(bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|topic, _, _| (topic != READ_OWNER_MAP).then(answered)),
    }));
    let reader = Arc::new(OwnerMapReader::new(
        Arc::clone(&bus),
        Arc::new(OwnerMap::new()),
        Box::new(|| vec!["bor".to_string()]),
    ));
    bus.route_by(reader, items(&["ACC-1"])).unwrap();
    let start = meridian_clock::moment();
    let ten = Some(10 * SECOND);
    bus.call(ORDER, "t", Vec::new(), None, ten).await.unwrap();
    let took = meridian_clock::moment() - start;
    assert!(took < routing::HOLD_EVERY, "{took:?}");
    let asked: Vec<String> = heard.lock().unwrap().iter().map(|h| h.0.clone()).collect();
    assert_eq!(asked, [READ_OWNER_MAP, ORDER]);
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

/// An asker that reads P1 as g1's at 4 when it starts, and `then` from the
/// position 5 it was read at; its account in P1 already.
async fn having_read(
    then: impl Fn(&ReadOwnerMapRequest) -> Option<ReadOwnerMapReply> + Send + Sync + 'static,
    owners: impl Fn(&str) -> Option<Result<Envelope, BusError>> + Send + Sync + 'static,
) -> Asker {
    let first = |request: &ReadOwnerMapRequest| {
        let mut reply = at(request, 5, 1, &[entry("bor", "P1", "g1", 4)])?;
        reply.shapes = vec![meridian_domain::v1::StoreShape {
            store: "bor".into(),
            shape_number: 1,
        }];
        Some(reply)
    };
    let read = std::sync::atomic::AtomicUsize::new(0);
    let asker = Asker::new(
        move |request| match read.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 | 1 => first(request),
            _ => then(request),
        },
        owners,
    );
    asker.reader.read().await.unwrap();
    asker.map.seed_account("bor", "ACC-1", "P1");
    assert_eq!(asker.asked(), ["read 0", "read 5"]);
    asker
}

/// "Not the owner" of P1, its answer read at `position`, naming `segment`
/// at `epoch`: none where it is empty.
fn refused_at(position: u64, segment: &str, epoch: u64) -> Option<Result<Envelope, BusError>> {
    let facts = RefusalFacts {
        kind: Some(Kind::Ownership(OwnershipFacts {
            item: "P1".into(),
            owner_segment: segment.into(),
            owner_generation: u32::from(!segment.is_empty()),
            owner_epoch: epoch,
            map_position: position,
            ..Default::default()
        })),
    };
    let reason = RefusalReason::NotTheOwner as i32;
    Some(Err(BusError::HandlerFailed {
        topic: String::new(),
        detail: crate::refusal_with_facts(reason, &facts, "not the owner"),
    }))
}

/// 5.4 row 4: a refusal that names no owner reads the map, and the request
/// is sent once more, to what the map now names.
#[tokio::test(start_paused = true)]
async fn a_refusal_naming_no_owner_reads_the_map_then_sends_once_to_what_it_names() {
    let asker = having_read(
        |request| at(request, 9, 1, &[entry("bor", "P1", "g2", 6)]),
        |owner| match owner {
            "g1" => refused_at(0, "", 0),
            _ => Some(answered()),
        },
    )
    .await;
    asker.order().await.unwrap();
    assert_eq!(asker.asked(), ["g1 P1@4", "read 5", "read 9", "g2 P1@6"]);
}

/// 5.4 row 3: a refusal naming a lower token reads the map first, but for
/// one answered at a position the map is already past.
#[tokio::test(start_paused = true)]
async fn a_refusal_naming_a_lower_token_reads_the_map_unless_its_answer_is_behind_it() {
    for (position, reads) in [(5, true), (4, false)] {
        let asker = having_read(
            |request| at(request, 9, 1, &[entry("bor", "P1", "g2", 6)]),
            move |owner| match owner {
                "g1" => refused_at(position, "g0", 3),
                _ => Some(answered()),
            },
        )
        .await;
        let ended = asker.order().await;
        if reads {
            ended.unwrap();
            assert_eq!(asker.asked(), ["g1 P1@4", "read 5", "read 9", "g2 P1@6"]);
        } else {
            ended.expect_err("g1 refused it twice");
            assert_eq!(asker.asked(), ["g1 P1@4", "g1 P1@4"]);
        }
    }
}

/// The read is bounded as a lookup is, and one nobody answers leaves the one
/// re-send, as it was, the rest of the deadline: a fenced writer's successor
/// under the same owner value answers it.
#[tokio::test(start_paused = true)]
async fn a_silent_read_first_leaves_one_re_send_inside_the_deadline() {
    let refused = std::sync::atomic::AtomicBool::new(false);
    let asker = having_read(
        |_| None,
        move |_| match refused.swap(true, std::sync::atomic::Ordering::SeqCst) {
            true => Some(answered()),
            false => refused_at(0, "", 0),
        },
    )
    .await;
    let served = asker.order_within(5 * SECOND).await;
    served.expect("answered by the seat's next holder");
    assert_eq!(asker.asked(), ["g1 P1@4", "read 5", "g1 P1@4"]);
    let given = asker.broker.given.lock().unwrap().clone();
    let rest = 5 * SECOND - ANSWERED_IN - routing::LOOK_UP_WITHIN;
    assert_eq!(given, [5 * SECOND, rest]);
}

/// Of a short deadline the read takes half of what is left. What is left
/// then is no longer than an answer needs to get back, so nothing is sent
/// that could only end "not known": the refusal is answered as it was heard.
#[tokio::test(start_paused = true)]
async fn a_read_first_that_leaves_no_time_for_an_answer_ends_in_the_refusal() {
    let asker = having_read(|_| None, |_| refused_at(0, "", 0)).await;
    let start = meridian_clock::moment();
    let left = SECOND * 2 / 5;
    let refused = asker.order_within(ANSWERED_IN + left).await.unwrap_err();
    assert_eq!(meridian_clock::moment() - start, ANSWERED_IN + left / 2);
    let BusError::HandlerFailed { detail, .. } = refused else {
        panic!("{refused:?}")
    };
    assert!(routing::is_ownership_refusal(&detail), "{detail}");
    assert_eq!(asker.asked(), ["g1 P1@4", "read 5"]);
}

/// A request that names no item goes to `any` whatever the map says, so
/// "fenced" sends it again at once: the map is not read for it, and a silent
/// conductor takes nothing of its deadline.
#[tokio::test(start_paused = true)]
async fn a_fenced_request_that_names_no_item_is_sent_again_with_no_read() {
    let fenced = std::sync::atomic::AtomicBool::new(false);
    let asker = having_read(
        |_| None,
        move |_| match fenced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            true => Some(answered()),
            false => Some(Err(BusError::HandlerFailed {
                topic: TAKE.to_string(),
                detail: format!("{} its seat was taken", routing::FENCED),
            })),
        },
    )
    .await;
    let start = meridian_clock::moment();
    let take = asker.bus.call(TAKE, "t", Vec::new(), None, Some(SECOND));
    take.await.expect("answered by the next writer");
    assert_eq!(asker.asked(), ["any", "any"]);
    assert!(meridian_clock::moment() - start < SECOND / 4);
}

/// A second refusal is the answer, whatever was read for the first: never a
/// second read, never a third send; and the account's entry goes.
#[tokio::test(start_paused = true)]
async fn a_second_refusal_after_a_read_is_the_answer() {
    let asker = having_read(
        |request| at(request, 9, 1, &[entry("bor", "P1", "g2", 6)]),
        |_| refused_at(0, "", 0),
    )
    .await;
    let refused = asker.order().await.unwrap_err();
    assert_eq!(asker.asked(), ["g1 P1@4", "read 5", "read 9", "g2 P1@6"]);
    let BusError::HandlerFailed { detail, .. } = refused else {
        panic!("{refused:?}")
    };
    assert!(routing::is_ownership_refusal(&detail), "{detail}");
    assert_eq!(asker.map.account("bor", "ACC-1"), None);
}

/// A read under another generation takes the accounts with the rest: the
/// re-send's is looked up as any miss is.
#[tokio::test(start_paused = true)]
async fn an_account_the_read_dropped_is_looked_up_before_the_re_send() {
    let asker = having_read(
        |request| at(request, 2, 2, &[entry("bor", "P1", "g2", 1)]),
        |owner| match owner {
            "g1" => refused_at(0, "", 0),
            _ => Some(answered()),
        },
    )
    .await;
    asker.order().await.unwrap();
    let expected = ["g1 P1@4", "read 5", "read 2", "look up ACC-1", "g2 P1@1"];
    assert_eq!(asker.asked(), expected);
}

/// 5.4, "no responders": the owner the map holds for an account may be gone
/// because the account moved, and no refusal can say so. It is looked up
/// again at the first, by each request once; and the next goes there itself.
#[tokio::test(start_paused = true)]
async fn an_account_that_moved_is_found_while_nobody_serves_its_old_owner() {
    let asker = having_read(
        |request| at(request, 9, 1, &[entry("bor", "P2", "g0", 2)]),
        |owner| (owner == "g0").then(answered).or(nobody()),
    )
    .await;
    for expected in [
        &["g1 P1@4", "look up ACC-1", "g0 P2@2"][..],
        &["g0 P2@2"][..],
    ] {
        asker.order().await.expect("its owner serves");
        assert_eq!(asker.asked(), expected);
    }
}

/// A lookup nobody answers leaves the hold as it was: the same owner asked
/// again, the account looked up once a request, and never past the deadline.
#[tokio::test(start_paused = true)]
async fn a_silent_lookup_leaves_the_hold_as_it_was() {
    let asker = having_read(|_| None, |_| nobody()).await;
    let start = meridian_clock::moment();
    let out = asker.order_within(2 * SECOND).await.unwrap_err();
    assert!(meridian_clock::moment() - start <= 2 * SECOND - SECOND / 4);
    assert!(out.to_string().contains("was held for g1"), "{out}");
    let asked = asker.asked();
    assert_eq!(asked[..3], ["g1 P1@4", "look up ACC-1", "g1 P1@4"]);
    let looked = asked.iter().filter(|said| said.starts_with("look up"));
    assert_eq!(looked.count(), 1, "{asked:?}");
}

/// A partition's reader is woken instead: its read brings the owner the
/// partition moved to well before the timer's next.
#[tokio::test(start_paused = true)]
async fn a_partition_that_moved_is_read_while_nobody_serves_its_old_owner() {
    let moved = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let has_moved = Arc::clone(&moved);
    let asker = Asker::new(
        move |request| match has_moved.load(std::sync::atomic::Ordering::SeqCst) {
            true => at(request, 9, 1, &[entry("lake", "control", "g0", 6)]),
            false => at(request, 5, 1, &[entry("lake", "control", "g1", 4)]),
        },
        |owner| (owner == "g0").then(answered).or(nobody()),
    );
    let reader = Arc::clone(&asker.reader);
    let following = tokio::spawn(async move { reader.follow().await });
    // Past its first read, and far from the timer's next.
    meridian_clock::wait(2 * SECOND).await;
    assert_eq!(asker.asked(), ["read 0", "read 5"]);
    moved.store(true, std::sync::atomic::Ordering::SeqCst);
    let wants = asker
        .bus
        .call(WANTS, "t", Vec::new(), None, Some(SECOND))
        .await;
    following.abort();
    wants.expect("its owner serves");
    let expected = ["g1 control@4", "read 5", "read 9", "g0 control@6"];
    assert_eq!(asker.asked(), expected);
}

/// Nobody serves the owner asked.
fn nobody() -> Option<Result<Envelope, BusError>> {
    Some(Err(BusError::NoHandler(ORDER.to_string())))
}
