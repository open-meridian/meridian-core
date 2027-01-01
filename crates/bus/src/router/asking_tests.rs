use std::collections::HashMap;
use std::sync::Mutex;

use meridian_clock::ManualClock;
use meridian_domain::v1::{Envelope, OwnerMapEntry};
use meridian_pb::v1::{
    refusal_facts::Kind, MessageMeta, OwnershipFacts, RefusalFacts, RefusalReason,
};

use super::*;
use crate::backend::{Answer, Backend, Subscription};
use crate::routing::{Token, ANY};

#[path = "asking_named_tests.rs"]
mod named;
#[path = "asking_owner_twice_tests.rs"]
mod owner_twice;
#[path = "asking_pair_tests.rs"]
mod pair;
#[path = "asking_reading_tests.rs"]
mod reading;

/// What a fake broker heard: each request's topic, owner and routed tokens.
type Heard = Arc<Mutex<Vec<(String, String, Vec<(String, u64)>)>>>;

/// How the owners answer a request on a topic addressed to an owner; none
/// where nobody serves that owner.
type Answering =
    Box<dyn Fn(&str, &str, &Envelope) -> Option<Result<Envelope, BusError>> + Send + Sync>;

/// One member per owner value it serves: answers a request it is addressed
/// with `answer`; nobody serving an owner is "no responders".
struct Owners {
    heard: Heard,
    answer: Answering,
}

impl Backend for Owners {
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
        _: Duration,
    ) -> Answer<'a> {
        let routed = envelope
            .meta
            .as_ref()
            .map(|meta| {
                meta.routed_tokens
                    .iter()
                    .map(|token| (token.item.clone(), token.epoch))
                    .collect()
            })
            .unwrap_or_default();
        self.heard
            .lock()
            .unwrap()
            .push((topic.to_string(), owner.to_string(), routed));
        let answered = (self.answer)(topic, owner, &envelope)
            .unwrap_or_else(|| Err(BusError::NoHandler(topic.to_string())));
        Box::pin(async move { answered })
    }
    fn dropped(&self) -> u64 {
        0
    }
}

fn answered() -> Result<Envelope, BusError> {
    Ok(Envelope {
        meta: None,
        payload_type: "ok".into(),
        payload: Vec::new(),
    })
}

fn not_the_owner(segment: &str, epoch: u64) -> Result<Envelope, BusError> {
    not_the_owner_of("control", segment, epoch)
}

/// "Not the owner", its facts naming `item`, its owner and its token.
fn not_the_owner_of(item: &str, segment: &str, epoch: u64) -> Result<Envelope, BusError> {
    let facts = RefusalFacts {
        kind: Some(Kind::Ownership(OwnershipFacts {
            item: item.into(),
            owner_segment: segment.into(),
            owner_generation: 1,
            owner_epoch: epoch,
            map_position: 9,
            ..Default::default()
        })),
    };
    Err(BusError::HandlerFailed {
        topic: String::new(),
        detail: crate::refusal_with_facts(
            RefusalReason::NotTheOwner as i32,
            &facts,
            "not the owner",
        ),
    })
}

fn bus_over(owners: Owners) -> Bus {
    Bus::single("sidecar-a", Arc::new(owners), Arc::new(ManualClock::at(1)))
}

fn entry(store: &str, item: &str, segment: &str, epoch: u64) -> OwnerMapEntry {
    OwnerMapEntry {
        store: store.into(),
        item: item.into(),
        owner_segment: segment.into(),
        read_segment: segment.replacen('g', "r", 1),
        generation: 1,
        epoch,
        map_position: 3,
        ..Default::default()
    }
}

/// `account` held by `map` in `partition`, which `segment` owns at `epoch`.
fn seed_placed(
    map: &OwnerMap,
    store: &str,
    account: &str,
    partition: &str,
    segment: &str,
    epoch: u64,
) {
    map.seed(&[entry(store, partition, segment, epoch)], 3);
    map.seed_account(store, account, partition);
}

fn items(names: &'static [&'static str]) -> ItemsOf {
    Arc::new(move |_: &str, _: &Envelope| names.iter().map(|name| name.to_string()).collect())
}

const WANTS: &str = "platform.lake.command.register-wants";
const ORDER: &str = "platform.book.command.record-order";
/// A row that names no item ("none").
const TAKE: &str = "platform.book.command.accept-execution";
const SPLIT: &str = "platform.lake.command.split-partition";
const PRICES: &str = "platform.lake.query.list-prices";

#[tokio::test]
async fn a_request_goes_to_its_owners_segment_with_its_token_and_a_miss_to_any() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| (owner == "g1" || owner == ANY).then(answered)),
    });
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g1", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    bus.call(WANTS, "t", Vec::new(), None, None).await.unwrap();
    // A book act whose account the map holds no entry for: `any`.
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    let heard = heard.lock().unwrap().clone();
    assert_eq!(
        heard,
        vec![
            (WANTS.into(), "g1".into(), vec![("control".into(), 4)]),
            (ORDER.into(), ANY.into(), vec![]),
        ]
    );
}

#[tokio::test]
async fn a_bus_that_routes_by_no_map_asks_any_as_before() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, _, _| Some(answered())),
    });
    bus.call(WANTS, "t", Vec::new(), None, None).await.unwrap();
    assert_eq!(heard.lock().unwrap()[0].1, ANY);
}

#[tokio::test]
async fn not_the_owner_naming_a_newer_owner_is_followed_once_and_a_second_refusal_returned() {
    let heard = Heard::default();
    let asked = Arc::new(Mutex::new(HashMap::<String, u32>::new()));
    let counted = Arc::clone(&asked);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| {
            *counted
                .lock()
                .unwrap()
                .entry(owner.to_string())
                .or_default() += 1;
            Some(match owner {
                "g0" => not_the_owner("g1", 5),
                "g1" => not_the_owner("g2", 6),
                _ => answered(),
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g0", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    let refused = bus
        .call(WANTS, "t", Vec::new(), None, None)
        .await
        .unwrap_err();
    // Asked g0, re-routed once to g1 under g1's token, and g1's refusal is
    // the answer: never a third send.
    let owners: Vec<(String, Vec<(String, u64)>)> = heard
        .lock()
        .unwrap()
        .iter()
        .map(|(_, owner, routed)| (owner.clone(), routed.clone()))
        .collect();
    assert_eq!(
        owners,
        vec![
            ("g0".into(), vec![("control".into(), 4)]),
            ("g1".into(), vec![("control".into(), 5)]),
        ]
    );
    let BusError::HandlerFailed { detail, .. } = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(
        crate::read_refusal(&detail).map(|(reason, _)| reason),
        Some(RefusalReason::NotTheOwner as i32)
    );
    // The map took g1 (upward), not g2 (the second refusal corrects
    // nothing it re-sends to).
    assert_eq!(map.item("lake", "control").unwrap().token, Token::new(1, 5));
}

/// A row that names no item is asked of `any` and re-routed by its refusal
/// alone (M5 5.2 point 5): what one account's owner said is never what
/// another's is judged by, though its token is lower.
#[tokio::test]
async fn a_refusal_of_a_row_that_names_no_item_is_followed_and_files_nothing() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, asked| {
            Some(match (owner, asked.payload.as_slice()) {
                (ANY, b"ACC-1") => not_the_owner_of("P1", "g1", 9),
                (ANY, b"ACC-2") => not_the_owner_of("P2", "g2", 3),
                (ANY, _) => not_the_owner_of("", "g2", 2),
                _ => answered(),
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    for (account, named) in [
        ("ACC-1", ("g1", vec![("P1".to_string(), 9)])),
        ("ACC-2", ("g2", vec![("P2".to_string(), 3)])),
        // One that names an owner and no item: followed, under no token.
        ("ACC-3", ("g2", vec![])),
    ] {
        let asked = bus.call(TAKE, "t", account.into(), None, None).await;
        asked.unwrap_or_else(|refused| panic!("{account}: {refused:?}"));
        let sent: Vec<_> = std::mem::take(&mut *heard.lock().unwrap())
            .into_iter()
            .map(|(_, owner, routed)| (owner, routed))
            .collect();
        let expected = [
            (ANY.to_string(), vec![]),
            (named.0.to_string(), named.1.clone()),
        ];
        assert_eq!(sent, expected, "{account}");
        assert_eq!(map.item("bor", ""), None, "{account}");
    }
}

/// An account the record has not placed, refused by a member that names its
/// owner and not its partition: no token is lower than none, so the owner is
/// asked, and the map is not read first.
#[tokio::test]
async fn an_owner_named_for_an_account_the_map_does_not_place_is_followed() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| {
            Some(match owner {
                ANY => not_the_owner_of("", "g1", 2),
                _ => answered(),
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    bus.route_by(Arc::clone(&map), items(&["ACC-9"])).unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    let owners: Vec<String> = heard.lock().unwrap().iter().map(|h| h.1.clone()).collect();
    assert_eq!(owners, [ANY, "g1"]);
    assert_eq!(map.account("bor", "ACC-9"), None);
}

#[tokio::test(start_paused = true)]
async fn nobody_serving_the_owner_is_held_until_somebody_does_and_never_past_the_deadline() {
    let heard = Heard::default();
    let served = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let serving = Arc::clone(&served);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| {
            (owner == "g1" && serving.load(std::sync::atomic::Ordering::SeqCst)).then(answered)
        }),
    });
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g1", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    let asked = bus.call(WANTS, "t", Vec::new(), None, Some(Duration::from_secs(5)));
    let held = tokio::spawn({
        let served = Arc::clone(&served);
        async move {
            meridian_clock::wait(Duration::from_millis(900)).await;
            served.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    });
    asked.await.expect("answered once its owner served");
    held.await.unwrap();
    let asks = heard.lock().unwrap().len();
    assert!((4..=6).contains(&asks), "held and asked again: {asks}");

    // Nobody ever: UNAVAILABLE, retry-after 1, before the deadline less
    // ANSWER_BACK, every ask to g1.
    served.store(false, std::sync::atomic::Ordering::SeqCst);
    heard.lock().unwrap().clear();
    let refused = bus
        .call(WANTS, "t", Vec::new(), None, Some(Duration::from_secs(1)))
        .await
        .unwrap_err();
    let BusError::HandlerFailed { detail, .. } = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(crate::refusal_retry_after(&detail), Some(1), "{detail}");
    // The words on the wire, and known again as nobody serving its owner.
    let words = format!("{WANTS} was held for g1, whom nobody served before its deadline");
    assert!(detail.ends_with(&words), "{detail}");
    assert!(routing::is_held_out(WANTS, &detail), "{detail}");
    let heard = heard.lock().unwrap();
    assert!(heard.iter().all(|(_, owner, _)| owner == "g1"));
    // 1 s less ANSWER_BACK (250 ms) at 250 ms a re-ask: the first and three.
    assert_eq!(heard.len(), 4, "{heard:?}");
}

/// Review b2-part2a F3 (M5 5.2 point 1: one item, one request, to the
/// entry's owner): a one-item row keyed by a field that is not an account
/// is looked up as the item it names. A split names a partition, held as
/// an item, so it goes to that partition's writer, not `any`.
#[tokio::test]
async fn a_split_goes_to_its_partitions_writer() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, _, _| Some(answered())),
    });
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "P1", "g1", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&["P1"])).unwrap();
    bus.call(SPLIT, "t", Vec::new(), None, None).await.unwrap();
    assert_eq!(
        heard.lock().unwrap().clone(),
        vec![(SPLIT.into(), "g1".into(), vec![("P1".into(), 4)])]
    );
}

fn owners_heard(heard: &Heard) -> Vec<String> {
    heard
        .lock()
        .unwrap()
        .iter()
        .map(|(_, owner, _)| owner.clone())
        .collect()
}

/// Review b2-part2a F4 (M5 5.4 row 3; 5.1): the retry rule reads an
/// account-keyed row's entry by its partition. A refusal naming an owner
/// whose token is lower than the map's changes nothing, and the request is
/// sent once more to the owner the map names.
#[tokio::test]
async fn a_lower_owner_named_for_an_account_is_not_followed() {
    let heard = Heard::default();
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&asked);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| {
            let first = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            Some(if owner == "g2" && first {
                not_the_owner_of("P0", "g0", 5)
            } else {
                answered()
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    seed_placed(&map, "bor", "ACC-1", "P0", "g2", 9);
    bus.route_by(Arc::clone(&map), items(&["ACC-1"])).unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    assert_eq!(owners_heard(&heard), vec!["g2", "g2"]);
    assert_eq!(map.item("bor", "P0").unwrap().token, Token::new(1, 9));
}

/// Review b2-part2a F4 (5.1: account rows cached and corrected by a
/// refusal): the partition a refusal names holds the account from then on,
/// where the next request about it looks.
#[tokio::test]
async fn an_accounts_correction_is_where_its_next_request_looks() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| {
            Some(if owner == "g1" {
                answered()
            } else {
                not_the_owner_of("P3", "g1", 5)
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    bus.route_by(Arc::clone(&map), items(&["ACC-1"])).unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    // A miss asks `any`, which names g1; the next goes to g1 at once.
    assert_eq!(owners_heard(&heard), vec![ANY, "g1", "g1"]);
}

/// Review b2-part2a F5 (M5 5.3, a read that needs the writer's own acts;
/// 5.4's hold, "asks again ... until the deadline"): a reader that names
/// its writer under an equal token sends the read to the writer, and a hold
/// while that writer fails over keeps asking the writer, not the readers
/// again.
#[tokio::test(start_paused = true)]
async fn a_hold_after_a_reroute_keeps_asking_where_it_was_rerouted() {
    let heard = Heard::default();
    let writer_asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&writer_asked);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| match owner {
            "r2" => Some(not_the_owner("g2", 4)),
            "g2" => (counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 2).then(answered),
            _ => Some(answered()),
        }),
    });
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g2", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    bus.call(PRICES, "t", Vec::new(), None, Some(Duration::from_secs(5)))
        .await
        .expect("answered by the writer once it serves again");
    assert_eq!(owners_heard(&heard), vec!["r2", "g2", "g2", "g2"]);
}

/// The same where the writer's successor raised its token during the hold
/// and the map heard of it: the request was referred to the writer, and is
/// not one a reader answers, whatever the token is now.
#[tokio::test(start_paused = true)]
async fn a_hold_after_a_readers_referral_asks_the_writer_at_its_next_token_too() {
    let heard = Heard::default();
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g2", 4)], 3);
    let raised = Arc::clone(&map);
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| {
            if owner == "r2" {
                return Some(not_the_owner("g2", 4));
            }
            match asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => None,
                1 => {
                    raised.seed(&[entry("lake", "control", "g2", 5)], 4);
                    None
                }
                _ => Some(answered()),
            }
        }),
    });
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    bus.call(PRICES, "t", Vec::new(), None, Some(Duration::from_secs(5)))
        .await
        .expect("answered by the writer once it serves again");
    assert_eq!(owners_heard(&heard), vec!["r2", "g2", "g2", "g2"]);
}

/// A reader names its writer under the token the read was routed by, which
/// may be below the map's by the time it answers: a referral still, and
/// followed to the writer.
#[tokio::test(start_paused = true)]
async fn a_readers_referral_is_followed_though_the_map_rose_meanwhile() {
    let heard = Heard::default();
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g2", 4)], 3);
    let raised = Arc::clone(&map);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| {
            if owner == "r2" {
                raised.seed(&[entry("lake", "control", "g2", 5)], 4);
                return Some(not_the_owner("g2", 4));
            }
            Some(answered())
        }),
    });
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    bus.call(PRICES, "t", Vec::new(), None, None)
        .await
        .expect("answered by the writer");
    assert_eq!(owners_heard(&heard), vec!["r2", "g2"]);
}

/// A refusal's facts are of the item they name, and its token is that
/// item's: the one asked keeps its owner, though its token is lower, since
/// tokens compare within one item alone (M2 2.3).
#[tokio::test]
async fn a_correction_is_filed_under_the_item_the_facts_name() {
    let heard = Heard::default();
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g0", 4)], 3);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| match owner {
            "g0" => Some(not_the_owner_of("P7", "g1", 9)),
            _ => Some(answered()),
        }),
    });
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    let held = map.item("lake", "control");
    bus.call(WANTS, "t", Vec::new(), None, None).await.unwrap();
    assert_eq!(map.item("lake", "control"), held);
    let named = map.item("lake", "P7").expect("filed");
    assert_eq!((named.segment.as_str(), named.token.epoch), ("g1", 9));
    let asked = |owner: &str, item: &str, epoch| {
        let routed = vec![(item.to_string(), epoch)];
        (WANTS.to_string(), owner.to_string(), routed)
    };
    let expected = [asked("g0", "control", 4), asked("g1", "P7", 9)];
    assert_eq!(*heard.lock().unwrap(), expected);
}

/// The owners as a fake broker over time: each attempt's owner and the
/// time it was given, and an attempt that takes time before it answers.
struct Timed {
    given: Arc<Mutex<Vec<(String, Duration)>>>,
}

impl Backend for Timed {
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
        _: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        self.given
            .lock()
            .unwrap()
            .push((owner.to_string(), timeout));
        let owner = owner.to_string();
        Box::pin(async move {
            if owner == "g1" {
                // The writer holds it during a move, then names g2.
                tokio::time::sleep(Duration::from_millis(900)).await;
                not_the_owner("g2", 6)
            } else {
                // g2 holds it too, for all the time it was given.
                tokio::time::sleep(timeout).await;
                Err(BusError::Timeout {
                    topic: topic.to_string(),
                    timeout_ms: timeout.as_millis() as u64,
                })
            }
        })
    }
    fn dropped(&self) -> u64 {
        0
    }
}

/// Review b2-part2a F2 (M5 5.4: the whole rule inside the caller's
/// deadline, the time left travelling with each attempt): the re-route is
/// given what is left of the deadline, not the whole of it again, and the
/// call ends by its deadline. 400 ms are left here: the 100 ms this test left
/// at first are too few for an answer, so no re-route is sent then.
#[tokio::test(start_paused = true)]
async fn a_reroute_is_given_what_is_left_of_the_deadline() {
    let given = Arc::new(Mutex::new(Vec::new()));
    let bus = Bus::single(
        "sidecar-a",
        Arc::new(Timed {
            given: Arc::clone(&given),
        }),
        Arc::new(ManualClock::at(1)),
    );
    let map = Arc::new(OwnerMap::new());
    map.seed(&[entry("lake", "control", "g1", 4)], 3);
    bus.route_by(Arc::clone(&map), items(&[])).unwrap();
    let started = tokio::time::Instant::now();
    let _ = bus
        .call(
            WANTS,
            "t",
            Vec::new(),
            None,
            Some(Duration::from_millis(1_300)),
        )
        .await;
    let took = started.elapsed();
    let given = given.lock().unwrap().clone();
    assert_eq!(given.len(), 2, "{given:?}");
    assert_eq!(given[0], ("g1".to_string(), Duration::from_millis(1_300)));
    assert_eq!(given[1].0, "g2");
    assert!(given[1].1 <= Duration::from_millis(400), "{given:?}");
    assert!(
        took <= Duration::from_millis(1_300),
        "the call took {took:?}"
    );
}

/// An attempt that ended with no answer may be recorded, so none follows it
/// (M5 5.4, "not known"; the CTO's ruling of 2026-12-28): a refusal that says
/// its attempt recorded nothing is then true of the whole request. With most
/// of the request's time left, asked of its owner, of the owner a refusal
/// named, and of any.
#[tokio::test(start_paused = true)]
async fn no_attempt_follows_one_that_ended_without_an_answer() {
    for (placed, asked) in [
        (Some("g1"), &["g1"][..]),
        (Some("g0"), &["g0", "g1"][..]),
        (None, &[ANY][..]),
    ] {
        let heard = Heard::default();
        let bus = bus_over(Owners {
            heard: Arc::clone(&heard),
            answer: Box::new(|topic, owner, _| {
                Some(match owner {
                    "g0" => not_the_owner("g1", 6),
                    _ => Err(BusError::Timeout {
                        topic: topic.to_string(),
                        timeout_ms: 1,
                    }),
                })
            }),
        });
        let map = Arc::new(OwnerMap::new());
        let placed: Vec<_> = placed
            .map(|at| entry("lake", "control", at, 4))
            .into_iter()
            .collect();
        map.seed(&placed, 3);
        bus.route_by(map, items(&[])).unwrap();
        let ended = bus
            .call(WANTS, "t", Vec::new(), None, Some(Duration::from_secs(5)))
            .await;
        assert_eq!(owners_heard(&heard), asked);
        assert!(matches!(ended, Err(BusError::Timeout { .. })), "{ended:?}");
    }
}

/// Review b2-part2b F2 (M5 5.1, 5.3; M2 4.5): an account moved from P0,
/// g0's at 12, to P5, g1's at 8. Tokens compare within one partition alone:
/// g0's refusal names P5, and the request is served by g1 in its one
/// re-route, stamped P5's token; the next goes to g1 at once.
#[tokio::test]
async fn an_account_moved_to_another_groups_partition_is_followed_in_one_re_route() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| {
            Some(if owner == "g1" {
                answered()
            } else {
                not_the_owner_of("P5", "g1", 8)
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    seed_placed(&map, "bor", "ACC-1", "P0", "g0", 12);
    bus.route_by(Arc::clone(&map), items(&["ACC-1"])).unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    let at = |owner: &str, partition: &str, epoch| {
        let routed = vec![(partition.to_string(), epoch)];
        (ORDER.to_string(), owner.to_string(), routed)
    };
    assert_eq!(
        *heard.lock().unwrap(),
        vec![at("g0", "P0", 12), at("g1", "P5", 8), at("g1", "P5", 8)]
    );
    // P0's own entry is as it was: nothing was said of it.
    assert_eq!(map.item("bor", "P0").unwrap().token, Token::new(1, 12));
}

/// F2's ruling: the partition a refusal names is corrected upward only. A
/// lower token named for the account's new partition is not taken over the
/// map's own entry of it, whose owner is asked.
#[tokio::test]
async fn an_accounts_new_partition_is_asked_of_the_owner_the_map_holds_higher() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| {
            Some(if owner == "g2" {
                answered()
            } else {
                not_the_owner_of("P5", "g1", 8)
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    seed_placed(&map, "bor", "ACC-1", "P0", "g0", 12);
    map.seed(&[entry("bor", "P5", "g2", 9)], 3);
    bus.route_by(Arc::clone(&map), items(&["ACC-1"])).unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    assert_eq!(owners_heard(&heard), vec!["g0", "g2"]);
    assert_eq!(map.item("bor", "P5").unwrap().token, Token::new(1, 9));
}

/// F2's ruling: a second ownership refusal drops the account's entry, so
/// its next request looks it up -- `any`, until the map is served -- and is
/// never sent where two owners have refused it.
#[tokio::test]
async fn a_second_ownership_refusal_drops_the_accounts_entry() {
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(|_, owner, _| {
            Some(match owner {
                "g0" => not_the_owner_of("P5", "g1", 8),
                "g1" => not_the_owner_of("P5", "g1", 8),
                _ => answered(),
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    seed_placed(&map, "bor", "ACC-1", "P0", "g0", 12);
    bus.route_by(Arc::clone(&map), items(&["ACC-1"])).unwrap();
    bus.call(ORDER, "t", Vec::new(), None, None)
        .await
        .expect_err("refused twice");
    bus.call(ORDER, "t", Vec::new(), None, None).await.unwrap();
    assert_eq!(owners_heard(&heard), vec!["g0", "g1", ANY]);
}

/// T18 (M5 section 10): with one writer group, nothing is ever answered
/// "not the owner". The one group's writer serves `g0`, `r0` and `any` and
/// refuses any other address; every request row is asked through the map,
/// and every one-item row an owner answers goes to that owner, not `any`.
#[tokio::test]
async fn with_one_writer_group_nothing_is_ever_answered_not_the_owner() {
    let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&refused);
    let heard = Heard::default();
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, _| {
            Some(if ["g0", "r0", ANY].contains(&owner) {
                answered()
            } else {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                not_the_owner("g0", 1)
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    let stores: std::collections::BTreeSet<&str> = crate::bus_tables::REQUESTS
        .iter()
        .filter_map(|request| request.queue_group)
        .collect();
    for store in &stores {
        map.seed(
            &[
                entry(store, "control", "g0", 1),
                entry(store, "P0", "g0", 1),
                entry(store, "sidecar-a", "g0", 1),
            ],
            3,
        );
        seed_placed(&map, store, "ACC-1", "P0", "g0", 1);
    }
    bus.route_by(
        Arc::clone(&map),
        Arc::new(
            |topic: &str, _: &Envelope| match crate::routing::row(topic).map(|row| row.key) {
                Some(crate::routing::Key::SenderInstance) => vec!["sidecar-a".to_string()],
                Some(crate::routing::Key::SeveralItems | crate::routing::Key::Field(_)) => {
                    vec!["P0".to_string()]
                }
                _ => vec!["ACC-1".to_string()],
            },
        ),
    )
    .unwrap();
    for request in crate::bus_tables::REQUESTS.iter() {
        bus.call(request.topic, "t", Vec::new(), None, None)
            .await
            .unwrap_or_else(|failed| panic!("{}: {failed:?}", request.name));
    }
    assert_eq!(refused.load(std::sync::atomic::Ordering::SeqCst), 0);
    for (topic, owner, _) in heard.lock().unwrap().iter() {
        let row = crate::routing::row(topic).unwrap();
        if row.key.form() == crate::routing::Form::OneItem
            && row.answerer != crate::routing::Answerer::Any
        {
            assert_ne!(owner, ANY, "{topic} was addressed any");
        }
    }
}

#[test]
fn a_routed_token_replaces_the_one_its_item_held_and_keeps_the_others() {
    let envelope = Envelope {
        meta: Some(MessageMeta {
            routed_tokens: vec![Token::new(1, 1).routed("a"), Token::new(1, 1).routed("b")],
            ..Default::default()
        }),
        ..Default::default()
    };
    let to = Address {
        owner: "g1".into(),
        routed: Some(Token::new(2, 7).routed("a")),
    };
    let sent = stamped(&envelope, &to, 0, Duration::ZERO);
    let tokens: Vec<(String, u32, u64)> = sent
        .meta
        .unwrap()
        .routed_tokens
        .into_iter()
        .map(|token| (token.item, token.generation, token.epoch))
        .collect();
    assert_eq!(tokens, vec![("b".into(), 1, 1), ("a".into(), 2, 7)]);
}

/// M5 5.3, "Never: a member passing the request to another": a write
/// addressed to this member's own owner value is answered by its handler,
/// though the request names another group's item; the same write addressed
/// `any` is still handed on until the hand-on is deleted.
#[test]
fn a_write_addressed_to_an_owner_value_is_never_handed_on() {
    let bus = bus_over(Owners {
        heard: Heard::default(),
        answer: Box::new(|_, _, _| None),
    });
    let write = "platform.lake.command.record-prices";
    bus.hand_writes_on(0, move |topic| topic == write);
    bus.route_writes_by(|_, _| Some(1));
    bus.serve(write, |_| {
        assert_eq!(routing::asked::now().unwrap().owner, "g0");
        crate::owners::hand_to(1);
        Err(routing::asked::not_the_owner("its range is another's"))
    });
    let handler = Arc::clone(&bus.handlers.read().unwrap()[write]);
    let answered = routing::asked::addressed("g0", handler)(Envelope::default());
    assert!(routing::is_ownership_refusal(&answered.unwrap_err()));
    assert_eq!(crate::owners::take_hand_to(), None);
}

/// The handler a bus offers the broker for each topic, on `any`.
#[derive(Default)]
struct OnAny(Mutex<HashMap<String, Handler>>);

impl Backend for OnAny {
    fn publish(&self, _: &str, _: Envelope) -> Result<u64, BusError> {
        Ok(0)
    }
    fn subscribe(&self, pattern: &str) -> Subscription {
        crate::MemoryBackend::new().subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, _: &str) -> Subscription {
        self.subscribe(pattern)
    }
    fn dropped(&self) -> u64 {
        0
    }
    fn serve(&self, topic: &str, _: &str, handler: Handler) {
        self.0.lock().unwrap().insert(topic.to_string(), handler);
    }
}

/// M5 5.3: a request the broker delivered on `any` is told apart from an act
/// this process makes itself, by the same handler. A write whose member hands
/// on what it does not own is answered as before while that hand-on stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_the_broker_delivers_on_any_is_no_act_of_this_process() {
    let broker = Arc::new(OnAny::default());
    let bus = Bus::single("bor", broker.clone(), Arc::new(ManualClock::at(1)));
    let topic = "platform.book.command.record-order";
    bus.serve(topic, |_| {
        assert_eq!(routing::asked::now(), None, "routed by no map");
        Ok((routing::asked::delivered().to_string(), Vec::new()))
    });
    let on_any = || {
        let handler = Arc::clone(&broker.0.lock().unwrap()[topic]);
        std::thread::spawn(move || {
            let answered = handler(Envelope::default()).unwrap().0;
            assert!(!routing::asked::delivered(), "kept past its answer");
            answered
        })
        .join()
        .unwrap()
    };
    assert_eq!(on_any(), "true");
    let own = bus.call(topic, "Q", vec![], None, None).await.unwrap();
    assert_eq!(own.0, "false", "an act of this process's own");
    bus.hand_writes_on(0, move |asked| asked == topic);
    assert_eq!(on_any(), "false", "the hand-on still answers it");
}

/// What is offered to each owner value, and left: `+<topic> <owner>`,
/// `-<owner>`.
#[derive(Default)]
struct Offered(std::sync::Mutex<Vec<String>>);

impl Offered {
    fn taken(&self) -> Vec<String> {
        let mut said = std::mem::take(&mut *self.0.lock().unwrap());
        said.sort();
        said
    }
}

impl Backend for Offered {
    fn publish(&self, _: &str, _: Envelope) -> Result<u64, BusError> {
        Ok(0)
    }
    fn subscribe(&self, pattern: &str) -> Subscription {
        crate::MemoryBackend::new().subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, _: &str) -> Subscription {
        self.subscribe(pattern)
    }
    fn request<'a>(&'a self, topic: &'a str, _: Envelope, _: Duration) -> Answer<'a> {
        Box::pin(async move { Err(BusError::NoHandler(topic.to_string())) })
    }
    fn serve_owner(&self, topic: &str, _: &str, owner: &str, _: crate::backend::Handler) {
        self.0.lock().unwrap().push(format!("+{topic} {owner}"));
    }
    fn leave_owner(&self, owner: &str) {
        self.0.lock().unwrap().push(format!("-{owner}"));
    }
    fn withdraw(&self, what: crate::backend::Withdrawn) {
        let mut said = self.0.lock().unwrap();
        let left = [PRICES, ORDER].into_iter().filter(|t| (what.topics)(t));
        said.extend(left.map(|topic| format!("-{topic}")));
        said.extend(what.shared_work.then(|| "-shared work".to_string()));
    }
    fn dropped(&self) -> u64 {
        0
    }
}

/// M5 4.2: a writer answers every topic it serves at `g<n>`, and at `r<n>`
/// the rows the contract gives to readers; a topic registered after it said
/// so is offered to both as one registered before, until they are left.
#[test]
fn a_topic_served_after_its_owner_value_is_offered_to_it_until_it_is_left() {
    let offered = Arc::new(Offered::default());
    let bus = Bus::single(
        "lake",
        Arc::clone(&offered) as Arc<dyn Backend>,
        Arc::new(ManualClock::at(0)),
    );
    let answer = |_: Envelope| Ok(("ok".to_string(), Vec::new()));
    bus.serve(WANTS, answer);
    bus.serve_as_writer_of(1).unwrap();
    assert_eq!(offered.taken(), vec![format!("+{WANTS} g1")]);
    bus.serve(PRICES, answer);
    bus.serve_delivered(ORDER, answer, Arc::default());
    // No request row: it takes no tail, so no owner value.
    bus.serve("platform.test.event.happened", answer);
    assert_eq!(
        offered.taken(),
        vec![
            format!("+{ORDER} g1"),
            format!("+{PRICES} g1"),
            format!("+{PRICES} r1")
        ]
    );
    bus.leave_owners();
    assert_eq!(offered.taken(), vec!["-g1", "-r1"]);
    bus.serve(SPLIT, answer);
    bus.leave_owners();
    assert_eq!(offered.taken(), Vec::<String>::new());
}

/// A writer that hands no write on, told to stop, leaves its reads and its
/// shared work to the members that serve them (stage T's review, finding
/// 3), and goes on answering each write itself.
#[test]
fn a_writer_that_hands_nothing_on_leaves_its_reads_and_shared_work_when_it_stops() {
    let offered = Arc::new(Offered::default());
    let bus = Bus::single(
        "bor",
        Arc::clone(&offered) as Arc<dyn Backend>,
        Arc::new(ManualClock::at(0)),
    );
    bus.serve(ORDER, |_| Err("refused as fenced".into()));
    assert!(!bus.stop_writing_here(|topic| topic == PRICES));
    assert_eq!(
        offered.taken(),
        [format!("-{PRICES}"), "-shared work".to_string()]
    );
    assert!(!bus.writes_nothing_here(), "no write is handed on");
    let write = Arc::clone(&bus.handlers.read().unwrap()[ORDER]);
    assert_eq!(write(Envelope::default()).unwrap_err(), "refused as fenced");
}
