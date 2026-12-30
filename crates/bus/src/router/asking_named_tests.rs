//! A request whose asker names its owner ([`Bus::call_named`]): what one of
//! a store's writers asks another for.

use super::*;

const MOVE: &str = "platform.book.command.move-account";

/// The facts of `item`'s owner as the ownership record names it.
fn named(item: &str, segment: &str, epoch: u64) -> OwnershipFacts {
    OwnershipFacts {
        item: item.into(),
        owner_segment: segment.into(),
        owner_generation: 1,
        owner_epoch: epoch,
        ..Default::default()
    }
}

/// A move of ACC-1 asked of `to`, over `bus`, and the owners asked by what
/// tokens.
async fn asked_of(
    bus: &Bus,
    heard: &Heard,
    to: &OwnershipFacts,
) -> (Vec<(String, Vec<(String, u64)>)>, Result<(), BusError>) {
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: "ACC-1".into(),
        target_partition: "P1".into(),
        ..Default::default()
    };
    let stamp = crate::Stamp {
        acting_for_subject: "person-1".into(),
        ..Default::default()
    };
    let answered = bus
        .call_named(
            MOVE,
            to,
            "meridian.v1.MoveAccountRequest",
            prost::Message::encode_to_vec(&request),
            Some(Duration::from_secs(5)),
            &stamp,
        )
        .await;
    let owners = heard.lock().unwrap();
    let owners = owners.iter().map(|(_, to, by)| (to.clone(), by.clone()));
    (owners.collect(), answered.map(|_| ()))
}

fn at(owner: &str, epoch: u64) -> (String, Vec<(String, u64)>) {
    (owner.into(), vec![("P1".into(), epoch)])
}

/// It starts from the owner named, by its token and for the person given,
/// though the map still holds the account where it was; a refusal naming
/// another owner is followed once, and the second is the answer.
#[tokio::test]
async fn a_named_owner_is_asked_first_whatever_the_map_holds_and_re_routed_once() {
    let heard = Heard::default();
    let people = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&people);
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, owner, envelope| {
            let meta = envelope.meta.clone().unwrap();
            seen.lock().unwrap().push(meta.acting_for_subject);
            assert!(meta.deadline_ns > meta.published_at_ns);
            Some(match owner {
                "g1" => not_the_owner_of("P1", "g2", 6),
                "g2" => not_the_owner_of("P1", "g3", 7),
                other => panic!("asked of {other}"),
            })
        }),
    });
    let map = Arc::new(OwnerMap::new());
    seed_placed(&map, "bor", "ACC-1", "P0", "g0", 9);
    bus.route_by(Arc::clone(&map), items(&["ACC-1"])).unwrap();
    let (owners, answered) = asked_of(&bus, &heard, &named("P1", "g1", 5)).await;
    assert_eq!(owners, [at("g1", 5), at("g2", 6)]);
    let refused = answered.unwrap_err().to_string();
    assert!(refused.contains("not the owner"), "{refused}");
    assert_eq!(*people.lock().unwrap(), ["person-1", "person-1"]);
}

/// Where the map holds a newer owner than the one named, that one is asked;
/// and with no map at all, as in a store with no record, the one named is.
#[tokio::test]
async fn a_newer_owner_the_map_holds_is_asked_and_with_no_map_the_one_named() {
    for (mapped, asked) in [(true, at("g2", 8)), (false, at("g1", 5))] {
        let heard = Heard::default();
        let bus = bus_over(Owners {
            heard: Arc::clone(&heard),
            answer: Box::new(|_, _, _| Some(answered())),
        });
        if mapped {
            let map = Arc::new(OwnerMap::new());
            map.seed(&[entry("bor", "P1", "g2", 8)], 3);
            bus.route_by(map, items(&["ACC-1"])).unwrap();
        }
        let (owners, answered) = asked_of(&bus, &heard, &named("P1", "g1", 5)).await;
        answered.unwrap();
        assert_eq!(owners, [asked], "mapped: {mapped}");
    }
}

/// Held while nobody serves the owner named, inside its caller's time, and
/// never sent to `any`.
#[tokio::test]
async fn a_named_owner_nobody_serves_yet_is_held_and_never_asked_of_any() {
    let heard = Heard::default();
    let tries = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let bus = bus_over(Owners {
        heard: Arc::clone(&heard),
        answer: Box::new(move |_, _, _| {
            let tried = tries.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (tried >= 2).then(answered)
        }),
    });
    let (owners, answered) = asked_of(&bus, &heard, &named("P1", "g1", 5)).await;
    answered.unwrap();
    assert_eq!(owners, [at("g1", 5), at("g1", 5), at("g1", 5)]);
}
