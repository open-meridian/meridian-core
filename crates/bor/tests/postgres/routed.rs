//! What the book answers a command routed to its writer group (M5 5.3), over
//! two writer groups and a database each, the record wired.

use super::*;
use meridian_bor::store::StoreError;
use meridian_bus::routing::asked::{self, Asked, OwnershipFacts};
use meridian_bus::routing::Token;

/// `account` acted on by `book` as a command addressed `owner`, its account
/// routed by `routed`: what the bus would carry back where it was refused.
fn asked_of(
    book: &meridian_bor::spread::Spread,
    owner: &str,
    account: &str,
    routed: Token,
) -> Result<(), String> {
    asked::within(Asked::new(owner, &[routed.routed(account)]), || {
        seats::act_once(book, account)
            .map(drop)
            .map_err(|failed: StoreError| failed.on_the_bus())
    })
}

fn facts_of(refused: &str) -> OwnershipFacts {
    assert!(
        meridian_bus::routing::is_ownership_refusal(refused),
        "{refused}"
    );
    assert!(refused.contains("not the owner"), "{refused}");
    match meridian_bus::refusal_facts(refused).and_then(|facts| facts.kind) {
        Some(meridian_pb::v1::refusal_facts::Kind::Ownership(facts)) => facts,
        other => panic!("no ownership facts: {other:?} in {refused}"),
    }
}

/// Its writer serves a command routed at its own token and below it; the
/// other group's member answers "not the owner", naming the owner and the
/// token the record holds; and one routed above the writer's own token,
/// which the record does not name, is not served by it either.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_command_is_served_by_its_owner_alone() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-OWNER", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let row = moved_in::row_of(&h, &partition);
        let own = Token::new(row.token.generation, row.token.epoch);
        asked_of(&h.zero.1, "g0", &account, own).expect("served at its own token");
        asked_of(
            &h.zero.1,
            "g0",
            &account,
            Token::new(own.generation, own.epoch - 1),
        )
        .expect("served by a map behind the owner's token");

        let missed = facts_of(&asked_of(&h.one.1, "g1", &account, own).unwrap_err());
        assert_eq!(missed.owner_segment, "g0");
        assert_eq!(
            (missed.owner_generation, missed.owner_epoch),
            (own.generation, own.epoch)
        );
        assert_eq!((missed.held_generation, missed.held_epoch), (0, 0));

        let above = Token::new(own.generation, own.epoch + 100);
        let behind = facts_of(&asked_of(&h.zero.1, "g0", &account, above).unwrap_err());
        assert_eq!(behind.held_epoch, own.epoch);
    });
    blocking(move || drop(h));
}

/// A partition moved to the other group: the writer it left answers "not
/// the owner", naming the target and the switch's token.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_routed_to_the_group_its_partition_left_names_the_target() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-MOVED", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let before = moved_in::row_of(&h, &partition).token;
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        let after = moved_in::row_of(&h, &partition).token;
        assert!(after > before, "{after:?} {before:?}");
        let routed = Token::new(before.generation, before.epoch);
        let missed = facts_of(&asked_of(&h.zero.1, "g0", &account, routed).unwrap_err());
        assert_eq!(missed.owner_segment, "g1");
        assert_eq!(
            (missed.owner_generation, missed.owner_epoch),
            (after.generation, after.epoch)
        );
    });
    blocking(move || drop(h));
}

/// `account`'s move to `to`, asked of group `group`'s member as a request
/// addressed its owner value, the account routed by `routed`.
fn moved_as(
    h: &TwoDatabases,
    group: u32,
    account: &str,
    to: &str,
    routed: Token,
) -> Result<meridian_domain::v1::AccountMoved, String> {
    let (bus, book) = if group == 0 { &h.zero } else { &h.one };
    let now = bus.clock().now_ns();
    let ctx = meridian_bor::decide::Context {
        acting_for: PERSON.into(),
        message_id: unique("move-routed"),
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    };
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "to the other writer group".into(),
        idempotency_key: String::new(),
    };
    asked::within(
        Asked::new(&format!("g{group}"), &[routed.routed(account)]),
        || {
            meridian_bor::moves::move_account(bus, book.as_ref(), &ctx, &request)
                .map_err(|failed| failed.on_the_bus())
        },
    )
}

/// M5 5.2 and 5.3: an account's move into the other group's partition. The
/// member that is not its account's owner answers "not the owner" and
/// closes nothing; the owner closes it and, the account having left its
/// partition, answers "not the owner" naming the new partition's; asked
/// there again, it is opened. Nothing is handed on.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_move_of_an_account_is_closed_by_its_owner_and_opened_by_the_next() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-2B-MOVE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let token = |partition: &str| {
            let held = moved_in::row_of(&h, partition).token;
            Token::new(held.generation, held.epoch)
        };
        let (left, entered) = (token(&from), token(&to));
        let handed = h.broker.handed.load(Ordering::SeqCst);
        let entries = h.zero.1.journal(&account).unwrap().len();

        let missed = facts_of(&moved_as(&h, 1, &account, &to, left).unwrap_err());
        assert_eq!(missed.owner_segment, "g0");
        assert_eq!(h.zero.1.journal(&account).unwrap().len(), entries);

        let closed = moved_as(&h, 0, &account, &to, left).unwrap_err();
        assert!(closed.contains(&to), "names where it went: {closed}");
        let closed = facts_of(&closed);
        assert_eq!(closed.item, account);
        assert_eq!(closed.owner_segment, "g1");
        assert_eq!(
            (closed.owner_generation, closed.owner_epoch),
            (entered.generation, entered.epoch)
        );

        let opened = moved_as(&h, 1, &account, &to, entered).expect("opened by its new owner");
        assert!(opened.opening_sequence > 0, "{opened:?}");
        assert_eq!(h.broker.handed.load(Ordering::SeqCst), handed);
    });
    blocking(move || drop(h));
}

/// The handlers a bus serves, for a test to ask as the broker delivers.
#[derive(Default)]
struct Served {
    inner: MemoryBackend,
    offered: std::sync::Mutex<std::collections::BTreeMap<String, meridian_bus::Handler>>,
}

impl meridian_bus::Backend for Served {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, meridian_bus::BusError> {
        self.inner.publish(topic, envelope)
    }

    fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
        self.inner.subscribe(pattern)
    }

    fn subscribe_shared(&self, pattern: &str, group: &str) -> meridian_bus::Subscription {
        self.inner.subscribe_shared(pattern, group)
    }

    fn dropped(&self) -> u64 {
        self.inner.dropped()
    }

    fn serve(&self, topic: &str, _: &str, handler: meridian_bus::Handler) {
        let mut offered = self.offered.lock().unwrap();
        offered.insert(topic.to_string(), handler);
    }
}

/// A partition's move addressed to a member that does not hold the control
/// partition is "not the owner" with the facts, naming group 0, and never
/// handed on (M5 5.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_partition_move_is_not_the_owner_at_a_member_without_control() {
    use meridian_bor::partition_moves::{serve_opens, MOVE_PARTITION};
    let h = blocking(two_databases);
    let served = Arc::new(Served::default());
    let bus = Arc::new(Bus::single(
        "bor-routed-test",
        served.clone(),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve_opens(
        &bus,
        (0..h.urls.len() as u32)
            .map(|d| h.one.1.database(d).clone())
            .collect(),
    );
    let handler = served.offered.lock().unwrap()[MOVE_PARTITION].clone();
    let envelope = Envelope {
        payload_type: "meridian.v1.MoveBookPartitionRequest".into(),
        payload: MoveBookPartitionRequest {
            partition: partition_of(0, 0),
            target_group: 1,
            reason: "asked of group 1's member".into(),
        }
        .encode_to_vec(),
        ..Default::default()
    };
    blocking(|| {
        let refused = asked::within(Asked::new("g1", &[]), || handler(envelope)).unwrap_err();
        let missed = facts_of(&refused);
        assert_eq!(missed.owner_segment, "g0");
        assert_eq!((missed.held_generation, missed.held_epoch), (0, 0));
    });
    blocking(move || drop(h));
}
