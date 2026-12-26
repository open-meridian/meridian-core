//! What the book answers a command routed to its writer group (M5 5.3), over
//! two writer groups and a database each, the record wired.

#[path = "routed/deposed.rs"]
mod deposed;
#[path = "routed/each_account.rs"]
mod each_account;
#[path = "routed/open_asked.rs"]
mod open_asked;

use super::*;
use meridian_bor::spread::Spread;
use meridian_bor::store::StoreError;
use meridian_bus::routing::asked::{self, Asked, OwnershipFacts};
use meridian_bus::routing::{self, Heard, Next, OwnerMap, Retry, Token};

/// `account` acted on by `book` as a command addressed `owner`, routed by
/// `routed`, the token its asker's map holds for the partition it holds the
/// account in: what the bus would carry back where it was refused.
fn asked_of(
    book: &Spread,
    owner: &str,
    (partition, account): (&str, &str),
    routed: Token,
) -> Result<(), String> {
    asked::within(Asked::new(owner, &[routed.routed(partition)]), || {
        acted(book, account)
    })
}

/// `account` acted on by `book`, as the bus would carry it.
fn acted(book: &Spread, account: &str) -> Result<(), String> {
    seats::act_once(book, account).map_err(|failed: StoreError| failed.on_the_bus())
}

/// The token `h`'s record holds for `partition`.
fn token_of(h: &TwoDatabases, partition: &str) -> Token {
    let held = moved_in::row_of(h, partition).token;
    Token::new(held.generation, held.epoch)
}

/// A map holding `account` in `partition`, owned as `h`'s record says.
fn mapped(h: &TwoDatabases, account: &str, partition: &str) -> OwnerMap {
    let map = OwnerMap::new();
    let (group, token) = (
        moved_in::row_of(h, partition).writer_group,
        token_of(h, partition),
    );
    map.correct("bor", partition, &routing::writer(group), token, 1);
    map.seed_account("bor", account, partition);
    map
}

/// A command for `account` asked as an asker's bus asks it (M5 5.2, 5.4):
/// where `map` says, re-routed once by a refusal's facts, `answer` answering
/// as each owner's member. The owner values asked, and the answer.
fn asked_by<R>(
    map: &OwnerMap,
    account: &str,
    answer: impl Fn(&str) -> Result<R, String>,
) -> (Vec<String>, Result<R, String>) {
    let row = routing::row("platform.book.command.record-order").unwrap();
    let mut sent = routing::address(map, &row, account, true);
    let (mut retry, mut owners) = (Retry::default(), Vec::new());
    loop {
        owners.push(sent.owner.clone());
        let routed: Vec<_> = sent.routed.iter().cloned().collect();
        let answered = asked::within(Asked::new(&sent.owner, &routed), || answer(&sent.owner));
        let heard = match &answered {
            Err(refused) if routing::is_ownership_refusal(refused) => {
                Heard::Ownership(Some(facts_in(refused)))
            }
            _ => Heard::Final,
        };
        match retry.after(&heard, map, &row, account, true, &sent) {
            Next::Send(to) | Next::ReadFirst(to) => sent = to,
            _ => return (owners, answered),
        }
    }
}

/// `h`'s member that `owner` addresses.
fn addressed<'a>(h: &'a TwoDatabases, owner: &str) -> &'a (Arc<Bus>, Arc<Spread>) {
    match owner {
        "g0" => &h.zero,
        "g1" => &h.one,
        other => panic!("nobody serves {other}"),
    }
}

fn facts_of(refused: &str) -> OwnershipFacts {
    assert!(
        meridian_bus::routing::is_ownership_refusal(refused),
        "{refused}"
    );
    assert!(refused.contains("not the owner"), "{refused}");
    facts_in(refused)
}

/// The ownership facts `refused` carries, "not the owner" or "fenced".
fn facts_in(refused: &str) -> OwnershipFacts {
    match meridian_bus::refusal_facts(refused).and_then(|facts| facts.kind) {
        Some(meridian_pb::v1::refusal_facts::Kind::Ownership(facts)) => facts,
        other => panic!("no ownership facts: {other:?} in {refused}"),
    }
}

/// `refused` is a hold that ended first (M5 5.5): UNAVAILABLE, to be asked
/// again in a second, never "not the owner" and never OVERLOADED.
fn hold_ended(refused: &str) {
    assert!(!routing::is_ownership_refusal(refused), "{refused}");
    let status = meridian_bus::read_refusal_status(refused).map(|(status, _, _)| status);
    assert_eq!(
        status,
        Some(meridian_bus::RefusalStatus::Unavailable),
        "{refused}"
    );
    assert_eq!(
        meridian_bus::refusal_retry_after(refused),
        Some(1),
        "{refused}"
    );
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
        asked_of(&h.zero.1, "g0", (&partition, &account), own).expect("served at its own token");
        asked_of(
            &h.zero.1,
            "g0",
            (&partition, &account),
            Token::new(own.generation, own.epoch - 1),
        )
        .expect("served by a map behind the owner's token");

        let missed = facts_of(&asked_of(&h.one.1, "g1", (&partition, &account), own).unwrap_err());
        assert_eq!(missed.owner_segment, "g0");
        assert_eq!(
            (missed.owner_generation, missed.owner_epoch),
            (own.generation, own.epoch)
        );
        assert_eq!((missed.held_generation, missed.held_epoch), (0, 0));

        let above = Token::new(own.generation, own.epoch + 100);
        let behind =
            facts_of(&asked_of(&h.zero.1, "g0", (&partition, &account), above).unwrap_err());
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
        let missed =
            facts_of(&asked_of(&h.zero.1, "g0", (&partition, &account), routed).unwrap_err());
        assert_eq!(missed.owner_segment, "g1");
        assert_eq!(
            (missed.owner_generation, missed.owner_epoch),
            (after.generation, after.epoch)
        );
    });
    blocking(move || drop(h));
}

/// `account`'s move to `to`, answered by `h`'s member that `owner`
/// addresses, as the bus would carry it.
fn moved_at(
    h: &TwoDatabases,
    owner: &str,
    account: &str,
    to: &str,
) -> Result<meridian_domain::v1::AccountMoved, String> {
    let (bus, book) = addressed(h, owner);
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
    meridian_bor::moves::move_account(bus, book.as_ref(), &ctx, &request)
        .map_err(|failed| failed.on_the_bus())
}

/// M5 5.2 and 5.3: an account's move into the other group's partition,
/// `to`, from `from`, group 0's, each asked as an asker's bus asks it. The
/// member that is not its account's owner answers "not the owner" and
/// closes nothing. The owner closes it and asks the new partition's writer
/// for the open (CTO batch 1226c, Q1): one call, answered with the open,
/// the account written where it went. The router hands nothing on for an
/// addressed request, so before this the owner answered that its open was
/// owed and nobody asked again (CI 51900842543: the account stayed closed
/// until the sweep, its partition moved meanwhile). Asked again, it is
/// answered as it opened, and nothing more is entered.
fn closed_by_its_owner_and_opened_by_the_next(
    h: &TwoDatabases,
    account: &str,
    from: &str,
    to: &str,
) {
    let map = mapped(h, account, from);
    let entries = || h.zero.1.journal(account).unwrap().len();
    let handed = h.broker.handed.load(Ordering::SeqCst);
    let before = entries();
    let missed = asked::within(Asked::new("g1", &[token_of(h, from).routed(from)]), || {
        moved_at(h, "g1", account, to)
    });
    let missed = facts_of(&missed.unwrap_err());
    assert_eq!(
        (missed.item.as_str(), missed.owner_segment.as_str()),
        (from, "g0")
    );
    assert_eq!(entries(), before);

    let (owners, opened) = asked_by(&map, account, |owner| moved_at(h, owner, account, to));
    let opened = opened.expect("closed by its owner and opened by the next, in the one call");
    assert_eq!(owners, ["g0"], "one call");
    assert!(opened.opening_sequence > 0, "{opened:?}");
    assert!(placing::opened_in(h, account, to), "open at its answer");
    assert_eq!(
        h.broker.handed.load(Ordering::SeqCst),
        handed + 1,
        "the open, asked of the new partition's writer once"
    );
    acted(&h.one.1, account).expect("written where it went");

    let held = h.one.1.journal(account).unwrap().len();
    let (_, again) = asked_by(&map, account, |owner| moved_at(h, owner, account, to));
    let again = again.expect("asked again, answered as it opened");
    assert_eq!(again.opening_sequence, opened.opening_sequence);
    assert_eq!(h.one.1.journal(account).unwrap().len(), held, "opened once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_move_of_an_account_is_closed_by_its_owner_and_opened_by_the_next() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-2B-MOVE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| closed_by_its_owner_and_opened_by_the_next(&h, &account, &from, &to));
    blocking(move || drop(h));
}

/// The same where the partition it enters is held at a lower token than the
/// one it leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_move_into_a_partition_at_a_lower_token_is_opened_by_its_owner() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 1), partition_of(1, 0));
    let account = moved_into_zero(&h, "ACC-2B-LOWER", &from, &to).await;
    blocking(|| closed_by_its_owner_and_opened_by_the_next(&h, &account, &from, &to));
    blocking(move || drop(h));
}

/// An account in `partition`, group 1's, which then moves into group 0: its
/// token is above `below`'s.
async fn moved_into_zero(h: &TwoDatabases, tag: &str, partition: &str, below: &str) -> String {
    let account = accounts_in(tag, partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let (ended, _) = moved_in::moved_counting_opens(h, partition, 0);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        assert!(token_of(h, partition) > token_of(h, below));
    });
    account
}

/// Review b2-part2b F2 (M5 5.1, 5.3): an account moved from a partition at
/// a higher token into one its writer holds at a lower: tokens compare
/// within one partition, so its owner serves it, refusing nothing. Before,
/// the token of the partition it left was compared with the one it is in,
/// and its owner answered "not the owner" of its own item for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_moved_to_a_partition_at_a_lower_token_is_served_by_its_group() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 1), partition_of(0, 0));
    let account = moved_into_zero(&h, "ACC-2B-WITHIN", &from, &to).await;
    let map = blocking(|| mapped(&h, &account, &from));
    placing::moved_by_request(&h, 0, &account, &to)
        .await
        .expect("moved within group 0");
    blocking(|| {
        let (owners, served) = asked_by(&map, &account, |owner| {
            acted(&addressed(&h, owner).1, &account)
        });
        served.expect("served by its owner");
        assert_eq!(owners, ["g0"], "refused nothing");
    });
    blocking(move || drop(h));
}

/// The same across writer groups: the owner it left names the partition it
/// is in, and the asker follows it there in its one re-route, whatever
/// token the partition it left was held at.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_moved_to_another_groups_partition_at_a_lower_token_is_followed() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 1), partition_of(1, 0));
    let account = moved_into_zero(&h, "ACC-2B-ACROSS", &from, &to).await;
    let map = blocking(|| mapped(&h, &account, &from));
    placing::moved_by_request(&h, 0, &account, &to)
        .await
        .expect("moved to group 1");
    blocking(|| {
        for asked in [vec!["g0", "g1"], vec!["g1"]] {
            let (owners, served) = asked_by(&map, &account, |owner| {
                acted(&addressed(&h, owner).1, &account)
            });
            served.expect("served by its new owner");
            assert_eq!(owners, asked);
        }
    });
    blocking(move || drop(h));
}

/// Review b2-part2b F1 (M5 5.3, "the record names it as the item's owner
/// and its head is not open yet"; M2 4.2 step 5): a move's target whose own
/// view still names the source serves the command routed to it by the
/// record's word, opening the head the switch left let go. Before, the
/// stale view refused it "not the owner", naming the target itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_target_whose_view_names_the_source_serves_by_the_record() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-VIEW", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        // Its look at the owners before the move, as its sweep makes it.
        assert!(h.one.1.database(1).read_owner(&partition).unwrap());
        points::arm(
            "book.switch.between",
            &partition,
            Arc::new(|_| Err("its mover stopped after the switch".into())),
        );
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
        points::disarm("book.switch.between", &partition);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        assert!(heads_of(&h.urls, &partition)[1].let_go, "not opened yet");
        let view = h.one.1.database(1).groups().assigned(&partition);
        assert_eq!(view, Some(0), "its view names the source");
        asked_of(
            &h.one.1,
            "g1",
            (&partition, &account),
            token_of(&h, &partition),
        )
        .expect("served by the target");
    });
    blocking(move || drop(h));
}

/// Review b2-part2b F11 (M5 5.5, the source serves until the let-go): the
/// source of a move that has not learnt the token its partition was moved
/// in under holds the command until the switch, and never says "not the
/// owner" of its own partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_source_that_has_not_learnt_its_token_holds_the_command_until_the_switch() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-SOURCE", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        // Opened by group 1's seat in another process: this member holds
        // its seat's token for it alone.
        let urls: Vec<&str> = h.urls.iter().map(|url| &**url).collect();
        moved_in::opened_by_its_writer(&urls, &h.record, &partition);
        let moved_in_at = token_of(&h, &partition);
        let said: Arc<std::sync::Mutex<Vec<Result<(), String>>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (one, said) = (h.one.1.clone(), Arc::clone(&said));
            let (partition, account) = (partition.clone(), account.clone());
            Arc::new(move |_| {
                let (one, partition, account) = (one.clone(), partition.clone(), account.clone());
                let answered = std::thread::spawn(move || {
                    asked_briefly(&one, "g1", (&partition, &account), moved_in_at)
                });
                said.lock().unwrap().push(answered.join().unwrap());
                Ok(())
            })
        });
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 0);
        points::disarm("book.switch.committed", &partition);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        let said = said.lock().unwrap();
        assert_eq!(said.len(), 1, "asked once, let go: {said:?}");
        let held = said[0].as_ref().unwrap_err();
        hold_ended(held);
        assert!(!meridian_changes::fenced_seen(), "its seat is its own");
    });
    blocking(move || drop(h));
}

/// Review b2-part2b F5 (M2 3.4; M5 5.5; DL 2026-12-21): the writer that
/// reads in the record that its own seat is another member's answers "not
/// the owner", as 5.3 says of a routed token above its own, and steps down,
/// as one refused at the head does. Before, it kept its seat's place until
/// its epoch watch ended it, and could refuse both of a request's attempts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_writer_that_reads_its_seat_is_anothers_steps_down() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-SEAT", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        moved_in::next_member(&h, 0)
            .takes()
            .expect("group 0's seat taken");
        assert!(!meridian_changes::fenced_seen(), "nothing refused yet");
        let owner = token_of(&h, &partition);
        facts_of(&asked_of(&h.zero.1, "g0", (&partition, &account), owner).unwrap_err());
        assert!(meridian_changes::fenced_seen(), "told to step down");
    });
    blocking(move || drop(h));
}

/// Review b2-part2b F10: a request whose first attempt was refused about
/// one partition and whose next is refused about another carries the facts
/// of the refusal it is answered with, never the first's.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refusal_carries_its_own_facts_never_an_earlier_attempts() {
    let h = blocking(two_databases);
    let (own, theirs) = (partition_of(0, 0), partition_of(1, 0));
    let held = accounts_in("ACC-2B-OWN", &own, 1, &h.zero.0, h.zero.1.as_ref()).await;
    let other = accounts_in("ACC-2B-THEIRS", &theirs, 1, &h.one.0, h.one.1.as_ref()).await;
    blocking(|| {
        moved_in::next_member(&h, 0)
            .takes()
            .expect("group 0's seat taken");
        let (first, second) = asked::within(Asked::new("g0", &[]), || {
            (acted(&h.zero.1, &other[0]), acted(&h.zero.1, &held[0]))
        });
        assert_eq!(facts_of(&first.unwrap_err()).item, theirs);
        let second = second.unwrap_err();
        assert!(second.contains("fenced:"), "{second}");
        assert_eq!(facts_in(&second).item, own);
    });
    blocking(move || drop(h));
}

/// Review b2-part2b F12 (T18): a member that has adopted no epoch yet
/// adopts it before it says what it holds, as the lake's does.
#[test]
fn a_member_that_has_adopted_no_epoch_yet_is_the_owner_with_one_group() {
    let (url, _migrated) = isolated();
    let store = PostgresStore::connect(&url, 2).unwrap();
    asked::within(Asked::new("g0", &[]), || {
        Store::answers_as_routed(&store, "P0").expect("its one writer's")
    });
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

/// [`asked_of`], its caller waiting a second: a hold is over by then.
fn asked_briefly(
    book: &Spread,
    owner: &str,
    account: (&str, &str),
    routed: Token,
) -> Result<(), String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    meridian_bus::read_after::within_deadline(Some(deadline), || {
        asked_of(book, owner, account, routed)
    })
}

/// M5 5.3, a move's rows: let go and not switched yet, the command is held,
/// never "not the owner"; switched and not opened by its target yet, the
/// target serves it once its head opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_command_is_held_until_its_moves_switch_and_then_the_targets() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-HELD", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let token = || token_of(&h, &partition);
        let before = token();
        let said: Arc<std::sync::Mutex<Vec<Result<(), String>>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (zero, said) = (h.zero.1.clone(), Arc::clone(&said));
            let (partition, account) = (partition.clone(), account.clone());
            Arc::new(move |_| {
                // On a thread of its own, as a request is.
                let (zero, partition, account) = (zero.clone(), partition.clone(), account.clone());
                let answered = std::thread::spawn(move || {
                    asked_briefly(&zero, "g0", (&partition, &account), before)
                });
                said.lock().unwrap().push(answered.join().unwrap());
                Ok(())
            })
        });
        let (ended, opens) = moved_in::moved_counting_opens(&h, &partition, 1);
        points::disarm("book.switch.committed", &partition);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        assert_eq!(opens, 0, "the mover opened group 1's partition");
        let said = said.lock().unwrap();
        assert_eq!(said.len(), 1, "asked once, let go: {said:?}");
        let held = said[0].as_ref().unwrap_err();
        hold_ended(held);
        assert!(!meridian_changes::fenced_seen(), "its seat is its own");
        asked_of(&h.one.1, "g1", (&partition, &account), token())
            .expect("served by the target once open");
    });
    blocking(move || drop(h));
}

/// M5 5.5, "the hold ends first": a partition its move let go, whose switch
/// the record has not answered, holds a routed command for the hold; run
/// out while its caller still waits, the command is refused UNAVAILABLE
/// with a retry-after, naming the partition. One no owner value routed is
/// refused as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_command_whose_hold_ran_out_while_its_caller_waits_is_told_to_ask_again() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-OUT", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let token = token_of(&h, &partition);
        h.zero.1.database(0).hold_moving(&partition);
        let waits = meridian_changes::moves::hold() + std::time::Duration::from_secs(5);
        let began = std::time::Instant::now();
        let ask = |routed: bool| {
            let deadline = std::time::Instant::now() + waits;
            meridian_bus::read_after::within_deadline(Some(deadline), || {
                if routed {
                    asked_of(&h.zero.1, "g0", (&partition, &account), token)
                } else {
                    acted(&h.zero.1, &account)
                }
            })
            .unwrap_err()
        };
        let held = ask(true);
        assert!(began.elapsed() >= meridian_changes::moves::hold(), "{held}");
        assert!(began.elapsed() < waits, "its caller still waits: {held}");
        hold_ended(&held);
        assert!(held.contains(&partition), "{held}");
        let unrouted = ask(false);
        assert_eq!(meridian_bus::refusal_retry_after(&unrouted), None);
        assert!(unrouted.contains(&partition), "{unrouted}");
    });
    blocking(move || drop(h));
}

/// The functions the record is read by here: an item's row, its seat, and
/// an account's row.
const READS: [&str; 3] = [
    "ownership_item_now",
    "ownership_seat_now",
    "ownership_account_now",
];

/// `reads`, functions the record is read by, unanswered while `ask` runs: a
/// control database that cannot be read (M2 6.1).
fn unread<R>(record: &str, reads: &[&str], ask: impl FnOnce() -> R) -> R {
    let mut control = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let mut renamed = |from: &str, to: &str| {
        control
            .batch_execute(&format!("ALTER FUNCTION {from} RENAME TO {to}"))
            .unwrap()
    };
    for read in reads {
        renamed(read, &format!("{read}_gone"));
    }
    let asked = ask();
    for read in reads {
        renamed(&format!("{read}_gone"), read);
    }
    asked
}

/// `refused` is "not the owner" naming no owner, and answers the token held
/// (M5 5.3, "the owner where known").
fn names_no_owner(refused: &str) -> (u32, u64) {
    let facts = facts_of(refused);
    assert_eq!(facts.owner_segment, "", "names no owner: {refused}");
    assert_eq!((facts.owner_generation, facts.owner_epoch), (0, 0));
    assert!(!refused.contains("writer group"), "nor in words: {refused}");
    assert!(
        refused.contains("control database"),
        "names what is unread: {refused}"
    );
    (facts.held_generation, facts.held_epoch)
}

/// Review b2-part2b-2 N7 (M5 5.3; DL 2026-12-22, round 3): a command routed
/// by a token above its writer's own, the partition's row unread, is "not
/// the owner" and names no owner. Before, the member named itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_token_above_the_writers_with_the_record_unread_names_no_owner() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-UNREAD", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let own = token_of(&h, &partition);
        let above = Token::new(own.generation, own.epoch + 100);
        let ask = || asked_of(&h.zero.1, "g0", (&partition, &account), above).unwrap_err();
        for reads in [&READS[..1], &READS[..]] {
            let held = names_no_owner(&unread(&h.record, reads, ask));
            assert_eq!(held, (own.generation, own.epoch));
        }
        assert_eq!(facts_of(&ask()).owner_segment, "g0", "the record answers");
    });
    blocking(move || drop(h));
}

/// Review b2-part2b-2 N7: the same of a member that holds no token for the
/// partition, whatever its view says of whose it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_member_holding_no_token_with_the_record_unread_names_no_owner() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-NONE", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let own = token_of(&h, &partition);
        let ask = || asked_of(&h.one.1, "g1", (&partition, &account), own).unwrap_err();
        assert_eq!(facts_of(&ask()).owner_segment, "g0", "found once");
        for reads in [&READS[..1], &READS[..]] {
            assert_eq!(
                names_no_owner(&unread(&h.record, reads, ask)),
                (0, 0),
                "holds none"
            );
        }
    });
    blocking(move || drop(h));
}

/// Review b2-part2b-2 N7 (M2 6.1): an account its member never found, the
/// record unread, is no partition's to answer for: to be asked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_never_found_with_the_record_unread_is_told_to_ask_again() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-UNSEEN", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let own = token_of(&h, &partition);
        let ask = || asked_of(&h.one.1, "g1", (&partition, &account), own).unwrap_err();
        let refused = unread(&h.record, &READS, ask);
        hold_ended(&refused);
        assert!(refused.contains(&account), "names it: {refused}");
    });
    blocking(move || drop(h));
}

/// A partition moved into group 1 and opened there by its seat in another
/// process, so `h`'s member of group 1 holds its seat's token for it alone;
/// an account in it, and what `ask` answers of it with `reads` unread,
/// routed by the token above that member's own or by its own.
async fn at_a_target(tag: &str, reads: &'static [&'static str], above: bool) -> String {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in(tag, &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let refused = blocking(|| {
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        let urls: Vec<&str> = h.urls.iter().map(|url| &**url).collect();
        moved_in::opened_by_its_writer(&urls, &h.record, &partition);
        let opened = token_of(&h, &partition);
        // Below the head the move opened, as its seat's token is; the
        // member's view its own group's, by the heads.
        let own = Token::new(opened.generation, 1);
        if !above {
            let groups = h.one.1.database(1).groups();
            groups.assign(&partition, Some(1));
        }
        let ask = || {
            let routed = if above { opened } else { own };
            asked_of(&h.one.1, "g1", (&partition, &account), routed)
        };
        let refused = unread(&h.record, reads, ask).unwrap_err();
        ask().expect("served once the record answers");
        refused
    });
    blocking(move || drop(h));
    refused
}

/// Review b2-part2b-2 N7, a move's target: its row unread, no owner is
/// named, though its view names the group it left or its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_moves_target_with_its_row_unread_names_no_owner() {
    let refused = at_a_target("ACC-2B-ROW", &["ownership_item_now"], true).await;
    names_no_owner(&refused);
}

/// Review b2-part2b-2 N7 (M2 6.1; DL 2026-12-22, round 3): the partition's
/// row read and naming this member, its seat unread: to be asked again,
/// naming the control database, never in words with no retry-after.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_moves_target_with_its_seat_unread_is_told_to_ask_again() {
    let refused = at_a_target("ACC-2B-SEAT", &["ownership_seat_now"], true).await;
    hold_ended(&refused);
    assert!(refused.contains("control database"), "{refused}");
}

/// Review b2-part2b-2 N7's nearby case (DL 2026-12-22, round 3): a command
/// routed by a token not above the member's own, its partition's head above
/// it and the record unread, is to be asked again, naming the control
/// database.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_head_above_the_writers_token_with_the_record_unread_is_told_to_ask_again() {
    let refused = at_a_target("ACC-2B-ABOVE", &["ownership_item_now"], false).await;
    hold_ended(&refused);
    assert!(refused.contains("control database"), "{refused}");
}

/// The same of a head its move let go: the routed command is told to ask
/// again, and one not routed is answered as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_head_let_go_with_the_record_unread_is_told_to_ask_again() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-2B-LETGO", &partition, 2, &h.zero.0, h.zero.1.as_ref()).await;
    blocking(|| {
        let token = token_of(&h, &partition);
        let said: Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (zero, said) = (h.zero.1.clone(), Arc::clone(&said));
            let (record, partition) = (h.record.to_string(), partition.clone());
            let accounts = accounts.clone();
            Arc::new(move |_| {
                let (zero, record) = (zero.clone(), record.clone());
                let (partition, accounts) = (partition.clone(), accounts.clone());
                // On a thread of its own, as a request is.
                let answered = std::thread::spawn(move || {
                    unread(&record, &["ownership_item_now"], || {
                        [
                            asked_of(&zero, "g0", (&partition, &accounts[0]), token).unwrap_err(),
                            acted(&zero, &accounts[1]).unwrap_err(),
                        ]
                    })
                });
                said.lock().unwrap().extend(answered.join().unwrap());
                Ok(())
            })
        });
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
        points::disarm("book.switch.committed", &partition);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        let said = said.lock().unwrap();
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(
            said.iter().all(|s| s.contains("control database")),
            "{said:?}"
        );
        assert_eq!(meridian_bus::refusal_retry_after(&said[1]), None);
        assert_eq!(meridian_bus::read_refusal_status(&said[1]), None);
        hold_ended(&said[0]);
    });
    blocking(move || drop(h));
}

/// Review b2-part2b-2 N1 (M5 5.3, 5.5): commands of one batch are each
/// answered by their own route, never their leader's. At a head its move
/// let go and has not switched, the routed one is held and the unrouted one
/// answered as before, whichever leads.
/// `routes` is which of the two are routed, in the batch's order. `deposed`,
/// the partition is let go by its move home, its writer's seat another
/// member's by then, and a routed one is "not the owner" with its facts
/// instead of held.
async fn answered_by_their_own_routes(tag: &str, routes: [bool; 2], deposed: bool) {
    use meridian_changes::moves::points;
    let (h, partition) = match deposed {
        true => blocking(moving_home),
        false => (Arc::new(blocking(two_databases)), partition_of(0, 0)),
    };
    let ((bus, book), owner) = match deposed {
        true => (&h.one, "g1"),
        false => (&h.zero, "g0"),
    };
    let accounts = accounts_in(tag, &partition, 3, bus, book.as_ref()).await;
    blocking(|| {
        let token = token_of(&h, &partition);
        let said: Arc<std::sync::Mutex<Vec<(bool, String)>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (book, said, url) = (book.clone(), Arc::clone(&said), h.urls[0].to_string());
            let (partition, accounts) = (partition.clone(), accounts.clone());
            let h = Arc::downgrade(&h);
            Arc::new(move |_| {
                if deposed {
                    seat_taken(&h);
                }
                // Its lane busy with a first command, alone, waiting for the
                // partition's lock.
                let mut other = postgres::Client::connect(&url, postgres::NoTls).unwrap();
                let key = meridian_bor::postgres::partition_lock_key(&partition);
                other
                    .execute("SELECT pg_advisory_lock($1)", &[&key])
                    .unwrap();
                let first = {
                    let (book, account) = (book.clone(), accounts[0].clone());
                    std::thread::spawn(move || acted(&book, &account))
                };
                until("the lane's first command waits for the lock", || {
                    let waits = "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
                                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                                  AND ((classid::bigint << 32) | objid::bigint) = $1";
                    other.query_opt(waits, &[&key]).unwrap().is_some()
                });
                let (lane, at) = (book.database(0).clone(), partition.clone());
                // The next batch, in this order; each caller's hold is over
                // by the time it runs, so none is tried again after it.
                let mut next = Vec::new();
                for (n, routed) in routes.into_iter().enumerate() {
                    let (book, partition) = (book.clone(), partition.clone());
                    let account = accounts[n + 1].clone();
                    let asked = std::thread::spawn(move || {
                        let deadline =
                            std::time::Instant::now() + std::time::Duration::from_secs(1);
                        meridian_bus::read_after::within_deadline(Some(deadline), || match routed {
                            true => asked_of(&book, owner, (&partition, &account), token),
                            false => acted(&book, &account),
                        })
                    });
                    next.push((routed, asked));
                    until("it waits in the lane", || lane.waiting(&at) == n + 1);
                }
                std::thread::sleep(std::time::Duration::from_secs(1));
                other
                    .execute("SELECT pg_advisory_unlock($1)", &[&key])
                    .unwrap();
                let _ = first.join().unwrap();
                for (routed, asked) in next {
                    let refused = asked.join().unwrap().unwrap_err();
                    said.lock().unwrap().push((routed, refused));
                }
                Ok(())
            })
        });
        let moved = if deposed {
            // Its target's seat taken since: how it ends is not asked here.
            moved_in::swept(&h);
            true
        } else {
            let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..))
        };
        points::disarm("book.switch.committed", &partition);
        assert!(moved, "its move ended otherwise");
        let said = said.lock().unwrap();
        assert_eq!(said.len(), 2, "{said:?}");
        for (routed, refused) in said.iter() {
            if *routed && deposed {
                assert_eq!(facts_of(refused).item, partition);
            } else if *routed {
                hold_ended(refused);
            } else if deposed {
                assert!(refused.contains("moving between databases"), "{refused}");
            } else {
                assert!(
                    refused.contains("is writer group 1's to write"),
                    "{refused}"
                );
                assert_eq!(meridian_bus::refusal_retry_after(refused), None);
            }
        }
    });
    blocking(move || drop(h));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_command_in_an_unrouted_leaders_batch_is_held() {
    answered_by_their_own_routes("ACC-2B-FOLLOWS", [false, true], false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unrouted_command_in_a_routed_leaders_batch_is_answered_as_before() {
    answered_by_their_own_routes("ACC-2B-LEADS", [true, false], false).await;
}

/// Waits for `done`, at most ten seconds.
/// Finding 2 of the review of part 2b's merge: the facts of a batch refused
/// whole are each of its commands'.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_batch_at_a_deposed_source_is_refused_with_its_facts() {
    answered_by_their_own_routes("ACC-2B-LOST", [true, true], true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_command_in_an_unrouted_leaders_batch_at_a_deposed_source_keeps_its_facts() {
    answered_by_their_own_routes("ACC-2B-LOST-FOLLOWS", [false, true], true).await;
}

/// Group 1's partition placed in database 0, for its move home, which lets
/// it go there and leaves its group unchanged.
fn moving_home() -> (Arc<TwoDatabases>, String) {
    let partition = partition_of(1, 0);
    let placed = [(partition.clone(), 0)];
    (Arc::new(databases_placing(2, None, &placed)), partition)
}

/// Group 1's seat taken in the record by another member of it.
fn seat_taken(h: &std::sync::Weak<TwoDatabases>) {
    let h = h.upgrade().expect("the test runs");
    moved_in::next_member(&h, 1)
        .takes()
        .expect("group 1's seat taken");
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let began = std::time::Instant::now();
    while !done() {
        assert!(
            began.elapsed() < std::time::Duration::from_secs(10),
            "{what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Review b2-part2b-2 N5 (M2 6.1): a routed account move whose own close
/// has committed says its open is owed, whatever fails after it: the record
/// silent at the account's switch, or its member stopped after it. Asked
/// again, the move is finished. Before, each was said in plain words.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_move_that_fails_after_its_own_close_says_its_open_is_owed() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let accounts = accounts_in("ACC-2B-OWED", &from, 3, &h.zero.0, h.zero.1.as_ref()).await;
    blocking(|| {
        let stopped = |point: &'static str, account: &String| {
            points::arm(
                point,
                account,
                Arc::new(|_| Err("its member stopped".into())),
            );
            let refused = asked_by(&mapped(&h, account, &from), account, |owner| {
                moved_at(&h, owner, account, &to)
            });
            points::disarm(point, account);
            refused
        };
        let silent = |account: &String| {
            // The record's account rows unread from the close on.
            let (gone, back) = ("gone_for_a_while", "ownership_account_now");
            let rename = |from: &str, to: &str| {
                postgres::Client::connect(&h.record, postgres::NoTls)
                    .unwrap()
                    .batch_execute(&format!("ALTER FUNCTION {from} RENAME TO {to}"))
                    .unwrap()
            };
            let record = h.record.to_string();
            points::arm(
                "book.account.closed",
                account,
                Arc::new(move |_| {
                    // On a thread of its own: a client blocks its runtime.
                    let record = record.clone();
                    std::thread::spawn(move || {
                        postgres::Client::connect(&record, postgres::NoTls)
                            .unwrap()
                            .batch_execute(&format!("ALTER FUNCTION {back} RENAME TO {gone}"))
                            .unwrap()
                    })
                    .join()
                    .unwrap();
                    Ok(())
                }),
            );
            let refused = asked_by(&mapped(&h, account, &from), account, |owner| {
                moved_at(&h, owner, account, &to)
            });
            points::disarm("book.account.closed", account);
            rename(gone, back);
            refused
        };
        let failed = [
            silent(&accounts[0]),
            stopped("book.account.closed", &accounts[1]),
            stopped("book.account.switched", &accounts[2]),
        ];
        // Each said before any is judged, so one run shows every one.
        let said: Vec<String> = failed
            .iter()
            .map(|(_, refused)| refused.as_ref().unwrap_err().clone())
            .collect();
        let owed = |refused: &String| {
            meridian_bus::refusal_retry_after(refused) == Some(1) && refused.contains(&to)
        };
        assert!(said.iter().all(owed), "{said:#?}");
        for ((owners, refused), account) in failed.into_iter().zip(&accounts) {
            assert_eq!(owners, ["g0"], "{refused:?}");
            hold_ended(&refused.unwrap_err());
            let (_, opened) = asked_by(&mapped(&h, account, &from), account, |owner| {
                moved_at(&h, owner, account, &to)
            });
            assert!(opened.expect("finished").opening_sequence > 0);
        }
    });
    blocking(move || drop(h));
}

/// Review b2-part2b-2 N6 (M5 5.5): a routed account move that finds its
/// account's partition moving is held at its first look as at its acts,
/// until the switch, and then told the target: never refused at once. Asked
/// once its partition is let go: before that its source serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_account_move_is_held_at_its_first_look_until_the_switch() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let (partition, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-2B-LOOK", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let h = Arc::new(h);
    blocking(|| {
        let moved = |group: u32| {
            let (ended, _) = moved_in::moved_counting_opens(&h, &partition, group);
            assert!(
                matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
                "{ended:?}"
            );
        };
        moved(1);
        // Opened by group 1's seat in another process: this member holds
        // its seat's token for it alone.
        let urls: Vec<&str> = h.urls.iter().map(|url| &**url).collect();
        moved_in::opened_by_its_writer(&urls, &h.record, &partition);
        let moved_in_at = token_of(&h, &partition);
        type Asking = std::thread::JoinHandle<Result<meridian_domain::v1::AccountMoved, String>>;
        let asking: Arc<std::sync::Mutex<Option<Asking>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (h, asking) = (Arc::downgrade(&h), Arc::clone(&asking));
            let (partition, account, to) = (partition.clone(), account.clone(), to.clone());
            Arc::new(move |_| {
                let h = h.upgrade().expect("the test runs");
                let (partition, account, to) = (partition.clone(), account.clone(), to.clone());
                let asked = std::thread::spawn(move || {
                    let routed = [moved_in_at.routed(&partition)];
                    asked::within(Asked::new("g1", &routed), || {
                        moved_at(&h, "g1", &account, &to)
                    })
                });
                // Time for its first look, before the switch.
                std::thread::sleep(std::time::Duration::from_millis(500));
                *asking.lock().unwrap() = Some(asked);
                Ok(())
            })
        });
        moved(0);
        points::disarm("book.switch.committed", &partition);
        let asked = asking
            .lock()
            .unwrap()
            .take()
            .expect("asked before the switch");
        let refused = facts_of(&asked.join().unwrap().unwrap_err());
        assert_eq!(refused.owner_segment, "g0", "the target, switched");
    });
    blocking(move || drop(h));
}

/// What a move's abort leaves in `h`'s book, on control or owed to it.
fn aborts(h: &TwoDatabases) -> i64 {
    let of = |url: &str| -> i64 {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        let sql = "SELECT (SELECT count(*) FROM book_control_owed WHERE key LIKE $1)
                        + (SELECT count(*) FROM book_entry WHERE idempotency_key LIKE $1)";
        let key = "control-record:partition-move-aborted:%";
        client.query_one(sql, &[&key]).unwrap().get(0)
    };
    h.urls.iter().map(|url| of(url)).sum()
}

/// [`moved_at`] of an account in `from`, routed at `routed`, its caller
/// waiting two seconds, on a thread of its own as a request is: what it was
/// answered, and whether inside those two seconds.
fn moved_briefly(
    h: &Arc<TwoDatabases>,
    owner: &'static str,
    (from, account, to): (&str, &str, &str),
    routed: Token,
) -> std::thread::JoinHandle<(Result<meridian_domain::v1::AccountMoved, String>, bool)> {
    let h = Arc::clone(h);
    let (from, account, to) = (from.to_string(), account.to_string(), to.to_string());
    std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let answered = meridian_bus::read_after::within_deadline(Some(deadline), || {
            asked::within(Asked::new(owner, &[routed.routed(&from)]), || {
                moved_at(&h, owner, &account, &to)
            })
        });
        (answered, std::time::Instant::now() < deadline)
    })
}

/// A routed move of an account into the other group's database, asked of its
/// partition's source once that is let go, the switch kept from finishing
/// past the caller's deadline: refused as a hold that ended (M5 5.5) before
/// the deadline, with nothing journalled and nothing copied (5.3, "before
/// any work"). `learnt`: whether the source holds its token already.
async fn a_move_whose_hold_ends(tag: &str, learnt: bool) {
    use meridian_changes::moves::points;
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = accounts_in(tag, &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        // Of a source that has not learnt its token, group 1's: moved in and
        // opened by group 1's seat in another process.
        let (owner, to, next) = match learnt {
            true => ("g0", partition_of(1, 0), 1),
            false => ("g1", partition_of(0, 1), 0),
        };
        if !learnt {
            let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
            assert!(
                matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
                "{ended:?}"
            );
            let urls: Vec<&str> = h.urls.iter().map(|url| &**url).collect();
            moved_in::opened_by_its_writer(&urls, &h.record, &partition);
        }
        let routed = token_of(&h, &partition);
        let before = aborts(&h);
        let copies = Arc::new(std::sync::atomic::AtomicU32::new(0));
        points::arm("book.account.copying", &account, {
            let copies = Arc::clone(&copies);
            Arc::new(move |_| {
                copies.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })
        });
        let said: Arc<std::sync::Mutex<Vec<_>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (h, said) = (Arc::downgrade(&h), Arc::clone(&said));
            let (from, account) = (partition.clone(), account.clone());
            Arc::new(move |_| {
                let h = h.upgrade().expect("the test runs");
                let asked = moved_briefly(&h, owner, (&from, &account, &to), routed);
                let (answered, in_time) = asked.join().unwrap();
                said.lock().unwrap().push((answered, in_time, aborts(&h)));
                Ok(())
            })
        });
        moved_in::moved_counting_opens(&h, &partition, next);
        points::disarm("book.switch.committed", &partition);
        points::disarm("book.account.copying", &account);
        let said = said.lock().unwrap();
        assert_eq!(said.len(), 1, "asked once, let go: {said:?}");
        let (answered, in_time, after) = &said[0];
        hold_ended(answered.as_ref().unwrap_err());
        assert!(*in_time, "answered after its caller's deadline");
        assert_eq!(*after, before, "nothing journalled");
        let copied = copies.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(copied, 0, "nothing copied");
    });
    blocking(move || drop(h));
}

/// Review b2-part2b-merge 1: a source that has not learnt its token.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_account_move_whose_hold_ends_is_refused_and_records_nothing() {
    a_move_whose_hold_ends("ACC-2B-ENDS", false).await;
}

/// The same of a source that holds its token, whose look read nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_account_move_at_a_source_with_its_token_is_held_before_any_work() {
    a_move_whose_hold_ends("ACC-2B-ENDS-HELD", true).await;
}

/// Review b2-part2b-merge 1: let go between an account move's first look and
/// its close, which the lag gate keeps apart here. A routed one's close is
/// held to its caller's deadline and refused as a hold that ended, nothing
/// journalled; one that is not routed is answered by the head, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_let_go_before_an_account_moves_close_holds_a_routed_close_alone() {
    use meridian_changes::moves::{points, Settings};
    let h = Arc::new(blocking(two_databases));
    let (partition, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-2B-CLOSE", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let lag = std::env::temp_dir().join(unique("lag-2b-close"));
    blocking(|| {
        let routed = token_of(&h, &partition);
        let before = aborts(&h);
        std::fs::write(&lag, "60000").unwrap();
        let ask = |addressed: bool| {
            let (h, lag) = (Arc::clone(&h), lag.clone());
            let (from, account, to) = (partition.clone(), account.clone(), to.clone());
            std::thread::spawn(move || {
                let (bus, book) = &h.zero;
                let settings = Settings {
                    switch: std::time::Duration::from_secs(6),
                    lag_file: Some(lag),
                    ..Default::default()
                };
                let ctx = meridian_bor::decide::Context {
                    acting_for: PERSON.into(),
                    message_id: unique("move-close"),
                    ..Default::default()
                };
                let request = meridian_domain::v1::MoveAccountRequest {
                    account_id: account,
                    target_partition: to,
                    reason: "to the other writer group".into(),
                    idempotency_key: String::new(),
                };
                let moved = || {
                    meridian_bor::moves::move_account_with(
                        bus,
                        book.as_ref(),
                        &ctx,
                        &request,
                        &settings,
                    )
                    .map_err(|failed| failed.on_the_bus())
                };
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                match addressed {
                    true => meridian_bus::read_after::within_deadline(Some(deadline), || {
                        asked::within(Asked::new("g0", &[routed.routed(&from)]), moved)
                    }),
                    false => moved(),
                }
            })
        };
        let asking = std::sync::Mutex::new(Some((ask(true), ask(false))));
        // Time for their first looks, at the gate since.
        std::thread::sleep(std::time::Duration::from_millis(700));
        let said: Arc<std::sync::Mutex<Vec<_>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (h, said, lag) = (Arc::downgrade(&h), Arc::clone(&said), lag.clone());
            Arc::new(move |_| {
                std::fs::remove_file(&lag).unwrap();
                let (addressed, plain) = asking.lock().unwrap().take().expect("once");
                let first = addressed.join().unwrap();
                let h = h.upgrade().expect("the test runs");
                let between = aborts(&h);
                let second = plain.join().unwrap();
                said.lock()
                    .unwrap()
                    .push((first, between, second, aborts(&h)));
                Ok(())
            })
        });
        moved_in::moved_counting_opens(&h, &partition, 1);
        points::disarm("book.switch.committed", &partition);
        let said = said.lock().unwrap();
        let (first, between, second, after) = &said[0];
        let second = second.as_ref().unwrap_err();
        assert!(second.contains("group does not own it"), "{second}");
        hold_ended(first.as_ref().unwrap_err());
        assert_eq!((*between, *after), (before, before), "journalled");
    });
    blocking(move || drop(h));
}

/// The writer whose group's seat another member took: a command routed at
/// the new token is "not the owner", one routed at its own is refused at
/// the head as fenced, and both carry its token and the owner's.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_deposed_writers_refusals_name_both_tokens() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in(
        "ACC-2B-DEPOSED",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    blocking(|| {
        let held = moved_in::row_of(&h, &partition).token;
        let held = Token::new(held.generation, held.epoch);
        let next = moved_in::next_member(&h, 0);
        let taken = moved_in::token_in(&next.takes().expect("group 0's seat taken"), &partition);
        let owner = Token::new(taken.generation, taken.epoch);
        assert!(owner > held, "{owner:?} {held:?}");
        let refused =
            facts_of(&asked_of(&h.zero.1, "g0", (&partition, &account), owner).unwrap_err());
        let fenced = asked_of(&h.zero.1, "g0", (&partition, &account), held).unwrap_err();
        assert!(fenced.contains("fenced:"), "{fenced}");
        let fenced = facts_in(&fenced);
        for facts in [refused, fenced] {
            assert_eq!(facts.owner_segment, "g0");
            assert_eq!(
                (facts.owner_generation, facts.owner_epoch),
                (owner.generation, owner.epoch)
            );
            assert_eq!(
                (facts.held_generation, facts.held_epoch),
                (held.generation, held.epoch)
            );
        }
        asked_of(&next.spread, "g0", (&partition, &account), owner)
            .expect("served by its successor");
    });
    blocking(move || drop(h));
}

/// The account has left its partition, which then moved to group 1: its
/// writer answers "not the owner", naming the partition the account's
/// close names and that partition's group.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_for_an_account_that_left_its_partition_names_where_it_went() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 5), partition_of(0, 6));
    assert_ne!(from, to);
    let accounts = accounts_in("ACC-2B-LEFT", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let (stays, left) = (accounts[0].clone(), accounts[1].clone());
    placing::moved_by_request(&h, 0, &left, &to)
        .await
        .expect("moved within group 0");
    let (ended, _) = blocking(|| moved_in::moved_counting_opens(&h, &from, 1));
    assert!(
        matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
        "{ended:?}"
    );
    write_once(&h.one.0, &stays, 1).await.unwrap();
    blocking(|| {
        h.one.1.database(1).learn_placement(&left, &from);
        let row = moved_in::row_of(&h, &from).token;
        let routed = Token::new(row.generation, row.epoch);
        let refused = asked_of(&h.one.1, "g1", (&from, &left), routed).unwrap_err();
        assert!(refused.contains(&to), "names where it went: {refused}");
        let refused = facts_of(&refused);
        let owner = token_of(&h, &to);
        assert_eq!(
            (refused.item.as_str(), refused.owner_segment.as_str()),
            (to.as_str(), "g0")
        );
        assert_eq!(
            (refused.owner_generation, refused.owner_epoch),
            (owner.generation, owner.epoch)
        );
    });
    blocking(move || drop(h));
}

/// T18, one group: nothing is answered "not the owner".
#[test]
fn with_one_writer_group_no_routed_command_is_not_the_owner() {
    let (_url, store) = isolated();
    let store: &dyn Store = store.as_ref();
    let account = unique("ACC-2B-ONE");
    // Routed by no token its asker knows, and by its writer's own.
    let own = store.token();
    for routed in [Token::default(), Token::new(own.generation, own.epoch)] {
        asked::within(Asked::new("g0", &[routed.routed("P0")]), || {
            seats::act_once(store, &account)
                .map_err(|failed| failed.on_the_bus())
                .expect("served by its one writer")
        });
    }
}
