//! T31's book half (M5 11.3, P-d): proposals for accounts of two writer
//! groups, over two databases. The requests are written out here as the
//! sidecar splits a call, one an account under the call's one key; that it
//! does split it so, and what it answers the call with, is held by the
//! sidecar's own tests (`typed/tests/each_account.rs`).

use super::*;
use meridian_bor::service::PROPOSE_LIFECYCLE_EVENTS;
use meridian_domain::v1::{
    LifecycleEvent, LifecycleEventKind, ProposeLifecycleEventsReply, ProposeLifecycleEventsRequest,
};

const KEY: &str = "propose-1";

/// Every instrument `bus` asks after is a future.
fn resolving_futures(bus: &Bus) {
    bus.serve(RESOLVE_INSTRUMENT, |envelope| {
        let asked = ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        let instrument = InstrumentRecord {
            instrument_id: asked.instrument_id,
            asset_class: AssetClass::Derivative as i32,
            instrument_type: meridian_domain::v1::InstrumentType::Future as i32,
            currency: "USD".into(),
            version: 1,
            ..Default::default()
        };
        let reply = ResolveInstrumentReply {
            found: true,
            instrument: Some(instrument),
        };
        let kind = "meridian.v1.ResolveInstrumentReply";
        Ok((kind.into(), reply.encode_to_vec()))
    });
}

/// A writer group's member as the broker reaches it: its handler of the
/// proposals, asked at its owner value.
struct Member {
    handler: meridian_bus::Handler,
    _bus: Arc<Bus>,
}

impl Member {
    fn new(owner: &'static str, book: &Arc<Spread>) -> Self {
        let served = Arc::new(Served::default());
        let bus = Arc::new(Bus::single(
            "bor-routed-test",
            served.clone(),
            Arc::new(meridian_clock::SystemClock),
        ));
        serve(bus.clone(), book.clone(), bus.clock());
        resolving_futures(&bus);
        bus.serve_owner(owner, |_| true).unwrap();
        let handler = served.offered.lock().unwrap()[PROPOSE_LIFECYCLE_EVENTS].clone();
        Self { handler, _bus: bus }
    }

    /// A request proposing an event for each of `accounts`, routed by the
    /// token the record holds for the first's partition: the events' ids.
    fn asked(&self, h: &TwoDatabases, accounts: &[&Placed]) -> Result<Vec<String>, String> {
        let request = proposing(accounts);
        let partition = &accounts[0].partition;
        let envelope = Envelope {
            meta: Some(meridian_bus::MessageMeta {
                routed_tokens: vec![token_of(h, partition).routed(partition)],
                ..Default::default()
            }),
            payload_type: "meridian.v1.ProposeLifecycleEventsRequest".into(),
            payload: request.encode_to_vec(),
        };
        let (_, reply) = (self.handler)(envelope)?;
        let reply = ProposeLifecycleEventsReply::decode(&reply[..]).unwrap();
        assert_eq!(reply.events.len(), accounts.len());
        for (event, at) in reply.events.iter().zip(accounts) {
            assert_eq!(event.account_id, at.account);
        }
        Ok(reply.events.into_iter().map(|e| e.event_id).collect())
    }
}

struct Placed {
    partition: String,
    account: String,
}

/// A day's variation expected of a future `account` holds.
fn variation(account: &str) -> LifecycleEvent {
    LifecycleEvent {
        account_id: account.into(),
        instrument_id: "INS-ES".into(),
        kind: LifecycleEventKind::SettlementVariation as i32,
        quantity: d("1"),
        event_date: "2026-11-20".into(),
        cash: Some(Money {
            instrument_id: "INS-USD".into(),
            ..usd("-625.00").unwrap()
        }),
        settlement_price: usd("5787.50"),
        ..Default::default()
    }
}

/// An event proposed for each of `accounts`, under the key.
fn proposing(accounts: &[&Placed]) -> ProposeLifecycleEventsRequest {
    ProposeLifecycleEventsRequest {
        events: accounts.iter().map(|at| variation(&at.account)).collect(),
        idempotency_key: KEY.into(),
    }
}

/// The two groups' members, and an account placed with each; the second's
/// opened, so that a proposal for it is taken, where `opened`.
async fn two_groups(tag: &str, opened: bool) -> (TwoDatabases, [Member; 2], [Placed; 2]) {
    let h = blocking(two_databases);
    let (at_zero, at_one) = (partition_of(0, 0), partition_of(1, 0));
    let zero = accounts_in(tag, &at_zero, 1, &h.zero.0, h.zero.1.as_ref()).await;
    let one = if opened {
        accounts_in(tag, &at_one, 1, &h.one.0, h.one.1.as_ref()).await
    } else {
        let mut named = (0..).map(|n| unique(&format!("{tag}-{n}")));
        let named = named.find(|a| meridian_bor::store::placement_of(a, 8) == at_one);
        let named = named.unwrap();
        blocking(|| h.one.1.place_first(&named, &named)).unwrap();
        vec![named]
    };
    let members = blocking(|| [Member::new("g0", &h.zero.1), Member::new("g1", &h.one.1)]);
    let placed = |partition: String, mut accounts: Vec<String>| Placed {
        partition,
        account: accounts.remove(0),
    };
    (h, members, [placed(at_zero, zero), placed(at_one, one)])
}

/// How many entries of proposals each database's journal holds of `at`.
fn proposed(h: &TwoDatabases, at: &Placed) -> Vec<usize> {
    let of = |url: &Scratch| {
        let store = PostgresStore::connect(url, 1).unwrap();
        let journal = store.journal(&at.account).unwrap();
        let proposals = journal
            .iter()
            .filter(|entry| entry.meta.kind == "lifecycle-events-proposed");
        proposals.count()
    };
    h.urls.iter().map(of).collect()
}

/// Two accounts of two groups: each one's event recorded once, in its own
/// account and its own group's database; and again under the key, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn proposals_for_accounts_of_two_groups_are_each_recorded_once() {
    let (h, [zero, one], [first, second]) = two_groups("ACC-T31", true).await;
    blocking(|| {
        let answered = [zero.asked(&h, &[&first]), one.asked(&h, &[&second])];
        assert!(answered.iter().all(Result::is_ok), "{answered:?}");
        assert_eq!((proposed(&h, &first), proposed(&h, &second)), once_each());
        let again = [zero.asked(&h, &[&first]), one.asked(&h, &[&second])];
        assert_eq!(again, answered, "answered as recorded");
        assert_eq!((proposed(&h, &first), proposed(&h, &second)), once_each());
    });
    blocking(move || drop((zero, one, h)));
}

/// The key is compared per account, and nothing compares the call's set of
/// them: sent again under its key as (A, C) where it was (A, B), A is
/// answered as recorded, C, of B's own group, is recorded once, and B's stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_key_sent_again_with_another_account_records_that_one_and_leaves_the_rest() {
    let (h, [zero, one], [a, b]) = two_groups("ACC-T31S", true).await;
    let opened = accounts_in("ACC-T31SC", &b.partition, 1, &h.one.0, h.one.1.as_ref()).await;
    let c = Placed {
        partition: b.partition.clone(),
        account: opened.into_iter().next().unwrap(),
    };
    blocking(|| {
        let first = [zero.asked(&h, &[&a]), one.asked(&h, &[&b])];
        assert!(first.iter().all(Result::is_ok), "{first:?}");
        let then = [zero.asked(&h, &[&a]), one.asked(&h, &[&c])];
        assert_eq!(then[0], first[0], "A answered as recorded");
        let added = then[1].as_ref().expect("C is new under the key");
        assert_ne!(Ok(added), first[1].as_ref());
        assert_eq!(one.asked(&h, &[&c]).as_ref(), Ok(added), "C recorded once");
        assert_eq!((proposed(&h, &a), proposed(&h, &b)), once_each());
        assert_eq!(proposed(&h, &c), [0, 1]);
        assert_eq!(one.asked(&h, &[&b]), first[1], "B as it was");
    });
    blocking(move || drop((zero, one, h)));
}

/// The entry of `account`'s proposal as an upgrade finds one the release
/// before kept: for the whole call's request, both accounts' events in it,
/// and `sender` not taken yet. The journal's trigger is off for this session.
fn kept_whole(url: &str, account: &str, call: &ProposeLifecycleEventsRequest) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    let kept = client.execute(
        "UPDATE book_entry SET request = $2, sender = ''
          WHERE account_id = $1 AND kind = 'lifecycle-events-proposed'",
        &[&account, &call.encode_to_vec()],
    );
    assert_eq!(kept.unwrap(), 1);
}

/// A call for two accounts, one's entry kept for the whole of it before
/// entries had a sender, and that account's part sent again under the key by
/// the same sender: refused as another request under a held key, before the
/// sender's backfill as after it, and never recorded again. Another sender's
/// under the key is its own. Reachable only across an unreleased roll, and the
/// refusal stands because it never records twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_a_call_kept_whole_before_senders_is_never_recorded_twice() {
    let (url, store) = blocking(isolated);
    let (bus, store) = wired_with(store);
    let theirs = Arc::new(Bus::single(
        "operations-test-2",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(theirs.clone(), store.clone(), theirs.clock());
    for bus in [&bus, &theirs] {
        resolving_futures(bus);
    }
    let entries = |account: &str| {
        let journal = blocking(|| store.journal(account)).unwrap();
        let kept = |kind: &str| kind == "lifecycle-events-proposed";
        journal.iter().filter(|e| kept(&e.meta.kind)).count()
    };
    let mut seen = Vec::new();
    for backfilled in [false, true] {
        let [first, second] = ["ACC-T31-WHOLE", "ACC-T31-OTHER"].map(|tag| Placed {
            partition: String::new(),
            account: unique(tag),
        });
        open(&bus, &first.account, "INS-AAPL").await;
        let part = proposing(&[&first]);
        let sent = send(&bus, PROPOSE_LIFECYCLE_EVENTS, &part, None).await;
        sent.expect("recorded");
        blocking(|| kept_whole(&url, &first.account, &proposing(&[&first, &second])));
        if backfilled {
            let only = [first.account.clone()];
            let filled = blocking(|| store.backfill_senders(Some(&only), 10, BOOK_MEMBER));
            assert_eq!(filled.unwrap(), (1, 0, 0));
        }
        let again = send(&bus, PROPOSE_LIFECYCLE_EVENTS, &part, None).await;
        let held = again.is_err_and(|said| said.contains("holds idempotency key"));
        seen.push((backfilled, held, entries(&first.account)));
        let other = send(&theirs, PROPOSE_LIFECYCLE_EVENTS, &part, None).await;
        other.expect("another sender's own act");
        assert_eq!(entries(&first.account), seen.last().unwrap().2 + 1);
    }
    assert_eq!(seen, [(false, true, 1), (true, true, 1)]);
    blocking(move || drop((bus, theirs, store, url)));
}

/// One entry of the first account's in group 0's database, and one of the
/// second's in group 1's.
fn once_each() -> (Vec<usize>, Vec<usize>) {
    (vec![1, 0], vec![0, 1])
}

/// Each part asked of `any`, as the sidecar asks it today, and taken by the
/// other group's member: asked once again of its account's owner, which records
/// it once, in its own group's database. Again under the key it is answered
/// as it was recorded, whichever member takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_part_taken_by_the_other_groups_member_is_handed_on_and_recorded_once() {
    let (h, members, [first, second]) = two_groups("ACC-T31-ANY", true).await;
    for (bus, _) in [&h.zero, &h.one] {
        resolving_futures(bus);
    }
    let parts = [&first, &second];
    let (zero, one) = (&h.zero.0, &h.one.0);
    let mut recorded: Option<[String; 2]> = None;
    // The members that take the parts, and the groups asked again.
    let other = ([one, zero], vec![0, 1]);
    for (taken_by, handed_to) in [other.clone(), other, ([zero, one], vec![])] {
        let mut events = Vec::new();
        for (bus, at) in taken_by.into_iter().zip(parts) {
            let reply = send(bus, PROPOSE_LIFECYCLE_EVENTS, &proposing(&[at]), None).await;
            let reply = ProposeLifecycleEventsReply::decode(&reply.unwrap()[..]).unwrap();
            let [event] = &reply.events[..] else {
                panic!("one event a part: {reply:?}");
            };
            assert_eq!(event.account_id, at.account);
            events.push(event.event_id.clone());
        }
        let handed: Vec<u32> = std::mem::take(&mut *HANDED_IN_ORDER.lock().unwrap())
            .into_iter()
            .filter(|(topic, ..)| topic == PROPOSE_LIFECYCLE_EVENTS)
            .map(|(_, _, group)| group)
            .collect();
        assert_eq!(handed, handed_to);
        blocking(|| assert_eq!((proposed(&h, &first), proposed(&h, &second)), once_each()));
        let events: [String; 2] = events.try_into().unwrap();
        assert_eq!(recorded.get_or_insert(events.clone()), &events, "again");
    }
    blocking(move || drop((members, h)));
}

/// The second refused, its account not opened yet: the first is recorded.
/// Both sent again under the key once it is: once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_second_groups_refusal_and_the_same_key_again_record_each_once() {
    let (h, [zero, one], [first, second]) = two_groups("ACC-T31-REFUSED", false).await;
    let before = blocking(|| {
        let before = zero.asked(&h, &[&first]).expect("the first's recorded");
        let refused = one.asked(&h, &[&second]).unwrap_err();
        assert!(refused.contains("opening balance"), "{refused}");
        assert_eq!(proposed(&h, &second), [0, 0]);
        before
    });
    open(&h.one.0, &second.account, "INS-AAPL").await;
    blocking(|| {
        assert_eq!(zero.asked(&h, &[&first]).unwrap(), before);
        one.asked(&h, &[&second]).expect("the second's recorded");
        assert_eq!((proposed(&h, &first), proposed(&h, &second)), once_each());
    });
    blocking(move || drop((zero, one, h)));
}

/// The second group's member gone after it recorded and before it answered.
/// Both sent again under the key, the second to the member that took the
/// seat: once each, and each answered as it was recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_second_groups_member_gone_and_the_same_key_again_record_each_once() {
    let (h, [zero, one], [first, second]) = two_groups("ACC-T31-GONE", true).await;
    blocking(|| {
        let before = zero.asked(&h, &[&first]).expect("the first's recorded");
        let unheard = one.asked(&h, &[&second]).expect("recorded, and not heard");
        drop(one);
        let next = moved_in::next_member(&h, 1);
        next.takes().expect("group 1's seat taken");
        let one = Member::new("g1", &next.spread);
        assert_eq!(zero.asked(&h, &[&first]).unwrap(), before);
        assert_eq!(one.asked(&h, &[&second]).unwrap(), unheard);
        assert_eq!((proposed(&h, &first), proposed(&h, &second)), once_each());
    });
    blocking(move || drop((zero, h)));
}

/// A request naming both, at the owner of either: refused by the field, and
/// nothing recorded of either account in either database.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_naming_accounts_of_two_groups_is_refused_at_either_owner() {
    let (h, [zero, one], [first, second]) = two_groups("ACC-T31-BOTH", true).await;
    blocking(|| {
        for (member, named) in [(&zero, [&first, &second]), (&one, [&second, &first])] {
            let refused = member.asked(&h, &named).unwrap_err();
            let said = meridian_bus::read_refusal_status(&refused).expect(&refused);
            assert_eq!(said.0, meridian_bus::RefusalStatus::InvalidArgument);
            assert_eq!(said.1, ["events[].account_id"]);
            assert_eq!(proposed(&h, &first), [0, 0]);
            assert_eq!(proposed(&h, &second), [0, 0]);
        }
    });
    blocking(move || drop((zero, one, h)));
}

/// A booking's child entry is the book's own act, though it is made inside
/// the request its parent came by: one owed in another writer group's
/// account is left to that group's sweep, and says nothing of ownership on
/// the request's own answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_bookings_child_inside_an_addressed_request_is_not_answered_as_one() {
    let (h, members, [_, second]) = two_groups("ACC-T31-CHILD", true).await;
    let owed = [(second.account.clone(), "BKG-1".into(), "ALC-1".into())];
    blocking(|| {
        let (bus, book) = &h.zero;
        let (made, said) = asked::within(Asked::new("g0", &[]), || {
            let made = meridian_bor::booking_service::make_children(
                bus,
                book.as_ref(),
                &[],
                &owed,
                None,
                None,
            );
            assert_eq!(asked::now().unwrap().owner, "g0", "the request's own route");
            (made, asked::noted())
        });
        assert_eq!((made, said), (0, None));
    });
    blocking(move || drop((h, members)));
}
