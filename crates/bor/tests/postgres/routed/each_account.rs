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

/// A writer group's member as the broker reaches it: its handler of the
/// proposals, asked at its owner value.
struct Member {
    owner: &'static str,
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
        let handler = served.offered.lock().unwrap()[PROPOSE_LIFECYCLE_EVENTS].clone();
        Self {
            owner,
            handler,
            _bus: bus,
        }
    }

    /// A request proposing an event for each of `accounts`, routed by the
    /// token the record holds for the first's partition: the events' ids.
    fn asked(&self, h: &TwoDatabases, accounts: &[&Placed]) -> Result<Vec<String>, String> {
        let request = ProposeLifecycleEventsRequest {
            events: accounts.iter().map(|at| variation(&at.account)).collect(),
            idempotency_key: KEY.into(),
        };
        let envelope = Envelope {
            meta: Some(Default::default()),
            payload_type: "meridian.v1.ProposeLifecycleEventsRequest".into(),
            payload: request.encode_to_vec(),
        };
        let partition = &accounts[0].partition;
        let routed = token_of(h, partition).routed(partition);
        let (_, reply) = asked::within(Asked::new(self.owner, &[routed]), || {
            (self.handler)(envelope)
        })?;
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

/// One entry of the first account's in group 0's database, and one of the
/// second's in group 1's.
fn once_each() -> (Vec<usize>, Vec<usize>) {
    (vec![1, 0], vec![0, 1])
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
