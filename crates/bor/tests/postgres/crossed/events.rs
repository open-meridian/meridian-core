//! A caller that lists lifecycle events again since the mark it was last
//! answered at is given every one it has not seen (M2 section 5, rule 3; DL
//! 2026-12-25 05:02, 1): of an account placed as they were listed, and of
//! one that moved between the two asks.

use super::super::placing::moved_by_request;
use super::one::placed;
use super::*;
use meridian_domain::v1::{
    LifecycleEvent, LifecycleEventKind, ListLifecycleEventsReply, ListLifecycleEventsRequest,
    RecordLifecycleEventRequest,
};

/// A day's variation of a future `account` holds, booked through `bus` and
/// kept under `named`.
pub(in super::super) async fn booked(bus: &meridian_bus::Bus, account: &str, named: &str) {
    bus.serve(meridian_bor::service::RESOLVE_INSTRUMENT, |envelope| {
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
    let asked = RecordLifecycleEventRequest {
        event: Some(LifecycleEvent {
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
            external_event_id: named.into(),
            ..Default::default()
        }),
        idempotency_key: String::new(),
    };
    let kind = meridian_bor::service::RECORD_LIFECYCLE_EVENT;
    send(bus, kind, &asked, Some(PERSON)).await.expect("booked");
}

/// The events of `account`, of every account where it is empty, since
/// `since`: each by its outside name, and the mark they are answered at.
async fn listed(
    h: &TwoDatabases,
    account: &str,
    since: Option<meridian_pb::v1::Watermark>,
) -> (Vec<String>, Option<meridian_pb::v1::Watermark>) {
    let asked = ListLifecycleEventsRequest {
        account_id: account.into(),
        since,
        ..Default::default()
    };
    let kind = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
    let reply = send(&h.zero.0, kind, &asked, Some(PERSON)).await;
    let reply = ListLifecycleEventsReply::decode(&reply.expect("listed")[..]).unwrap();
    let events = reply.events.into_iter();
    let named = events.map(|event| event.external_event_id).collect();
    (named, reply.watermark)
}

/// An account placed, and its event written, once the accounts of its
/// database were listed: in the answer, or past its mark. Before, the heads
/// were read after the accounts, and the event was in neither for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_event_of_an_account_placed_as_events_are_listed_is_past_their_mark() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    accounts_in("ACC-EVENT", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    let (inner, runtime) = (Arc::downgrade(&h), tokio::runtime::Handle::current());
    let ran = Arc::new(AtomicBool::new(false));
    let once = ran.clone();
    points::arm(
        "book.read.database",
        "1",
        Arc::new(move |_: &str| {
            if !once.swap(true, Ordering::SeqCst) {
                let h = inner.upgrade().expect("the book");
                runtime.block_on(async {
                    let (bus, store) = &h.zero;
                    let new = accounts_in("ACC-NEW", &partition, 1, bus, store.as_ref()).await;
                    booked(bus, &new[0], "C-NEW").await;
                });
            }
            Ok(())
        }),
    );
    let (mut given, mark) = listed(&h, "", None).await;
    points::disarm("book.read.database", "1");
    assert!(ran.load(Ordering::SeqCst), "placed within the listing");
    given.extend(listed(&h, "", mark).await.0);
    assert_eq!(given, ["C-NEW"]);
    blocking(move || drop(h));
}

/// An event written past the mark of the partition its account was in, and
/// the account then moved to one whose mark is further on. Before, the event
/// was held against that one's, and never given.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_event_is_given_since_a_mark_after_its_account_moved_to_another_partition() {
    let h = blocking(two_databases);
    let (account, _, to) = placed(&h, "ACC-EVENT-MOVED").await;
    let beside = accounts_in("ACC-FURTHER", &to, 1, &h.zero.0, h.zero.1.as_ref()).await;
    for n in 0..12 {
        write_once(&h.zero.0, &beside[0], n).await.unwrap();
    }
    let (_, mark) = listed(&h, "", None).await;
    booked(&h.one.0, &account, "C-MOVED").await;
    moved_by_request(&h, 1, &account, &to).await.expect("moved");
    let (given, mark) = listed(&h, "", mark).await;
    assert_eq!(given, ["C-MOVED"]);
    assert_eq!(listed(&h, "", mark).await.0, [""; 0], "given once");
    blocking(move || drop(h));
}

/// The same of one account named, which came back: its event is in a
/// partition it was in between, and the mark names neither. Before, the
/// event was held against the mark of the one it is in.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_accounts_event_is_given_since_a_mark_after_it_went_and_came_back() {
    let h = blocking(two_databases);
    let (account, from, to) = placed(&h, "ACC-EVENT-BACK").await;
    for n in 0..12 {
        write_once(&h.one.0, &account, n).await.unwrap();
    }
    let (_, mark) = listed(&h, &account, None).await;
    moved_by_request(&h, 1, &account, &to).await.expect("there");
    booked(&h.zero.0, &account, "C-BACK").await;
    moved_by_request(&h, 0, &account, &from)
        .await
        .expect("back");
    let (given, mark) = listed(&h, &account, mark).await;
    assert_eq!(given, ["C-BACK"]);
    assert_eq!(listed(&h, &account, mark).await.0, [""; 0], "given once");
    blocking(move || drop(h));
}
