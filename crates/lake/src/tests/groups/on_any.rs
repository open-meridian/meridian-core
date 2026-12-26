//! What a member answers a request the broker delivers on `any`, where it
//! hands on no write it does not own (M5 5.3): a command is looked at before
//! any work, as one addressed to an owner value is; a write of rows is not,
//! and is answered as ever, until the lake's record write is routed too
//! (1225x.3).

use meridian_bus::routing::asked;

use super::*;
use crate::store::StoreError;

/// `payload` of `topic` as the broker delivers it on `any` to the member of
/// group `to`, which hands nothing on.
async fn on_any<R: Message>(
    g: &Groups2,
    to: usize,
    topic: &str,
    payload_type: &str,
    payload: R,
) -> Result<Vec<u8>, String> {
    let handler = Arc::clone(&g.broker.offered.lock().unwrap()[topic][to]);
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            topic: topic.into(),
            publisher_instance_id: match topic == service::RECORD_EXECUTION_COSTS {
                true => "analytics".into(),
                false => "coinbase-1".into(),
            },
            message_id: "on-any".into(),
            published_at_ns: NOW,
            acting_for_subject: "admin".into(),
            ..Default::default()
        }),
        payload_type: payload_type.into(),
        payload: payload.encode_to_vec(),
    };
    tokio::task::spawn_blocking(move || handler(envelope))
        .await
        .unwrap()
        .map(|(_, reply)| reply)
}

async fn split(g: &Groups2) -> String {
    let request = meridian_domain::v1::SplitPartitionRequest {
        partition: "coinbase-1:hourly".into(),
        reason: "busy".into(),
    };
    on_any(
        g,
        1,
        service::SPLIT_PARTITION,
        "meridian.v1.SplitPartitionRequest",
        request,
    )
    .await
    .unwrap_err()
}

/// A split looked at before any work: "not the owner" with the facts read,
/// and UNAVAILABLE with its retry-after where none were, whether its range's
/// row was not read or nothing said whose it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_split_on_any_is_told_its_owner_or_to_ask_again() {
    let g = two_groups_where(false, false, false);
    let theirs = |range: &str| StoreError::NotOwned {
        partition: range.to_string(),
        group: 0,
    };
    g.store.answer_as_routed(move |range, _| {
        asked::note(asked::OwnershipFacts {
            item: range.to_string(),
            owner_segment: "g0".into(),
            ..Default::default()
        });
        Err(theirs(range))
    });
    let refused = split(&g).await;
    assert!(
        meridian_bus::routing::is_ownership_refusal(&refused),
        "{refused}"
    );
    assert!(meridian_bus::refusal_facts(&refused).is_some(), "{refused}");
    let unread = |range: &str| StoreError::RecordUnread(format!("{range}: no answer"));
    for says in [0, 1] {
        g.store.answer_as_routed(move |range, _| {
            Err(match says {
                0 => theirs(range),
                _ => unread(range),
            })
        });
        let refused = split(&g).await;
        assert!(
            !meridian_bus::routing::is_ownership_refusal(&refused),
            "{refused}"
        );
        let status = meridian_bus::read_refusal_status(&refused).map(|(status, _, _)| status);
        assert_eq!(
            status,
            Some(meridian_bus::RefusalStatus::Unavailable),
            "{refused}"
        );
        assert_eq!(meridian_bus::refusal_retry_after(&refused), Some(1));
    }
    assert!(g.broker.handed.lock().unwrap().is_empty());
}

/// A write of rows on `any` is not looked at, and one held past its hold is
/// OVERLOADED, as before: nothing is said of a record write as of a routed
/// one until it is routed.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_of_rows_on_any_is_answered_as_before() {
    let g = two_groups_where(false, false, false);
    g.store
        .answer_as_routed(|range, _| panic!("{range} looked at"));
    g.store
        .hold_for("coinbase-1:daily", Duration::from_secs(30));
    let request = RecordPricesRequest {
        prices: vec![price("coinbase-1:daily", "k", "7")],
        want_id: String::new(),
    };
    let held = on_any(
        &g,
        0,
        service::RECORD_PRICES,
        "meridian.v1.RecordPricesRequest",
        request,
    )
    .await
    .unwrap_err();
    assert_eq!(
        meridian_bus::read_refusal(&held).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::Overloaded as i32),
        "{held}"
    );
}

/// The same of the analytics component's execution costs, which have a
/// handler of their own.
#[tokio::test(flavor = "multi_thread")]
async fn execution_costs_on_any_are_answered_as_before() {
    let g = two_groups_where(false, false, false);
    g.store.hold_for(
        meridian_domain::lake::EXECUTION_COST_DATASET,
        Duration::from_secs(30),
    );
    let cost = meridian_domain::v1::ExecutionCost {
        execution_id: "EXE-1".into(),
        account_id: "ACC-1".into(),
        benchmark: meridian_domain::v1::TcaBenchmark::Arrival as i32,
        meta: price("coinbase-1:daily", "k", "7").meta,
        ..Default::default()
    };
    let request = meridian_domain::v1::RecordExecutionCostsRequest { costs: vec![cost] };
    let held = on_any(
        &g,
        0,
        service::RECORD_EXECUTION_COSTS,
        "meridian.v1.RecordExecutionCostsRequest",
        request,
    )
    .await
    .unwrap_err();
    assert_eq!(
        meridian_bus::read_refusal(&held).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::Overloaded as i32),
        "{held}"
    );
}
