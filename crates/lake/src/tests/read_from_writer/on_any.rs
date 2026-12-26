//! What a reader member answers a read the broker delivers on `any` that
//! needs the writer's own acts or memory, where no member hands a read on
//! (M5 5.3): "not the owner", naming the control partition's writer as the
//! ownership record's row says it, never as this member's own view does.

use meridian_bus::routing::{self, Heard, Next, OwnerMap, Retry};

use super::*;
use meridian_changes::assignment::Assigned;

/// `request` of `topic` as the broker delivers it to `member`: on `any`, or
/// addressed as `sent` says.
async fn delivered(
    m: &Members,
    member: usize,
    topic: &'static str,
    (payload_type, payload): (&str, Vec<u8>),
    sent: &routing::Address,
) -> Result<Vec<u8>, String> {
    let handler = Arc::clone(&m.broker.offered.lock().unwrap()[topic][member]);
    let mut envelope = envelope("reporting-1", true, "");
    envelope.meta.as_mut().unwrap().topic = topic.into();
    envelope.payload_type = payload_type.into();
    envelope.payload = payload;
    let routed: Vec<_> = sent.routed.iter().cloned().collect();
    let asked = (sent.owner != routing::ANY).then(|| Asked::new(&sent.owner, &routed));
    tokio::task::spawn_blocking(move || match asked {
        Some(asked) => asked::within(asked, || handler(envelope)),
        None => handler(envelope),
    })
    .await
    .unwrap()
    .map(|(_, reply)| reply)
}

fn datasets_listed() -> (&'static str, Vec<u8>) {
    let request = ListDatasetsRequest::default().encode_to_vec();
    ("meridian.v1.ListDatasetsRequest", request)
}

fn prices_listed() -> (&'static str, Vec<u8>) {
    let request = btc_on("2026-10-07").encode_to_vec();
    ("meridian.v1.ListPricesRequest", request)
}

/// The record's row of the control partition, `group`'s at epoch 7.
fn control_of(group: u32) -> Assigned {
    Assigned {
        writer_group: group,
        database: Some(group),
        moving_to: None,
        token: meridian_changes::token::Token {
            generation: 2,
            epoch: 7,
        },
        closed_sequence: None,
        item_epoch: None,
    }
}

fn facts_of(refused: &str) -> asked::OwnershipFacts {
    assert!(routing::is_ownership_refusal(refused), "{refused}");
    match meridian_bus::refusal_facts(refused).and_then(|facts| facts.kind) {
        Some(meridian_pb::v1::refusal_facts::Kind::Ownership(facts)) => facts,
        other => panic!("no ownership facts: {other:?} in {refused}"),
    }
}

/// A read that raises a want, and one that lists each dataset's liveness,
/// taken by a reader first: each reaches the writer in the one re-route its
/// asker makes by the facts, and is answered there once, its want raised
/// once and by the writer.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_on_any_that_needs_the_writer_reaches_it_in_one_re_route() {
    let m = members_where(&configuration(true, &[]), false);
    let mut wanted = m.writer_bus.subscribe_every(service::OBSERVATIONS_WANTED);
    for (topic, request) in [
        (service::LIST_DATASETS, datasets_listed()),
        (service::LIST_PRICES, prices_listed()),
    ] {
        let row = routing::row(topic).unwrap();
        let (map, mut retry) = (OwnerMap::new(), Retry::default());
        let (mut sent, mut asked_of) = (routing::Address::any(), Vec::new());
        loop {
            // The queue group gives the first to the reader; `g0` is the
            // writer's alone.
            let member = match sent.owner.as_str() {
                routing::ANY => READER,
                "g0" => WRITER,
                other => panic!("{topic} sent to {other}"),
            };
            asked_of.push(member);
            let refused = match delivered(&m, member, topic, request.clone(), &sent).await {
                Ok(_) => break,
                Err(refused) => refused,
            };
            let facts = facts_of(&refused);
            assert_eq!(
                (facts.item.as_str(), facts.owner_segment.as_str()),
                ("control", "g0")
            );
            let heard = Heard::Ownership(Some(facts));
            match retry.after(&heard, &map, &row, "control", false, &sent) {
                Next::Send(to) | Next::ReadFirst(to) => sent = to,
                _ => panic!("{topic} not asked again after {asked_of:?}: {refused}"),
            }
        }
        assert_eq!(asked_of, [READER, WRITER], "{topic}");
    }
    let first = tokio::time::timeout(Duration::from_secs(5), wanted.recv()).await;
    assert!(first.is_ok_and(|want| want.is_some()), "no want raised");
    let second = tokio::time::timeout(Duration::from_millis(300), wanted.recv()).await;
    assert!(second.is_err(), "wanted twice");
}

/// The owner named is the record's row's, never this member's own view; and
/// the row unread, the read is to be asked again and no owner is named. A
/// member that hands reads on is answered by the writer, the record unasked.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_on_any_names_the_records_owner_or_is_to_be_asked_again() {
    let m = members_where(&configuration(true, &[]), false);
    let any = routing::Address::any();
    let list = |m, member| delivered(m, member, service::LIST_DATASETS, datasets_listed(), &any);
    m.store.answer_in_record(|item| {
        assert_eq!(item, meridian_changes::CONTROL);
        Ok(Some(control_of(1)))
    });
    let facts = facts_of(&list(&m, READER).await.unwrap_err());
    assert_eq!(facts.owner_segment, "g1");
    assert_eq!((facts.owner_generation, facts.owner_epoch), (2, 7));

    let unread = || crate::store::StoreError::RecordUnread("no answer".into());
    m.store.answer_in_record(move |_| Err(unread()));
    let refused = list(&m, READER).await.unwrap_err();
    assert!(!routing::is_ownership_refusal(&refused), "{refused}");
    let status = meridian_bus::read_refusal_status(&refused).map(|(status, _, _)| status);
    let unavailable = Some(meridian_bus::RefusalStatus::Unavailable);
    assert_eq!(status, unavailable, "{refused}");
    assert_eq!(meridian_bus::refusal_retry_after(&refused), Some(1));

    let m = members(&configuration(true, &[]));
    m.store
        .answer_in_record(|_| panic!("the record asked of a read handed on"));
    list(&m, READER).await.expect("answered by the writer");
}

/// An asker whose map holds the control partition's token already follows
/// the facts to its writer: they carry the row's token, which is not below
/// the map's. With none, it would ask the readers again.
#[tokio::test(flavor = "multi_thread")]
async fn an_asker_that_knows_controls_token_follows_the_reader_to_its_writer() {
    let m = members_where(&configuration(true, &[]), false);
    m.store.answer_in_record(|_| Ok(Some(control_of(0))));
    let any = routing::Address::any();
    let refused = delivered(&m, READER, service::LIST_DATASETS, datasets_listed(), &any)
        .await
        .unwrap_err();
    let row = routing::row(service::LIST_DATASETS).unwrap();
    let map = OwnerMap::new();
    map.correct(row.store, "control", "g0", Token::new(2, 7), 0);
    let heard = Heard::Ownership(Some(facts_of(&refused)));
    let next = Retry::default().after(&heard, &map, &row, "control", false, &any);
    let to = match next {
        Next::Send(to) => to,
        other => panic!("not sent to the writer: {other:?}"),
    };
    assert_eq!(to.owner, "g0");
    delivered(&m, WRITER, service::LIST_DATASETS, datasets_listed(), &to)
        .await
        .expect("answered by its writer");
}
