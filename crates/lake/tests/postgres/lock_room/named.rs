//! A dataset too wide for its database's lock table is named to the caller
//! by its own place in the request, by every read the lake's service makes.

use super::*;
use meridian_bus::{refusal_fields, Bus, BusError, Stamp};
use meridian_domain::v1::{
    ListExpirationsRequest, ListTradesReply, ListTradesRequest, PartitionSequence, SourceChoice,
    Watermark,
};
use meridian_lake::service;
use prost::Message;

/// Asked as the reader's sidecar asks, `kind` a request's name.
fn asked<Q: Message>(bus: &Bus, topic: &str, kind: &str, q: Q) -> Result<Vec<u8>, String> {
    let stamp = Stamp {
        account_scope: Some(vec![]),
        ..Default::default()
    };
    let wait = Some(Duration::from_secs(60));
    let kind = format!("meridian.v1.{kind}Request");
    let answer = bus.call_stamped(topic, &kind, q.encode_to_vec(), None, wait, &stamp);
    match tokio::runtime::Handle::current().block_on(answer) {
        Ok((_, payload)) => Ok(payload),
        Err(BusError::HandlerFailed { detail, .. }) => Err(detail),
        Err(other) => panic!("{topic}: {other}"),
    }
}

/// A row of a mebibyte: a page of an answer of eight holds them by place.
fn large(dataset: &str, row_key: &str) -> Observation {
    let mut row = trade(dataset, row_key, "INS-1", FROM_NS);
    if let Observation::Trade(of) = &mut row {
        of.benchmark_instrument_id = "x".repeat(1 << 20);
    }
    row
}

#[test]
fn a_dataset_too_wide_is_named_by_its_place_in_the_request() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _within = runtime.enter();
    let lake = Lake::of(1);
    let wide = &lake.datasets[0];
    let store = Arc::new(lake.member(4).with_lock_budget(4 * A_READ));
    let rows = (0..8).map(|n| large(wide, &format!("k{n}"))).collect();
    store.record(wide, rows, 2).unwrap();
    let kinds = ["meridian.v1.Trade", "meridian.v1.ListedSeries"];
    let (bus, _served) = bounded::serve(Arc::clone(&store), wide, &kinds, None);
    let trades = |named: &[&str], cursor: &str| {
        let request = ListTradesRequest {
            subjects: vec![meridian_domain::v1::SubjectRef {
                entity_id: "INS-1".into(),
                ..Default::default()
            }],
            sources: Some(SourceChoice {
                named_datasets: named.iter().map(|of| of.to_string()).collect(),
                ..Default::default()
            }),
            after_watermark: Some(Watermark {
                partitions: vec![PartitionSequence {
                    partition: wide.clone(),
                    ..Default::default()
                }],
            }),
            page_size: 1,
            cursor: cursor.into(),
            ..Default::default()
        };
        asked(&bus, service::LIST_TRADES, "ListTrades", request)
    };
    let second = ["other-1:none", wide.as_str()];
    let first = ListTradesReply::decode(&trades(&second, "").unwrap()[..]).unwrap();
    assert!(!first.next_cursor.is_empty());

    lake.made(wide, MONTHS..5 * MONTHS);
    // Known to every read once one has found it so.
    read(&store, wide).unwrap_err();
    let expirations = ListExpirationsRequest {
        underlying_id: "INS-1".into(),
        ..Default::default()
    };
    let kind = "ListExpirations";
    let listing = asked(&bus, service::LIST_EXPIRATIONS, kind, expirations);
    let its_place = "sources.named_datasets[1]";
    for (what, refused, fields) in [
        (
            "a page",
            trades(&second, &first.next_cursor),
            &[its_place][..],
        ),
        ("a read", trades(&second, ""), &[its_place]),
        ("a read naming none", trades(&[], ""), &[]),
        ("a listing, which names none", listing, &[]),
    ] {
        let said = refused.expect_err(what);
        let (reason, words) = meridian_bus::read_refusal(&said).expect("a reason");
        let too_wide = meridian_pb::v1::RefusalReason::TooWide as i32;
        assert_eq!(reason, too_wide, "{what}: {said}");
        assert!(meridian_bus::refusal_facts(&said).is_some(), "{what}");
        assert_eq!(refusal_fields(&said), fields, "{what}");
        assert!(words.contains(wide.as_str()), "{what}: {words}");
        assert!(words.contains("max_locks_per_transaction"), "{words}");
        assert!(words.contains("the ha profile"), "{words}");
    }
}

/// `asked`, given up on after a tenth of a second: what it was refused with.
fn refused<T: std::fmt::Debug>(asked: impl FnOnce() -> Result<T, StoreError>) -> StoreError {
    let end = Deadline::after(Duration::from_millis(100));
    answering::until(end, asked).expect_err("there is no room for it")
}

/// Whether `said` tells how more would go beside each other.
fn says_what_holds_more(said: &str) -> bool {
    let all = ["goes alone", "max_locks_per_transaction", "the ha profile"];
    all.iter().all(|part| said.contains(part))
}

/// A lake whose first dataset's read passes the share of the member given,
/// where a read or a write of the second fits it.
fn deep_and_not() -> (Lake, Arc<PostgresStore>) {
    let lake = Lake::of(2);
    lake.made(&lake.datasets[0], MONTHS..3 * MONTHS);
    let store = Arc::new(lake.member_of(A_WRITE));
    // Its epoch adopted, which no ask with an end does.
    let other = &lake.datasets[1];
    let again = vec![trade(other, "m0", "INS-1", FROM_NS)];
    store.record(other, again, 2).unwrap();
    (lake, store)
}

#[test]
fn a_write_refused_behind_a_lone_deep_read_is_told_what_holds_more() {
    let (lake, store) = deep_and_not();
    let (deep, other) = (&lake.datasets[0], &lake.datasets[1]);
    let write = || store.record(other, vec![trade(other, "w", "INS-1", FROM_NS)], 2);

    let (go, first) = held(&store, deep);
    let said = refused(write);
    go.send(()).unwrap();
    first.join().unwrap();
    assert!(matches!(said, StoreError::Held(_)), "{said:?}");
    let said = said.on_the_bus();
    assert!(says_what_holds_more(&said), "{said}");

    // Behind one that fits the share, today's words.
    let (go, first) = held(&store, other);
    let said = refused(write);
    go.send(()).unwrap();
    first.join().unwrap();
    assert!(matches!(said, StoreError::Held(_)), "{said:?}");
    let said = said.on_the_bus();
    assert!(said.contains("no room yet"), "{said}");
    assert!(said.ends_with("; ask again"), "{said}");
}

#[test]
fn a_read_refused_behind_a_lone_deep_read_or_deep_itself_is_told_what_holds_more() {
    let (lake, store) = deep_and_not();
    let (deep, other) = (&lake.datasets[0], &lake.datasets[1]);
    for (first, asked) in [(deep, other), (other, deep)] {
        let (go, reading) = held(&store, first);
        let said = refused(|| read(&store, asked)).to_string();
        go.send(()).unwrap();
        reading.join().unwrap();
        assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
        assert!(says_what_holds_more(&said), "{said}");
    }

    // Behind two that fill the share between them, today's words.
    let (one, two) = (held(&store, other), held(&store, other));
    let said = refused(|| read(&store, other)).to_string();
    for (go, reading) in [one, two] {
        go.send(()).unwrap();
        reading.join().unwrap();
    }
    assert!(said.contains("; ask again [sqlstate"), "{said}");
}
