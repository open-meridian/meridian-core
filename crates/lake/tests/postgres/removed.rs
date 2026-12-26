//! A read's later page where retention removed rows since its first: its
//! place is a count of rows, so an answer made again is shorter before it.

use super::*;
use meridian_lake::partition_moves::{Asked, Ended};
use prost::Message;
use std::time::Duration;

/// A lake member over `store`, with no answer held but its own.
fn member(store: Arc<dyn Store>, datasets: &[&str]) -> Arc<meridian_bus::Bus> {
    let groups = meridian_changes::groups::Groups::default();
    let (bus, lake) = ha_lake_and_bus(store, groups, "coinbase-1", datasets[0]);
    let mut read_by_itself = kept(datasets);
    for entitled in &mut read_by_itself.entitlements {
        entitled.instance_id = "coinbase-1".into();
    }
    lake.configured(&read_by_itself);
    bus
}

/// The keys of a page of `subject`'s trades in `dataset`, and the cursor after it.
fn page(
    bus: &meridian_bus::Bus,
    of: (&str, &str),
    size: u32,
    cursor: &str,
) -> Result<(Vec<String>, String), String> {
    page_as_of(bus, of, size, cursor, 0)
}

/// [`page`], of a read naming the recorded time it reads as of.
fn page_as_of(
    bus: &meridian_bus::Bus,
    (dataset, subject): (&str, &str),
    size: u32,
    cursor: &str,
    as_of_ns: i64,
) -> Result<(Vec<String>, String), String> {
    let request = meridian_domain::v1::ListTradesRequest {
        subjects: vec![SubjectRef {
            entity_id: subject.to_string(),
            ..Default::default()
        }],
        sources: Some(meridian_domain::v1::SourceChoice {
            named_datasets: vec![dataset.to_string()],
            ..Default::default()
        }),
        after_watermark: Some(meridian_pb::v1::Watermark {
            partitions: vec![meridian_pb::v1::PartitionSequence {
                partition: dataset.to_string(),
                ..Default::default()
            }],
        }),
        page_size: size,
        cursor: cursor.to_string(),
        as_of_ns,
        ..Default::default()
    };
    let stamp = meridian_bus::Stamp {
        account_scope: Some(vec![]),
        ..Default::default()
    };
    let asked = bus.call_stamped(
        meridian_lake::service::LIST_TRADES,
        "meridian.v1.ListTradesRequest",
        request.encode_to_vec(),
        None,
        Some(Duration::from_secs(20)),
        &stamp,
    );
    let (_, reply) = tokio::runtime::Handle::current()
        .block_on(asked)
        .map_err(|refused| refused.to_string())?;
    let reply = meridian_domain::v1::ListTradesReply::decode(&reply[..]).unwrap();
    let keys = reply.trades.iter();
    let keys = keys.map(|trade| trade.meta.as_ref().unwrap().row_key.clone());
    Ok((keys.collect(), reply.next_cursor))
}

fn now() -> i64 {
    meridian_clock::Clock::now_ns(&SystemClock)
}

/// A page made again after retention removed a row before its place left out
/// as many rows as were removed. It is refused, and the read's first page
/// asked again answers what is kept. One read from the answer held, one after
/// another dataset's removal, and one whose cut-off is past the removal, are
/// answered.
#[test]
fn a_page_made_again_after_retention_removed_rows_is_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let store = Arc::new(store());
    let named = |tag: &str| format!("coinbase-1:{tag}-{}", now());
    let (dataset, other) = (named("removed"), named("beside"));
    for dataset in [&dataset, &other] {
        for (key, at) in [("t1", 1_000), ("t2", 2_000), ("t3", 3_000)] {
            let row = trade(dataset, key, "LCL-R", at);
            store.record(dataset, vec![row], at).unwrap();
        }
    }
    let of = (dataset.as_str(), "LCL-R");
    let members = [(); 2].map(|()| member(store.clone(), &[&dataset, &other]));
    let (first, cursor) = page(&members[0], of, 1, "").unwrap();
    assert_eq!(first, ["t1"]);
    let why = "retention under the dataset's licence: a test";
    assert_eq!(store.remove_before(&other, 1_500, why, now()).unwrap(), 1);
    let (beside, _) = page(&members[1], of, 1, &cursor).unwrap();
    assert_eq!(beside, ["t2"], "another dataset's removal");
    assert_eq!(store.remove_before(&dataset, 1_500, why, now()).unwrap(), 1);
    let (held, _) = page(&members[0], of, 1, &cursor).unwrap();
    assert_eq!(held, ["t2"], "read from the answer held");
    let third = member(store.clone(), &[&dataset, &other]);
    for _ in 0..2 {
        let refused = page(&third, of, 1, &cursor).unwrap_err();
        assert!(
            refused.contains("ask again from the first page"),
            "{refused}"
        );
    }
    let (first, cursor) = page(&third, of, 1, "").unwrap();
    let fourth = member(store, &[&dataset, &other]);
    let (second, _) = page(&fourth, of, 1, &cursor).unwrap();
    assert_eq!((first, second), (vec!["t2".into()], vec!["t3".to_string()]));
}

/// A read naming a past time, older than retention's last run: its first
/// page was read after the removal, so a page made again by another member
/// starts where it is due, and is answered.
#[test]
fn a_page_of_a_past_time_made_again_after_an_earlier_removal_is_answered() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let store = Arc::new(store());
    let dataset = format!("coinbase-1:past-{}", now());
    for (key, at) in [("t1", 1_000), ("t2", 2_000), ("t3", 3_000), ("t4", 4_000)] {
        let row = trade(&dataset, key, "LCL-R", at);
        store.record(&dataset, vec![row], at).unwrap();
    }
    let why = "retention under the dataset's licence: a test";
    assert_eq!(store.remove_before(&dataset, 1_500, why, now()).unwrap(), 1);
    let of = (dataset.as_str(), "LCL-R");
    let mut cursor = String::new();
    for due in ["t2", "t3", "t4"] {
        // A member of its own each page, so every one is made again.
        let bus = member(store.clone(), &[&dataset]);
        let (keys, next) = page_as_of(&bus, of, 1, &cursor, 9_000).unwrap();
        assert_eq!(keys, [due]);
        cursor = next;
    }
    assert_eq!(cursor, "", "the read's last page");
}

/// Two reads alike naming one past time share the answer held. The second's
/// first page, made after a removal, holds a shorter one: the first's cursor
/// is refused there, and not answered past the rows it is owed.
#[test]
fn a_page_read_from_a_shorter_answer_held_is_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let store = Arc::new(store());
    let dataset = format!("coinbase-1:shared-{}", now());
    for (key, at) in [("t1", 1_000), ("t2", 2_000), ("t3", 3_000), ("t4", 4_000)] {
        let row = trade(&dataset, key, "LCL-R", at);
        store.record(&dataset, vec![row], at).unwrap();
    }
    let of = (dataset.as_str(), "LCL-R");
    let bus = member(store.clone(), &[&dataset]);
    let (first, longer) = page_as_of(&bus, of, 1, "", 9_000).unwrap();
    assert_eq!(first, ["t1"]);
    let why = "retention under the dataset's licence: a test";
    assert_eq!(store.remove_before(&dataset, 1_500, why, now()).unwrap(), 1);
    let (first, shorter) = page_as_of(&bus, of, 1, "", 9_000).unwrap();
    assert_eq!(first, ["t2"]);
    let refused = page_as_of(&bus, of, 1, &longer, 9_000).unwrap_err();
    assert!(
        refused.contains("ask again from the first page"),
        "{refused}"
    );
    let (second, _) = page_as_of(&bus, of, 1, &shorter, 9_000).unwrap();
    assert_eq!(second, ["t3"]);
}

/// A page made again where the rows removed were another database's than the
/// one asked first: a split's child, moved, and its own group's removal.
#[test]
fn a_page_made_again_after_retention_removed_rows_in_another_database_is_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = across("removed", true);
    let lower = a.lower();
    let ended = a.mover().run(&lower, 1, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
    let last = trade(&a.dataset, "l9", &a.low, 90);
    a.one.record(&a.dataset, vec![last], 5_000).unwrap();
    let of = (a.dataset.as_str(), a.low.as_str());
    let members = [(); 2].map(|()| member(a.zero.clone(), &[&a.dataset]));
    let (whole, _) = page(&members[0], of, 100, "").unwrap();
    assert_eq!(whole.last().map(String::as_str), Some("l9"), "{whole:?}");
    let before_last = whole.len() as u32 - 1;
    let (_, cursor) = page(&members[0], of, before_last, "").unwrap();
    let why = "retention under the dataset's licence: a test";
    let removed = a.one.remove_before(&a.dataset, 2_000, why, now()).unwrap();
    assert!(removed > 0, "database 1's");
    let refused = page(&members[1], of, before_last, &cursor);
    let refused = refused.expect_err("rows before its place are gone");
    assert!(
        refused.contains("ask again from the first page"),
        "{refused}"
    );
}
