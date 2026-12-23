//! What the lake answers of a key once its range has moved between
//! databases (step 3d; the lake spec's 6.4; DL 2026-12-23, "The lake's
//! latest rows"): each key once, at its version in force, whichever range
//! holds that version -- a split's child moves without its parent, whose
//! rows stay read where they are.

use super::*;
use meridian_domain::v1::QualityState;
use meridian_lake::partition_moves::{Asked, Ended};

/// A trade whose price is `price`, so a row key's next version.
pub(super) fn priced(dataset: &str, key: &str, subject: &str, price: u64) -> Observation {
    priced_at(dataset, key, subject, price, 10)
}

/// [`priced`], valid from `valid_from_ns`.
pub(super) fn priced_at(
    dataset: &str,
    key: &str,
    subject: &str,
    price: u64,
    valid_from_ns: i64,
) -> Observation {
    let mut row = trade(dataset, key, subject, valid_from_ns);
    if let Observation::Trade(trade) = &mut row {
        let amount = trade.price.as_mut().unwrap().amount.as_mut().unwrap();
        amount.low = price;
    }
    row
}

/// A rate published at `published`, its value its own.
pub(super) fn rated(dataset: &str, key: &str, subject: &str, published: i64) -> Observation {
    let value = published as u64;
    rate_row(dataset, key, subject, value, published, QualityState::Valid)
}

/// [`across`], its dataset written on: a key of three versions, and two
/// rates whose version in force is an earlier one, published later.
pub(super) fn written_on(tag: &str) -> Across {
    let a = across(tag, false);
    let (dataset, low) = (&a.dataset, &a.low);
    for (at_ns, rows) in [
        (
            2_000,
            vec![
                priced(dataset, "l0", low, 7),
                rated(dataset, "r0", low, 300),
            ],
        ),
        (
            3_000,
            vec![
                priced(dataset, "l0", low, 8),
                rated(dataset, "r1", low, 300),
            ],
        ),
        (
            4_000,
            vec![
                rated(dataset, "r0", low, 200),
                rated(dataset, "r1", low, 100),
            ],
        ),
    ] {
        a.zero.record(dataset, rows, at_ns).unwrap();
    }
    a
}

/// [`written_on`], split, its lower half written on: rate r1's version in
/// force is the parent's, its latest the child's; trade l1 is the child's
/// alone.
fn split_on(tag: &str) -> Across {
    let a = written_on(tag);
    let (dataset, low) = (&a.dataset, &a.low);
    a.zero
        .split_partition(dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    let rows = vec![
        rated(dataset, "r1", low, 200),
        priced(dataset, "l1", low, 5),
    ];
    a.zero.record(dataset, rows, 6_000).unwrap();
    a
}

/// `partition` moved to writer group `target`, and so to its database, as
/// a mover moves it, and its owners read again by every member.
fn moved(a: &Across, partition: &str, target: u32) {
    let ended = a.mover().run(partition, target, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
}

/// A read's rows as the store hands them on, `(row key, version)` each, in
/// the keys' order: never chosen from again, as a read's caller may.
fn answered(a: &Across, query: &Query) -> Vec<(String, u64)> {
    let mut read: Vec<(String, u64)> = a
        .zero
        .read(query)
        .unwrap()
        .iter()
        .map(|row| (row.meta().row_key.clone(), row.meta().version))
        .collect();
    read.sort();
    read
}

fn rates(a: &Across, latest_only: bool, when: When) -> Query {
    Query {
        data_type: DataType::Rate,
        when,
        ..latest_query(&a.dataset, &a.low, latest_only)
    }
}

fn keyed(rows: &[(&str, u64)]) -> Vec<(String, u64)> {
    rows.iter().map(|(key, v)| (key.to_string(), *v)).collect()
}

/// A rate whose later version was published earlier, its version in force
/// in the parent of the child that moved: a latest read answers the version
/// in force, windowed or not. Before, the read over two databases kept the
/// higher version of the two they answered, never the one in force.
#[test]
fn a_rate_whose_later_version_was_published_earlier_keeps_its_version_in_force_across_a_move() {
    let a = split_on("lake-moved-force");
    let windowed = rates(&a, true, When::Latest { at_ns: 1_000 });
    let every = rates(&a, false, When::Latest { at_ns: 0 });
    let before = (answered(&a, &windowed), answered(&a, &every));
    assert_eq!(before.1, keyed(&[("r0", 1), ("r1", 1)]));
    moved(&a, &a.lower(), 1);
    assert_eq!((answered(&a, &windowed), answered(&a, &every)), before);
}
