//! A page's rows and a listing past their member's share of the lock table,
//! each made in runs of whole datasets as a read of rows is (`runs.rs`):
//! what one transaction answers, each run counted alone.

use super::runs::{named, of_all};
use super::*;

/// A member of `lake` whose share has room for one of its datasets at a
/// time beside a read of `small`, held under way; and what lets that go.
fn beside_a_read(lake: &Lake, small: &str) -> (Arc<PostgresStore>, Sender<()>, JoinHandle<()>) {
    let store = lake.member(3).with_lock_budget(A_READ * 3 / 2);
    let store = Arc::new(store.with_waits(Duration::from_millis(500)));
    let (go, reading) = held(&store, small);
    assert_eq!(store.locks_in_flight().1, A_READ / 2);
    (store, go, reading)
}

/// `lake`, and a dataset of half the others' months.
fn with_a_small_one(lake: &Lake) -> String {
    let small = unique("coinbase-1:small");
    let row = trade(&small, "m0", "INS-1", FROM_NS);
    lake.member(1).record(&small, vec![row], 1).unwrap();
    lake.made(&small, 1..MONTHS / 2);
    small
}

/// A page's rows of four datasets, asked in no dataset's order, come back in
/// their places' order, one that is gone and one that is no row's own left
/// out, where one transaction would wait for the whole share; and the heads
/// said are every dataset's.
#[test]
fn a_pages_rows_past_the_share_are_read_in_runs_in_their_places_order() {
    let lake = named();
    let small = with_a_small_one(&lake);
    let whole = lake.member(1).with_lock_budget(0);
    let rows = whole.read(&of_all(&lake, false)).unwrap();
    let chosen: Vec<_> = rows.iter().map(place_of).collect();
    assert_eq!(chosen.len(), 8);
    // Each dataset's two rows four places apart, no dataset beside its next.
    let mut places: Vec<_> = [5, 0, 3, 6, 4, 1, 2, 7].map(|n| chosen[n].clone()).into();
    places.insert(2, (chosen[7].0.clone(), 99, chosen[7].2));
    places.insert(5, (chosen[0].0.clone(), chosen[0].1, chosen[7].2 ^ 1));
    let asked = whole.rows_at(DataType::Trade, &places, 0).unwrap();
    let kept: Vec<_> = asked.iter().map(place_of).collect();
    assert_eq!(kept, [5, 0, 3, 6, 4, 1, 2, 7].map(|n| chosen[n].clone()));

    let (store, go, reading) = beside_a_read(&lake, &small);
    meridian_lake::postgres::stamp_from_snapshot();
    let found = store.rows_at(DataType::Trade, &places, 0);
    let heads = meridian_lake::postgres::snapshot_heads();
    go.send(()).unwrap();
    reading.join().unwrap();
    assert_eq!(found.unwrap(), asked);
    let each = lake.datasets.iter().map(|of| (of.clone(), 2)).collect();
    assert_eq!(heads, Some(each));
    assert_eq!(store.locks_in_flight().1, 0);
}

/// A listing of four datasets answers what one transaction does, though in
/// its runs' order, where one would wait for the whole share; and its
/// cut-off is every run's.
#[test]
fn a_listing_past_the_share_is_read_in_runs() {
    let lake = named();
    let small = with_a_small_one(&lake);
    let whole = lake.member(1).with_lock_budget(0);
    for dataset in &lake.datasets {
        for (key, now_ns) in [("A", 10), ("B", 20)] {
            let mut row = listed_series(dataset, "INS-1", key, "2026-11-20", false);
            // In a month the dataset has.
            row.meta_mut().valid_from_ns = FROM_NS;
            whole.record(dataset, vec![row], now_ns).unwrap();
        }
    }
    let subjects = ["INS-1".to_string()];
    let listing = |store: &PostgresStore, as_of_ns| {
        // One dataset named twice, as a read may.
        let datasets = of_all(&lake, true).datasets;
        let mut listed = store.listing(&datasets, &subjects, as_of_ns)?;
        listed.sort_by(|a, b| (&a.dataset, &a.series).cmp(&(&b.dataset, &b.series)));
        Ok::<_, StoreError>(listed)
    };
    let (store, go, reading) = beside_a_read(&lake, &small);
    meridian_lake::postgres::stamp_from_snapshot();
    let found = [0, 15].map(|as_of_ns| listing(&store, as_of_ns));
    let heads = meridian_lake::postgres::snapshot_heads();
    go.send(()).unwrap();
    reading.join().unwrap();
    for ((found, as_of_ns), many) in found.into_iter().zip([0, 15]).zip([8, 4]) {
        let found = found.unwrap();
        assert_eq!(found.len(), many, "as of {as_of_ns}");
        assert_eq!(found, listing(&whole, as_of_ns).unwrap());
    }
    let each = lake.datasets.iter().map(|of| (of.clone(), 4)).collect();
    assert_eq!(heads, Some(each));
    assert_eq!(store.locks_in_flight().1, 0);
}
