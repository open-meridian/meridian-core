//! Retention names its dataset's own ranges: it locks no other's month, and
//! removes the rows it removed when it named none.

use super::*;

/// What a lake keeps, each database's: its rows, the latest of each key, and
/// each range's keys in force and its log's start; `other` and the lake's
/// own dataset by names that two lakes share, and no subject's.
fn keeps(a: &Across, other: &str) -> Vec<Vec<String>> {
    let of = |url: &Scratch| {
        let mut raw = postgres::Client::connect(url, postgres::NoTls).unwrap();
        let sql = "SELECT concat_ws('|', 'row', dataset, partition, row_key, version, sequence)
                     FROM lake_row
                   UNION ALL SELECT concat_ws('|', 'latest', (to_jsonb(l) - '{anchor,subject}'::text[])::text) FROM lake_latest l
                   UNION ALL SELECT concat_ws('|', 'range', dataset, in_force, kept_from)
                     FROM lake_partition";
        let rows = raw.query(sql, &[]).unwrap();
        let named = |row: &postgres::Row| {
            let row = row.get::<_, String>(0);
            row.replace(other, "OTHER").replace(&a.dataset, "ITS")
        };
        let mut rows: Vec<String> = rows.iter().map(named).collect();
        rows.sort();
        rows
    };
    a.urls.iter().map(of).collect()
}

/// A dataset split in two, its lower half moved to the second database and
/// its copy left in the first, another dataset beside it, and what each
/// group's retention removed of rows recorded before 2,000. `unnamed`: with a
/// range's table no record names, so its statements name none, as they did.
fn after_retention(unnamed: bool) -> (Vec<u64>, Vec<Vec<String>>) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = across("by-range", true);
    let other = (0..).map(|n| format!("{}-other{n}", a.dataset));
    let other = { other }
        .find(|of| meridian_changes::groups::owner(of, 2) == 0)
        .unwrap();
    let closing = |of: &str, key: &str, price| close(of, key, &a.low, "2026-10-15", price);
    // Its rows as old, and one key of each restated since.
    for of in [&a.dataset, &other] {
        let old = vec![closing(of, "gone", 20), closing(of, "stays", 21)];
        a.zero.record(of, old, 1_300).unwrap();
    }
    let restated = closing(&other, "stays", 22);
    a.zero.record(&other, vec![restated], 5_000).unwrap();
    for store in &a.zeros {
        store.pin_owners().unwrap();
    }
    let ended = a.mover().run(&a.lower(), 1, &Default::default());
    assert!(
        matches!(ended, Ok(meridian_lake::partition_moves::Ended::Moved(_))),
        "{ended:?}"
    );
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
    let restated = closing(&a.dataset, "stays", 22);
    a.one.record(&a.dataset, vec![restated], 5_000).unwrap();
    if unnamed {
        for url in &a.urls {
            let mut raw = postgres::Client::connect(url, postgres::NoTls).unwrap();
            let sql = "CREATE TABLE lake_row_unnamed PARTITION OF lake_row
                       FOR VALUES IN ('nobody')";
            raw.batch_execute(sql).unwrap();
        }
    }
    let of = |kept: &[Vec<String>], start: &str| -> Vec<String> {
        let each = kept.iter().flatten();
        each.filter(|it| it.starts_with(start)).cloned().collect()
    };
    let before = keeps(&a, &other);
    let removed = [&a.zero, &a.one].map(|store| {
        let why = "retention under the dataset's licence: a test";
        store.remove_before(&a.dataset, 2_000, why, 6_000).unwrap()
    });
    let kept = keeps(&a, &other);
    // Every old row of the dataset, and none of the other's.
    let its = of(&kept, "row|ITS|");
    assert!(its.len() == 1 && its[0].contains("|stays|"), "{its:?}");
    let others = |kept: &[Vec<String>]| of(kept, "row|OTHER|");
    assert_eq!(others(&kept), others(&before));
    assert_eq!(others(&kept).len(), 3);
    (removed.to_vec(), kept)
}

#[test]
fn retention_by_its_ranges_removes_what_it_did_when_it_named_none() {
    let by_its_ranges = after_retention(false);
    let naming_none = after_retention(true);
    assert!(by_its_ranges.0.iter().all(|n| *n > 0), "in both databases");
    assert_eq!(by_its_ranges, naming_none);
}

/// Of a range whose record is gone no name is known: its rows go all the
/// same, by the statement that names none.
#[test]
fn rows_of_a_range_nothing_names_are_removed() {
    let lake = Lake::of(2);
    let [dataset, other] = &lake.datasets[..] else {
        panic!("two")
    };
    let store = lake.member(2);
    store.split_partition(dataset, "a", "halves", 2).unwrap();
    let later = trade(dataset, "later", "INS-1", FROM_NS);
    store.record(dataset, vec![later], 2).unwrap();
    let mut raw = lake.raw();
    // The dataset's own range's, that its halves were split from.
    let sql = "DELETE FROM lake_partition WHERE dataset = $1";
    assert_eq!(raw.execute(sql, &[dataset]).unwrap(), 1);
    assert_eq!(store.remove_before(dataset, 3, "a test's", 4).unwrap(), 2);
    let sql = "SELECT dataset FROM lake_row";
    let left = raw.query(sql, &[]).unwrap();
    let left: Vec<String> = left.iter().map(|row| row.get(0)).collect();
    assert_eq!(left, std::slice::from_ref(other));
}

/// Another dataset's month held by whatever takes it whole: retention of
/// this one neither waits behind it nor is counted at the gate for it.
#[test]
fn retention_locks_no_other_datasets_month() {
    let lake = Lake::of(2);
    let [dataset, other] = &lake.datasets[..] else {
        panic!("two")
    };
    let mut raw = lake.raw();
    let mut tx = raw.transaction().unwrap();
    let sql = "SELECT i.inhrelid::regclass::text FROM pg_inherits i
                WHERE i.inhparent = to_regclass('lake_row_' ||
                      left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 16)) LIMIT 1";
    let month: String = tx.query_one(sql, &[other]).unwrap().get(0);
    tx.batch_execute(&format!("LOCK TABLE {month} IN ACCESS EXCLUSIVE MODE"))
        .unwrap();
    // Room for its own months, and not for every month of the lake beside
    // another read.
    let store = lake.member(4).with_waits(Duration::from_millis(300));
    let store = Arc::new(store.with_lock_budget(A_READ + 16 * MONTHS));
    let (go, reading) = held(&store, dataset);
    let round = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        std::thread::spawn(move || store.remove_before(&dataset, 2, "a test's", 3))
    };
    let ended = soon(|| round.is_finished());
    tx.rollback().unwrap();
    go.send(()).unwrap();
    reading.join().unwrap();
    assert_eq!(round.join().unwrap().unwrap(), 1);
    assert!(ended, "it waited behind the other's month");
}
