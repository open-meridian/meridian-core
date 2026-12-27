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

/// A range's table, as a move's copy makes it before the range is opened.
const MAKES_A_RANGE: &str = "SELECT lake_make_range($1)";

/// Once a round of retention waits for a record of a range that is held: its
/// ranges named, and nothing removed yet.
fn until_it_stops(looks: &mut postgres::Client) {
    let end = Deadline::after(Duration::from_secs(10));
    let sql = "SELECT 1 FROM pg_stat_activity
                WHERE datname = current_database() AND wait_event_type = 'Lock'
                  AND query LIKE '%FROM lake_partition%FOR UPDATE%'";
    while looks.query_opt(sql, &[]).unwrap().is_none() {
        assert!(!end.left().is_zero(), "the round never stopped");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A dataset split in two, its lower half moved to the second database and
/// its copy left in the first, another dataset beside it, and what each
/// group's retention removed of rows recorded before 2,000. `unnamed`: with a
/// table of a range of it no record names, so its statements name none, as
/// they did.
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
            let range = format!("{}/0000-0000", a.dataset);
            raw.execute(MAKES_A_RANGE, &[&range]).unwrap();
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

/// A move copies a range into the database without the dataset's lock. One
/// copied in after a round named its ranges is not looked at by the round's
/// statements, which would take its keys' latest for rows gone: the round is
/// taken back whole, and the next removes that range's old rows too.
#[test]
fn a_range_copied_in_as_rows_are_removed_takes_the_round_back() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = across("came-meanwhile", true);
    let upper = format!("{}/8000-ffff", a.dataset);
    let high = halves_of("came-meanwhile").1;
    let late = trade(&a.dataset, "h-late", &high, 13);
    a.zero.record(&a.dataset, vec![late], 5_000).unwrap();
    let moves = |range: &str| {
        let ended = a.mover().run(range, 1, &Default::default());
        assert!(
            matches!(ended, Ok(meridian_lake::partition_moves::Ended::Moved(_))),
            "{ended:?}"
        );
        for store in a.zeros.iter().chain(&a.ones) {
            store.read_owners().unwrap();
        }
    };
    moves(&a.lower());
    // Held, the round stops at the lower half's record: its ranges named, and
    // nothing removed yet.
    let connect = || postgres::Client::connect(&a.urls[1], postgres::NoTls).unwrap();
    let (mut holder, mut looks) = (connect(), connect());
    let mut held = holder.transaction().unwrap();
    let sql = "SELECT 1 FROM lake_partition WHERE dataset = $1 FOR UPDATE";
    assert_eq!(held.execute(sql, &[&a.lower()]).unwrap(), 1);
    let retains = |store: &PostgresStore, dataset: &str| {
        let why = "retention under the dataset's licence: a test";
        store.remove_before(dataset, 2_000, why, 6_000)
    };
    let round = {
        let (store, dataset) = (Arc::clone(&a.ones[1]), a.dataset.clone());
        std::thread::spawn(move || retains(&store, &dataset))
    };
    until_it_stops(&mut looks);
    moves(&upper);
    let kept = keeps(&a, "no other");
    let of = |kept: &[Vec<String>], key: &str| -> Vec<String> {
        let mut both = kept[1].iter().filter(|it| it.contains(key));
        let named = |start: &str| both.clone().any(|it| it.starts_with(start));
        assert_eq!(named("row|"), named("latest|"), "{key}");
        both.by_ref().cloned().collect()
    };
    assert_eq!(of(&kept, "h-late").len(), 2, "copied in: {kept:?}");
    held.rollback().unwrap();
    let ended = round.join().unwrap();
    assert_eq!(keeps(&a, "no other"), kept, "{ended:?}");
    let said = ended.unwrap_err();
    assert!(matches!(said, StoreError::Held(_)), "{said:?}");
    assert!(said.to_string().contains("a range of it came"), "{said}");
    // Both halves' old rows, and neither half's kept.
    assert!(retains(&a.ones[1], &a.dataset).unwrap() >= 3);
    let kept = keeps(&a, "no other");
    assert_eq!(of(&kept, "h-late").len(), 2);
    for gone in ["|l0|", "|split-l|", "|h0|"] {
        assert_eq!(of(&kept, gone), Vec::<String>::new());
    }
}

/// A round of retention of `lake`'s first dataset, `meanwhile` run once it
/// has named its ranges and removed nothing yet.
fn a_round_with(
    lake: &Lake,
    meanwhile: impl FnOnce(&mut postgres::Client),
) -> Result<u64, StoreError> {
    let dataset = lake.datasets[0].clone();
    let (mut holder, mut other) = (lake.raw(), lake.raw());
    let mut held = holder.transaction().unwrap();
    let sql = "SELECT 1 FROM lake_partition WHERE dataset = $1 FOR UPDATE";
    assert_eq!(held.execute(sql, &[&dataset]).unwrap(), 1);
    let store = lake.member(2);
    let round = std::thread::spawn(move || store.remove_before(&dataset, 2, "a test's", 3));
    until_it_stops(&mut other);
    meanwhile(&mut other);
    held.rollback().unwrap();
    round.join().unwrap()
}

/// A move of another dataset makes its range's table, and later its record,
/// each committed alone: neither is a range of this dataset, and its round's
/// work stands. A table made of this one's is.
#[test]
fn a_range_of_another_dataset_takes_no_round_back() {
    let made = |range: String| {
        move |raw: &mut postgres::Client| {
            raw.execute(MAKES_A_RANGE, &[&range]).unwrap();
        }
    };
    let lake = Lake::of(2);
    let upper = |of: usize| format!("{}/8000-ffff", lake.datasets[of]);
    assert_eq!(a_round_with(&lake, made(upper(1))).unwrap(), 1, "copied");
    let lake = Lake::of(2);
    let (other, upper) = (&lake.datasets[1], format!("{}/8000-ffff", lake.datasets[1]));
    made(upper.clone())(&mut lake.raw());
    let opened = |raw: &mut postgres::Client| {
        let sql = "INSERT INTO lake_partition
                   SELECT (jsonb_populate_record(p, jsonb_build_object('dataset', $1::text))).*
                     FROM lake_partition p WHERE dataset = $2";
        assert_eq!(raw.execute(sql, &[&upper, other]).unwrap(), 1);
    };
    assert_eq!(a_round_with(&lake, opened).unwrap(), 1, "opened");
    let lake = Lake::of(2);
    let its = format!("{}/8000-ffff", lake.datasets[0]);
    let said = a_round_with(&lake, made(its)).unwrap_err();
    assert!(matches!(said, StoreError::Held(_)), "{said:?}");
    let named = format!("dataset {}: a range of it came", lake.datasets[0]);
    assert!(said.to_string().contains(&named), "{said}");
}

/// What a round removes, the rows left of its dataset and the other, and the
/// locks its place was counted at; `legacy`: its rows not converted yet.
fn a_round(legacy: bool) -> (u64, Vec<(bool, String)>, u64) {
    let lake = Lake::of(2);
    let dataset = lake.datasets[0].clone();
    let store = Arc::new(lake.member(4).with_lock_budget(1_000_000));
    let later = trade(&dataset, "later", "INS-1", FROM_NS);
    store.record(&dataset, vec![later], 5).unwrap();
    let mut raw = lake.raw();
    if legacy {
        unconverted(&mut raw);
    }
    let mut held = raw.transaction().unwrap();
    let sql = "SELECT 1 FROM lake_partition WHERE dataset = $1 FOR UPDATE";
    assert_eq!(held.execute(sql, &[&dataset]).unwrap(), 1);
    let round = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        std::thread::spawn(move || store.remove_before(&dataset, 2, "a test's", 6))
    };
    assert!(soon(|| store.locks_in_flight().1 > 0), "it was not counted");
    let counted = store.locks_in_flight().1;
    held.rollback().unwrap();
    let removed = round.join().unwrap().unwrap();
    let sql = "SELECT dataset = $1, row_key FROM lake_row ORDER BY 1, 2";
    let left = raw.query(sql, &[&dataset]).unwrap();
    let left = left.iter().map(|row| (row.get(0), row.get(1))).collect();
    (removed, left, counted)
}

/// Rows not converted yet are of any range and name none: the round's
/// statements name none either, every month is asked for, and the rows
/// removed are those it removes once they are converted.
#[test]
fn retention_of_rows_not_converted_yet_asks_for_every_month() {
    let (removed, left, counted) = a_round(false);
    assert_eq!((removed, counted), (1, 16 * MONTHS));
    let kept = [(false, "m0".to_string()), (true, "later".to_string())];
    assert_eq!(left, kept);
    assert_eq!(a_round(true), (removed, left, 16 * 2 * MONTHS));
}
