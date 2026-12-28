//! The latest versions of a range that moves between databases (M2 4.2 step
//! 5 and Abort; DL 2026-12-23, "The lake's latest rows", amended): the
//! source keeps every one through the move, so an undo and a finish from it
//! are whole; the target opened, the source lets go those in force in the
//! range itself, and no others; and after an undo or an abort the target
//! lets go what the copy left, under the same guard.

use super::moved_reads::{answered, counted_row, counts, keyed, moved, priced, priced_at, rated};
use super::moved_reads::{split_on, written_on};
use super::moves::{deposed_across, mover_of, now, opener, range_row, record_of};
use super::moves::{taken_by, taken_of};
use super::*;
use meridian_changes::assignment::{self, Change, Item};
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_domain::v1::QualityState;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
use meridian_lake::store::StoreError;
use std::sync::atomic::{AtomicBool, Ordering};

/// `dataset`'s every row of `lake_latest` at `url`, each whole.
fn latest_rows(url: &str, dataset: &str) -> Vec<String> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT to_jsonb(l)::text FROM lake_latest l WHERE dataset = $1
              ORDER BY data_type, row_key",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The keys a latest read of `a`'s subject answers, trades then rates,
/// chosen from `lake_latest` and then from the rows.
fn latest_read(a: &Across) -> [[Vec<(String, u64)>; 2]; 2] {
    [true, false].map(|latest_only| {
        [DataType::Trade, DataType::Rate].map(|data_type| {
            let query = Query {
                data_type,
                ..latest_query(&a.dataset, &a.low, latest_only)
            };
            let mut read: Vec<(String, u64)> = a
                .zero
                .read(&query)
                .unwrap()
                .iter()
                .map(|row| (row.meta().row_key.clone(), row.meta().version))
                .collect();
            read.sort();
            read
        })
    })
}

/// The next holder of the mover's seat, its lake of one writer group: a
/// move to group 1 it finds let go is undone.
pub(super) fn undoing(a: &Across, record: &Scratch, seat: Arc<assignment::Seated>) -> Mover {
    Mover::new(
        a.zeros.clone(),
        Groups::new(0, 1).unwrap(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(record), seat)
}

/// M2 4.2, Abort: a range let go toward another database, its mover gone,
/// and undone by a later sweep holds every latest version it held, whole,
/// the versions in force among them, and a latest read answers as it did.
/// Before, the let-go deleted them and the undo put none back: a read of
/// `latest_only` answered nothing, with no error. What the copy left in the
/// target goes with the undo.
#[test]
fn a_range_reopened_by_a_sweeps_undo_holds_the_latest_versions_it_held() {
    let a = written_on("lake-reopened");
    let partition = a.dataset.clone();
    let record = record_of("lake_reopened_record", &partition, 2, (0, 0));
    let (held, read) = (latest_rows(&a.urls[0], &partition), latest_read(&a));
    assert_eq!(held.len(), 4, "{held:#?}");
    deposed_across(&a, &record, "lake-0-next");
    assert_eq!(latest_rows(&a.urls[0], &partition), held, "let go");
    let next = undoing(&a, &record, taken_by(&record, "lake-0-after"));
    assert!(next.finish_or_undo().is_empty(), "undone");
    assert_eq!(range_row(&a.urls[0], &partition).3, "open");
    assert_eq!(latest_read(&a), read, "a latest read answers as before");
    assert_eq!(latest_rows(&a.urls[0], &partition), held, "each row whole");
    assert_eq!(own(&a, 1, &partition), 0, "the copy's let go");
}

/// The same where the mover that undid it stopped too, between the
/// record's abort and the reopen: the record says `open`, the range is let
/// go, and the next sweep opens it.
#[test]
fn a_range_whose_reopen_was_owed_holds_the_latest_versions_it_held() {
    let a = written_on("lake-reopen-owed");
    let partition = a.dataset.clone();
    let record = record_of("lake_reopen_owed_record", &partition, 2, (0, 0));
    let (held, read) = (latest_rows(&a.urls[0], &partition), latest_read(&a));
    deposed_across(&a, &record, "lake-0-next");
    let seat = taken_by(&record, "lake-0-after");
    let item = Item {
        store: "lake".into(),
        item: partition.clone(),
    };
    let abort = Change::Abort {
        read: now(&record, &partition),
    };
    let mover = seat().expect("its seat");
    assignment::set(&Default::default(), &opener(&record), &item, &abort, &mover).expect("aborted");
    assert_eq!(now(&record, &partition).moving_to, None);
    assert_eq!(range_row(&a.urls[0], &partition).3, "let-go");
    let next = undoing(&a, &record, seat);
    assert!(next.finish_or_undo().is_empty());
    assert_eq!(range_row(&a.urls[0], &partition).3, "open");
    assert_eq!(latest_read(&a), read, "a latest read answers as before");
    assert_eq!(latest_rows(&a.urls[0], &partition), held, "each row whole");
    assert_eq!(own(&a, 1, &partition), 0, "the copy's let go");
}

/// `partition` of `a` let go by a switch whose record refused it, and
/// opened again under its row's token, which its group's writer then takes
/// its seat above.
fn let_go_and_reopened(a: &Across, partition: &str) {
    let record = record_of("lake_refused_record", partition, 2, (0, 0));
    // Taken first: the take raises the range, and changes the row read.
    let seat = mover_of(&record);
    let row = now(&record, partition);
    let token = row.token;
    let read = meridian_changes::as_read::AsRead::new(
        opener(&record),
        super::moves::item(partition),
        row,
        meridian_changes::seat::Seat {
            store: "lake".into(),
            writer_group: 0,
            writer_groups: 2,
        },
        seat().unwrap(),
    );
    let refused = |_: u64| Err("the record's switch was refused".to_string());
    let refused = meridian_lake::postgres::Switching {
        switch: &refused,
        named: Some(token),
        read: &read,
        owed: None,
    };
    let bound = std::time::Duration::from_secs(5);
    let ended = a.zeros[0]
        .switch_range_timed(&a.zeros[1], partition, 1, bound, false, 0, Some(&refused))
        .expect_err("let go, never switched");
    assert_eq!(range_row(&a.urls[0], partition).3, "let-go", "{ended:?}");
    a.zeros[0].reopen_let_go(partition, 0, token, None).unwrap();
    taken_over_by_zero(a, &record);
}

/// Group 0's writer, `a.zero`, over what a mover of `record` raised: its
/// seat taken again and its heads raised, as a writer does before it writes.
fn taken_over_by_zero(a: &Across, record: &Scratch) {
    let by = super::moves::closes::take_items_of(record, 0, "lake-0-writes");
    a.zero.take_over(&by).expect("its take raised");
}

/// A key the range held, written after the undo, is the key it was: a
/// changed row is its next version, the same row again adds nothing, and
/// one valid from another time is refused, as a row key fixes its valid
/// time. Before, the write found no version of it and took it for a new
/// key: refused at the table's own key each time it was sent, and valid
/// from another month a second version 1, with no error.
#[test]
fn a_key_written_after_an_undone_let_go_is_never_taken_for_a_new_one() {
    const LATER_NS: i64 = 40 * 86_400 * 1_000_000_000;
    let a = written_on("lake-reopened-write");
    let (dataset, low) = (a.dataset.clone(), a.low.clone());
    let_go_and_reopened(&a, &dataset);
    let write = |row: Observation, at_ns: i64| {
        a.zero
            .record(&dataset, vec![row], at_ns)
            .map(|done| (done.recorded, done.restated, done.unchanged))
            .map_err(|refused| refused.to_string())
    };
    let moved = write(priced_at(&dataset, "l0", &low, 9, LATER_NS), 5_000);
    let changed = write(priced(&dataset, "l0", &low, 9), 6_000);
    let again = write(priced(&dataset, "l0", &low, 9), 7_000);
    assert!(
        matches!(&moved, Err(refused) if refused.contains("a row key fixes its valid time")),
        "taken for a new key: (recorded, restated, unchanged) {moved:?}, then {changed:?}"
    );
    assert_eq!(
        (changed, again),
        (Ok((0, 1, 0)), Ok((0, 0, 1))),
        "restated, then unchanged: (recorded, restated, unchanged)"
    );
}

/// A split's child holds its keys' later versions, and a version in force
/// may be in the range it was split from: the child let go and opened
/// again holds that version in force as it did, and the keys whose latest
/// version is still the parent's are left as they were. Before, a read of
/// `latest_only` answered the parent's older rows, with no error.
#[test]
fn a_child_reopened_after_a_let_go_keeps_a_version_in_force_in_its_parent() {
    let a = written_on("lake-reopened-child");
    let (dataset, low, child) = (a.dataset.clone(), a.low.clone(), a.lower());
    a.zero
        .split_partition(&dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    let rows = vec![
        rated(&dataset, "r1", &low, 200),
        priced(&dataset, "l1", &low, 5),
    ];
    a.zero.record(&dataset, rows, 6_000).unwrap();
    let (held, read) = (latest_rows(&a.urls[0], &dataset), latest_read(&a));
    let across_two = |row: &&String| {
        row.contains(&format!("\"partition\": \"{child}\""))
            && row.contains(&format!("\"force_partition\": \"{dataset}\""))
    };
    assert_eq!(held.iter().filter(across_two).count(), 1, "{held:#?}");
    let_go_and_reopened(&a, &child);
    assert_eq!(latest_read(&a), read, "a latest read answers as before");
    assert_eq!(latest_rows(&a.urls[0], &dataset), held, "each row whole");
}

/// A move its mover stopped in after the let-go, finished by the next
/// holder of its seat where the target's database no longer holds the
/// copy: the copy is made again from the source let go, and the range
/// opened holds every latest version. Before, the source had none left to
/// copy: the target opened with none, and a read of `latest_only` answered
/// nothing, with no error.
#[test]
fn a_move_finished_from_a_source_let_go_brings_the_latest_versions_its_target_lost() {
    let a = written_on("lake-finished-again");
    let partition = a.dataset.clone();
    let record = record_of("lake_finished_again_record", &partition, 2, (0, 0));
    let (held, read) = (latest_rows(&a.urls[0], &partition), latest_read(&a));
    deposed_across(&a, &record, "lake-0-next");
    let mut target = postgres::Client::connect(&a.urls[1], postgres::NoTls).unwrap();
    for table in ["lake_row", "lake_latest", "lake_partition"] {
        let sql = format!("DELETE FROM {table} WHERE dataset = $1");
        target.execute(&sql, &[&partition]).unwrap();
    }
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-third"));
    let ended = next.finish_or_undo();
    assert_eq!(range_row(&a.urls[1], &partition).3, "open", "{ended:?}");
    assert_eq!(latest_read(&a), read, "a latest read answers as before");
    assert_eq!(latest_rows(&a.urls[1], &partition), held, "each row whole");
}

/// The same once the target had opened and its source's latest versions
/// were let go: a copy lost since is copied again from the source's rows,
/// which bring no latest version. It is held by name and not opened, and a
/// latest read is refused, never answered with those keys missing (M2 4.2
/// step 5; DL 2026-12-24 22:37, 2).
#[test]
fn a_target_that_opened_and_lost_its_copy_is_held_without_its_latest_versions() {
    let a = written_on("lake-lost-after-open");
    let partition = a.dataset.clone();
    let record = record_of("lake_lost_after_open", &partition, 2, (0, 0));
    let read = latest_read(&a);
    moved_through(&a, &record, &partition, 1);
    super::moves::closes::no_stream(&a);
    assert_eq!(own(&a, 0, &partition), 0, "the source's let go");
    assert_eq!(latest_read(&a), read, "moved");
    let mut target = postgres::Client::connect(&a.urls[1], postgres::NoTls).unwrap();
    for table in ["lake_row", "lake_latest", "lake_partition"] {
        let sql = format!("DELETE FROM {table} WHERE dataset = $1");
        target.execute(&sql, &[&partition]).unwrap();
    }
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-third"));
    // Read by the record's word, as a member of several databases reads.
    for store in &a.zeros {
        store.places_through_record(opener(&record), Arc::new(|| None));
    }
    let query = Query {
        data_type: DataType::Trade,
        ..latest_query(&a.dataset, &a.low, true)
    };
    // Before a sweep has copied it, too: the record says it had rows there.
    no_row_named(&a, &partition, &query);
    for sweep in 0..2 {
        next.finish_or_undo();
        let open: i64 = target
            .query_one(
                "SELECT count(*) FROM lake_partition WHERE dataset = $1 AND state = 'open'",
                &[&partition],
            )
            .unwrap()
            .get(0);
        assert_eq!(open, 0, "opened by sweep {sweep}");
        let held = a.zeros[1].item_served(&partition).expect_err("held");
        for named in [partition.as_str(), "lake database 0", "lake database 1"] {
            assert!(held.contains(named), "{named}: {held}");
        }
        let refused = a.zero.read(&query).expect_err("read with keys missing");
        assert!(refused.to_string().contains(&partition), "{refused}");
    }
    let rows: i64 = postgres::Client::connect(&a.urls[0], postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT count(*) FROM lake_row WHERE dataset = $1",
            &[&partition],
        )
        .unwrap()
        .get(0);
    assert!(rows > 0, "the source keeps its rows");
}

/// Every read of `partition` by the record is refused, naming it and
/// database 1, which the record places it in and which holds no row of it.
pub(super) fn no_row_named(a: &Across, partition: &str, query: &Query) {
    let read = a.zero.read(query).map(|rows| rows.len());
    let refusals = [
        read.err(),
        a.zero.lowest_kept(partition).err(),
        a.zero.counts().err(),
        a.zero.rows_in_force().err(),
        a.zero.unconverted_counts().err(),
        a.zero.closed_day_counts().err(),
        a.zero.quality_counts().err(),
    ];
    for (nth, refused) in refusals.into_iter().enumerate() {
        let refused = refused
            .unwrap_or_else(|| panic!("read {nth} answered with its rows missing"))
            .to_string();
        for named in [partition, "database 1", "holds no row of it"] {
            assert!(refused.contains(named), "{named}: {refused}");
        }
    }
}

/// A range the record places and nothing was written to has no row in its
/// database either, and reads empty: the record names no close of it, and
/// it is no split's (DL 2026-12-24 23:16, 4).
#[test]
fn a_dataset_the_record_places_that_was_never_written_reads_empty() {
    let a = written_on("lake-placed-only");
    let placed = unique("lake-placed-never-written");
    let record = record_of("lake_placed_only", &placed, 2, (1, 1));
    for store in &a.zeros {
        store.places_through_record(opener(&record), Arc::new(|| None));
    }
    let query = latest_query(&placed, &a.low, true);
    assert_eq!(a.zero.read(&query).unwrap().len(), 0);
    assert_eq!(a.zero.counts().unwrap().get(&placed), None);
    assert_eq!(a.zero.lowest_kept(&placed).unwrap(), None);
}

/// How many of `partition`'s latest versions database `d` of `a` holds
/// whose version in force is in the range itself: what a let-go takes.
fn own(a: &Across, d: usize, partition: &str) -> usize {
    let own = [
        format!("\"partition\": \"{partition}\""),
        format!("\"force_partition\": \"{partition}\""),
    ];
    latest_rows(&a.urls[d], &a.dataset)
        .iter()
        .filter(|row| own.iter().all(|named| row.contains(&format!("{named},"))))
        .count()
}

/// `partition` of `a` moved to group `target` by the holder of the mover's
/// seat in `record`: the mover.
fn moved_through(a: &Across, record: &Scratch, partition: &str, target: u32) -> Mover {
    let mover = a.mover().through_record(opener(record), mover_of(record));
    let ended = mover.run(partition, target, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    mover
}

/// The amended ruling's line 3: the target opened, the source holds no
/// latest version in force in the moved range, and still holds the key's
/// whose version in force is in its parent, served there. Before, the
/// let-go deleted by the range alone.
#[test]
fn a_moved_childs_source_keeps_only_the_versions_in_force_in_a_range_it_serves() {
    for wired in [true, false] {
        let a = split_on("lake-kept-in-parent");
        let child = a.lower();
        assert_eq!(own(&a, 0, &child), 1, "trade l1");
        if wired {
            let record = record_of("lake_kept_in_parent", &child, 2, (0, 0));
            moved_through(&a, &record, &child, 1);
        } else {
            moved(&a, &child, 1);
        }
        assert_eq!(own(&a, 0, &child), 0, "through the record: {wired}");
        assert_eq!(own(&a, 1, &child), 1, "through the record: {wired}");
        let kept: Vec<String> = latest_rows(&a.urls[0], &a.dataset)
            .into_iter()
            .filter(|row| row.contains(&format!("\"partition\": \"{child}\"")))
            .collect();
        assert!(
            matches!(&kept[..], [r1] if r1.contains("\"row_key\": \"r1\"")),
            "through the record: {wired}: {kept:#?}"
        );
    }
}

/// A split's child moved: a key whose version in force is in the parent is
/// answered by the database that reads the parent. Before, neither
/// answered it -- the target drops it, as it does not read the parent, and
/// the source had let it go -- and an older key was answered in its place,
/// with no error. Of the trades the store answers each database's latest,
/// and a read's caller keeps the later, `l1`.
#[test]
fn a_moved_childs_key_in_force_in_its_parent_is_still_answered() {
    let a = split_on("lake-moved-child");
    let trades = latest_query(&a.dataset, &a.low, true);
    let rates = Query {
        data_type: DataType::Rate,
        ..latest_query(&a.dataset, &a.low, true)
    };
    let before = (answered(&a, &trades), answered(&a, &rates));
    assert_eq!(before, (keyed(&[("l1", 1)]), keyed(&[("r1", 1)])));
    moved(&a, &a.lower(), 1);
    assert_eq!(answered(&a, &rates), before.1);
    assert_eq!(answered(&a, &trades), keyed(&[("l0", 3), ("l1", 1)]));
}

/// A key the source keeps, its version in force in the parent, restated
/// invalid where its child went: the source's older valid key is answered
/// beside it, as with one database.
#[test]
#[ignore = "a known gap: a kept key hides an older valid one once restated where its child went"]
fn a_kept_key_restated_invalid_where_its_child_went_hides_no_older_valid_key() {
    let read = |tag: &str, move_it: bool| {
        let a = split_on(tag);
        if move_it {
            moved(&a, &a.lower(), 1);
        }
        let mut invalid = rated(&a.dataset, "r1", &a.low, 400);
        invalid.meta_mut().quality = QualityState::Invalid as i32;
        let writer = if move_it { &a.one } else { &a.zero };
        writer.record(&a.dataset, vec![invalid], 7_000).unwrap();
        let rates = Query {
            data_type: DataType::Rate,
            ..latest_query(&a.dataset, &a.low, true)
        };
        answered(&a, &rates)
    };
    let (one, two) = (read("lake-kept-one", false), read("lake-kept-two", true));
    assert_eq!(two, one);
}

/// Two rates of one key group under two anchors, by an alias: `ka` under
/// the lower half, valid later, and `kb` under the upper, which writer
/// group `upper_at` holds in its database.
struct TwoAnchors {
    a: Across,
    high: String,
}

impl TwoAnchors {
    fn new(tag: &str, upper_at: u32) -> Self {
        let a = across(tag, true);
        let (_, high) = halves_of(tag);
        if upper_at == 1 {
            moved(&a, &format!("{}/8000-ffff", a.dataset), 1);
        }
        let two = Self { a, high };
        let low = two.a.low.clone();
        let ka = two.at("ka", &low, 200, 10, QualityState::Valid);
        two.a.zero.record(&two.a.dataset, vec![ka], 2_000).unwrap();
        two.a.zero.keep_alias(&low, &two.high, 2_500).unwrap();
        let kb = two.at("kb", &two.high, 100, 10, QualityState::Valid);
        let owner = if upper_at == 1 {
            &two.a.one
        } else {
            &two.a.zero
        };
        owner.record(&two.a.dataset, vec![kb], 3_000).unwrap();
        // Restated under the group's subject, its anchor the one it had.
        let ka = two.at("ka", &two.high, 200, 20, QualityState::Valid);
        two.a.zero.record(&two.a.dataset, vec![ka], 4_000).unwrap();
        two
    }

    fn at(
        &self,
        key: &str,
        subject: &str,
        from: i64,
        value: u64,
        state: QualityState,
    ) -> Observation {
        let mut row = rate_row(&self.a.dataset, key, subject, value, value as i64, state);
        row.meta_mut().valid_from_ns = from;
        row
    }

    fn latest(&self) -> Vec<(String, u64)> {
        let query = Query {
            data_type: DataType::Rate,
            subjects: vec![self.high.clone()],
            ..latest_query(&self.a.dataset, &self.a.low, true)
        };
        answered(&self.a, &query)
    }
}

/// The amended ruling's test 4, at the source: the range of the group's
/// latest key moved, the key's old row there hides no key of the group the
/// source still serves.
#[test]
fn a_key_group_across_a_moved_range_and_a_served_one_keeps_its_served_key() {
    let two = TwoAnchors::new("lake-two-anchors", 0);
    let a = &two.a;
    assert_eq!(two.latest(), keyed(&[("ka", 2)]));
    moved(a, &a.lower(), 1);
    assert_eq!(two.latest(), keyed(&[("ka", 2), ("kb", 1)]));
    let invalid = two.at("ka", &two.high, 200, 30, QualityState::Invalid);
    a.one.record(&a.dataset, vec![invalid], 5_000).unwrap();
    assert_eq!(two.latest(), keyed(&[("ka", 3), ("kb", 1)]));
}

/// The same at the target, after an undo: the copy the undone move made
/// hides no key of the group its database serves. Before, it stayed, was
/// chosen there, and was dropped as its range is not read there: `kb`,
/// the group's latest valid key, was answered by neither.
#[test]
fn an_undone_moves_copy_hides_no_key_its_database_serves() {
    let two = TwoAnchors::new("lake-undone-copy", 1);
    let a = &two.a;
    let partition = a.lower();
    let record = record_of("lake_undone_copy", &partition, 2, (0, 0));
    let differ = std::env::temp_dir().join(unique("lake-undone-copy"));
    std::fs::write(&differ, "differ").unwrap();
    let ended = differing(a, &differ)
        .through_record(opener(&record), mover_of(&record))
        .run(&partition, 1, &Asked::default());
    let _ = std::fs::remove_file(&differ);
    assert!(matches!(ended, Ok(Ended::Aborted(..))), "{ended:?}");
    assert_eq!(own(a, 1, &partition), 0, "the copy's let go");
    taken_over_by_zero(a, &record);
    let invalid = two.at("ka", &two.high, 200, 30, QualityState::Invalid);
    a.zero.record(&a.dataset, vec![invalid], 5_000).unwrap();
    assert_eq!(two.latest(), keyed(&[("ka", 3), ("kb", 1)]));
}

/// `a`'s mover, its digests differing while `differ` is there.
fn differing(a: &Across, differ: &std::path::Path) -> Mover {
    Mover::new(
        a.zeros.clone(),
        a.zeros[0].groups(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            digest_file: Some(differ.to_path_buf()),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
}

/// The copy an undone move leaves is counted by neither database (the
/// amended ruling's test 6): its rows stay, read nowhere, and its latest
/// versions go.
#[test]
fn the_copy_an_undone_move_leaves_is_not_counted() {
    let a = written_on("lake-undone-counts");
    a.zero
        .record(&a.dataset, vec![counted_row(&a, true)], 4_500)
        .unwrap();
    let record = record_of("lake_undone_counts", &a.dataset, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let next = undoing(&a, &record, taken_by(&record, "lake-0-after"));
    assert!(next.finish_or_undo().is_empty(), "undone");
    assert!(
        !a.rows(1, &a.dataset).is_empty(),
        "the copy's rows are left"
    );
    assert_eq!(own(&a, 1, &a.dataset), 0, "the copy's latest versions go");
    assert_eq!(counts(&a), (1, 1, 1));
}

/// A mover that stopped between its target's open and its let-go leaves
/// the source's rows; the next holder of its seat lets them go on its
/// sweep, once.
#[test]
fn a_let_go_its_mover_stopped_before_is_made_by_the_sweep() {
    let a = written_on("lake-let-go-owed");
    let partition = a.dataset.clone();
    let record = record_of("lake_let_go_owed", &partition, 2, (0, 0));
    let held = own(&a, 0, &partition);
    let stops = Arc::new(|_: &str| Err("the mover stopped".to_string()));
    points::arm("lake.copies.let-go", &partition, stops);
    moved_through(&a, &record, &partition, 1);
    points::disarm("lake.copies.let-go", &partition);
    assert_eq!(own(&a, 0, &partition), held, "not let go yet");
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-after"));
    assert!(next.finish_or_undo().is_empty(), "nothing to finish");
    assert_eq!(own(&a, 0, &partition), 0, "let go by the sweep");
    assert_eq!(own(&a, 1, &partition), held, "whole where it went");
}

/// The record switched and the target's open still owed, its copy not to
/// be made again just now: the source lets nothing go, as the open is made
/// from it.
#[test]
fn a_source_lets_nothing_go_while_its_targets_open_is_owed() {
    let a = written_on("lake-open-owed");
    let partition = a.dataset.clone();
    let record = record_of("lake_open_owed", &partition, 2, (0, 0));
    let held = latest_rows(&a.urls[0], &partition);
    let stops = |why: &'static str| Arc::new(move |_: &str| Err(why.to_string()));
    points::arm("lake.switch.between", &partition, stops("stopped"));
    let mover = moved_through(&a, &record, &partition, 1);
    points::disarm("lake.switch.between", &partition);
    points::arm("lake.copy.read", &partition, stops("no copy now"));
    mover.finish_or_undo();
    points::disarm("lake.copy.read", &partition);
    assert_eq!(range_row(&a.urls[1], &partition).3, "let-go", "still owed");
    assert_eq!(latest_rows(&a.urls[0], &partition), held, "none let go");
    mover.finish_or_undo();
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    assert_eq!(latest_rows(&a.urls[1], &partition), held, "whole there");
    assert_eq!(own(&a, 0, &partition), 0, "let go once it opened");
}

/// `partition` moved to group `target` by the next holder of the mover's
/// seat while `first`, an earlier mover's move, stands at `point` of its
/// let-go: the next one's thread.
fn overtaken_at(
    a: &Across,
    record: &Scratch,
    point: &'static str,
    target: u32,
    first: impl FnOnce(),
) -> std::thread::JoinHandle<()> {
    let ran = Arc::new(AtomicBool::new(false));
    let (then, stores, taken) = (ran.clone(), a.zeros.clone(), record.clone());
    let begun = Arc::new(std::sync::Mutex::new(None));
    let kept = begun.clone();
    points::arm(
        point,
        &a.dataset,
        Arc::new(move |partition: &str| {
            if then.swap(true, Ordering::SeqCst) {
                return Ok(());
            }
            let settings = Settings {
                switch: std::time::Duration::from_secs(10),
                ..Default::default()
            };
            let groups = stores[0].groups();
            let next = Mover::new(stores.clone(), groups, settings, Arc::new(SystemClock))
                .through_record(opener(&taken), taken_by(&taken, "lake-0-overtakes"));
            let (done, is_done) = std::sync::mpsc::channel();
            let partition = partition.to_string();
            let moving = std::thread::spawn(move || {
                // Its pointer waits for the let-go's lock no longer than an
                // act under a head's lock may: refused, it is asked again.
                let mut ended = next.run(&partition, target, &Asked::default());
                for _ in 0..20 {
                    if !matches!(ended, Err(StoreError::Unavailable(_))) {
                        break;
                    }
                    next.finish_or_undo();
                    ended = next.run(&partition, target, &Asked::default());
                }
                let _ = done.send(());
                assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
            });
            // Its end waited for where nothing holds it back; where the
            // let-go does, its copy waits for the let-go.
            let _ = is_done.recv_timeout(std::time::Duration::from_secs(3));
            *kept.lock().unwrap() = Some(moving);
            Ok(())
        }),
    );
    first();
    points::disarm(point, &a.dataset);
    assert!(ran.load(Ordering::SeqCst), "{point} was not reached");
    let moving = begun.lock().unwrap().take();
    moving.expect("the next mover")
}

/// The amended ruling's test 7, the book's for the lake: a mover whose
/// seat another took lets its source go only as the record says now, under
/// the lock a copy takes. Its range moved back there meanwhile -- before
/// it asked for the lock, or while it holds it -- the copy's rows are
/// never deleted.
#[test]
fn a_deposed_movers_let_go_of_its_source_leaves_a_range_moved_back_there() {
    for point in ["lake.copies.let-go", "lake.let-go.read"] {
        let a = written_on("lake-moved-back");
        let partition = a.dataset.clone();
        let record = record_of("lake_moved_back", &partition, 2, (0, 0));
        let held = latest_rows(&a.urls[0], &partition);
        overtaken_at(&a, &record, point, 0, || {
            moved_through(&a, &record, &partition, 1);
        })
        .join()
        .expect("moved back");
        assert_eq!(range_row(&a.urls[0], &partition).3, "open", "{point}");
        assert_eq!(latest_rows(&a.urls[0], &partition), held, "{point}");
    }
}

/// The same where the next mover has copied the range back and not
/// switched yet: its row there still says let go, and the record `moving`.
#[test]
fn a_deposed_movers_let_go_leaves_what_a_next_mover_copied_and_has_not_switched() {
    let a = written_on("lake-copied-back");
    let partition = a.dataset.clone();
    let record = record_of("lake_copied_back", &partition, 2, (0, 0));
    let held = latest_rows(&a.urls[0], &partition);
    let (go, may_go) = std::sync::mpsc::channel::<()>();
    let may_go = Arc::new(std::sync::Mutex::new(may_go));
    let let_go = Arc::new(std::sync::Mutex::new(None));
    let (kept, stores, taken) = (let_go.clone(), a.zeros.clone(), record.clone());
    let once = AtomicBool::new(false);
    points::arm(
        "lake.copies.let-go",
        &partition,
        Arc::new(move |partition: &str| {
            if once.swap(true, Ordering::SeqCst) {
                return Ok(());
            }
            let (copied, has_copied) = std::sync::mpsc::channel::<()>();
            let waits = (std::sync::Mutex::new(copied), may_go.clone());
            points::arm(
                "lake.switch.committed",
                partition,
                Arc::new(move |_: &str| {
                    let _ = waits.0.lock().unwrap().send(());
                    let go = waits.1.lock().unwrap();
                    let _ = go.recv_timeout(std::time::Duration::from_secs(20));
                    Ok(())
                }),
            );
            let settings = Settings {
                switch: std::time::Duration::from_secs(10),
                ..Default::default()
            };
            let groups = stores[0].groups();
            let next = Mover::new(stores.clone(), groups, settings, Arc::new(SystemClock))
                .through_record(opener(&taken), taken_by(&taken, "lake-0-copies"));
            let partition = partition.to_string();
            let moving = std::thread::spawn(move || next.run(&partition, 0, &Asked::default()));
            has_copied
                .recv_timeout(std::time::Duration::from_secs(20))
                .map_err(|late| late.to_string())?;
            *kept.lock().unwrap() = Some(moving);
            Ok(())
        }),
    );
    moved_through(&a, &record, &partition, 1);
    assert_eq!(
        latest_rows(&a.urls[0], &partition),
        held,
        "not switched yet"
    );
    go.send(()).unwrap();
    let moving = let_go.lock().unwrap().take().expect("the next mover");
    let back = moving.join().expect("moved back");
    points::disarm("lake.switch.committed", &partition);
    points::disarm("lake.copies.let-go", &partition);
    assert!(matches!(back, Ok(Ended::Moved(_))), "{back:?}");
    assert_eq!(range_row(&a.urls[0], &partition).3, "open");
    assert_eq!(latest_rows(&a.urls[0], &partition), held, "whole");
}

/// The same of an aborted move's copy, whose database has no row of the
/// range yet: the next mover's copy there, begun while the first's is let
/// go, is whole.
#[test]
fn a_copy_begun_while_an_aborted_moves_is_let_go_keeps_its_latest_versions() {
    for point in ["lake.copies.let-go", "lake.let-go.read"] {
        let a = written_on("lake-copied-again");
        let partition = a.dataset.clone();
        let record = record_of("lake_copied_again", &partition, 2, (0, 0));
        let held = latest_rows(&a.urls[0], &partition);
        let differ = std::env::temp_dir().join(unique("lake-copied-again"));
        std::fs::write(&differ, "differ").unwrap();
        let first = differing(&a, &differ).through_record(opener(&record), mover_of(&record));
        overtaken_at(&a, &record, point, 1, || {
            let ended = first.run(&partition, 1, &Asked::default());
            assert!(matches!(ended, Ok(Ended::Aborted(..))), "{ended:?}");
        })
        .join()
        .expect("moved");
        let _ = std::fs::remove_file(&differ);
        assert_eq!(range_row(&a.urls[1], &partition).3, "open", "{point}");
        assert_eq!(latest_rows(&a.urls[1], &partition), held, "{point}");
    }
}

/// The other way about: a mover stops as it copies, and by the time it goes
/// on another has moved the range in, moved it home and let its latest
/// versions there go, never to look there again. The late copy, whose mover
/// ends before it lets go of what it left, places none: they would hide
/// what the range holds since, and bring back what retention removed.
#[test]
fn a_deposed_movers_late_copy_places_nothing_where_the_next_let_go() {
    let a = written_on("lake-copied-late");
    let partition = a.dataset.clone();
    let record = record_of("lake_copied_late", &partition, 2, (0, 0));
    let held = latest_rows(&a.urls[0], &partition);
    let next = Arc::new(std::sync::Mutex::new(None));
    let (first, seated) = (a.mover(), mover_of(&record));
    let first = first.through_record(opener(&record), seated);
    let (kept, stores, taken) = (next.clone(), a.zeros.clone(), record.clone());
    let there = a.urls[1].clone();
    let once = AtomicBool::new(false);
    let overtakes = move |partition: &str| {
        if once.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let settings = Settings {
            switch: std::time::Duration::from_secs(10),
            ..Default::default()
        };
        let groups = stores[0].groups();
        let next = Mover::new(stores.clone(), groups, settings, Arc::new(SystemClock))
            .through_record(opener(&taken), taken_by(&taken, "lake-0-overtakes"));
        next.finish_or_undo();
        for target in [1, 0] {
            let ended = next.run(partition, target, &Asked::default());
            assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
        }
        next.finish_or_undo();
        assert_eq!(latest_rows(&there, partition), [""; 0], "let go");
        *kept.lock().unwrap() = Some(next);
        let ends = Arc::new(|_: &str| Err("the mover ended".to_string()));
        points::arm("lake.copies.let-go", partition, ends);
        Ok(())
    };
    points::arm("lake.copy.read", &partition, Arc::new(overtakes));
    let late = first.run(&partition, 1, &Asked::default());
    points::disarm("lake.copy.read", &partition);
    points::disarm("lake.copies.let-go", &partition);
    let refused = late.expect_err("deposed").to_string();
    let next = next.lock().unwrap().take().expect("the next mover");
    next.finish_or_undo();
    assert_eq!(latest_rows(&a.urls[1], &partition), [""; 0], "{refused}");
    assert_eq!(latest_rows(&a.urls[0], &partition), held, "whole at home");
}

/// A copy made again takes the source's word at an equal version: the
/// version in force moves with none of the key's versions changing where
/// retention removed the one it was. Before, the older copy's stayed.
#[test]
fn a_copy_made_again_takes_the_version_in_force_at_an_equal_version() {
    let a = written_on("lake-copied-equal");
    let copy = || {
        a.zeros[1]
            .copy_range_from(&a.zeros[0], &a.dataset, 0, None)
            .unwrap()
    };
    copy();
    let source = postgres::Client::connect(&a.urls[0], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_latest SET force_sequence = sequence, force_version = version,
                    force_published = 100
              WHERE dataset = $1 AND row_key = 'r1'",
            &[&a.dataset],
        )
        .unwrap();
    assert_eq!(source, 1);
    copy();
    let [here, there] = [0, 1].map(|d: usize| latest_rows(&a.urls[d], &a.dataset));
    assert_eq!(there, here);
}

/// A member of `groups` writer groups over `databases` databases, the first
/// two `a`'s, reading `a`'s lake; its map the record's where given.
pub(super) fn reading(
    a: &Across,
    extra: Option<&Scratch>,
    groups: u32,
    record: Option<&Scratch>,
) -> Spread {
    let groups = Groups::new(0, groups).unwrap();
    let urls: Vec<&Scratch> = a.urls.iter().chain(extra).collect();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            Arc::new(
                PostgresStore::connect(url, 4)
                    .unwrap()
                    .with_groups(groups)
                    .with_databases(urls.len() as u32)
                    .in_database(d as u32),
            )
        })
        .collect();
    for store in &stores {
        if let Some(record) = record {
            store.places_through_record(opener(record), Arc::new(|| None));
        } else {
            store.read_owners().unwrap();
        }
    }
    Spread::new(stores.clone(), stores[0].groups())
}

/// A split's child moved to another database through the record, and a key
/// of it restated there, as a member whose count of groups (`groups` of
/// four, or one of two) or of databases (`databases`) has changed since
/// reads it: what a latest read and a read of every key answer.
fn read_at_a_changed_count(tag: &str, count: u32, target: u32, groups: u32, databases: usize) {
    let a = split_on(tag);
    let (dataset, child) = (a.dataset.clone(), a.lower());
    let upper = format!("{dataset}/8000-ffff");
    let record = record_of(&tag.replace('-', "_"), &child, count, (0, 0));
    let other = Item {
        store: "lake".into(),
        item: upper.clone(),
    };
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &other, 0, 0, 1).unwrap();
    let member = |group: u32| -> Vec<Arc<PostgresStore>> {
        let groups = Groups::new(group, count).unwrap();
        let store = |d: usize| {
            PostgresStore::connect(&a.urls[d], 4)
                .unwrap()
                .with_groups(groups)
                .with_databases(2)
                .in_database(d as u32)
        };
        (0..2).map(|d| Arc::new(store(d))).collect()
    };
    let writer = || {
        let stores = member(target);
        let writer = Spread::new(stores.clone(), stores[0].groups());
        writer.adopt().unwrap();
        writer
    };
    // Its group's writer has taken over, as a move's target must have.
    writer();
    let stores = member(0);
    let moves = Settings {
        switch: std::time::Duration::from_secs(5),
        ..Default::default()
    };
    let mover = Mover::new(
        stores.clone(),
        stores[0].groups(),
        moves,
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_of(&record, "lake-0", count));
    let ended = mover.run(&child, target, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    let another = (databases > 2).then(two_databases);
    let reads = |reader: &Spread| {
        [true, false].map(|latest_only| {
            reader
                .read(&latest_query(&dataset, &a.low, latest_only))
                .map(|rows| keys_of(&rows))
                .map_err(|refused| refused.to_string())
        })
    };
    // Each head at the record's token, as its writer's take leaves it.
    let taken = || {
        for (item, url) in [(&upper, &a.urls[0]), (&child, &a.urls[1])] {
            let token = now(&record, item).token;
            postgres::Client::connect(url, postgres::NoTls)
                .unwrap()
                .execute(
                    "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
                    &[item, &(token.generation as i32), &(token.epoch as i64)],
                )
                .unwrap();
        }
    };
    taken();
    let extra = another.as_ref().map(|urls| &urls[0]);
    let reader = || reading(&a, extra, groups, Some(&record));
    let kept = reader();
    let moved = reads(&kept);
    let restated = priced(&dataset, "l1", &a.low, 6);
    writer().record(&dataset, vec![restated], 9_000).unwrap();
    taken();
    let (on, new) = (reads(&kept), reads(&reader()));
    let right = |l1: u64| keyed(&[("l0", 3), ("l1", l1)]);
    assert_eq!(moved, [Ok(right(1)), Ok(right(1))], "moved");
    assert_eq!(on, [Ok(right(2)), Ok(right(2))], "restated where it went");
    assert_eq!(new, on, "read by a new member");
}

pub(super) fn keys_of(rows: &[Observation]) -> Vec<(String, u64)> {
    let mut read: Vec<(String, u64)> = rows
        .iter()
        .map(|row| (row.meta().row_key.clone(), row.meta().version))
        .collect();
    read.sort();
    read
}

/// The count of writer groups lowered past a moved range's group: read
/// where the record names it, never from the row its source let go.
#[test]
#[ignore = "a known gap: a let-go range read as served by a member of another count"]
fn a_moved_range_is_read_where_the_record_names_it_at_a_lowered_group_count() {
    read_at_a_changed_count("lake-groups-lowered", 2, 1, 1, 2);
}

/// The count of databases raised, a moved range's group then homed in the
/// database it was moved from: the same.
#[test]
#[ignore = "a known gap: a let-go range read as served by a member of another count"]
fn a_moved_range_is_read_where_the_record_names_it_at_a_raised_database_count() {
    read_at_a_changed_count("lake-databases-raised", 4, 3, 4, 3);
}
