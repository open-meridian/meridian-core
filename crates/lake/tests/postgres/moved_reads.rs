//! What the lake answers of a key once its range has moved between
//! databases (step 3d; the lake spec's 6.4; DL 2026-12-23, "The lake's
//! latest rows"): each key once, at its version in force, whichever range
//! holds that version -- a split's child moves without its parent, whose
//! rows stay read where they are.

use super::*;
use meridian_domain::v1::QualityState;
use meridian_lake::partition_moves::{Asked, Ended};
use std::collections::BTreeMap;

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
pub(super) fn split_on(tag: &str) -> Across {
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
pub(super) fn moved(a: &Across, partition: &str, target: u32) {
    let ended = a.mover().run(partition, target, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
}

/// A read's rows as the store hands them on, `(row key, version)` each, in
/// the keys' order: never chosen from again, as a read's caller may.
pub(super) fn answered(a: &Across, query: &Query) -> Vec<(String, u64)> {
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

pub(super) fn keyed(rows: &[(&str, u64)]) -> Vec<(String, u64)> {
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

/// A row counted by each of the counts of rows in force: suspicious, a
/// value as reported, and flagged on a closed day. `flagged` false, the
/// same key's next version, counted by none.
pub(super) fn counted_row(a: &Across, flagged: bool) -> Observation {
    use meridian_domain::v1::{DateCheck, DateCheckReason};
    let state = if flagged {
        QualityState::Suspicious
    } else {
        QualityState::Valid
    };
    let published = if flagged { 50 } else { 60 };
    let mut row = rate_row(&a.dataset, "s0", &a.low, 5, published, state);
    if flagged {
        row.meta_mut().unconverted = vec![meridian_pb::v1::AsReported {
            scheme: "coinbase".into(),
            code: "X".into(),
            text: "a value as reported".into(),
        }];
        row.meta_mut().closed_day = Some(DateCheck {
            date: "2026-10-10".into(),
            reason: DateCheckReason::Weekend as i32,
            ..Default::default()
        });
    }
    row
}

/// The dataset's suspicious rows, its rows as reported and its rows on a
/// closed day, as the listing counts them.
pub(super) fn counts(a: &Across) -> (u64, u64, u64) {
    let of = |counted: BTreeMap<String, u64>| counted.get(&a.dataset).copied().unwrap_or(0);
    let quality = a.zero.quality_counts().unwrap();
    let closed = a.zero.closed_day_counts().unwrap();
    (
        quality.get(&a.dataset).map_or(0, |counted| counted.1),
        of(a.zero.unconverted_counts().unwrap()),
        closed.get(&a.dataset).map_or(0, |counted| counted.0),
    )
}

/// `a` read by its rows alone, as before `lake_latest` holds every key:
/// said so in each database, and its stores made again, as each keeps what
/// it read.
fn unconverted_lake(a: Across) -> Across {
    for url in &a.urls {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .execute("UPDATE lake_conversion SET latest_all = false", &[])
            .unwrap();
    }
    let [(zeros, zero), (ones, one)] = members_over(&a.urls);
    for store in zeros.iter().chain(&ones) {
        store.read_owners().unwrap();
    }
    Across {
        zeros,
        ones,
        zero,
        one,
        ..a
    }
}

/// A row in the parent of a child that moves, counted by each count, its
/// key's latest version the parent's too.
fn counted_in_the_parent(tag: &str) -> Across {
    let a = written_on(tag);
    a.zero
        .record(&a.dataset, vec![counted_row(&a, true)], 4_500)
        .unwrap();
    a.zero
        .split_partition(&a.dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    a
}

/// A row in force in the parent of a child that moved is counted once, by
/// the database its range is read in. Before, both counted it: the move
/// copies the lineage's rows beside the child's.
fn a_moved_childs_rows_are_counted_once(a: &Across) {
    assert_eq!(counts(a), (1, 1, 1), "before the move");
    moved(a, &a.lower(), 1);
    assert_eq!(counts(a), (1, 1, 1), "moved");
}

#[test]
fn a_row_in_the_parent_of_a_moved_child_is_counted_once() {
    a_moved_childs_rows_are_counted_once(&counted_in_the_parent("lake-moved-counts"));
}

#[test]
fn a_row_in_the_parent_of_a_moved_child_is_counted_once_before_the_conversion_ends() {
    let a = counted_in_the_parent("lake-moved-counts-rows");
    a_moved_childs_rows_are_counted_once(&unconverted_lake(a));
}

/// A closed day's re-check of a row recorded unflagged is counted once
/// where the row was copied beside a moved child, the re-check with it.
fn a_re_checked_row_is_counted_once(tag: &str, as_kept: fn(Across) -> Across) {
    use meridian_domain::v1::{DateCheck, DateCheckReason};
    let a = written_on(tag);
    let held = a
        .zero
        .read(&latest_query(&a.dataset, &a.low, true))
        .unwrap();
    let meta = held[0].meta().clone();
    let amendment = meridian_lake::store::ClosedDayAmendment {
        dataset: a.dataset.clone(),
        sequence: meta.sequence,
        row_key: meta.row_key.clone(),
        closed_day: Some(DateCheck {
            date: "2026-10-10".into(),
            reason: DateCheckReason::Weekend as i32,
            ..Default::default()
        }),
        why: "the calendar was corrected".into(),
        at_ns: 4_600,
    };
    a.zero.amend_closed_day(&[amendment]).unwrap();
    a.zero
        .split_partition(&a.dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    let a = as_kept(a);
    assert_eq!(counts(&a), (0, 0, 1), "before the move");
    moved(&a, &a.lower(), 1);
    // Put beside the copied row, as `reconcile` would once it copies them
    // to every database holding a range of the dataset.
    let kept = a.zero.closed_day_amendments().unwrap();
    assert_eq!(a.zeros[1].copy_amendments(&kept).unwrap(), 1);
    assert_eq!(counts(&a), (0, 0, 1), "moved");
}

#[test]
fn a_re_checked_row_in_the_parent_of_a_moved_child_is_counted_once() {
    a_re_checked_row_is_counted_once("lake-moved-recheck", |a| a);
}

#[test]
fn a_re_checked_row_in_the_parent_of_a_moved_child_is_counted_once_before_the_conversion_ends() {
    a_re_checked_row_is_counted_once("lake-moved-recheck-rows", unconverted_lake);
}

/// A copy beside its source, made before the move's switch, counts for
/// nothing: the range is read at its source. Before, its rows were counted
/// in both databases.
fn a_copy_beside_its_source_counts_for_nothing(tag: &str, as_kept: fn(Across) -> Across) {
    let a = written_on(tag);
    a.zero
        .record(&a.dataset, vec![counted_row(&a, true)], 4_500)
        .unwrap();
    let a = as_kept(a);
    assert_eq!(counts(&a), (1, 1, 1), "no copy yet");
    a.zeros[1]
        .copy_range_from(&a.zeros[0], &a.dataset, 0, None)
        .unwrap();
    assert_eq!(counts(&a), (1, 1, 1), "a copy beside its source");
}

#[test]
fn a_copy_beside_its_source_is_not_counted() {
    a_copy_beside_its_source_counts_for_nothing("lake-copy-counts", |a| a);
}

#[test]
fn a_copy_beside_its_source_is_not_counted_before_the_conversion_ends() {
    a_copy_beside_its_source_counts_for_nothing("lake-copy-counts-rows", unconverted_lake);
}

/// Over several databases a count still tests the version in force by one
/// join, never a subquery a row (M4 section 7, point 5), and tells its rows
/// by their ranges; with one database it names none, its statement as it
/// was.
#[test]
fn a_count_over_several_databases_joins_the_versions_in_force_once() {
    let a = across("lake-counts-plan", true);
    let one = PostgresStore::connect(&a.urls[0], 1).unwrap();
    let planned = |store: &PostgresStore| {
        [
            store.unconverted_counts_planned().unwrap(),
            store.closed_day_counts_planned().unwrap(),
        ]
    };
    for ((alone, _), (statement, plan)) in planned(&one).into_iter().zip(planned(&a.zeros[0])) {
        let by_range = "coalesce(r.partition, r.dataset)";
        assert!(statement.contains(by_range), "{statement}");
        assert!(!alone.contains(by_range), "{alone}");
        let subplan = plan.iter().any(|line| line.contains("SubPlan"));
        assert!(!subplan, "{statement}: {plan:#?}");
    }
}

/// A row escalated to invalid in the parent of a child that moves is
/// answered as escalated, the older valid row beside it, and counted so,
/// before and after: a move copies no assessment, so the parent's rows are
/// read where they stay (6.4).
#[test]
fn an_escalated_row_in_the_parent_of_a_moved_child_stays_escalated() {
    let a = written_on("lake-moved-escalated");
    a.zero
        .split_partition(&a.dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    let latest = rates(&a, true, When::Latest { at_ns: 0 });
    let meta = a.zero.read(&latest).unwrap()[0].meta().clone();
    assert_eq!(meta.row_key, "r1");
    a.zero
        .assess(&[meridian_lake::store::Assessment {
            dataset: a.dataset.clone(),
            sequence: meta.sequence,
            row_key: meta.row_key.clone(),
            state: QualityState::Invalid as i32,
            version: meta.version,
            reasons: vec![],
            by_instance: "rule".into(),
            at_ns: 6_100,
        }])
        .unwrap();
    let read = || {
        let mut rows: Vec<(String, i32)> = a
            .zero
            .read(&latest)
            .unwrap()
            .iter()
            .map(|row| (row.meta().row_key.clone(), row.meta().quality))
            .collect();
        rows.sort();
        let counted = a.zero.quality_counts().unwrap();
        (rows, counted.get(&a.dataset).copied())
    };
    let states = [QualityState::Valid, QualityState::Invalid].map(|state| state as i32);
    let expected = vec![("r0".to_string(), states[0]), ("r1".to_string(), states[1])];
    assert_eq!(read(), (expected.clone(), Some((3, 0, 1))));
    moved(&a, &a.lower(), 1);
    assert_eq!(read(), (expected, Some((3, 0, 1))), "moved");
}

// Known gaps of a lake of several databases, each with a test held out until
// v32 item 2's stage 2 mends it (DL 2026-12-23, the amended ruling, test 8).
//
// INTERIM(v32): a range read and a business-date read answer a version of a key from each database holding one, a flagged row in a moved child's parent is counted once its key is restated, a copy not yet opened hides a served key of its key group, and a windowed latest read loses an older valid key once a newer one is restated invalid where its child went, until v32 item 2's stage 2.

/// A read of a range of valid time, and of a business date, answers one
/// version of a key whose versions are in the parent and in the child that
/// moved.
#[test]
#[ignore = "a known gap: two versions of a key across a moved child"]
fn a_range_and_a_business_date_answer_one_version_of_a_key_across_a_moved_child() {
    let a = split_on("lake-moved-range");
    let range = When::Range {
        from_ns: 0,
        until_ns: 1_000,
    };
    let date = When::BusinessDate(Date::parse("2026-10-07").unwrap());
    let reads = [
        rates(&a, false, range.clone()),
        rates(&a, false, date),
        Query {
            when: range,
            ..latest_query(&a.dataset, &a.low, false)
        },
    ];
    let restated = priced(&a.dataset, "l0", &a.low, 9);
    a.zero.record(&a.dataset, vec![restated], 6_500).unwrap();
    let before = reads.each_ref().map(|query| answered(&a, query));
    assert_eq!(before[0], keyed(&[("r0", 1), ("r1", 1)]));
    assert_eq!(before[2], keyed(&[("l0", 4), ("l1", 1)]));
    moved(&a, &a.lower(), 1);
    assert_eq!(reads.each_ref().map(|query| answered(&a, query)), before);
}

/// A key's version restated invalid where its child went hides no older
/// valid key of its key group, in the latest read and in a windowed one.
#[test]
#[ignore = "a known gap: a windowed latest read loses an older valid key"]
fn a_key_restated_invalid_where_its_child_went_hides_no_older_valid_key() {
    let a = across("lake-moved-invalid", false);
    let (dataset, low) = (a.dataset.clone(), a.low.clone());
    let at = |key: &str, published: i64, from: i64, state: QualityState| {
        let mut row = rate_row(&dataset, key, &low, published as u64, published, state);
        row.meta_mut().valid_from_ns = from;
        row
    };
    let rows = vec![
        at("k1", 10, 100, QualityState::Valid),
        at("k2", 20, 200, QualityState::Valid),
    ];
    a.zero.record(&dataset, rows, 2_000).unwrap();
    a.zero
        .split_partition(&dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    let rows = vec![at("k2", 30, 200, QualityState::Invalid)];
    a.zero.record(&dataset, rows, 6_000).unwrap();
    let now = rates(&a, true, When::Latest { at_ns: 0 });
    let windowed = rates(&a, true, When::Latest { at_ns: 1_000 });
    let before = (answered(&a, &now), answered(&a, &windowed));
    assert_eq!(before.0, keyed(&[("k1", 1), ("k2", 2)]));
    assert_eq!(before.1, before.0);
    moved(&a, &a.lower(), 1);
    assert_eq!((answered(&a, &now), answered(&a, &windowed)), before);
}

/// A flagged row in the parent of a moved child is counted by nothing once
/// its key is restated unflagged where the child went.
fn a_flagged_row_restated_where_its_child_went_is_not_counted(a: &Across) {
    moved(a, &a.lower(), 1);
    a.one
        .record(&a.dataset, vec![counted_row(a, false)], 7_000)
        .unwrap();
    assert_eq!(counts(a), (0, 0, 0), "restated where it went");
}

#[test]
#[ignore = "a known gap: a flagged row counted once its key is restated elsewhere"]
fn a_flagged_row_is_not_counted_once_restated_where_its_child_went() {
    let a = counted_in_the_parent("lake-moved-restated");
    a_flagged_row_restated_where_its_child_went_is_not_counted(&a);
}

#[test]
#[ignore = "a known gap: a flagged row counted once its key is restated elsewhere"]
fn a_flagged_row_is_not_counted_once_restated_elsewhere_before_the_conversion_ends() {
    let a = counted_in_the_parent("lake-moved-restated-rows");
    a_flagged_row_restated_where_its_child_went_is_not_counted(&unconverted_lake(a));
}

/// A copy made before a move's switch hides no key its database serves: two
/// keys of one subject under two anchors, one by an alias, its range copied
/// beside the other's and its key then restated invalid at the source. The
/// latest valid key is the other, whose database chose the copy and dropped
/// it.
#[test]
#[ignore = "a known gap: a copy not yet opened hides a served key of its key group"]
fn a_copy_not_yet_opened_hides_no_key_its_database_serves() {
    let a = across("lake-warm-copy", true);
    let (dataset, low) = (a.dataset.clone(), a.low.clone());
    let (_, high) = halves_of("lake-warm-copy");
    let at = |key: &str, subject: &str, from: i64, value: u64, state: QualityState| {
        let mut row = rate_row(&dataset, key, subject, value, value as i64, state);
        row.meta_mut().valid_from_ns = from;
        row
    };
    let under_low = at("ka", &low, 200, 10, QualityState::Valid);
    a.zero.record(&dataset, vec![under_low], 2_000).unwrap();
    moved(&a, &format!("{dataset}/8000-ffff"), 1);
    a.zero.keep_alias(&low, &high, 2_500).unwrap();
    let other = at("kb", &high, 100, 10, QualityState::Valid);
    a.one.record(&dataset, vec![other], 3_000).unwrap();
    let restated = at("ka", &high, 200, 20, QualityState::Valid);
    a.zero.record(&dataset, vec![restated], 4_000).unwrap();
    let latest = Query {
        subjects: vec![high.clone()],
        ..rates(&a, true, When::Latest { at_ns: 0 })
    };
    a.zeros[1]
        .copy_range_from(&a.zeros[0], &a.lower(), 0, None)
        .unwrap();
    let invalid = at("ka", &high, 200, 30, QualityState::Invalid);
    a.zero.record(&dataset, vec![invalid], 5_000).unwrap();
    assert_eq!(answered(&a, &latest), keyed(&[("ka", 3), ("kb", 1)]));
}

/// Two keys of one key group written before their dataset is split, the
/// later restated invalid after: the older valid one is answered, its range
/// moved to another database or not.
#[test]
#[ignore = "a known gap until v32 item 2's stage 2: the parent's copy of a key hides an older valid one once restated where its child went"]
fn a_key_of_before_the_split_restated_invalid_after_the_move_hides_no_older_valid_key() {
    for moves in [false, true] {
        let a = across("lake-before-split", false);
        let (dataset, low) = (a.dataset.clone(), a.low.clone());
        let at = |key: &str, published: i64, from: i64, state: QualityState| {
            let mut row = rate_row(&dataset, key, &low, published as u64, published, state);
            row.meta_mut().valid_from_ns = from;
            row
        };
        let before = vec![
            at("k1", 10, 100, QualityState::Valid),
            at("k2", 20, 200, QualityState::Valid),
        ];
        a.zero.record(&dataset, before, 2_000).unwrap();
        a.zero
            .split_partition(&dataset, "admin-1", "two halves", 5_000)
            .unwrap();
        for store in a.zeros.iter().chain(&a.ones) {
            store.read_owners().unwrap();
        }
        let writer = if moves {
            moved(&a, &a.lower(), 1);
            &a.one
        } else {
            &a.zero
        };
        let restated = vec![at("k2", 30, 200, QualityState::Invalid)];
        writer.record(&dataset, restated, 7_000).unwrap();
        for at_ns in [0, 1_000] {
            let latest = rates(&a, true, When::Latest { at_ns });
            assert_eq!(
                answered(&a, &latest),
                keyed(&[("k1", 1), ("k2", 2)]),
                "moved: {moves}, at {at_ns}"
            );
        }
    }
}

/// Every row a read chose is read again by its place, a page's rows as a
/// whole answer's, where one is in the child that moved and written there
/// since: none is told as no longer kept.
#[test]
fn a_row_written_where_its_child_went_is_read_again_by_its_place() {
    let a = split_on("lake-moved-places");
    moved(&a, &a.lower(), 1);
    let restated = priced(&a.dataset, "l1", &a.low, 9);
    a.one.record(&a.dataset, vec![restated], 7_000).unwrap();
    let query = latest_query(&a.dataset, &a.low, false);
    let chosen = a.zero.read(&query).unwrap();
    let place = |row: &Observation| {
        let key = meridian_lake::range::key_hash(&row.meta().row_key);
        (row.dataset().to_string(), row.meta().sequence, key)
    };
    let places: Vec<_> = chosen.iter().map(place).collect();
    let found = a.zero.rows_at(DataType::Trade, &places, i64::MAX).unwrap();
    assert_eq!(found.iter().map(place).collect::<Vec<_>>(), places);
    assert_eq!(found, chosen);
}

/// A reader's replicas are read by the ownership record's map, as its
/// primary is. One that has not replayed the takeover the record names
/// refuses, and the record's past is then the primary's, each row once.
#[test]
fn a_replica_behind_the_takeover_the_record_names_leaves_the_past_to_the_primary() {
    use super::held_split::{recorded, started};
    use meridian_changes::groups::Groups;
    use meridian_lake::reader::ReaderStore;
    use meridian_lake::StoreError;
    let a = across_owned("reader-behind", false, 1);
    // The replica: the lake as it was before the takeover, a row short.
    let behind = two_databases();
    let [(zeros, _), (_, one)] = members_over(&behind);
    one.adopt().unwrap();
    let row = priced(&a.dataset, "l0", &a.low, 10);
    one.record(&a.dataset, vec![row], 1_000).unwrap();
    for store in &zeros {
        store.pin_owners().unwrap();
    }
    let record = recorded("lake_reader_behind", &a.urls, 2);
    let owner = started(&a.urls, 1, 2, &record);
    let row = priced(&a.dataset, "l1", &a.low, 11);
    owner.lake.record(&a.dataset, vec![row], 2_000).unwrap();

    let read_by = |urls: &[Scratch]| -> Arc<dyn Store> {
        let groups = Groups::new(0, 2).unwrap();
        let stores: Vec<Arc<PostgresStore>> = urls
            .iter()
            .enumerate()
            .map(|(d, url)| {
                let store = PostgresStore::connect(url, 2).unwrap();
                let store = store.with_groups(groups).with_databases(2);
                Arc::new(store.in_database(d as u32))
            })
            .collect();
        PostgresStore::all_through_record(
            &stores,
            Some((super::moves::opener(&record), Arc::new(|| None))),
        );
        let lake = meridian_lake::spread::Spread::new(stores, groups);
        lake.read_owners_again().unwrap();
        Arc::new(lake)
    };
    let (primary, replica) = (read_by(&a.urls), read_by(&behind));
    let mut past = latest_query(&a.dataset, &a.low, true);
    past.as_of_ns = 5_000;
    let whole = keys_of(&primary.read(&past).unwrap());
    assert!(whole.iter().any(|key| key == "l1"), "{whole:?}");
    let refused = replica.read(&past);
    assert!(
        matches!(&refused, Err(StoreError::Unavailable(why)) if why.contains(&a.dataset)),
        "{refused:?}"
    );
    let hot = meridian_lake::hot::HotStore::new(
        Arc::clone(&primary),
        meridian_lake::hot::Bounds::DEFAULT,
    );
    let reader = ReaderStore::new(hot, primary, Some(replica), Arc::new(Default::default));
    meridian_lake::reader::begin();
    let read = reader.read(&past).map(|rows| keys_of(&rows));
    assert!(matches!(&read, Ok(keys) if *keys == whole), "{read:?}");
    // Handed on as they are read: never one twice, so refused where the
    // replica had handed any.
    let mut handed = Vec::new();
    let each = reader.read_each(&past, &mut |row| {
        handed.push(row);
        Ok(())
    });
    match each {
        Ok(()) => assert_eq!(keys_of(&handed), whole),
        Err(StoreError::Unavailable(_)) => {
            assert!(!handed.is_empty(), "refused with nothing handed")
        }
        Err(failed) => panic!("{failed:?}"),
    }
    // A look at the record still running holds it past this test's end.
    record.drop_now();
}

/// A reader whose primary and read replica are one database, so what is
/// recorded between two of a read's parts is replayed between them.
fn read_beside_its_writer() -> (Arc<dyn Store>, Arc<dyn Store>) {
    let database: Arc<dyn Store> = Arc::new(store());
    let hot = meridian_lake::hot::HotStore::new(
        Arc::clone(&database),
        meridian_lake::hot::Bounds::DEFAULT,
    );
    let reader = meridian_lake::reader::ReaderStore::new(
        hot,
        Arc::clone(&database),
        Some(Arc::clone(&database)),
        Arc::new(Default::default),
    );
    (database, reader)
}

/// The closes of `subject` in `dataset` as of a time its caller named, so
/// asked of the read replica.
fn past_closes(dataset: &str, subject: &str) -> Query {
    Query {
        datasets: vec![dataset.to_string()],
        subjects: vec![subject.to_string()],
        data_type: DataType::Price,
        kinds: Vec::new(),
        interval_ns: 0,
        when: When::Latest { at_ns: 0 },
        as_of_ns: 5_000,
        published_as_of_ns: 0,
        latest_only: false,
    }
}

/// The mark a read of `dataset` is answered at, its writer past it.
fn marked(dataset: &str) -> u64 {
    let mut mark = BTreeMap::from([(dataset.to_string(), 9)]);
    meridian_lake::reader::answered(&mut mark);
    mark[dataset]
}

/// A read made of several asked of a read replica is marked at the lowest
/// snapshot any of them answered from. It was marked at the last one's, so a
/// row replayed between two of them, in neither's rows, was counted, and no
/// catch-up from the mark ever gave it.
#[test]
fn a_read_of_several_snapshots_is_marked_at_the_lowest() {
    let (writer, reader) = read_beside_its_writer();
    let (dataset, subject) = (unique("coinbase-1:daily"), unique("LCL-BTC"));
    let recorded = |key: &str, at: i64| {
        let row = close(&dataset, key, &subject, "2026-10-01", 1);
        writer.record(&dataset, vec![row], at).unwrap();
    };
    recorded("a", 10);
    let past = past_closes(&dataset, &subject);
    meridian_lake::reader::begin();
    assert_eq!(keys_of(&reader.read(&past).unwrap()), ["a"]);
    recorded("b", 20);
    reader.read(&past).unwrap();
    assert_eq!(marked(&dataset), 1, "past the first read's snapshot");
}

/// A partition the read replica first shows between two parts of one answer
/// is marked at nothing: the first part read its dataset without it. It was
/// marked at the later part's snapshot, so its rows, in neither's answer,
/// were never given again.
#[test]
fn a_partition_first_shown_during_a_read_is_marked_at_nothing() {
    let (writer, reader) = read_beside_its_writer();
    let (dataset, subject) = (unique("coinbase-1:daily"), unique("LCL-BTC"));
    let past = past_closes(&dataset, &subject);
    meridian_lake::reader::begin();
    assert!(reader.read(&past).unwrap().is_empty());
    let row = close(&dataset, "a", &subject, "2026-10-01", 1);
    writer.record(&dataset, vec![row], 10).unwrap();
    reader.read(&past).unwrap();
    assert_eq!(marked(&dataset), 0, "the first part held no row of it");
}
