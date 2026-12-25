//! What a move between databases leaves of the answers of a dataset never
//! split: its one range holds every version of each of its keys, so none is
//! in a range it was split from. Each is held to what one database answers,
//! the same rows written and nothing moved.

use super::let_go_latest::{reading, undoing};
use super::moved_reads::{answered, counted_row, counts, moved, priced, rated, written_on};
use super::moves::{deposed_across, mover_of, now, opener, record_of, taken_by};
use super::*;
use meridian_domain::v1::QualityState;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};

type Answers = (Vec<Vec<(String, u64)>>, (u64, u64, u64));

/// Every kind of read of `a`'s subject, trades and rates.
pub(super) fn every_query(a: &Across) -> Vec<Query> {
    let date = When::BusinessDate(Date::parse("2026-10-07").unwrap());
    let range = When::Range {
        from_ns: 0,
        until_ns: 1_000,
    };
    let mut every = Vec::new();
    for data_type in [DataType::Trade, DataType::Rate] {
        for (latest_only, when) in [
            (true, When::Latest { at_ns: 0 }),
            (false, When::Latest { at_ns: 0 }),
            (true, When::Latest { at_ns: 1_000 }),
            (false, range.clone()),
            (false, date.clone()),
        ] {
            every.push(Query {
                data_type,
                when,
                ..latest_query(&a.dataset, &a.low, latest_only)
            });
        }
    }
    every
}

/// Every kind of read of `a`'s subject, and its counts.
fn answers(a: &Across) -> Answers {
    let queries = every_query(a);
    let read = queries.iter().map(|query| answered(a, query));
    (read.collect(), counts(a))
}

/// [`written_on`], a flagged row beside, and an older valid rate `k1`.
pub(super) fn written(tag: &str) -> Across {
    let a = written_on(tag);
    let mut older = rated(&a.dataset, "k1", &a.low, 100);
    older.meta_mut().valid_from_ns = 50;
    let rows = vec![older, counted_row(&a, true)];
    a.zero.record(&a.dataset, rows, 4_500).unwrap();
    a
}

/// Written on by `by`: `r1` restated invalid, the flagged row unflagged,
/// `l0` restated.
pub(super) fn restated(a: &Across, by: &Spread) {
    let mut invalid = rated(&a.dataset, "r1", &a.low, 400);
    invalid.meta_mut().quality = QualityState::Invalid as i32;
    let rows = vec![
        invalid,
        counted_row(a, false),
        priced(&a.dataset, "l0", &a.low, 9),
    ];
    by.record(&a.dataset, rows, 7_000).unwrap();
}

/// The range's head in database `d` at the epoch its writer there holds, as
/// before the record's seats were taken: the fixture's writers hold none.
fn written_again(a: &Across, d: usize, epoch: i64) {
    postgres::Client::connect(&a.urls[d], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET generation = 0, epoch = $2 WHERE dataset = $1",
            &[&a.dataset, &epoch],
        )
        .unwrap();
}

/// `a` answers as a lake where nothing moved, at once and restated by `by`.
fn as_never_moved(a: &Across, by: &Spread) {
    let stays = written("lake-whole-stays");
    assert_eq!(answers(a), answers(&stays), "as it was left");
    restated(&stays, &stays.zero);
    restated(a, by);
    assert_eq!(answers(a), answers(&stays), "restated since");
}

#[test]
fn a_moved_dataset_is_answered_as_one_never_moved() {
    let a = written("lake-whole-moved");
    moved(&a, &a.dataset, 1);
    as_never_moved(&a, &a.one);
}

#[test]
fn a_dataset_copied_and_not_switched_is_answered_as_one_never_moved() {
    let a = written("lake-whole-copied");
    a.zeros[1]
        .copy_range_from(&a.zeros[0], &a.dataset, 0, None)
        .unwrap();
    as_never_moved(&a, &a.zero);
}

#[test]
fn a_dataset_whose_move_was_undone_is_answered_as_one_never_moved() {
    let a = written("lake-whole-undone");
    let record = record_of("lake_whole_undone", &a.dataset, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let next = undoing(&a, &record, taken_by(&record, "lake-0-after"));
    assert!(next.finish_or_undo().is_empty(), "undone");
    written_again(&a, 0, 1);
    as_never_moved(&a, &a.zero);
}

#[test]
fn a_dataset_finished_from_a_let_go_source_is_answered_as_one_never_moved() {
    let a = written("lake-whole-finished");
    let record = record_of("lake_whole_finished", &a.dataset, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let mut target = postgres::Client::connect(&a.urls[1], postgres::NoTls).unwrap();
    for table in ["lake_row", "lake_latest", "lake_partition"] {
        let sql = format!("DELETE FROM {table} WHERE dataset = $1");
        target.execute(&sql, &[&a.dataset]).unwrap();
    }
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-third"));
    assert_eq!(next.finish_or_undo().len(), 1, "finished");
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
    written_again(&a, 1, 2);
    as_never_moved(&a, &a.one);
}

/// Another dataset of group 0's in `a`'s lake, one flagged row in it.
fn beside(a: &Across, tag: &str) -> String {
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    let mut row = counted_row(a, true);
    row.meta_mut().source.as_mut().unwrap().dataset = dataset.clone();
    a.zero.record(&dataset, vec![row], 4_600).unwrap();
    a.zeros[0].pin_owners().unwrap();
    dataset
}

/// Four datasets of one lake, none split: one moved, one copied and not
/// switched, one whose move aborted after its copy and one left alone.
#[test]
fn several_datasets_moved_copied_and_undone_are_each_counted_once() {
    let a = written("lake-whole-several");
    let [copied, undone, alone] = ["copied", "undone", "alone"].map(|tag| beside(&a, tag));
    moved(&a, &a.dataset, 1);
    a.zeros[1]
        .copy_range_from(&a.zeros[0], &copied, 0, None)
        .unwrap();
    let differ = std::env::temp_dir().join(unique("lake-whole-several"));
    std::fs::write(&differ, "differ").unwrap();
    let settings = Settings {
        digest_file: Some(differ.clone()),
        ..Default::default()
    };
    let groups = a.zeros[0].groups();
    let ended = Mover::new(a.zeros.clone(), groups, settings, Arc::new(SystemClock)).run(
        &undone,
        1,
        &Asked::default(),
    );
    let _ = std::fs::remove_file(&differ);
    assert!(matches!(ended, Ok(Ended::Aborted(..))), "{ended:?}");
    let quality = a.zero.quality_counts().unwrap();
    let unconverted = a.zero.unconverted_counts().unwrap();
    let closed = a.zero.closed_day_counts().unwrap();
    for dataset in [&a.dataset, &copied, &undone, &alone] {
        let counted = (
            quality.get(dataset).map_or(0, |counted| counted.1),
            unconverted.get(dataset).copied().unwrap_or(0),
            closed.get(dataset).map_or(0, |counted| counted.0),
        );
        assert_eq!(counted, (1, 1, 1), "{dataset}");
    }
}

/// A row escalated to invalid before its dataset moves: its state and the
/// counts read as before, the assessments reconciled since or not.
fn stays_escalated(tag: &str, reconciled: bool) {
    let a = written(tag);
    let latest = Query {
        data_type: DataType::Rate,
        ..latest_query(&a.dataset, &a.low, true)
    };
    let meta = a.zero.read(&latest).unwrap()[0].meta().clone();
    let assessed = meridian_lake::store::Assessment {
        dataset: a.dataset.clone(),
        sequence: meta.sequence,
        row_key: meta.row_key.clone(),
        state: QualityState::Invalid as i32,
        version: meta.version,
        reasons: vec![],
        by_instance: "rule".into(),
        at_ns: 6_100,
    };
    a.zero.assess(&[assessed]).unwrap();
    let read = || {
        let rows = a.zero.read(&latest).unwrap();
        let mut rows: Vec<(String, i32)> = rows
            .iter()
            .map(|row| (row.meta().row_key.clone(), row.meta().quality))
            .collect();
        rows.sort();
        let counted = a.zero.quality_counts().unwrap();
        (rows, counted.get(&a.dataset).copied())
    };
    let before = read();
    moved(&a, &a.dataset, 1);
    if reconciled {
        a.zero.reconcile().unwrap();
    }
    assert_eq!(read(), before);
}

#[test]
#[ignore = "a known gap: an assessment is read where its row went only once reconciled"]
fn a_row_escalated_before_its_dataset_moved_stays_escalated() {
    stays_escalated("lake-whole-escalated", false);
}

#[test]
fn a_row_escalated_before_its_dataset_moved_stays_escalated_once_reconciled() {
    stays_escalated("lake-whole-reconciled", true);
}

/// The dataset moved to group 1 of two and restated there, as a member of
/// one writer group reads it: alone, or beside one left where it was.
fn read_at_a_lowered_count(tag: &str, wired: bool, both: bool) {
    let a = written(tag);
    let alone = beside(&a, "alone");
    let record = record_of(&tag.replace('-', "_"), &a.dataset, 2, (0, 0));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    let item = meridian_changes::assignment::Item {
        store: "lake".into(),
        item: alone.clone(),
    };
    meridian_changes::assignment::seed(&mut client, &item, 0, 0, 1).unwrap();
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let ended = mover.run(&a.dataset, 1, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    for (item, url) in [(&alone, &a.urls[0]), (&a.dataset, &a.urls[1])] {
        let token = now(&record, item).token;
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
                &[item, &(token.generation as i32), &(token.epoch as i64)],
            )
            .unwrap();
    }
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
    let reader = reading(&a, None, 1, wired.then_some(&record));
    let mut said = Vec::new();
    for latest_only in [true, false] {
        let mut query = Query {
            data_type: DataType::Rate,
            ..latest_query(&a.dataset, &a.low, latest_only)
        };
        let right = answered(&a, &query);
        if both {
            query.datasets.push(alone.clone());
        }
        let read = reader.read(&query).map(|rows| {
            let rows = rows
                .iter()
                .filter(|row| row.meta().source.as_ref().unwrap().dataset == a.dataset);
            let mut read: Vec<(String, u64)> = rows
                .map(|row| (row.meta().row_key.clone(), row.meta().version))
                .collect();
            read.sort();
            read
        });
        said.push((read.map_err(|refused| refused.to_string()), right));
    }
    for (read, right) in &said {
        if let Ok(read) = read {
            assert_eq!(read, right, "answered wrongly, not refused: {said:#?}");
        }
    }
}

#[test]
fn a_moved_dataset_at_a_lowered_count_is_answered_rightly_or_refused() {
    read_at_a_lowered_count("lake-whole-lowered", true, false);
}

#[test]
fn a_moved_dataset_beside_another_at_a_lowered_count_is_answered_rightly_or_refused() {
    read_at_a_lowered_count("lake-whole-lowered-two", true, true);
}

#[test]
#[ignore = "a known gap: a let-go range read as served by a member of another count"]
fn a_moved_dataset_at_a_lowered_count_with_no_record_is_answered_rightly_or_refused() {
    read_at_a_lowered_count("lake-whole-lowered-bare", false, false);
}
