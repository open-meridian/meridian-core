//! The lake's sums over several databases by the ownership record (M2
//! section 5 rules 3 and 4; DL 2026-12-25 02:12, the reads' 1, 2 and 5): a
//! sum is held to what each database answered as a read is. One a move or a
//! failover went by is made once more with a fresh map, then refused by
//! name; never a short figure, nor a row counted twice.

use super::moves::{now, opener};
use super::reads::{failed_over, moved_away, reader};
use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;

use meridian_changes::moves::points;
use meridian_lake::partition_moves::{Asked, Ended};
use meridian_lake::spread::Spread;
use meridian_lake::store::StoreError;

/// The lake's `n`th sum of five, by name: `dataset`'s figures, in words.
fn one_sum(reader: &Spread, dataset: &str, n: usize) -> (&'static str, Result<String, StoreError>) {
    fn of<V: std::fmt::Debug>(
        sum: Result<BTreeMap<String, V>, StoreError>,
        dataset: &str,
    ) -> Result<String, StoreError> {
        sum.map(|by| format!("{:?}", by.get(dataset)))
    }
    match n {
        0 => ("counts", of(reader.counts(), dataset)),
        1 => ("in force", of(reader.rows_in_force(), dataset)),
        2 => ("unconverted", of(reader.unconverted_counts(), dataset)),
        3 => ("closed days", of(reader.closed_day_counts(), dataset)),
        _ => ("quality", of(reader.quality_counts(), dataset)),
    }
}

/// All five of [`one_sum`]'s.
fn every_sum(reader: &Spread, dataset: &str) -> Vec<(&'static str, Result<String, StoreError>)> {
    (0..5).map(|n| one_sum(reader, dataset, n)).collect()
}

/// [`at_a_point`], once a sum has asked database 0 and not yet database 1.
fn once_zero_answered(
    times: usize,
    then: impl Fn(usize) + Send + Sync + 'static,
) -> Arc<AtomicUsize> {
    at_a_point("lake.sum.database", "0", times, then)
}

/// `then` run on this thread the first `times` times a sum reaches `point`
/// of `database`, with how often it was: answers how often. A sum another
/// test of this process makes is not this thread's.
fn at_a_point(
    point: &str,
    database: &str,
    times: usize,
    then: impl Fn(usize) + Send + Sync + 'static,
) -> Arc<AtomicUsize> {
    let made = Arc::new(AtomicUsize::new(0));
    let (counted, mine) = (Arc::clone(&made), std::thread::current().id());
    points::arm(
        point,
        database,
        Arc::new(move |_: &str| -> Result<(), String> {
            let n = counted.load(Ordering::SeqCst);
            if std::thread::current().id() == mine && n < times {
                then(n);
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }),
    );
    made
}

/// A range moved from database 1 to 0 after a sum asked database 0, which
/// did not read it then, and before it asked database 1, which has let it
/// go: in neither's count. The sum is made again with a fresh map and
/// answers the whole. Before, its rows were left out with nothing said.
#[test]
fn a_sum_a_move_went_by_is_made_again_and_answers_every_row() {
    let (a, record, mover, seated) = moved_away("lake-sum-moved");
    let reader = reader(&a, opener(&record), &seated);
    reader.read_owners_again().unwrap();
    assert_eq!(reader.counts().unwrap().get(&a.dataset), Some(&(2, 0)));
    let (mover, dataset) = (Arc::clone(&mover), a.dataset.clone());
    let made = once_zero_answered(1, move |_| {
        let ran = mover.run(&dataset, 0, &Asked::default());
        assert!(matches!(ran, Ok(Ended::Moved(_))), "moved home: {ran:?}");
    });
    let counted = reader.counts();
    points::disarm("lake.sum.database", "0");
    assert_eq!(made.load(Ordering::SeqCst), 1, "moved under the sum");
    assert_eq!(now(&record, &a.dataset).database, Some(0));
    assert_eq!(
        counted.map(|by| by.get(&a.dataset).copied()).ok(),
        Some(Some((2, 0))),
        "both its rows, counted once each"
    );
}

/// `sum`, one of [`every_sum`]'s, refused retryably and naming `words`.
fn refused(sum: &str, answered: &Result<String, StoreError>, words: &[&str]) {
    match answered {
        Err(StoreError::Unavailable(said)) => {
            for word in words {
                assert!(said.contains(word), "{sum} says {word}: {said}")
            }
        }
        other => panic!("{sum}: {other:?}"),
    }
}

/// A move under each try, home and away again: every one of the five sums
/// is refused by name, never short, and asked again answers as before.
#[test]
fn a_sum_each_of_whose_tries_a_move_went_by_is_refused_by_name() {
    let (a, record, mover, seated) = moved_away("lake-sum-twice");
    let reader = reader(&a, opener(&record), &seated);
    let before = every_sum(&reader, &a.dataset);
    for n in 0..before.len() {
        reader.read_owners_again().unwrap();
        let (mover, dataset) = (Arc::clone(&mover), a.dataset.clone());
        let made = once_zero_answered(2, move |n| {
            let ran = mover.run(&dataset, n as u32, &Asked::default());
            assert!(matches!(ran, Ok(Ended::Moved(_))), "moved: {ran:?}");
        });
        let (sum, answered) = one_sum(&reader, &a.dataset, n);
        points::disarm("lake.sum.database", "0");
        assert_eq!(made.load(Ordering::SeqCst), 2, "{sum}: under both tries");
        refused(sum, &answered, &[&a.dataset, "ask again"]);
    }
    let after = every_sum(&reader, &a.dataset);
    assert_eq!(format!("{after:?}"), format!("{before:?}"), "asked again");
}

/// A range's owner failed over under a sum, its head at a token the sum
/// was not routed by: made again with a fresh map and answered; under both
/// tries, each of the five refused naming the token (section 5 rule 4).
#[test]
fn a_sum_whose_ranges_owner_failed_over_is_held_to_the_token_it_was_routed_by() {
    let (a, record, _mover, seated) = moved_away("lake-sum-token");
    let reader = reader(&a, opener(&record), &seated);
    for n in 0..every_sum(&reader, &a.dataset).len() {
        for times in [1, 2] {
            reader.read_owners_again().unwrap();
            let (record, store) = (record.clone(), Arc::clone(&a.ones[1]));
            let made = once_zero_answered(times, move |at| {
                failed_over(&record, &store, &format!("lake-1-{n}-{times}-{at}"));
            });
            let (sum, answered) = one_sum(&reader, &a.dataset, n);
            points::disarm("lake.sum.database", "0");
            assert_eq!(made.load(Ordering::SeqCst), times, "{sum}");
            if times == 1 {
                assert!(answered.is_ok(), "{sum}: {answered:?}");
            } else {
                refused(sum, &answered, &[&a.dataset, "not the", "ask again"]);
            }
        }
    }
}

/// An item the record places in no database: every sum refused by its
/// name, as a read of it is (M2 T22), never a figure without its rows.
#[test]
fn a_sum_over_an_item_the_record_places_nowhere_is_refused_by_name() {
    let (a, record, _mover, seated) = moved_away("lake-sum-nowhere");
    postgres::Client::connect(&record, postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE ownership_assignment SET database = NULL WHERE store = 'lake' AND item = $1",
            &[&a.dataset],
        )
        .unwrap();
    let reader = reader(&a, opener(&record), &seated);
    for (sum, answered) in every_sum(&reader, &a.dataset) {
        refused(sum, &answered, &[&a.dataset, "in no database"]);
    }
}

/// A range held in database 0, its group's home database 1 since the count
/// was raised, copied home between database 1's heads and its rows: the
/// copy's rows were counted beside the source's, the heads naming no such
/// range. Each sum reads both in one snapshot (section 5 rule 3), so none
/// counts the copy.
#[test]
fn a_copy_made_between_a_sums_heads_and_its_rows_is_not_counted() {
    use meridian_changes::groups::{owner, Groups};
    let urls = two_databases();
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:sum-copy{n}")))
        .find(|dataset| owner(dataset, 2) == 1)
        .unwrap();
    // One database: group 1 writes it there.
    let writer = PostgresStore::connect(&urls[0], 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap());
    writer.adopt().unwrap();
    let subject = unique("LCL-SUM-COPY");
    writer
        .record(
            &dataset,
            vec![trade(&dataset, "before", &subject, 10)],
            1_000,
        )
        .unwrap();
    for n in 0..5 {
        // Two databases: a member that has settled no range as home yet.
        let [(zeros, zero), _] = members_over(&urls);
        let (sum, before) = one_sum(&zero, &dataset, n);
        let (from, to, copied) = (zeros[0].clone(), zeros[1].clone(), dataset.clone());
        let made = at_a_point("lake.sum.heads", "1", 1, move |_| {
            to.copy_range_from(&from, &copied, 0, None).unwrap();
        });
        let (_, counted) = one_sum(&zero, &dataset, n);
        points::disarm("lake.sum.heads", "1");
        assert_eq!(made.load(Ordering::SeqCst), 1, "{sum}: copied under it");
        assert_eq!(format!("{counted:?}"), format!("{before:?}"), "{sum}");
        let mut home = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
        for table in ["lake_row", "lake_latest", "lake_partition"] {
            home.execute(
                &format!("DELETE FROM {table} WHERE dataset = $1"),
                &[&dataset],
            )
            .unwrap();
        }
    }
}
