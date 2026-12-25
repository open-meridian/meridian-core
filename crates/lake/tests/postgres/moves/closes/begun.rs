//! M2 4.2 step 5: a range the record holds a close for, whose row a failover
//! lost, is copied again, never begun again at 1 by its own writer.

use super::*;
use crate::let_go_latest::no_row_named;

/// Group 1's member of database 1, its seat taken and raised there.
fn member(a: &Across, record: &Scratch) -> Arc<PostgresStore> {
    let by = take_items_of(record, 1, "lake-1");
    let seated = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    let store = Arc::clone(&a.ones[1]);
    store.places_through_record(opener(record), Arc::new(move || Some(seated.clone())));
    store.take_over(&by).expect("raised");
    store
}

fn write(store: &PostgresStore, dataset: &str, key: &str, symbol: &str) -> Result<(), String> {
    store
        .record(dataset, vec![trade(dataset, key, symbol, 41)], 5_000)
        .map(drop)
        .map_err(|failed| failed.to_string())
}

/// The rows of `dataset` and of its halves that `url` holds.
fn rows_held(url: &str, dataset: &str) -> Vec<(String, i64)> {
    session(url)
        .query(
            "SELECT dataset, head FROM lake_partition
              WHERE dataset = $1 OR starts_with(dataset, $1 || '/') ORDER BY dataset",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Refused at every ask, by name, with no row made; then copied again whole
/// by the sweep, and written on from its close.
fn copied_never_begun(a: &Across, record: &Scratch, one: &PostgresStore, of: &str, closed: i64) {
    for ask in 0..3 {
        let refused = write(one, of, "early", "BTC-USD").expect_err("begun again at 1");
        assert_eq!(rows_held(&a.urls[1], of), [], "ask {ask}: {refused}");
        if ask > 0 {
            both_said(&refused, closed, 0);
        }
    }
    both_said(&one.item_served(of).expect_err("held"), closed, 0);
    served_again(a, record, of, closed);
}

/// The row lost, and its group's member taking its seat again and writing
/// before the sweep. Before, no take or write held it, so nothing named it.
#[test]
fn a_moved_range_whose_row_was_lost_is_not_begun_again_after_a_take() {
    let (a, record, partition, closed) =
        moved_across_then("lake-begun-take", |url, of, _| row_gone(url, of));
    let one = member(&a, &record);
    let words = one.item_served(&partition).expect_err("held by the take");
    both_said(&words, closed, 0);
    copied_never_begun(&a, &record, &one, &partition, closed);
}

/// The row lost under a member that had written it, with no take since.
/// Before, its writes were refused and the range was not held.
#[test]
fn a_moved_range_whose_row_was_lost_under_its_writer_is_not_begun_again() {
    let (a, record, partition, closed) = moved_across_then("lake-begun-live", |_, _, _| {});
    no_stream(&a);
    sweep(&a, &record);
    let one = member(&a, &record);
    write(&one, &partition, "first", "BTC-USD").expect("written");
    row_gone(&a.urls[1], &partition);
    // The write lost whole, its latest version with it.
    let first = "DELETE FROM lake_latest WHERE dataset = $1 AND row_key = 'first'";
    let lost = session(&a.urls[1]).execute(first, &[&partition]).unwrap();
    assert_eq!(lost, 1);
    copied_never_begun(&a, &record, &one, &partition, closed);
}

/// Every ask refused, each past the first naming a half and that the record
/// places it in database 1, with no row made of either half: by the writer
/// that split the range, once a sweep has run, and by one that took the
/// seat since. A read of them by the record is refused so too.
fn no_half_begun(a: &Across, record: &Scratch, one: &PostgresStore, of: &str) {
    let stood = rows_held(&a.urls[1], of);
    let asked = |by: &str, one: &PostgresStore| {
        for ask in 0..3 {
            let refused = write(one, of, "early", &a.low).expect_err("a half begun again");
            assert_eq!(rows_held(&a.urls[1], of), stood, "{by}, {ask}: {refused}");
            assert!(
                ask == 0
                    || refused.contains(&format!("{of}/")) && refused.contains("lake database 1"),
                "{by}, {ask}: {refused}"
            );
        }
    };
    asked("its writer", one);
    sweep(a, record);
    assert_eq!(rows_held(&a.urls[1], of), stood, "nothing copied again");
    asked("after the sweep", one);
    asked("the next take", &member(a, record));
    for half in halves(of) {
        let row = now(record, &half);
        assert_eq!((row.database, row.closed_sequence), (Some(1), None));
    }
}

fn halves(of: &str) -> [String; 2] {
    let ((lo, mid), (next, hi)) = meridian_lake::range::halves(0, u16::MAX).unwrap();
    [
        meridian_lake::range::id(of, lo, mid),
        meridian_lake::range::id(of, next, hi),
    ]
}

/// The range split since it was opened, and its row and its halves' lost
/// with the split: a write finds neither, and the whole is refused. The
/// record names the halves here and holds no close to copy the range again
/// by, so no sweep makes it: a mismatch, unserved until it is reconciled
/// (M2 4.7 step 5; DL 2026-12-24 22:37, 1).
#[test]
fn a_half_whose_split_was_lost_is_not_begun_by_its_writer() {
    let (a, record, partition, _) = moved_across_then("lake-begun-half", |_, _, _| {});
    no_stream(&a);
    sweep(&a, &record);
    let one = member(&a, &record);
    one.split_partition(&partition, "admin-1", "two halves", 1_100)
        .expect("split");
    write(&one, &partition, "first", &a.low).expect("written to its half");
    for (range, _) in rows_held(&a.urls[1], &partition) {
        row_gone(&a.urls[1], &range);
    }
    no_half_begun(&a, &record, &one, &partition);
    for store in &a.zeros {
        store.places_through_record(opener(&record), Arc::new(|| None));
    }
    let query = latest_query(&partition, &a.low, true);
    no_row_named(&a, &halves(&partition)[0], &query);
}

/// The moved range split by its writer, and the split alone lost in its
/// database, the range open there as before it.
fn split_alone_lost(a: &Across, record: &Scratch, partition: &str) -> Arc<PostgresStore> {
    no_stream(a);
    sweep(a, record);
    let one = member(a, record);
    one.split_partition(partition, "admin-1", "two halves", 1_100)
        .expect("split");
    let mut at_target = session(&a.urls[1]);
    for sql in [
        "DELETE FROM lake_partition WHERE parent = $1",
        "UPDATE lake_partition SET closed_at = NULL WHERE dataset = $1",
        "DELETE FROM lake_control_change WHERE $1 <> ''",
    ] {
        at_target.execute(sql, &[&partition]).unwrap();
    }
    one
}

/// The split alone lost, the range open here as before it: a restore of
/// this database to between the range's open and its split. No write begins
/// a half. A restore has every seat taken again: that take holds the range,
/// which no row of the record names, by the half the record places here
/// (DL 2026-12-24 23:16, 2). Every ask is refused so, as a read is, nothing
/// is written on in it, and the next take says the same.
#[test]
fn a_half_whose_split_alone_was_lost_is_not_begun_beside_its_open_range() {
    let (a, record, partition, closed) = moved_across_then("lake-begun-unsplit", |_, _, _| {});
    let one = split_alone_lost(&a, &record, &partition);
    // With no take, which no restore leaves: from the range's own head.
    let mut stood = closed;
    let mut asked = |by: &str| {
        for ask in 0..2 {
            let key = format!("{by}-{ask}");
            let wrote = write(&one, &partition, &key, &a.low);
            stood += i64::from(wrote.is_ok());
            let stands = [(partition.clone(), stood)];
            assert_eq!(
                rows_held(&a.urls[1], &partition),
                stands,
                "{key}: {wrote:?}"
            );
        }
    };
    asked("splitter");
    sweep(&a, &record);
    asked("swept");
    for store in &a.zeros {
        store.places_through_record(opener(&record), Arc::new(|| None));
    }
    let half = &halves(&partition)[0];
    let query = latest_query(&partition, &a.low, true);
    for take in ["first", "second"] {
        let one = member(&a, &record);
        for ask in 0..3 {
            let refused = write(&one, &partition, &format!("{take}-{ask}"), &a.low)
                .expect_err("written beside its halves");
            for named in [half.as_str(), "lake database 1", "holds no row of it"] {
                assert!(refused.contains(named), "{take}, {ask}: {named}: {refused}");
            }
            let stands = [(partition.clone(), stood)];
            assert_eq!(rows_held(&a.urls[1], &partition), stands, "{refused}");
        }
        no_row_named(&a, half, &query);
        sweep(&a, &record);
    }
}

/// Database 1's heads seeded in the record, as its migrate container does:
/// each head's difference, where the record says one.
fn seeded(a: &Across, record: &Scratch) -> Vec<String> {
    let mut client = session(record);
    let held = a.ones[1].seed_held(2, 1, 2).expect("read");
    held.heads
        .iter()
        .filter_map(|head| {
            assignment::seed_head(&mut client, "lake", 1, head)
                .expect("seeded")
                .difference
        })
        .collect()
}

/// The same, and an upgrade's migrate between the restore and the next
/// take: the seed finds the range open here and gives it no row beside its
/// halves', which it names (DL 2026-12-25 00:19, 1). Before, the next take
/// raised and served it, and wrote on beside them.
#[test]
fn a_seed_after_a_lost_split_gives_its_open_range_no_row() {
    let (a, record, partition, closed) = moved_across_then("lake-begun-seeded", |_, _, _| {});
    drop(split_alone_lost(&a, &record, &partition));
    let differs = seeded(&a, &record);
    let one = member(&a, &record);
    let half = &halves(&partition)[0];
    for ask in 0..3 {
        let refused = write(&one, &partition, &format!("seeded-{ask}"), &a.low)
            .expect_err("written beside its halves");
        for named in [half.as_str(), "lake database 1", "holds no row of it"] {
            assert!(refused.contains(named), "{ask}: {named}: {refused}");
        }
    }
    let stands = [(partition.clone(), closed)];
    assert_eq!(rows_held(&a.urls[1], &partition), stands);
    assert!(
        differs.iter().any(|said| said.contains(half.as_str())),
        "{differs:?}"
    );
}

/// The same with both halves moved on to the other database since, where
/// they are written: the range is held here all the same. Before, a half in
/// another database was passed over, and two databases wrote its rows.
#[test]
fn a_range_whose_split_was_lost_is_held_with_its_halves_in_another_database() {
    let (a, record, partition, closed) = moved_across_then("lake-begun-gone", |_, _, _| {});
    drop(split_alone_lost(&a, &record, &partition));
    let moved = "UPDATE ownership_assignment SET database = 0, writer_group = 0 WHERE parent = $1";
    assert_eq!(session(&record).execute(moved, &[&partition]).unwrap(), 2);
    let one = member(&a, &record);
    let half = &halves(&partition)[0];
    for ask in 0..3 {
        let refused = write(&one, &partition, &format!("gone-{ask}"), &a.low)
            .expect_err("written beside its halves");
        for named in [half.as_str(), "lake database 0", "lake database 1"] {
            assert!(refused.contains(named), "{ask}: {named}: {refused}");
        }
    }
    let stands = [(partition.clone(), closed)];
    assert_eq!(rows_held(&a.urls[1], &partition), stands);
}
