//! A lake taken back to fewer databases than the ownership record's items
//! are in (DL 2026-12-23, "A store of one database asks the record too"):
//! what it does not run is refused by name, and is as it was once the count
//! is raised again.

use super::held_split::{migrated, started};
use super::moved_reads::priced;
use super::moves::{opener, record_of, taken_of};
use super::*;
use meridian_changes::assignment;
use meridian_changes::groups::Groups;
use meridian_changes::ReadError;
use meridian_lake::spread::Spread;
use meridian_lake::StoreError;

/// The one writer group of a lake taken back to one database, as the
/// upgrade's migrate and lake-bin make it: its store, and its seat taken in
/// `record`.
fn taken_back(url: &str, record: &Scratch) -> Arc<PostgresStore> {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    client
        .execute("SELECT ownership_seed_seat('lake', 1, 0, 1)", &[])
        .unwrap();
    let store = PostgresStore::connect(url, 4)
        .unwrap()
        .with_groups(Groups::new(0, 1).unwrap())
        .with_databases(1)
        .in_database(0);
    for head in store.seed_held(1, 0, 1).unwrap().heads {
        assignment::seed_head(&mut client, "lake", 0, &head).unwrap();
    }
    store.places_through_record(opener(record), taken_of(record, "lake-0", 1));
    store.adopt().unwrap();
    Arc::new(store)
}

/// Refused, to be asked again, naming `dataset`, the database it is in and
/// the way back.
fn names_it<T: std::fmt::Debug>(what: &str, answered: Result<T, StoreError>, dataset: &str) {
    match answered {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(dataset)
                && words.contains("database 1")
                && words.contains("lake.databases"),
            "{what}: {words}"
        ),
        other => panic!("{what} of {dataset}: {other:?}"),
    }
}

/// Every read and count a caller makes of `dataset`, each refused by name.
fn every_read_names_it(lake: &dyn Store, dataset: &str, subject: &str) {
    for latest_only in [true, false] {
        names_it(
            "a read",
            lake.read(&latest_query(dataset, subject, latest_only)),
            dataset,
        );
    }
    names_it("its first row kept", lake.lowest_kept(dataset), dataset);
    names_it("its dates", lake.dated_range(dataset), dataset);
    names_it(
        "its rows",
        lake.read_dataset(dataset, DataType::Trade, 0, 10),
        dataset,
    );
    names_it("the counts", lake.counts(), dataset);
    names_it("the rows in force", lake.rows_in_force(), dataset);
    names_it("the unconverted", lake.unconverted_counts(), dataset);
    names_it("the closed days", lake.closed_day_counts(), dataset);
    names_it("the quality", lake.quality_counts(), dataset);
    let changes = lake.read_changes(dataset, 0, 1 << 20);
    assert!(
        matches!(&changes, Err(ReadError::Unavailable(words)) if words.contains("database 1")),
        "its changes: {changes:?}"
    );
}

fn rows_held(url: &str, dataset: &str) -> i64 {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT count(*) FROM lake_row WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .get(0)
}

/// Two databases and two groups taken back to one of each, a dataset left
/// in database 1.
#[test]
fn a_dataset_in_a_database_the_lake_no_longer_runs_is_refused_by_name_until_it_does() {
    let a = across_owned("lake-taken-back", false, 1);
    let record = record_of("lake_taken_back", &a.dataset, 2, (1, 1));
    let before = a.one.read(&latest_query(&a.dataset, &a.low, true)).unwrap();
    assert!(!before.is_empty());
    let store = taken_back(&a.urls[0], &record);
    let spread = Spread::new(vec![store.clone()], Groups::new(0, 1).unwrap());
    for lake in [store.as_ref() as &dyn Store, &spread] {
        every_read_names_it(lake, &a.dataset, &a.low);
        let row = priced(&a.dataset, "l9", &a.low, 9);
        names_it(
            "a write",
            lake.record(&a.dataset, vec![row], 9_000),
            &a.dataset,
        );
    }
    assert_eq!(rows_held(&a.urls[0], &a.dataset), 0);
    // What it does run is read and written, beside it.
    let beside = unique("coinbase-1:beside");
    let row = priced(&beside, "b0", &a.low, 5);
    spread.record(&beside, vec![row], 9_000).unwrap();
    let read = store.read(&latest_query(&beside, &a.low, true)).unwrap();
    assert_eq!(read.len(), 1);
    drop((spread, store));
    // Raised again: as it was, and written on.
    let after = a.one.read(&latest_query(&a.dataset, &a.low, true)).unwrap();
    assert_eq!(keys_of(&after), keys_of(&before));
    // By its owner seated in the record again: the head there is under the
    // record's token, which a writer of no seat is fenced by.
    migrated(&record, &a.urls, 2);
    let row = priced(&a.dataset, "l9", &a.low, 9);
    let owner = started(&a.urls, 1, 2, &record);
    owner.lake.record(&a.dataset, vec![row], 10_000).unwrap();
}

/// A dataset moved to database 1 leaves its latest rows where it was: the
/// lake taken back to that database alone answers none of them.
#[test]
fn what_a_move_left_behind_is_not_read_as_the_dataset_once_its_database_is_not_run() {
    let a = across_owned("lake-left-behind", false, 1);
    let record = record_of("lake_left_behind", &a.dataset, 2, (1, 1));
    // The rows its source kept, and its let-go row.
    let mut there = postgres::Client::connect(&a.urls[0], postgres::NoTls).unwrap();
    let here = PostgresStore::connect(&a.urls[0], 1).unwrap();
    here.adopt().unwrap();
    let row = priced(&a.dataset, "l0", &a.low, 1);
    here.record(&a.dataset, vec![row], 500).unwrap();
    there
        .execute(
            "UPDATE lake_partition SET state = 'let-go', epoch = -1, writer_group = 1
              WHERE dataset = $1",
            &[&a.dataset],
        )
        .unwrap();
    let store = taken_back(&a.urls[0], &record);
    every_read_names_it(store.as_ref(), &a.dataset, &a.low);
    let row = priced(&a.dataset, "l9", &a.low, 9);
    names_it(
        "a write",
        store.record(&a.dataset, vec![row], 9_000),
        &a.dataset,
    );
}

/// With no record wired, and with one that places everything here, one
/// database answers as it did.
#[test]
fn one_database_holding_everything_the_record_names_answers_as_before() {
    let url = isolated("held-here").0;
    let dataset = unique("coinbase-1:held-here");
    let subject = unique("INS-HELD-HERE");
    let alone = PostgresStore::connect(&url, 2).unwrap();
    alone.adopt().unwrap();
    let row = priced(&dataset, "k0", &subject, 1);
    alone.record(&dataset, vec![row], 1_000).unwrap();
    let query = latest_query(&dataset, &subject, true);
    let before = alone.read(&query).unwrap();
    let counted = alone.counts().unwrap();
    drop(alone);
    // Its first upgrade onto the record.
    let record = record_of("lake_held_here", &dataset, 1, (0, 0));
    let store = taken_back(&url, &record);
    assert_eq!(keys_of(&store.read(&query).unwrap()), keys_of(&before));
    assert_eq!(store.counts().unwrap(), counted);
    let never = latest_query(&unique("coinbase-1:never"), &subject, true);
    assert!(store.read(&never).unwrap().is_empty());
    let row = priced(&dataset, "k1", &subject, 2);
    store.record(&dataset, vec![row], 2_000).unwrap();
}
