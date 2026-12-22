//! Rows PR 1b: the ownership record's migration 0045. A range its store
//! split, split in the record (`ownership_split_item`; DL 2026-12-22, "a
//! split range in the ownership record"; reports there, tests 1 to 3 and 8).

use super::assignment::{changed_after, holder_of_seat, item, last_change, movable, opener};
use super::ownership::client;
use super::*;
use meridian_changes::assignment::{self, Assigned, Change, Mover, NotSet, Set};

/// Each function of the ownership record in the store at `url`, as the
/// server writes it out, its schema's own name left out, with its rights.
fn functions(url: &Scratch) -> Vec<(String, String)> {
    client(url)
        .query(
            "SELECT p.oid::regprocedure::text,
                    replace(pg_get_functiondef(p.oid), current_schema(), 'here')
                    || coalesce(p.proacl::text, 'PUBLIC')
               FROM pg_proc p
              WHERE p.pronamespace = current_schema()::regnamespace
                AND p.proname LIKE 'ownership%'
              ORDER BY 1",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// A store left at migration 44 by the release that made it, 44's
/// `ownership_seat_cause` asked by a seat's holder and epoch, ends at the
/// newest migration as a store made new does: 45 puts its own in that one's
/// place and leaves none of it. 44 is never edited (DL 2026-12-22): a store
/// that ran it would keep the old function, and every seat's holder that
/// asks the new one be answered that there is none.
#[test]
fn a_store_at_migration_44_and_a_new_one_end_the_same() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let url = Scratch::schema(&base_url(), &format!("own_split_at_44_{nanos}"));
    let mut at_44 = postgres::Client::connect(&url, postgres::NoTls).expect("connects");
    at_44
        .batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .take_while(|migration| migration.version <= 44)
    {
        let mut tx = at_44.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_config::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    let causes = |url: &Scratch| -> Vec<String> {
        functions(url)
            .into_iter()
            .map(|(name, _)| name)
            .filter(|name| name.contains("ownership_seat_cause"))
            .collect()
    };
    assert_eq!(
        causes(&url),
        ["ownership_seat_cause(text,integer,text,bigint)"],
        "44 as it was released"
    );
    let store = PostgresStore::connect(&url, 2).expect("connects");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    assert_eq!(
        causes(&url),
        ["ownership_seat_cause(text,integer,bigint,bigint)"],
        "45's alone"
    );
    let (new, _kept) = store_at("own_split_new");
    assert_eq!(functions(&url), functions(&new));
}

/// The book's P1 of [`movable`]'s record, its two halves' names.
const HALVES: [&str; 2] = ["P1#0", "P1#1"];

fn split_of(read: &Assigned) -> Change {
    Change::Split {
        read: read.clone(),
        children: HALVES.map(str::to_string),
    }
}

/// Each row of the book's items: its item, group, database, epoch, state
/// and the item it was split from.
type Row = (String, i32, Option<i32>, i64, String, Option<String>);

fn rows(record: &mut postgres::Client) -> Vec<Row> {
    record
        .query(
            "SELECT item, writer_group, database, epoch, state, parent
               FROM ownership_assignment WHERE store = 'bor' ORDER BY item",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
            )
        })
        .collect()
}

fn minted(record: &mut postgres::Client) -> i64 {
    record
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0)
}

/// Test 1: the parent's row gone, one row for each child in its group and
/// database, at its epoch, open, naming it; no epoch minted; the token the
/// parent's; three change rows, each `PartitionSplit`.
#[test]
fn a_split_leaves_two_open_rows_at_the_parents_epoch_and_mints_none() {
    let (url, _store, holder) = movable("own_split_made", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let (before, epoch) = (last_change(&mut record), minted(&mut record));
    assert_eq!(
        assignment::set(&opener(&url), &p1, &split_of(&read), &holder),
        Ok(read.token),
        "the parent's token, unchanged"
    );
    let child = |name: &str| {
        (
            name.to_string(),
            0,
            Some(0),
            3,
            "open".to_string(),
            Some("P1".to_string()),
        )
    };
    assert_eq!(
        rows(&mut record)[..2],
        [child("P1#0"), child("P1#1")],
        "the children's rows"
    );
    assert_eq!(assignment::now(&mut record, &p1).unwrap(), None, "deleted");
    for half in HALVES {
        assert_eq!(
            assignment::now(&mut record, &item("bor", half)).unwrap(),
            Some(read.clone()),
            "{half}: where its parent was, at its token"
        );
    }
    assert_eq!(minted(&mut record), epoch, "no epoch minted");
    let change = |what: &str, was: Option<&str>, became: &str| {
        (
            format!("assignment:bor/{what}"),
            was.map(str::to_string),
            became.to_string(),
            "PartitionSplit".to_string(),
        )
    };
    assert_eq!(
        changed_after(&mut record, before),
        vec![
            change("P1", Some("0/0@3"), "split into P1#0 and P1#1"),
            change("P1#0", None, "0/0@3"),
            change("P1#1", None, "0/0@3"),
        ]
    );
}

/// Test 2: refused by name, nothing written, by any but the holder of the
/// parent's group's seat at its token; over a parent moving, or not as it
/// was read, or absent; and over a child's row in another place.
#[test]
fn a_split_not_the_seats_holders_or_not_of_the_row_as_read_writes_nothing() {
    let (url, _store, holder) = movable("own_split_refused", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let one = holder_of_seat(&mut record, "bor", 1, "bor-1");
    let open = opener(&url);
    let refused = |record: &mut postgres::Client, of: &str, read: &Assigned, by: &Mover| {
        let (held, at) = (rows(record), last_change(record));
        let words = match assignment::set(&open, &item("bor", of), &split_of(read), by) {
            Err(NotSet::Refused(words)) => words,
            other => panic!("not refused: {other:?}"),
        };
        assert!(words.starts_with(assignment::SPLIT_REFUSED), "{words}");
        assert_eq!(rows(record), held, "no row written: {words}");
        assert_eq!(last_change(record), at, "no change written: {words}");
        words
    };
    let words = refused(&mut record, "P1", &read, &one);
    assert!(words.contains("the seat bor/0 is bor-0@"), "{words}");
    let words = refused(&mut record, "P7", &read, &holder);
    assert!(words.contains("holds no bor's item P7"), "{words}");
    let elsewhere = Assigned {
        database: Some(1),
        ..read.clone()
    };
    let words = refused(&mut record, "P1", &elsewhere, &holder);
    assert!(words.contains("not open as this split read it"), "{words}");
    // A child's row in another group's hands: whole or not at all.
    assignment::seed(&mut record, &item("bor", "P1#1"), 1, 1, 3).unwrap();
    let words = refused(&mut record, "P1", &read, &holder);
    assert!(
        words.contains("P1#1") && words.contains("group 1 database 1"),
        "{words}"
    );
    let intent = Change::Intent {
        read: read.clone(),
        to: (1, 1),
        why: "moved".into(),
    };
    assignment::set(&open, &p1, &intent, &holder).unwrap();
    let words = refused(&mut record, "P1", &read, &holder);
    assert!(words.contains("is moving in group 0 database 0"), "{words}");
    // Its seat taken by another since: the holder before splits nothing.
    let p2 = assignment::now(&mut record, &item("bor", "P2"))
        .unwrap()
        .unwrap();
    holder_of_seat(&mut record, "bor", 0, "bor-0b");
    let words = refused(&mut record, "P2", &p2, &holder);
    assert!(words.contains("the seat bor/0 is bor-0b@"), "{words}");
}

/// Test 3: an answer lost is read back. One not committed is answered not
/// landed; one that committed is, and sent again changes nothing more.
#[test]
fn a_split_whose_answer_was_lost_is_read_back() {
    let (url, _store, holder) = movable("own_split_lost", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let split = split_of(&read);
    let mut lost = client(&url);
    let sent_on = meridian_changes::generation::session(&mut lost).unwrap();
    let mut sent = lost.transaction().unwrap();
    assert_eq!(
        assignment::call(&mut sent, &p1, &split, &holder),
        Set::Won(read.token)
    );
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &split, Some(&sent_on)),
        Ok(None),
        "its session ended, the split rolled back"
    );
    drop(sent);
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap(),
        Some(read.clone())
    );
    assert_eq!(
        assignment::call(&mut client(&url), &p1, &split, &holder),
        Set::Won(read.token)
    );
    let (held, at) = (rows(&mut record), last_change(&mut record));
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &split, None),
        Ok(Some(read.token))
    );
    assert!(matches!(
        assignment::set(&opener(&url), &p1, &split, &holder),
        Err(NotSet::Refused(_))
    ));
    assert_eq!((rows(&mut record), last_change(&mut record)), (held, at));
}

/// Test 8: a seed run between the store's split and the record's makes the
/// children's rows and leaves the parent's. The record's split after takes
/// them, and a seed run again after it changes none.
#[test]
fn a_seed_run_before_the_records_split_or_after_it_leaves_the_same_rows() {
    let (url, _store, holder) = movable("own_split_seeded", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let seeded = |record: &mut postgres::Client| {
        for half in HALVES {
            assignment::seed(record, &item("bor", half), 0, 0, 3).unwrap();
        }
    };
    seeded(&mut record);
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    assignment::set(&opener(&url), &p1, &split_of(&read), &holder).unwrap();
    let held = rows(&mut record);
    let items: Vec<&str> = held.iter().map(|row| row.0.as_str()).collect();
    assert_eq!(items, ["P1#0", "P1#1", "P2"], "the parent's row is gone");
    let at = last_change(&mut record);
    seeded(&mut record);
    assert_eq!((rows(&mut record), last_change(&mut record)), (held, at));
}
