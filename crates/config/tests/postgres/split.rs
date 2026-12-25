//! Rows PR 1b: the ownership record's migration 0047. A range its store
//! split, split in the record (`ownership_split_item`; DL 2026-12-22, "a
//! split range in the ownership record"; reports there, tests 1 to 3 and 8).

use super::assignment::{changed_after, holder_of_seat, item, last_change, movable, opener};
use super::ownership::client;
use super::*;
use meridian_changes::assignment::{self, Assigned, Change, Item, Mover, NotSet, Set};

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

/// A store left at migration 44 by the release that made it ends at the
/// newest migration as a store made new does, 44's `ownership_seat_cause`
/// kept as it was released: a member of the version before still asks it
/// (0045). 44 is never edited (DL 2026-12-22).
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
        ["ownership_seat_cause(text,integer,text,bigint)"],
        "44's, and no other"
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
        assignment::set(
            &Default::default(),
            &opener(&url),
            &p1,
            &split_of(&read),
            &holder
        ),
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
        let words = match assignment::set(
            &Default::default(),
            &open,
            &item("bor", of),
            &split_of(read),
            by,
        ) {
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
    assignment::set(&Default::default(), &open, &p1, &intent, &holder).unwrap();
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
        assignment::set(&Default::default(), &opener(&url), &p1, &split, &holder),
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
    assignment::set(
        &Default::default(),
        &opener(&url),
        &p1,
        &split_of(&read),
        &holder,
    )
    .unwrap();
    let held = rows(&mut record);
    let items: Vec<&str> = held.iter().map(|row| row.0.as_str()).collect();
    assert_eq!(items, ["P1#0", "P1#1", "P2"], "the parent's row is gone");
    let at = last_change(&mut record);
    seeded(&mut record);
    assert_eq!((rows(&mut record), last_change(&mut record)), (held, at));
}

/// The lake's dataset `item`, one of whose ranges the record holds, placed
/// whole again by group 1's holder in its own database: refused naming the
/// range, nothing written.
fn begun_again_is_refused(url: &Scratch, dataset: &Item, range: &str, one: &Mover) {
    let mut record = client(url);
    let at = last_change(&mut record);
    let begun = Change::Assign {
        writer_group: 1,
        database: 1,
    };
    let words = match assignment::set(&Default::default(), &opener(url), dataset, &begun, one) {
        Err(NotSet::Refused(words)) => words,
        other => panic!("a split dataset is assigned again: {other:?}"),
    };
    assert!(
        words.starts_with(assignment::ASSIGN_REFUSED) && words.contains(range),
        "{words}"
    );
    assert_eq!(assignment::now(&mut record, dataset).unwrap(), None);
    assert_eq!(last_change(&mut record), at, "nothing written");
}

/// DL 2026-12-22, "three follow-ups to the split ruling", 1 (test 1): a
/// dataset the record holds ranges of and no row -- split in it, or seeded
/// after its store's split -- is assigned to nobody. Before, a member of
/// another group began it whole again, in another database, beside its open
/// ranges. A dataset whose name another's only begins with is assigned.
#[test]
fn a_dataset_whose_ranges_the_record_holds_is_not_assigned_again() {
    let (url, _store, zero) = movable("own_split_again", "lake");
    let mut record = client(&url);
    let one = holder_of_seat(&mut record, "lake", 1, "lake-1");
    let split = item("lake", "quotes");
    assignment::seed(&mut record, &split, 0, 0, 3).unwrap();
    let read = assignment::now(&mut record, &split).unwrap().unwrap();
    let halves = Change::Split {
        read,
        children: ["quotes/0000-7fff", "quotes/8000-ffff"].map(str::to_string),
    };
    assignment::set(&Default::default(), &opener(&url), &split, &halves, &zero).unwrap();
    begun_again_is_refused(&url, &split, "quotes/0000-7fff", &one);
    let seeded = item("lake", "bars");
    assignment::seed(&mut record, &item("lake", "bars/8000-ffff"), 0, 0, 3).unwrap();
    begun_again_is_refused(&url, &seeded, "bars/8000-ffff", &one);
    // No range of `bar`, `quote` or `quotes/8000`: by the whole name alone.
    for other in ["bar", "quote", "quotes/8000"] {
        let begun = Change::Assign {
            writer_group: 1,
            database: 1,
        };
        assert_eq!(
            assignment::set(
                &Default::default(),
                &opener(&url),
                &item("lake", other),
                &begun,
                &one
            ),
            Ok(one.seat),
            "{other}"
        );
    }
}

/// The same (test 2), the two at once: the split's transaction deletes the
/// dataset's row and is not committed when the assignment is sent, which
/// waits on it; the split commits, and the assignment is refused. A look for
/// ranges made before the insert would have seen none.
#[test]
fn a_dataset_assigned_while_it_is_being_split_waits_and_is_refused() {
    let (url, _store, zero) = movable("own_split_race", "lake");
    let mut record = client(&url);
    let one = holder_of_seat(&mut record, "lake", 1, "lake-1");
    let split = item("lake", "quotes");
    assignment::seed(&mut record, &split, 0, 0, 3).unwrap();
    let read = assignment::now(&mut record, &split).unwrap().unwrap();
    let halves = Change::Split {
        read,
        children: ["quotes/0000-7fff", "quotes/8000-ffff"].map(str::to_string),
    };
    let mut splitting = client(&url);
    let mut uncommitted = splitting.transaction().unwrap();
    assert!(matches!(
        assignment::call(&mut uncommitted, &split, &halves, &zero),
        Set::Won(_)
    ));
    let mut assigning = client(&url);
    let pid: i32 = assigning
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let answered = std::thread::scope(|scope| {
        let assigned = scope.spawn(|| {
            let begun = Change::Assign {
                writer_group: 1,
                database: 1,
            };
            assignment::call(&mut assigning, &split, &begun, &one)
        });
        let by = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let waits: bool = record
                .query_one("SELECT cardinality(pg_blocking_pids($1)) > 0", &[&pid])
                .unwrap()
                .get(0);
            if waits {
                break;
            }
            assert!(
                std::time::Instant::now() < by && !assigned.is_finished(),
                "the assignment never waited on the split"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        uncommitted.commit().unwrap();
        assigned.join().unwrap()
    });
    match answered {
        Set::Refused(words) => assert!(words.contains("quotes/0000-7fff"), "{words}"),
        other => panic!("assigned beside its ranges: {other:?}"),
    }
    assert_eq!(assignment::now(&mut record, &split).unwrap(), None);
}

/// An open head of `name`, written, at `epoch` (-1: let go).
fn head_of(name: &str, epoch: i64) -> assignment::Head {
    assignment::Head {
        item: name.to_string(),
        writer_group: 0,
        epoch,
        valid_from_ns: None,
        written: true,
        named: false,
    }
}

/// DL 2026-12-25 00:19, 1: a store that lost a split holds its parent open
/// again, and its migrate seeds it. The record holds the parent's ranges:
/// no row is made, the item and a range are named, and the record's
/// sequence is past the head's epoch. So for a range split again, and for a
/// head let go. Before, the parent got a row, and was written beside its
/// ranges.
#[test]
fn a_seed_makes_no_row_for_an_item_whose_ranges_the_record_holds() {
    let (url, _store, _zero) = movable("own_split_lost", "lake");
    let mut record = client(&url);
    for held in ["quotes/0000-3fff", "quotes/4000-7fff", "quotes/8000-ffff"] {
        assignment::seed_head(&mut record, "lake", 0, &head_of(held, 3)).unwrap();
    }
    let at = last_change(&mut record);
    for (lost, epoch) in [("quotes", 41), ("quotes/0000-7fff", 42), ("quotes", -1)] {
        let seeded = assignment::seed_head(&mut record, "lake", 0, &head_of(lost, epoch)).unwrap();
        let differs = seeded.difference.expect("named");
        for named in [format!("lake's item {lost}:"), "quotes/0000-3fff".into()] {
            assert!(differs.contains(&named), "{named}: {differs}");
        }
        assert_eq!(
            assignment::now(&mut record, &item("lake", lost)).unwrap(),
            None
        );
    }
    assert_eq!(last_change(&mut record), at, "nothing written");
    assert!(minted(&mut record) >= 42, "the sequence is past both");
}

/// A range moved from database 0 to 1 and split there under the release
/// before: database 0 lists it let go, database 1 its two halves open. The
/// check passes and the record holds the halves alone, whichever database's
/// container runs first, and after each runs again. Before, with database
/// 0's first, the range kept a row in no database and the check stopped the
/// upgrade. A range that names a database keeps its row.
#[test]
fn a_seed_of_a_range_split_where_it_was_moved_passes_in_either_order() {
    let halves = ["quotes/0000-7fff", "quotes/8000-ffff"];
    for order in [[0, 1, 0, 1], [1, 0, 1, 0], [0, 0, 1, 1], [1, 1, 0, 0]] {
        let (url, _store, _zero) = movable("own_split_moved", "lake");
        let mut record = client(&url);
        record
            .batch_execute("UPDATE ownership_shape SET seed_passed = NULL WHERE store = 'lake'")
            .unwrap();
        assignment::seed_head(&mut record, "lake", 0, &head_of("bars", 2)).unwrap();
        assignment::seed_head(&mut record, "lake", 0, &head_of("bars/0000-7fff", 2)).unwrap();
        for database in order {
            let listed = match database {
                0 => vec![head_of("quotes", -1)],
                _ => halves.iter().map(|half| head_of(half, 3)).collect(),
            };
            for head in listed {
                assignment::seed_head(&mut record, "lake", database, &head).unwrap();
            }
        }
        meridian_changes::seat::check_seed(&mut record, "lake")
            .unwrap_or_else(|stopped| panic!("{order:?}: {stopped}"));
        let held = assignment::list(&mut record, "lake", None).unwrap().items;
        let held: Vec<_> = held
            .iter()
            .map(|held| (held.item.as_str(), held.assigned.database))
            .filter(|(item, _)| item.starts_with("quotes") || item.starts_with("bars"))
            .collect();
        let mut expected = vec![("bars", Some(0)), ("bars/0000-7fff", Some(0))];
        expected.extend(halves.map(|half| (half, Some(1))));
        assert_eq!(held, expected, "{order:?}");
    }
}

/// Its twin: an open head never split is seeded as before, whatever ranges
/// of others the record holds -- a name that only begins with its own, or
/// another range of its dataset.
#[test]
fn a_seed_gives_an_item_never_split_its_row() {
    let (url, _store, _zero) = movable("own_split_never", "lake");
    let mut record = client(&url);
    for held in ["quotes/8000-ffff", "bars2/0000-7fff"] {
        assignment::seed_head(&mut record, "lake", 0, &head_of(held, 3)).unwrap();
    }
    for (name, epoch) in [("bars", 4), ("quote", 5), ("quotes/0000-7fff", 6)] {
        let seeded = assignment::seed_head(&mut record, "lake", 0, &head_of(name, epoch)).unwrap();
        assert_eq!(seeded.difference, None, "{name}");
        let row = assignment::now(&mut record, &item("lake", name))
            .unwrap()
            .expect("a row");
        assert_eq!((row.writer_group, row.database), (0, Some(0)), "{name}");
        assert_eq!(seeded.epoch, epoch as u64, "{name}");
    }
}

/// A range whose head names no group of its own is seeded in the group of
/// the nearest range it was split from that the record holds, the dataset
/// last, whatever group its caller gives it by the count; one that names a
/// group, and one no ancestor is held of, in the group given.
#[test]
fn a_seed_gives_a_range_naming_no_group_its_nearest_ancestors() {
    let (url, _store, _zero) = movable("own_split_unnamed", "lake");
    let mut record = client(&url);
    let mut seed = |name: &str, group: u32, named: bool| {
        let head = assignment::Head {
            writer_group: group,
            named,
            ..head_of(name, 3)
        };
        assignment::seed_head(&mut record, "lake", 0, &head).unwrap();
        assignment::now(&mut record, &item("lake", name))
            .unwrap()
            .expect("a row")
            .writer_group
    };
    // Held, as nested splits still owed leave them.
    assert_eq!(seed("quotes", 0, true), 0);
    assert_eq!(seed("quotes/0000-7fff", 1, true), 1);
    for (name, given, named, held) in [
        ("quotes/0000-3fff", 0, false, 1),
        ("quotes/4000-5fff", 0, false, 1),
        ("quotes/8000-ffff", 1, false, 0),
        ("quotes/6000-7fff", 0, true, 0),
        ("bars/0000-7fff", 1, false, 1),
    ] {
        assert_eq!(seed(name, given, named), held, "{name}");
    }
}
