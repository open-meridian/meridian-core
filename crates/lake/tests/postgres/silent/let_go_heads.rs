//! A range's head over the lake's databases where a move left it let go in
//! one: its owner's, whatever the two sequences (the CTO's ruling 1227m, 1).
//! An owner whose database lost its last commits in a failover stands below
//! the row let go before.

use super::super::moves::{deposed_across, item, opener, record_of, taken_by};
use super::super::reads::{failed_over, moved_away, reader};
use super::*;
use meridian_changes::not_begun::Answered;
use meridian_changes::scratch::silence::Silence;
use meridian_lake::hot::{Bounds, HotStore};
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};

/// `a`'s dataset with a row past its first two, in database 0.
fn written(a: &Across) {
    let rows = [("kept", 12), ("lost", 13)].map(|(key, at)| trade(&a.dataset, key, &a.low, at));
    a.zeros[0].record(&a.dataset, rows.into(), 1_100).unwrap();
}

/// Database `d` as a failover to a standby one commit behind leaves it: the
/// last change of `dataset` gone, its head one below.
fn loses_its_last(a: &Across, d: usize, dataset: &str) -> u64 {
    let mut admin = postgres::Client::connect(&a.urls[d], postgres::NoTls).unwrap();
    let back = "UPDATE lake_partition SET head = head - 1 WHERE dataset = $1 RETURNING head";
    let head: i64 = admin.query_one(back, &[&dataset]).unwrap().get(0);
    for table in ["lake_row", "lake_latest"] {
        let past = format!("DELETE FROM {table} WHERE dataset = $1 AND sequence > $2");
        assert_eq!(admin.execute(&past, &[&dataset, &head]).unwrap(), 1);
    }
    head as u64
}

/// A reader over `a`'s databases, `record` followed as its start follows it.
fn reading(a: &Across, record: &Scratch) -> Arc<Spread> {
    let unseated: Arc<assignment::Seated> = Arc::new(|| None);
    let member = reader(a, opener(record), &unseated);
    for d in 0..2 {
        member.database(d).look_out_of_reach().unwrap();
    }
    Arc::new(member)
}

/// What a reader of `stores` is begun from, and what it reconciles with.
fn begun_and_reconciled(
    stores: &[Arc<PostgresStore>],
    named: &BTreeMap<String, Option<u32>>,
) -> [Answered; 2] {
    [
        PostgresStore::heads_to_begin(stores, named).unwrap(),
        PostgresStore::heads_to_reconcile(stores, named).unwrap(),
    ]
}

/// A dataset let go past its owner's head, by a move finished and by one
/// undone: the one row is let go, the other open. A reader begins at the
/// owner's head and holds no row its owner does not. After the undone move
/// the owner writes on, and the reader applies it: begun at the let-go
/// row's head, it dropped that change as one it had.
#[test]
fn a_let_go_range_past_its_owners_never_gives_a_reader_its_head() {
    for undone in [false, true] {
        let (a, record, owner) = match undone {
            false => {
                let (a, record, mover, seated) = moved_away("let-go-past");
                // Back and away again, for the two rows of `written`.
                let back = mover.run(&a.dataset, 0, &Asked::default());
                assert!(matches!(back, Ok(Ended::Moved(_))), "{back:?}");
                written(&a);
                let away = mover.run(&a.dataset, 1, &Asked::default());
                assert!(matches!(away, Ok(Ended::Moved(_))), "{away:?}");
                drop(seated);
                (a, record, 1)
            }
            true => {
                let a = across("let-go-undone", false);
                written(&a);
                let record = record_of("let_go_undone_record", &a.dataset, 2, (0, 0));
                deposed_across(&a, &record, "lake-0-next");
                let one = Mover::new(
                    a.zeros.clone(),
                    Groups::new(0, 1).unwrap(),
                    Settings::default(),
                    Arc::new(SystemClock),
                )
                .through_record(opener(&record), taken_by(&record, "lake-0-after"));
                assert!(one.finish_or_undo().is_empty(), "undone");
                (a, record, 0)
            }
        };
        let dataset = a.dataset.clone();
        let head = loses_its_last(&a, owner, &dataset);
        let mut stands: Vec<(u64, bool)> = (a.heads(&dataset).into_iter())
            .map(|row| row.map(|(head, let_go, _)| (head as u64, let_go)).unwrap())
            .collect();
        assert_eq!(stands.remove(owner), (head, false), "undone {undone}");
        assert_eq!(stands, [(head + 1, true)], "undone {undone}");

        let member = reading(&a, &record);
        assert_eq!(member.heads().unwrap()[&dataset], head, "undone {undone}");
        let stores = [0, 1].map(|d| Arc::clone(member.database(d)));
        for d in 0..2 {
            stores[d as usize].stamp_generation(1).unwrap();
        }
        let named = member.own().named_in_record().unwrap();
        assert_eq!(named[&dataset], Some(owner as u32));
        for answered in begun_and_reconciled(&stores, &named) {
            assert_eq!(answered.heads[&dataset], head.into(), "undone {undone}");
            assert!(!answered.silent.contains_key(&dataset), "{answered:?}");
        }

        let hot = HotStore::new(member.clone() as Arc<dyn Store>, Bounds::DEFAULT);
        let asked = latest_query(&dataset, &a.low, false);
        let keys = || -> Vec<String> {
            let rows = hot.read(&asked).unwrap();
            let mut keys: Vec<_> = rows.iter().map(|row| row.meta().row_key.clone()).collect();
            keys.sort();
            keys
        };
        assert_eq!(keys(), ["kept", "l0"], "undone {undone}");
        let writer = [&a.zeros[0], &a.ones[1]][owner];
        failed_over(&record, writer, "the-owners-next");
        let after = trade(&dataset, "after", &a.low, 14);
        let written = writer.record(&dataset, vec![after], 1_300);
        if !undone {
            // Below what its last move closed at: nothing is written there
            // until the rest is copied again, and the reader holds what is.
            let unserved = matches!(written, Err(StoreError::Unserved(_)));
            assert!(unserved, "{written:?}");
            assert_eq!(keys(), ["kept", "l0"]);
            continue;
        }
        written.unwrap();
        let begun = PostgresStore::heads_to_reconcile(&stores, &named).unwrap();
        assert_eq!(begun.heads[&dataset], (head + 1).into());
        let page = member.read_changes(&dataset, head, 1 << 20).unwrap();
        hot.follow(&dataset, &page.changes);
        assert_eq!(keys(), ["after", "kept", "l0"], "undone {undone}");
    }
}

/// Every row let go, as from a move's close to its open: the head of the
/// database the record names, its source, never a copy's past it; the
/// highest where the record names none. Let go either way.
#[test]
fn a_range_let_go_in_every_database_is_at_the_head_the_record_names() {
    let a = across("let-go-all", false);
    written(&a);
    let dataset = a.dataset.clone();
    let record = record_of("let_go_all_record", &dataset, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let head = loses_its_last(&a, 0, &dataset);
    let stands: Vec<_> = (a.heads(&dataset).into_iter())
        .map(|row| row.map(|(head, let_go, _)| (head as u64, let_go)).unwrap())
        .collect();
    assert_eq!(stands, [(head, true), (head + 1, true)]);

    let member = reading(&a, &record);
    assert_eq!(member.heads().unwrap()[&dataset], head);
    let stores = [0, 1].map(|d| Arc::clone(member.database(d)));
    for store in &stores {
        store.stamp_generation(1).unwrap();
    }
    let named = member.own().named_in_record().unwrap();
    let nowhere = [(dataset.clone(), None)].into();
    for (named, at) in [(&named, head), (&nowhere, head + 1)] {
        for answered in begun_and_reconciled(&stores, named) {
            let read = answered.heads[&dataset];
            assert_eq!((read.sequence, read.let_go), (at, true));
            // No token of the lake's is said to a reader.
            assert_eq!((read.generation, read.epoch), (0, 0));
        }
    }
}

/// A row let go, alone beside a silent database: the owner's may be there,
/// so it is left to begin, where the record names no database for it, and
/// where the record as last followed still names the one that let it go. It
/// was begun at the copy's head.
#[test]
fn a_range_only_let_go_beside_a_silent_database_is_left_to_begin() {
    let a = across("let-go-alone", false);
    let dataset = a.dataset.clone();
    let record = record_of("let_go_alone_record", &dataset, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    for store in &a.zeros {
        store.stamp_generation(1).unwrap();
    }
    let silence = Silence::before(&a.urls[0]);
    silence.falls();
    let reached = [silence.through(&a.urls[0]), a.urls[1].to_string()];
    let stores = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect_without_waiting(&reached[d], 2).unwrap();
        Arc::new(store.with_databases(2).in_database(d as u32))
    });
    // Never dropped: a session with a server that never answers waits for
    // it as it ends.
    std::mem::forget(stores.clone());
    for place in [None, Some(1)] {
        let named = [(dataset.clone(), place)].into();
        for answered in begun_and_reconciled(&stores, &named) {
            let silent = answered.silent.get(&dataset);
            assert_eq!(silent.map(|silent| silent.database), Some(0), "{place:?}");
            assert!(!answered.heads.contains_key(&dataset), "{answered:?}");
        }
    }
}

/// A dataset split since it moved home, one half moved away again: its own
/// closed row beside the one its first move let go, past it. A read's heads
/// are the closed row's, as the lake's whole are.
#[test]
fn a_split_datasets_head_is_never_the_row_an_earlier_move_let_go() {
    let a = across("let-go-split", true);
    let (dataset, lower) = (a.dataset.clone(), a.lower());
    let upper = format!("{dataset}/8000-ffff");
    let closed = a.heads(&dataset)[0].unwrap().0;
    let mut admin = postgres::Client::connect(&a.urls[1], postgres::NoTls).unwrap();
    let left = "INSERT INTO lake_partition (dataset, head, writer_group, state)
                VALUES ($1, $2, 0, 'let-go')";
    admin.execute(left, &[&dataset, &(closed + 5)]).unwrap();
    let record = record_of("let_go_split_record", &lower, 2, (0, 0));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &item(&upper), 0, 0, 1).unwrap();
    let mover = (a.mover()).through_record(opener(&record), taken_by(&record, "lake-0"));
    let away = mover.run(&lower, 1, &Asked::default());
    assert!(matches!(away, Ok(Ended::Moved(_))), "{away:?}");
    let stands = a.heads(&dataset)[1].unwrap();
    assert_eq!((stands.0, stands.1), (closed + 5, true), "left as it was");

    let member = reading(&a, &record);
    let of = member.heads_of(std::slice::from_ref(&dataset)).unwrap();
    assert_eq!(of[&dataset], closed as u64, "{of:?}");
    assert_eq!(member.heads().unwrap()[&dataset], closed as u64);
}
