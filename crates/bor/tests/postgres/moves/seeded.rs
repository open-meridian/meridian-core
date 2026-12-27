//! M2 2.5 beside 4.2: the next upgrade's seed, run while an item the record
//! placed is let go or not yet opened in the database the record names.
//! The open is one the record owes: the row stays the record's, the check
//! passes, and the item is opened from it.

use super::closes::moved_across;
use super::*;

/// The book's seed over each of its databases `stores`, then the check, as
/// an upgrade's migrate containers run them: the differences reported of
/// `partition`.
fn seeded_again(record: &Scratch, stores: &[Arc<PostgresStore>], partition: &str) -> Vec<String> {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let databases = stores.len() as u32;
    let mut differ = Vec::new();
    for (database, store) in (0..).zip(stores) {
        for head in super::super::seed::seed_database(&mut client, store, 2, database, databases) {
            if head.item == partition {
                let again = assignment::seed_head(&mut client, "bor", database, &head).unwrap();
                differ.extend(again.difference);
            }
        }
    }
    meridian_changes::seat::check_seed(&mut client, "bor").expect("the check passes");
    differ
}

/// DL 2026-12-23, F3: switched to database 1 and not opened there when the
/// seed runs. Before, its head let go there cleared the row's database, and
/// the check refused this upgrade and every one after.
#[test]
fn a_partition_switched_and_not_opened_keeps_its_database_through_a_seed_and_is_opened() {
    let moved = moved_across("bor_seed_switched", 2);
    let was = now(&moved.record, &moved.partition);
    assert_eq!((was.writer_group, was.database), (1, Some(1)));
    let differ = seeded_again(&moved.record, &moved.stores, &moved.partition);
    assert_eq!(now(&moved.record, &moved.partition), was, "the record's");
    assert!(
        differ.len() == 1 && differ[0].contains("in database 1 is not open"),
        "the difference is reported: {differ:?}"
    );
    let (store, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("written there");
}

/// The same where a move was undone in the record after its source let go,
/// and the seed runs before the source is opened again: no switch wrote a
/// close on the row.
#[test]
fn a_partition_let_go_by_a_move_undone_keeps_its_database_through_a_seed_and_is_reopened() {
    let (_urls, stores, record) = seated_databases("bor_seed_undone", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    deposed_across(&stores, &record, &partition, "bor-0-next");
    let seat = taken_by(&record, "bor-0-after");
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&partition),
        &assignment::Change::Abort {
            read: now(&record, &partition),
        },
        &seat,
    )
    .expect("the record's abort");
    let was = now(&record, &partition);
    assert_eq!((was.writer_group, was.database), (0, Some(0)));
    assert!(stores[0].tip(&partition).unwrap().expect("a head").let_go);
    let differ = seeded_again(&record, &stores, &partition);
    assert_eq!(now(&record, &partition), was, "the record's");
    assert!(
        differ
            .iter()
            .any(|said| said.contains("in database 0 is not open")),
        "the difference is reported: {differ:?}"
    );
    let next = mover_over(stores.clone(), stores[0].groups(), &record, seat);
    assert!(next.finish_or_undo().is_empty(), "nothing moved");
    assert!(!stores[0].tip(&partition).unwrap().expect("a head").let_go);
}
