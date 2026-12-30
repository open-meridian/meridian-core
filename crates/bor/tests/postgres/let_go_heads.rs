//! A partition's head over the databases that hold a row of it, one of them
//! let go (M2 section 5; DL 2026-12-27, CTO 1227m, 1).

use super::moves::{
    group_zeros, mover_of, mover_over, now, placed_in, seated_databases, stopped_at,
};
use super::*;
use meridian_bor::spread::Spread;
use meridian_bus::read_after::Head;

/// `partition`'s row in the database at `url`: its state and its head.
fn row(url: &Scratch, partition: &str) -> (String, (i32, i64, i64)) {
    let row = postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT state, generation, epoch, sequence FROM book_partition_head
              WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    (row.get(0), (row.get(1), row.get(2), row.get(3)))
}

/// A move to another group's database undone once its copy was made there: its
/// source is open as it was, and the target keeps the row the copy left, let
/// go at the source's sequence, under generation 0 and the epoch that
/// database made the row at: no token. A failover of the owner's database
/// then loses its tail: its head is still the partition's, though the copy
/// stands past it.
#[test]
fn an_undone_moves_row_at_its_target_never_stands_before_its_owners() {
    let (urls, stores, record) = seated_databases("bor_let_go_heads", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let (_, (.., written)) = row(&urls[0], &partition);
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    stopped_at(&mover, "book.switch.copied", &partition);
    let undone = now(&record, &partition);
    assert_eq!((undone.database, undone.moving_to), (Some(0), None));
    let (state, (generation, epoch, sequence)) = row(&urls[0], &partition);
    assert_eq!(
        (state.as_str(), sequence),
        ("open", written),
        "its source's"
    );
    let (state, (stamped, _, sequence)) = row(&urls[1], &partition);
    assert_eq!(
        (state.as_str(), stamped, sequence),
        ("let-go", 0, written),
        "what the undone move leaves at its target"
    );

    let (epoch, lost) = (epoch + 1, written - 1);
    let mut owner = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
    owner
        .execute(
            "UPDATE book_partition_head SET epoch = $2, sequence = $3 WHERE partition = $1",
            &[&partition, &epoch, &lost],
        )
        .unwrap();
    PostgresStore::read_owners_from(&stores).unwrap();
    let its = Head {
        generation: generation as u32,
        epoch: epoch as u64,
        sequence: lost as u64,
        ..Head::default()
    };
    let spread = Spread::new(stores.clone(), stores[0].groups());
    let named = [(partition.clone(), Some(0))].into();
    let looked = PostgresStore::heads_to_reconcile(&stores, &named).unwrap();
    let asked = spread.heads_of(std::slice::from_ref(&partition)).unwrap();
    assert_eq!(asked[&partition], its, "the head a read is held to");
    assert_eq!(looked.heads[&partition], its, "a reader's look");
    assert_eq!(spread.heads().unwrap()[&partition], its, "the heads merged");
}
