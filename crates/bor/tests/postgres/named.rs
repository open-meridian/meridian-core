//! Rows PR 1b: a partition the ownership record and the book name different
//! writer groups for (M2 4.3 steps 4 and 5; CTO 2026-12-22, "a lake range
//! the record and the lake give to different groups"). The book's mover
//! intends every move in the record before it touches a head, so the
//! lake's strand -- let go, then refused its open below its row's token --
//! is not reached by a move to the group the record names already.

use super::moves::{group_zeros, mover_of, mover_over, now, seated_databases};
use super::*;
use meridian_bor::partition_moves::Asked;
use meridian_bor::store::StoreError;
use meridian_changes::token::Token;

/// Every head of `partition` in each database of `urls`: its group, token,
/// state and sequence.
fn heads(urls: &[Scratch], partition: &str) -> Vec<(Option<i32>, i32, i64, String, i64)> {
    urls.iter()
        .map(|url| {
            let row = postgres::Client::connect(url, postgres::NoTls)
                .unwrap()
                .query_one(
                    "SELECT writer_group, generation, epoch, state, sequence
                       FROM book_partition_head WHERE partition = $1",
                    &[&partition],
                )
                .unwrap();
            (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
        })
        .collect()
}

/// `partition`'s head in database `d` named writer group 1 and held at its
/// seat's token, as the pin names it by the count and that group's writer
/// raises it, the record's row for it naming group 0. The token.
fn named_group_one(urls: &[Scratch], record: &Scratch, partition: &str, d: usize) -> Token {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let seat = meridian_changes::seat::now(
        &mut client,
        &meridian_changes::seat::Seat {
            store: "bor".into(),
            writer_group: 1,
            writer_groups: 2,
        },
    )
    .unwrap();
    let held = Token {
        generation: seat.generation,
        epoch: seat.epoch,
    };
    postgres::Client::connect(&urls[d], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE book_partition_head SET writer_group = 1, generation = $2, epoch = $3
              WHERE partition = $1",
            &[&partition, &(held.generation as i32), &(held.epoch as i64)],
        )
        .unwrap();
    held
}

/// A partition the book names group 1 for, its head in database `d` held at
/// that group's seat, above the token the record's row names group 0 under
/// when it is seeded, asked to move to group 0: the record refuses the
/// intent, naming the group it holds already, and nothing is let go, in
/// the move or in the sweep after it.
fn refused_with_nothing_let_go(tag: &str, d: usize) {
    let (urls, stores, record) = seated_databases(tag, 2);
    let partition = group_zeros(&record, 0);
    let held = named_group_one(&urls, &record, &partition, d);
    for store in &stores {
        store.read_owners().unwrap();
    }
    let row = now(&record, &partition);
    assert!(
        (row.writer_group, row.database) == (0, Some(0)) && held > row.token,
        "the head above the record's token as seeded: {held}, {row:?}"
    );
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    // The mover's own take raised the record's token for group 0's items,
    // and the head the record names.
    let before = heads(&urls, &partition);
    let row = now(&record, &partition);
    let ended = mover.run(&partition, 0, &Asked::default());
    assert!(
        matches!(&ended, Err(StoreError::Precondition { words, .. })
            if words.contains(&partition) && words.contains("already")),
        "{ended:?}"
    );
    assert_eq!(heads(&urls, &partition), before, "nothing let go");
    assert!(mover.finish_or_undo().is_empty());
    assert_eq!(heads(&urls, &partition), before, "nor by the sweep");
    assert_eq!(now(&record, &partition), row, "the record unchanged");
}

#[test]
fn a_partition_the_record_names_the_target_for_already_is_not_let_go_in_one_database() {
    refused_with_nothing_let_go("bor_named_same", 0);
}

#[test]
fn a_partition_the_record_names_the_target_for_already_is_not_let_go_between_databases() {
    refused_with_nothing_let_go("bor_named_across", 1);
}
