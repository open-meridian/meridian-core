//! Where a range's source stood in the stream when the range last moved,
//! asked of the database a write's rows are recorded in (step 3d, spec 6.7).

use meridian_lake::store::{Counted, WriteAheadBatch, WriteAheadPosition};

use super::*;

/// A write split across writer groups finds a row its range's source counted
/// before the move unchanged, and counts it no second time. The database that
/// records it not saying where the source stood, the batch is refused by that
/// database's name, to be sent again, and none of its rows is recorded.
/// Before, the silence was read as no move, and the row counted again.
#[test]
fn a_database_that_does_not_say_where_a_ranges_source_stood_refuses_the_write() {
    const STREAM: i64 = 777;
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "stood");
    let (stores, member) = lake.fresh();
    for store in &stores {
        store.adopt().unwrap();
        store.in_stream(STREAM);
    }
    // The range moved in, its source having committed through the fifth.
    let mut second = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    let moved = second.execute(
        "UPDATE lake_partition SET taken_from = 5, taken_in = $2 WHERE dataset = $1",
        &[&dataset, &STREAM],
    );
    assert_eq!(moved.unwrap(), 1);
    // The third write: a row the source recorded, and one it did not.
    let batch = WriteAheadBatch {
        stream: "stood".into(),
        through: WriteAheadPosition {
            sequence: 3,
            at_ns: 2_000,
        },
        parts: vec![(
            dataset.clone(),
            vec![day(&dataset, &subject, 1), day(&dataset, &subject, 2)],
        )],
        counted: vec![Counted {
            sequence: 3,
            parts: vec![0],
            ..Counted::default()
        }],
        ..WriteAheadBatch::default()
    };
    let named = |from: &str, to: &str| format!("ALTER TABLE lake_partition RENAME {from} TO {to}");
    second
        .batch_execute(&named("taken_from", "unsaid"))
        .unwrap();
    let refused = match member.record_write_ahead(batch.clone(), 2_000) {
        Err(StoreError::Unavailable(words)) => words,
        said => panic!("{said:?}"),
    };
    assert!(refused.contains("lake database 1"), "{refused}");
    assert_eq!(versions(&lake.urls[1], &dataset, "k2"), 0, "{refused}");
    second
        .batch_execute(&named("unsaid", "taken_from"))
        .unwrap();
    let done = member.record_write_ahead(batch, 2_100).unwrap();
    let done = done.into_iter().next().unwrap().unwrap();
    assert_eq!((done.recorded, done.restated, done.unchanged), (1, 0, 0));
    assert_eq!(versions(&lake.urls[1], &dataset, "k2"), 1);
}
