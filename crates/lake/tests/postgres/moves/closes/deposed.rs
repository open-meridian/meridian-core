//! M2 3.3, 4.2 step 5: a mover stopped while it opens a range the record
//! owes, its seat taken by the next, which opened the range: what the first
//! listed is no longer so, and nothing it does then takes the range back.

use super::*;

/// One stop of a mover at `point`, `then` run there.
pub(super) fn once_at(
    point: &'static str,
    partition: &str,
    then: impl Fn() + Send + Sync + 'static,
) {
    points::arm(
        point,
        partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm(point, partition);
            then();
            Ok(())
        }),
    );
}

/// `url`'s row of `partition` as its writer's fence reads it.
fn opened_under(url: &str, partition: &str) -> (i32, i64, String) {
    let (_, epoch, generation, state) = range_row(url, partition);
    (generation, epoch, state)
}

/// The next mover copies the range again and opens it under its group's
/// next take while the first is still copying. Before, the first replaced
/// the row with its source's, let go at the older token, and opened it
/// under the token it had listed: the writer deposed since was answered.
#[test]
fn a_deposed_mover_copying_again_leaves_the_row_the_next_one_opened() {
    let (a, record, partition, closed) = moved_across_then("lake-deposed", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    let stale = &a.ones[1];
    stale.places_through_record(opener(&record), Arc::new(|| None));
    let _ = stale.take_over(&take_items_of(&record, 1, "lake-1-first"));
    let next = {
        let mover = a.mover();
        let (open, record) = (opener(&record), record.clone());
        move || {
            take_items_of(&record, 1, "lake-1-next");
            mover
                .through_record(open, taken_by(&record, "lake-0-next"))
                .finish_or_undo();
        }
    };
    let next = std::sync::Mutex::new(Some(next));
    let first = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-first"));
    once_at("lake.copy.read", &partition, move || {
        next.lock().unwrap().take().expect("once")()
    });
    first.finish_or_undo();
    points::disarm("lake.copy.read", &partition);
    let row = now(&record, &partition);
    assert_eq!(
        opened_under(&a.urls[1], &partition),
        (
            row.token.generation as i32,
            row.token.epoch as i64,
            "open".to_string()
        ),
        "taken back by the mover deposed"
    );
    let late = stale.record(
        &partition,
        vec![trade(&partition, "late", "BTC-USD", 31)],
        4_000,
    );
    assert!(late.is_err(), "a deposed writer answered: {late:?}");
    assert_eq!(head_of(&a.urls[1], &partition), closed);
}

/// The same within one database, where nothing is copied. Before, the row
/// the next mover opened was let go again.
#[test]
fn a_deposed_mover_does_not_let_go_of_the_row_the_next_one_opened() {
    let (url, zero, dataset, record) = let_go_lost("lake_deposed_same");
    let next = {
        let (zero, record) = (Arc::clone(&zero), record.clone());
        move || {
            take_items_of(&record, 1, "lake-1-next");
            mover(&zero, Settings::default())
                .through_record(opener(&record), taken_by(&record, "lake-0-next"))
                .finish_or_undo();
        }
    };
    let first = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-first"));
    once_at("lake.owed.listed", &dataset, next);
    first.finish_or_undo();
    points::disarm("lake.owed.listed", &dataset);
    let row = now(&record, &dataset);
    assert_eq!(
        opened_under(&url, &dataset),
        (
            row.token.generation as i32,
            row.token.epoch as i64,
            "open".to_string()
        )
    );
}

/// The mover's seat taken, or the range's group taken again, and nothing
/// opened yet: the first opens nothing on what it listed.
#[test]
fn an_open_owed_is_made_only_on_the_row_and_the_seat_as_the_record_holds_them() {
    for (tag, group) in [("lake_deposed_seat", 0), ("lake_deposed_row", 1)] {
        let (url, zero, dataset, record) = let_go_lost(tag);
        let first = mover(&zero, Settings::default())
            .through_record(opener(&record), taken_by(&record, "lake-0-first"));
        let taker = record.clone();
        let was = range_row(&url, &dataset);
        once_at("lake.owed.listed", &dataset, move || {
            take_items_of(&taker, group, "lake-next");
        });
        first.finish_or_undo();
        points::disarm("lake.owed.listed", &dataset);
        assert_eq!(
            range_row(&url, &dataset),
            was,
            "{tag}: let go or opened on a row or a seat read before it changed"
        );
        mover(&zero, Settings::default())
            .through_record(opener(&record), taken_by(&record, "lake-0-after"))
            .finish_or_undo();
        assert_eq!(range_row(&url, &dataset).3, "open", "{tag}");
    }
}

/// A let-go row keeps the greater token whole, an epoch of the same
/// generation too. Before, only a later generation was kept.
#[test]
fn a_pointed_row_keeps_the_greater_token_held_there() {
    let (a, _record, partition, closed) = moved_across_then("lake-pointed", |_, _, _| ());
    session(&a.urls[1])
        .execute(
            "UPDATE lake_partition SET epoch = 99 WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    a.zeros[1]
        .point_moved_in(&a.zeros[0], &partition, closed as u64, 1, None)
        .unwrap();
    assert_eq!(range_row(&a.urls[1], &partition).1, 99);
}

/// A copy made again whose mover stopped before its source, back open, was
/// let go. Before, held in both for good.
#[test]
fn a_copy_made_again_beside_a_source_still_open_is_finished_by_the_next_sweep() {
    let (a, record, partition, closed) = moved_across_then("lake-fault-2", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    session(&a.urls[0])
        .execute(
            "UPDATE lake_partition SET writer_group = 0, state = 'open', generation = 1
              WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    no_stream(&a);
    points::arm(
        "lake.look.let-go",
        &partition,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    sweep(&a, &record);
    points::disarm("lake.look.let-go", &partition);
    let row = now(&record, &partition);
    assert_eq!(row.moving_to, None, "the record's row is open");
    assert_eq!(head_of(&a.urls[1], &partition), closed, "the copy whole");
    sweep(&a, &record);
    let ends = (
        range_row(&a.urls[0], &partition).3,
        range_row(&a.urls[1], &partition).3,
    );
    assert_eq!(
        ends,
        ("let-go".into(), "open".into()),
        "{:?}",
        a.zeros[1].item_served(&partition)
    );
}
