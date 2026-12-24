//! M2 4.2 step 5: a partition is held on its head as it is under its lock,
//! never on a head read before another mover, or its writer, opened it.

use super::*;
use meridian_changes::moves::points;

/// `partition`'s head in `url` as its open at the record's close leaves it.
fn opened_by_another(url: &str, record: &Scratch, partition: &str, group: i32) {
    let row = now(record, partition);
    losing(url)
        .execute(
            "UPDATE book_partition_head
                SET state = 'open', sequence = $2, copy_whole = true, writer_group = $3,
                    generation = $4, epoch = $5
              WHERE partition = $1",
            &[
                &partition,
                &(row.closed_sequence.expect("a close") as i64),
                &group,
                &(row.token.generation as i32),
                &(row.token.epoch as i64),
            ],
        )
        .unwrap();
}

/// At `point` for `partition`, once: opened in `url` by another.
fn opened_at(point: &'static str, moved: &MovedAcross) {
    let (url, record, of) = (
        moved.urls[1].to_string(),
        moved.record.clone(),
        moved.partition.clone(),
    );
    points::arm(
        point,
        &moved.partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm(point, partition);
            opened_by_another(&url, &record, &of, 1);
            Ok(())
        }),
    );
}

/// The writer's open finds the copy short, and the partition is opened
/// before it says so.
#[test]
fn a_partition_opened_since_its_writer_found_it_short_is_not_held() {
    let moved = moved_across("bor_holds_open", 2);
    moved.accounts_lost();
    opened_at("book.hold.found", &moved);
    let (store, opened) = moved.open_asked();
    points::disarm("book.hold.found", &moved.partition);
    assert!(opened.is_err(), "{opened:?}");
    let served = store.serves(&moved.partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// A raise passes a head short of its close by, and it is opened before
/// the raise holds it.
#[test]
fn a_partition_opened_since_a_raise_passed_it_by_is_not_held() {
    let moved = moved_across("bor_holds_raise", 2);
    moved.accounts_lost();
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    let store = moved.targets_store();
    opened_at("book.hold.found", &moved);
    store.take_over(&by).expect("raised");
    points::disarm("book.hold.found", &moved.partition);
    let served = store.serves(&moved.partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// The sweep finds no database to copy a partition from, and it is made
/// whole and opened before the sweep holds it.
#[test]
fn a_partition_made_whole_since_the_sweep_looked_is_not_held() {
    let moved = moved_across("bor_holds_sweep", 2);
    moved.accounts_lost();
    tail_lost(&moved.urls[0], &moved.partition);
    opened_at("book.again.asked", &moved);
    moved.sweep("bor-0-next");
    points::disarm("book.again.asked", &moved.partition);
    let served = moved.stores[1].serves(&moved.partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// A mover deposed as it finishes a move holds both sides, and the next one
/// finishes it: the first is refused, and its hold of the open side ends.
#[test]
fn a_move_another_mover_finished_first_leaves_no_hold() {
    let moved = moved_across("bor_holds_moving", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    super::as_read::stopped(&mover, &moved.record, &moved.partition, 0);
    let first = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        taken_by(&moved.record, "bor-0-first"),
    );
    let urls: Vec<String> = moved.urls.iter().map(|url| url.to_string()).collect();
    let (record, of) = (moved.record.clone(), moved.partition.clone());
    points::arm(
        "book.finish.held",
        &moved.partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm("book.finish.held", partition);
            // As another process's mover: its own stores.
            let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
            let stores = super::super::super::moved_in::members_stores(&urls, &record, 0);
            mover_over(
                stores.clone(),
                stores[0].groups(),
                &record,
                taken_by(&record, "bor-0-later"),
            )
            .finish_or_undo();
            assert!(now(&record, &of).moving_to.is_none(), "finished or undone");
            Ok(())
        }),
    );
    first.finish_or_undo();
    points::disarm("book.finish.held", &moved.partition);
    let here = now(&moved.record, &moved.partition).database.unwrap() as usize;
    let tip = moved.stores[here].tip(&moved.partition).unwrap().unwrap();
    assert!(!tip.let_go, "{tip:?}");
    let served = moved.stores[here].serves(&moved.partition);
    assert!(served.is_ok(), "open, and held: {served:?}");
}
