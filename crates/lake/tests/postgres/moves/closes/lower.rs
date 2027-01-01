//! M2 4.2 step 5; I7: a range's move never lowers the sequence its last
//! move closed at, as the book's (its tests of the same names).

use super::*;

/// The record's row of `partition` still names `group` and the close
/// `closed`, no move of it under way.
fn still_closed_at(record: &Scratch, partition: &str, group: u32, closed: i64) {
    let row = now(record, partition);
    assert_eq!(
        (row.writer_group, row.closed_sequence, row.moving_to),
        (group, Some(closed as u64), None),
        "the record's close is lowered or its move left"
    );
}

/// Case C2 with one more move before it: the one database's tail lost with
/// two moves in it, so its row reads open at an older sequence, naming
/// group 1, and the record places the range in group 1 at the close.
fn short_and_named(tag: &str) -> (Scratch, Arc<PostgresStore>, String, Scratch, i64) {
    let (url, zero, dataset, record, closed) = moved_within_one_database_then_lost(tag, "open");
    session(&url)
        .execute(
            "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    zero.read_owners().unwrap();
    (url, zero, dataset, record, closed)
}

/// Moved by hand to another group. Before, the record's close became the
/// sequence the database was left at, and the range was served there.
#[test]
fn a_range_short_of_its_close_is_not_moved_by_hand() {
    let (url, zero, dataset, record, closed) = short_and_named("lake_lower_hand");
    let was = range_row(&url, &dataset);
    let ran = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-back"))
        .run(&dataset, 0, &Asked::default());
    still_closed_at(&record, &dataset, 1, closed);
    both_said(
        &ran.expect_err("moved short of its close").to_string(),
        closed,
        closed - 1,
    );
    assert_eq!(range_row(&url, &dataset), was, "let go of or opened");
}

/// The same with no person in it: the sweep moves a range toward the group
/// the count places it in.
#[test]
fn a_range_short_of_its_close_is_not_moved_by_the_count() {
    let (url, zero, dataset, record, closed) = short_and_named("lake_lower_count");
    let was = range_row(&url, &dataset);
    let ended = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-back"))
        .rebalance();
    still_closed_at(&record, &dataset, 1, closed);
    assert_eq!(range_row(&url, &dataset), was, "let go of or opened");
    assert!(
        !ended
            .iter()
            .any(|ended| matches!(ended, Ended::Moved(moved) if moved.partition == dataset)),
        "{ended:?}"
    );
}

/// A source let go short of the close under a move the record holds
/// `moving`: undone, never finished there, and named. Before, its switch
/// closed it short.
#[test]
fn a_move_whose_source_let_go_short_of_the_close_is_not_finished() {
    let (url, zero, dataset, record, closed) =
        moved_within_one_database_then_lost("lake_lower_finish", "let-go");
    let intent = assignment::Change::Intent {
        read: now(&record, &dataset),
        to: (0, 0),
        why: "a test's move back".into(),
    };
    let by = taken_by(&record, "lake-0-next");
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&dataset),
        &intent,
        &by().expect("seated"),
    )
    .unwrap();
    let ended = mover(&zero, Settings::default())
        .through_record(opener(&record), by)
        .finish_or_undo();
    still_closed_at(&record, &dataset, 1, closed);
    assert!(ended.is_empty(), "{ended:?}");
    assert_eq!(range_row(&url, &dataset).3, "let-go", "opened short");
    both_said(
        &zero.item_served(&dataset).expect_err("held unserved"),
        closed,
        closed - 1,
    );
}

/// A range not reopened as short of its last move's close is held for a
/// reason read, as one its writer's take finds short is: a write that finds
/// it open there since is told from one to a database that did not answer.
#[test]
fn a_range_not_reopened_as_short_of_its_close_is_held_for_a_reason_read() {
    let (url, zero, dataset, record, closed) =
        moved_within_one_database_then_lost("lake_lower_stated", "let-go");
    let intent = assignment::Change::Intent {
        read: now(&record, &dataset),
        to: (0, 0),
        why: "a test's move back".into(),
    };
    let by = taken_by(&record, "lake-0-next");
    let seated = by().expect("seated");
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&dataset),
        &intent,
        &seated,
    )
    .unwrap();
    mover(&zero, Settings::default())
        .through_record(opener(&record), by)
        .finish_or_undo();
    let opened = "UPDATE lake_partition SET state = 'open', writer_group = 0 WHERE dataset = $1";
    session(&url).execute(opened, &[&dataset]).unwrap();
    let rows = vec![trade(&dataset, "short", "BTC-USD", 11)];
    match zero.record(&dataset, rows, 2_000).expect_err("held") {
        meridian_lake::StoreError::Unserved(words) => both_said(&words, closed, closed - 1),
        other => panic!("{other:?}"),
    }
}

/// A range open in database 1, its source let go whole in database 0.
fn open_across(tag: &str) -> (Across, Scratch, String, i64) {
    let (a, record, partition, closed) = moved_across_then(tag, |_, _, _| ());
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    (a, record, partition, closed)
}

/// The range's row in database 1 as an earlier stay there left it: open for
/// group 1 at `left`, under an older token.
fn back_at_an_earlier_stay(url: &str, partition: &str, left: i64) {
    back_at(url, partition, left, "open");
    session(url)
        .execute(
            "UPDATE lake_partition SET epoch = 1 WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
}

fn moved_back(
    a: &Across,
    record: &Scratch,
    partition: &str,
) -> meridian_lake::store::Result<Ended> {
    a.mover()
        .through_record(opener(record), taken_by(record, "lake-0-back"))
        .run(partition, 0, &Asked::default())
}

/// Database 1 lost its end once it had opened, and database 0 let its latest
/// versions go: the sweep neither copies the range again nor opens it, and
/// says which holds what (M2 4.2 step 5; DL 2026-12-24 22:37, 2).
fn held_without_its_latest(a: &Across, record: &Scratch, partition: &str, closed: i64) {
    let was = range_row(&a.urls[1], partition);
    sweep(a, record);
    assert_eq!(range_row(&a.urls[1], partition), was, "opened");
    assert_eq!(head_of(&a.urls[1], partition), closed - 1, "copied");
    let words = a.zeros[1].item_served(partition).expect_err("held");
    for said in [
        format!(
            "lake database 1 holds its rows through sequence {}",
            closed - 1
        ),
        format!("lake database 0, which holds its rows through {closed}, let their latest"),
    ] {
        assert!(words.contains(&said), "{said} not said: {words}");
    }
}

/// Two databases, the target's copy lost once open, and the range moved
/// back before the sweep. Before, the whole copy's row was replaced by one
/// at what the target was left with.
#[test]
fn a_range_is_not_moved_back_over_the_one_whole_copy_of_it() {
    let (a, record, partition, closed) = open_across("lake-lower-back");
    no_stream(&a);
    back_at_an_earlier_stay(&a.urls[1], &partition, closed - 1);
    let ran = moved_back(&a, &record, &partition);
    assert_eq!(
        head_of(&a.urls[0], &partition),
        closed,
        "the whole copy lowered: {ran:?}"
    );
    assert!(ran.is_err(), "moved short of its close: {ran:?}");
    still_closed_at(&record, &partition, 1, closed);
    held_without_its_latest(&a, &record, &partition, closed);
}

/// The same before database 0 let its latest versions go: the move back is
/// refused, the range copied again first from the one whole copy, and it is
/// served.
#[test]
fn a_range_whose_move_back_was_refused_is_copied_again_and_served() {
    let (a, record, partition, closed) = moved_across_then("lake-lower-served", |_, _, _| ());
    no_stream(&a);
    before_the_let_go(&partition, || {
        sweep(&a, &record);
        assert_eq!(range_row(&a.urls[1], &partition).3, "open");
        back_at_an_earlier_stay(&a.urls[1], &partition, closed - 1);
        let ran = moved_back(&a, &record, &partition);
        assert_eq!(head_of(&a.urls[0], &partition), closed, "lowered: {ran:?}");
        assert!(ran.is_err(), "moved short of its close: {ran:?}");
    });
    still_closed_at(&record, &partition, 1, closed);
    served_again(&a, &record, &partition, closed);
}

/// The end lost after the move's intent, so only the look under the hold
/// can find it: aborted in the record, nothing let go.
#[test]
fn a_source_that_loses_its_end_after_the_intent_is_not_let_go() {
    let (a, record, partition, closed) = open_across("lake-lower-hold");
    no_stream(&a);
    let url = a.urls[1].to_string();
    points::arm(
        "lake.move.intended",
        &partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            back_at_an_earlier_stay(&url, partition, closed - 1);
            Ok(())
        }),
    );
    let ran = moved_back(&a, &record, &partition);
    points::disarm("lake.move.intended", &partition);
    assert!(ran.is_err(), "moved short of its close: {ran:?}");
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    still_closed_at(&record, &partition, 1, closed);
    held_without_its_latest(&a, &record, &partition, closed);
}

/// A let-go row that holds more than a move closes at is another copy's,
/// further on: never pointed back.
#[test]
fn a_let_go_row_that_holds_more_is_not_lowered_by_a_copy() {
    let (a, _record, partition, closed) = open_across("lake-lower-point");
    back_at(&a.urls[1], &partition, closed - 1, "open");
    let pointed = a.zeros[0].point_moved_in(&a.zeros[1], &partition, (closed - 1) as u64, 0, None);
    assert_eq!(head_of(&a.urls[0], &partition), closed, "{pointed:?}");
    let words = pointed.expect_err("lowered").to_string();
    assert!(words.contains(&partition), "{words}");
}
