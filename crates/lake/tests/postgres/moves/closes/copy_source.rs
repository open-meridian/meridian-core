//! M2 4.2 step 5, 6.2 (DL 2026-12-25, "CTO batch 1225v", 2): a lost copy is
//! made again only from the database the record names for the range's last
//! move, never from one an earlier move left whole at the same close.

use super::back_open::{beside, Beside};
use super::*;

/// The range moved from database 2 to 0, database 0's copy then lost.
fn copy_lost(tag: &str) -> Beside {
    let made = beside(tag);
    made.set(2, "state = 'let-go', writer_group = 0");
    row_gone(&made.urls[0], &made.range);
    made
}

/// The same, and still whole at the close in database 1, as an earlier move
/// left it; the record names 2.
fn copy_lost_after_two_moves(tag: &str) -> Beside {
    let made = copy_lost(tag);
    made.also_in_the_third();
    made
}

/// The next sweep copies it from database 2 and opens it.
fn served_again(made: &Beside) {
    let mover = made.mover("lake-0-after");
    let row = now(&made.record, &made.range);
    mover.finish_or_undo();
    assert_eq!(made.said(), "not held");
    made.finished(&row);
}

/// The record's read of the last switch made `body`.
pub(super) fn last_switch_reads(made: &Beside, body: &str) {
    session(&made.record)
        .batch_execute(&format!(
            "ALTER FUNCTION ownership_item_last_switch(text, text) RENAME TO as_it_was;
             CREATE FUNCTION ownership_item_last_switch(store text, item text)
                RETURNS TABLE (was text, became text) LANGUAGE sql AS $$ {body} $$;"
        ))
        .unwrap();
}

/// The named source whole: copied from it. Before, two databases were whole
/// and which was the source was not known, so it was held.
#[test]
fn a_lost_copy_is_made_again_from_the_source_the_record_names() {
    served_again(&copy_lost_after_two_moves("lake-source-named"));
}

/// The named source has lost its end, or its row: held by name with the way
/// out. Before, it was copied from database 1.
#[test]
fn a_lost_copy_is_never_made_again_from_what_an_earlier_move_left() {
    for lost_its_end in [true, false] {
        let made = copy_lost_after_two_moves("lake-source-earlier");
        if lost_its_end {
            back_at(&made.urls[2], &made.range, made.closed - 1, "let-go");
        } else {
            row_gone(&made.urls[2], &made.range);
        }
        let words = made.not_finished();
        for said in [
            "its last move came from lake database 2",
            "Next: restore lake database 2 or lake database 0",
        ] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
    }
}

/// The record does not say in time which the source is: nothing is copied
/// until it does. Before, it was not asked.
#[test]
fn a_lost_copy_waits_for_a_record_that_does_not_say_its_source() {
    let made = copy_lost("lake-source-unsaid");
    last_switch_reads(
        &made,
        "SELECT w.was, w.became FROM pg_sleep(20), as_it_was($1, $2) w",
    );
    let words = made.not_finished();
    assert!(words.contains("does not answer"), "{words}");
    session(&made.record)
        .batch_execute(
            "DROP FUNCTION ownership_item_last_switch(text, text);
             ALTER FUNCTION as_it_was(text, text) RENAME TO ownership_item_last_switch;",
        )
        .unwrap();
    served_again(&made);
    // A read given up on still waits for the record, and keeps its last clone.
    made.record.drop_now();
}

/// The named source is silent, and database 1 whole: nothing is copied
/// until the source answers.
#[test]
fn a_lost_copy_waits_for_a_source_that_does_not_answer() {
    let made = copy_lost_after_two_moves("lake-source-silent");
    let before = made.rows();
    super::back_open::swept_with_silent(&made, 2);
    assert_eq!(made.rows(), before, "copied");
    let words = made.said();
    assert!(words.contains("lake database 2 did not answer"), "{words}");
    served_again(&made);
}

/// The record names no switch of it, or can't be asked for one yet: as
/// before, copied from the one database that is whole, and held where two
/// are.
#[test]
fn a_lost_copy_whose_source_no_switch_names_is_made_from_the_one_whole() {
    for asked in [true, false] {
        for two in [false, true] {
            let made = copy_lost("lake-source-none");
            last_switch_reads(&made, "SELECT ''::text, ''::text WHERE false");
            if !asked {
                session(&made.record)
                    .batch_execute("DROP FUNCTION ownership_item_last_switch(text, text)")
                    .unwrap();
            }
            if two {
                made.also_in_the_third();
                let words = made.not_finished();
                assert!(words.contains("which is its source is not"), "{words}");
            } else {
                served_again(&made);
            }
        }
    }
}
