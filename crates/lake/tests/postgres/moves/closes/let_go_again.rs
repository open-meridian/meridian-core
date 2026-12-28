//! M2 4.2 step 5, 6.2 (DL 2026-12-25, "CTO batch 1225v", 2): a range let go
//! in the database the record names, naming its own group past the record's
//! close, or where the record keeps none, is copied again only from the
//! database its last move left. Moves the record lost leave it so: moved
//! away and back, the record then taken back to before both.

use super::back_open::{beside, in_record, Beside};
use super::copy_source::last_switch_reads;
use super::*;

/// Moved from database 2 to 0 before its first row, then written, and moved
/// to `left` and back to 0 by two moves the record lost, the last not
/// opened: let go in both at its head, toward group 0.
fn two_moves_lost(tag: &str, left: usize) -> Beside {
    let made = beside(tag);
    made.also_in_the_third();
    for d in [1, 2] {
        made.set(d, "state = 'let-go', writer_group = 0");
        if d != left {
            back_at(&made.urls[d], &made.range, made.closed - 1, "let-go");
        }
    }
    let before = made.closed - 1;
    in_record(&made, &format!("closed_sequence = {before}"));
    let mut record = session(&made.record);
    record
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    let changed = record
        .execute(
            "UPDATE ownership_change SET became = replace(became, $2, $3)
              WHERE what = 'assignment:lake/' || $1 AND cause = 'PartitionMoved'",
            &[
                &made.range,
                &format!("closed at {}", made.closed),
                &format!("closed at {before}"),
            ],
        )
        .unwrap();
    assert_eq!(changed, 1, "the one switch the record kept");
    made
}

fn opened(made: &Beside) {
    made.mover("lake-0-after").finish_or_undo();
    let row = made.rows()[0].clone().unwrap();
    assert_eq!((row.0, row.3.as_str()), (0, "open"), "{}", made.said());
}

/// The record names database 2, which holds it short of there: held by name
/// with the way out. Before, it was copied from database 1.
#[test]
fn never_copied_from_a_database_the_record_does_not_name() {
    let made = two_moves_lost("lake-let-go-other", 1);
    let words = made.not_finished();
    for said in [
        "it is copied from no other database: its last move came from lake database 2",
        "Next: restore lake database 2",
    ] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
}

/// The one the record names holds it there: copied from it.
#[test]
fn copied_from_the_database_the_record_names() {
    opened(&two_moves_lost("lake-let-go-named", 2));
}

/// The record does not say in time which it left: nothing is copied. Before,
/// it was not asked.
#[test]
fn not_copied_while_the_record_does_not_say_which_it_left() {
    let made = two_moves_lost("lake-let-go-unsaid", 2);
    last_switch_reads(
        &made,
        "SELECT w.was, w.became FROM pg_sleep(20), as_it_was($1, $2) w",
    );
    let words = made.not_finished();
    assert!(words.contains("does not answer"), "{words}");
    // A read given up on still waits for the record, and keeps its last clone.
    made.record.drop_now();
}

/// No switch names one, the record keeping a close or none: copied from the
/// one that holds it there, and held where two do. Before, the first was
/// taken.
#[test]
fn where_no_switch_names_it_copied_from_the_one_that_holds_it() {
    for close in ["closed_sequence", "NULL"] {
        for two in [false, true] {
            let made = two_moves_lost("lake-let-go-none", 1);
            in_record(&made, &format!("closed_sequence = {close}"));
            last_switch_reads(&made, "SELECT ''::text, ''::text WHERE false");
            if two {
                row_gone(&made.urls[2], &made.range);
                made.zeros[2]
                    .copy_range_from(&made.zeros[1], &made.range, 0, None)
                    .unwrap();
                made.zeros[2]
                    .point_moved_in(&made.zeros[1], &made.range, made.closed as u64, 0, None)
                    .unwrap();
                let words = made.not_finished();
                assert!(
                    words.contains("which is its source is not known"),
                    "{words}"
                );
            } else {
                opened(&made);
            }
        }
    }
}
