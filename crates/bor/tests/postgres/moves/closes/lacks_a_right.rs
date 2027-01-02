//! M2 4.2, 6.1; CTO 1228e, 4: a mover's login that lacks its right on the
//! record, for a moment or for good. To its asker that is an answer; to a
//! move under way it says nothing of its row, as a silent record does.

use super::*;
use meridian_changes::scratch::refusing::{Refusing, WORDS};

/// `m`'s partition moved to group 1, the record refusing its mover's next
/// `sessions` from `point` on.
fn refused_from(m: &MovedAcross, point: &'static str, sessions: usize) -> String {
    let by = mover_of(&m.record);
    super::super::movers::take_raised(&m.stores, &m.record, &by);
    let refusing = Refusing::at(&m.record);
    let mover = super::not_known::mover_opened_by(m, refusing.open(), by);
    super::as_read::once_at(point, &m.partition, move |_| refusing.refuses(sessions));
    let ran = mover.run(&m.partition, 1, &Asked::default());
    meridian_changes::moves::points::disarm(point, &m.partition);
    format!("{ran:?}")
}

/// Refused as the move asks between its parts whether its row changed: it
/// goes on, and its let-go asks again. Taken for the record's answer, it
/// would end the move there, aborted in the record.
#[test]
fn a_move_goes_on_past_a_session_refused_for_a_right() {
    let m = written_in_the_first("bor_right_gate", 2);
    let ran = refused_from(&m, "book.copy.read", 1);
    assert!(ran.starts_with("Ok(Moved"), "{ran}");
    let row = now(&m.record, &m.partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None));
}

/// Refused from its source's let-go on: the move is left `moving` and its
/// source let go, nothing undone, and the next sweep that has the right
/// finishes it.
#[test]
fn a_move_let_go_and_refused_for_a_right_is_left_to_be_finished() {
    let m = written_in_the_first("bor_right_switch", 2);
    let ran = refused_from(&m, "book.switch.committed", usize::MAX);
    assert!(ran.starts_with("Err") && ran.contains(WORDS), "{ran}");
    assert!(now(&m.record, &m.partition).moving_to.is_some(), "{ran}");
    assert_eq!(head(&m.urls[0], &m.partition).3, "let-go", "{ran}");
    m.sweep("bor-0-next");
    let row = now(&m.record, &m.partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None));
}

/// The record's refusal ends the sessions its mover opened and no other: the
/// record is a schema of the one database every test of a run shares.
#[test]
fn a_record_that_refuses_its_mover_ends_no_session_but_the_movers() {
    let name = unique("bor_right_beside").replace('-', "_");
    let record = Scratch::ownership_record(&super::super::super::url(), &name);
    let mut beside = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    let refusing = Refusing::at(&record);
    let opens = refusing.open();
    let mut movers = opens().unwrap();
    refusing.refuses(1);
    assert!(movers.simple_query("SELECT 1").is_err(), "left open");
    assert!(opens().is_err() && opens().is_ok());
    beside.simple_query("SELECT 1").expect("another test's");
}
