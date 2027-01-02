//! M2 2.3: a change to the record's row whose answer was lost has three
//! ends: made, not made, and not known. Never the second of one that landed.

use std::sync::mpsc;

use super::assignment::{holder_of_seat, intent, item, movable};
use super::ownership::client;
use super::*;
use meridian_changes::as_read::Asks;
use meridian_changes::assignment::{self, Assigned, Change, Item, Moved, Mover, NotSet, Set};
use meridian_changes::scratch::unanswered;
use meridian_changes::token::Token;

/// `change` made by `mover`, its answer lost: the call itself comes to
/// nothing, and `meanwhile` is what the record saw before the read-back.
fn lost(
    url: &Scratch,
    of: &Item,
    change: &Change,
    mover: &Mover,
    meanwhile: impl Fn(&mut postgres::Client),
) -> Result<Token, NotSet> {
    let ((called, calls), (done, goes_on)) = (mpsc::channel(), mpsc::channel());
    let lost = unanswered::once(url, change.function(), move |_| {
        called.send(()).expect("the test waits for the call");
        goes_on.recv().expect("the test is done to the record");
    });
    std::thread::scope(|threads| {
        let asked =
            threads.spawn(|| assignment::set(&Asks::default(), &lost.open(), of, change, mover));
        // Dropped where `meanwhile` fails: the helper then waits no longer.
        let done = done;
        calls.recv().expect("called");
        meanwhile(&mut client(url));
        done.send(()).expect("the call waits");
        asked.join().unwrap()
    })
}

fn made(record: &mut postgres::Client, of: &Item, change: &Change, mover: &Mover) -> Token {
    match assignment::call(record, of, change, mover) {
        Set::Won(token) => token,
        other => panic!("not made: {other:?}"),
    }
}

fn not_known(answer: Result<Token, NotSet>) {
    match answer {
        Err(NotSet::Failed(words)) if words.contains("not known whether it landed") => {}
        other => panic!("known: {other:?}"),
    }
}

fn not_made(answer: Result<Token, NotSet>) {
    match answer {
        Err(NotSet::Refused(words)) if words.contains("not made: its answer was lost") => {}
        other => panic!("not said as not made: {other:?}"),
    }
}

/// P3, in writer group 1: a take of the mover's own seat leaves its token.
fn beside(record: &mut postgres::Client) -> (Item, Assigned) {
    let p3 = item("bor", "P3");
    assignment::seed(record, &p3, 1, 0, 12).unwrap();
    let read = assignment::now(record, &p3).unwrap().unwrap();
    (p3, read)
}

fn switch(read: Assigned) -> Change {
    Change::Switch {
        read,
        kind: Moved::Partition,
        closed_sequence: 7,
    }
}

/// A switch that landed, its partition then moved on by the same mover or
/// opened again as it was: not known, and never said not to have been made.
#[test]
fn a_switch_whose_answer_was_lost_and_its_row_moved_on_is_not_known() {
    let (url, _store, mover) = movable("own_lost_switch", "bor");
    let mut record = client(&url);
    let (p3, read) = beside(&mut record);
    made(&mut record, &p3, &intent(&read, (0, 1), "first"), &mover);
    let moving = assignment::now(&mut record, &p3).unwrap().unwrap();
    let change = switch(moving);
    not_made(lost(&url, &p3, &change, &mover, |_| {}));
    not_known(lost(&url, &p3, &change, &mover, |record| {
        made(record, &p3, &change, &mover);
        let there = assignment::now(record, &p3).unwrap().unwrap();
        made(record, &p3, &intent(&there, (1, 0), "on"), &mover);
    }));
}

/// The same back in the group and the database it went to, by a later move
/// that closed elsewhere: this switch's row is not that one's.
#[test]
fn a_switch_whose_answer_was_lost_is_not_known_by_a_later_moves_row() {
    let (url, _store, mover) = movable("own_lost_later", "bor");
    let mut record = client(&url);
    let (p3, read) = beside(&mut record);
    made(&mut record, &p3, &intent(&read, (0, 1), "first"), &mover);
    let moving = assignment::now(&mut record, &p3).unwrap().unwrap();
    let change = switch(moving.clone());
    let abort = Change::Abort { read: moving };
    not_known(lost(&url, &p3, &change, &mover, |record| {
        made(record, &p3, &abort, &mover);
        made(record, &p3, &intent(&read, (0, 1), "again"), &mover);
        let moving = assignment::now(record, &p3).unwrap().unwrap();
        let later = Change::Switch {
            read: moving,
            kind: Moved::Partition,
            closed_sequence: 9,
        };
        made(record, &p3, &later, &mover);
    }));
}

/// An intent that landed, the mover's seat then taken and the intent undone
/// by its next holder: the row is as it was read, and the seat says it may
/// not be the row this change found.
#[test]
fn an_intent_undone_by_the_seats_next_holder_is_not_known() {
    let (url, _store, mover) = movable("own_lost_intent", "bor");
    let mut record = client(&url);
    let (p3, read) = beside(&mut record);
    let change = intent(&read, (0, 1), "lost");
    not_made(lost(&url, &p3, &change, &mover, |_| {}));
    not_known(lost(&url, &p3, &change, &mover, |record| {
        made(record, &p3, &change, &mover);
        let next = holder_of_seat(record, "bor", 0, "bor-9");
        let moving = assignment::now(record, &p3).unwrap().unwrap();
        made(record, &p3, &Change::Abort { read: moving }, &next);
        assert_eq!(assignment::now(record, &p3).unwrap().as_ref(), Some(&read));
    }));
}

/// An abort that landed and a later intent: not known, though the row moves
/// as it did where the abort was made from it.
#[test]
fn an_abort_whose_row_moves_again_is_not_known() {
    let (url, _store, mover) = movable("own_lost_abort", "bor");
    let mut record = client(&url);
    let (p3, read) = beside(&mut record);
    made(&mut record, &p3, &intent(&read, (0, 1), "first"), &mover);
    let moving = assignment::now(&mut record, &p3).unwrap().unwrap();
    let change = Change::Abort { read: moving };
    not_made(lost(&url, &p3, &change, &mover, |_| {}));
    not_known(lost(&url, &p3, &change, &mover, |record| {
        made(record, &p3, &change, &mover);
        let next = holder_of_seat(record, "bor", 0, "bor-9");
        made(record, &p3, &intent(&read, (0, 1), "again"), &next);
    }));
}

/// An item's first row: read as none. Not made while there is none and the
/// seat is its caller's; not known once another took it.
#[test]
fn a_first_row_whose_answer_was_lost_is_not_made_only_under_the_seat_it_was_asked_by() {
    let (url, _store, mover) = movable("own_lost_first", "bor");
    let p9 = item("bor", "P9");
    let change = Change::Assign {
        writer_group: 0,
        database: 0,
    };
    not_made(lost(&url, &p9, &change, &mover, |_| {}));
    not_known(lost(&url, &p9, &change, &mover, |record| {
        holder_of_seat(record, "bor", 0, "bor-9");
    }));
    let p8 = item("bor", "P8");
    not_known(lost(&url, &p8, &change, &lately(&url), |record| {
        let holder = lately(&url);
        made(record, &p8, &change, &holder);
        let read = assignment::now(record, &p8).unwrap().unwrap();
        made(record, &p8, &intent(&read, (1, 1), "on"), &holder);
    }));
}

/// The book's group-0 seat as its last holder has it.
fn lately(url: &Scratch) -> Mover {
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let now = meridian_changes::seat::now(&mut client(url), &seat).unwrap();
    Mover {
        holder: now.holder.expect("held"),
        seat: Token {
            generation: now.generation,
            epoch: now.epoch,
        },
    }
}

/// A split: its parent's row as read is not made; one changed since, or gone
/// with a child split on, is not known.
#[test]
fn a_split_whose_answer_was_lost_is_not_known_where_its_rows_changed_since() {
    let (url, _store, mover) = movable("own_lost_split", "lake");
    let mut record = client(&url);
    let p1 = item("lake", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let of = |parent: &str, read: &Assigned| Change::Split {
        read: read.clone(),
        children: [format!("{parent}/low"), format!("{parent}/high")],
    };
    let change = of("P1", &read);
    not_made(lost(&url, &p1, &change, &mover, |_| {}));
    not_known(lost(&url, &p1, &change, &mover, |record| {
        made(record, &p1, &change, &mover);
        let low = item("lake", "P1/low");
        let read = assignment::now(record, &low).unwrap().unwrap();
        made(record, &low, &of("P1/low", &read), &mover);
    }));
    let p2 = item("lake", "P2");
    let read = assignment::now(&mut record, &p2).unwrap().unwrap();
    not_known(lost(&url, &p2, &of("P2", &read), &mover, |record| {
        made(record, &p2, &intent(&read, (1, 0), "moved"), &mover);
    }));
}

/// A test whose change never reached the record lost no answer: what it
/// stands aside for fails it.
#[test]
#[should_panic(expected = "was never called")]
fn a_stand_in_never_called_fails_its_test() {
    let (url, _kept, _) = movable("own_never_called", "bor");
    drop(unanswered::once(&url, "ownership_move_intent", |_| {}));
}
