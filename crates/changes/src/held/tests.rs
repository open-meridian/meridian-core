//! The held copy's bound (M2 section 5 rule 5, "The bound").

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_clock::{Clock, ManualClock, ReplayClock};

use super::{Answer, Bound, Shown};

fn memory(bound: &Bound) -> bool {
    bound.answers() == Answer::Memory
}
use crate::token::Token;

const SECOND: i64 = 1_000_000_000;
const HELD: Token = Token {
    generation: 1,
    epoch: 5,
};
const RAISED: Token = Token {
    generation: 1,
    epoch: 9,
};

/// A seat's bound over one database: the token the member holds, the head
/// a read of it there finds (silent where `None`), and how many reads of
/// it were made.
struct Seat {
    clock: Arc<ManualClock>,
    held: Arc<Mutex<Token>>,
    head: Arc<Mutex<Option<Token>>>,
    reads: Arc<AtomicU64>,
    bound: Bound,
}

fn seat() -> Seat {
    let clock = Arc::new(ManualClock::at(1_700_000_000 * SECOND));
    let held = Arc::new(Mutex::new(HELD));
    let head = Arc::new(Mutex::new(None));
    let reads = Arc::new(AtomicU64::new(0));
    let bound = Bound::new(
        clock.clone() as Arc<dyn Clock>,
        Duration::from_secs(6),
        {
            let held = held.clone();
            move || *held.lock().unwrap()
        },
        {
            let (head, reads) = (head.clone(), reads.clone());
            move |held| {
                reads.fetch_add(1, Ordering::SeqCst);
                head.lock()
                    .unwrap()
                    .map(|head| Shown::of(head, held))
                    .ok_or_else(|| "the store database does not answer".to_string())
            }
        },
    );
    Seat {
        clock,
        held,
        head,
        reads,
        bound,
    }
}

/// A commit of the seat admitted at the database confirms it for one lease
/// duration, counted from when it was sent; past that, with the database
/// silent, nothing is answered from memory.
#[test]
fn a_held_copy_answers_from_memory_only_within_one_lease_duration_of_a_confirming_statement() {
    let seat = seat();
    assert!(!memory(&seat.bound), "nothing confirmed yet");
    let sending = seat.bound.sending();
    seat.bound.confirmed(sending);
    seat.clock.advance(6 * SECOND - 1);
    let before = seat.reads.load(Ordering::SeqCst);
    assert!(memory(&seat.bound), "within the bound");
    assert_eq!(
        seat.reads.load(Ordering::SeqCst),
        before,
        "no head read within it"
    );
    seat.clock.advance(1);
    assert!(!memory(&seat.bound), "one lease duration on: the record's");
}

/// Counted from the send: a reply delayed past the raise starts no fresh
/// window after it.
#[test]
fn the_bound_is_counted_from_the_confirming_statements_send_not_its_reply() {
    let seat = seat();
    let sending = seat.bound.sending();
    seat.clock.advance(4 * SECOND);
    seat.bound.confirmed(sending);
    seat.clock.advance(2 * SECOND);
    assert!(!memory(&seat.bound), "six seconds from the send");
}

/// A process stopped (SIGSTOP, the freezer, a suspend) counts its stop: the
/// wall reading stood still, the running one did not.
#[test]
fn a_member_stopped_past_the_bound_answers_nothing_from_memory_on_waking() {
    let seat = seat();
    let sending = seat.bound.sending();
    seat.bound.confirmed(sending);
    seat.clock.run(7 * SECOND);
    assert!(!memory(&seat.bound));
}

/// Past the bound, one read of the seat's head at the database showing the
/// token held confirms it: the answer is from memory again, and the next
/// within the bound reads nothing.
#[test]
fn past_the_bound_one_head_read_showing_the_token_held_confirms_it() {
    let seat = seat();
    *seat.head.lock().unwrap() = Some(HELD);
    assert!(memory(&seat.bound), "confirmed by the head read");
    assert_eq!(seat.reads.load(Ordering::SeqCst), 1);
    seat.clock.advance(5 * SECOND);
    assert!(memory(&seat.bound));
    assert_eq!(
        seat.reads.load(Ordering::SeqCst),
        1,
        "one per lease duration while idle"
    );
    seat.clock.advance(SECOND);
    assert!(memory(&seat.bound));
    assert_eq!(seat.reads.load(Ordering::SeqCst), 2);
    assert_eq!(seat.bound.head_reads(), 2, "counted");
}

/// A raise elsewhere: the head shows a higher token, so the read goes to the
/// record, every time, and memory answers nothing.
#[test]
fn a_head_raised_by_another_holder_sends_every_read_to_the_record() {
    let seat = seat();
    let sending = seat.bound.sending();
    seat.bound.confirmed(sending);
    *seat.head.lock().unwrap() = Some(RAISED);
    seat.clock.advance(6 * SECOND);
    assert!(!memory(&seat.bound));
    assert!(!memory(&seat.bound));
}

/// A confirmation sent under one token confirms nothing once the member
/// holds another; nor does a stale one lower a later one.
#[test]
fn a_statement_sent_under_another_token_confirms_nothing() {
    let seat = seat();
    let sending = seat.bound.sending();
    *seat.held.lock().unwrap() = RAISED;
    seat.bound.confirmed(sending);
    assert!(!memory(&seat.bound), "sent under the token before");

    let seat = self::seat();
    let early = seat.bound.sending();
    seat.clock.advance(3 * SECOND);
    let late = seat.bound.sending();
    seat.bound.confirmed(late);
    seat.bound.confirmed(early);
    seat.clock.advance(5 * SECOND);
    assert!(memory(&seat.bound), "the later send stands");
}

/// No seat, no clock that runs: nothing from memory, and no head read.
#[test]
fn a_member_with_no_token_or_no_running_reading_answers_nothing_from_memory() {
    let seat = seat();
    *seat.held.lock().unwrap() = Token::default();
    *seat.head.lock().unwrap() = Some(Token::default());
    assert!(!memory(&seat.bound));
    assert_eq!(seat.reads.load(Ordering::SeqCst), 0);

    let replayed = Bound::new(
        Arc::new(ReplayClock::new([1])),
        Duration::from_secs(6),
        || HELD,
        |held| Ok(Shown::of(HELD, held)),
    );
    let sending = replayed.sending();
    replayed.confirmed(sending);
    assert!(!memory(&replayed));
}

/// review-b2-part1 F3 (the CTO's condition 4): a head showing a higher token
/// is a drop signal. The seat's held state there is dropped once, and the
/// seat makes no further head read until it holds a new token.
#[test]
fn a_head_showing_a_higher_token_drops_the_seat_and_reads_no_head_again() {
    let seat = seat();
    *seat.head.lock().unwrap() = Some(RAISED);
    assert!(!memory(&seat.bound));
    for _ in 0..3 {
        assert!(!memory(&seat.bound));
    }
    assert_eq!(seat.reads.load(Ordering::SeqCst), 1, "one head read");
    // A new token held: the seat's again, its head read again.
    *seat.held.lock().unwrap() = RAISED;
    assert!(memory(&seat.bound));
    assert_eq!(seat.reads.load(Ordering::SeqCst), 2);
}

/// review-b2-part1 F7: the head read has its own deadline, one lease
/// duration from its send, as a reply later than that confirms nothing --
/// and past it the read goes to the record, never waiting on a database
/// that does not answer.
#[test]
fn a_head_read_that_does_not_answer_within_its_deadline_sends_the_read_to_the_record() {
    let clock = Arc::new(ManualClock::at(1_700_000_000 * SECOND));
    // A database that answers in three seconds: nothing is ever sent.
    let (_never, silent) = std::sync::mpsc::channel::<()>();
    let silent = Mutex::new(silent);
    let bound = Bound::new(
        clock as Arc<dyn Clock>,
        Duration::from_millis(300),
        || HELD,
        move |_| {
            let _ = silent.lock().unwrap().recv_timeout(Duration::from_secs(3));
            Ok(Shown::Held)
        },
    );
    let asked = std::time::Instant::now();
    let answer = bound.answers();
    let waited = asked.elapsed();
    assert_eq!(answer, Answer::Record);
    assert!(waited < Duration::from_millis(1_500), "waited {waited:?}");
    assert_eq!(
        bound.answers(),
        Answer::Record,
        "still under way: no second head read"
    );
    assert_eq!(bound.head_reads(), 1);
}

/// review-b2-part1 F5: one bound per seat per store database. A commit
/// confirms the bound of the database that admitted it, never its own
/// database's; an item committed there answers from memory only while its
/// own database's bound and that database's answer so.
#[test]
fn a_commit_confirms_only_the_database_that_admitted_it() {
    let (own, away) = (seat(), seat());
    let held = super::Seat::new(0, vec![own.bound, away.bound]);
    let there = std::collections::BTreeSet::from([1]);
    let sending = held.sending(1).unwrap();
    held.confirmed(1, sending);
    assert_eq!(
        held.answers_for(&there),
        Answer::Record,
        "its own database silent"
    );
    assert_eq!(own.reads.load(Ordering::SeqCst), 1, "its own head was read");
    // Its own database confirms; the other's bound still runs.
    let sending = held.sending(0).unwrap();
    held.confirmed(0, sending);
    assert_eq!(held.answers_for(&there), Answer::Memory);
    // The other database's bound lapses and it is silent: the record's.
    own.clock.advance(3 * SECOND);
    away.clock.advance(6 * SECOND);
    assert_eq!(held.answers_for(&there), Answer::Record);
    assert_eq!(away.reads.load(Ordering::SeqCst), 1);
    assert_eq!(held.head_reads(), 2);
}

/// verify-b2-part1-fixes V1: an item read in from another database, never
/// committed there, is gated on that database's bound, not on its own
/// database's alone: with nothing confirmed there and that database silent,
/// it is the record's, whatever its own database says. Items of its own
/// database answer from memory meanwhile.
#[test]
fn an_item_read_from_another_database_answers_only_under_that_databases_bound() {
    let (own, away) = (seat(), seat());
    let held = super::Seat::new(0, vec![own.bound, away.bound]);
    let sending = held.sending(0).unwrap();
    held.confirmed(0, sending);
    let (read, there) = super::noting(|| {
        super::note(1);
        "read"
    });
    assert_eq!(
        (read, there.clone()),
        ("read", std::collections::BTreeSet::from([1]))
    );
    assert_eq!(held.answers_for(&there), Answer::Record);
    assert_eq!(
        away.reads.load(Ordering::SeqCst),
        1,
        "that database's head was read"
    );
    assert_eq!(
        held.answers_for(&Default::default()),
        Answer::Memory,
        "its own items"
    );
    // That database's head shows the token held: it confirms there.
    *away.head.lock().unwrap() = Some(HELD);
    assert_eq!(held.answers_for(&there), Answer::Memory);
}

/// What a store over several databases notes is the innermost noting's, and
/// the outer one's too; none open, nothing is kept.
#[test]
fn a_noting_inside_another_adds_to_it() {
    super::note(3);
    let (_, outer) = super::noting(|| {
        super::note(0);
        let (_, inner) = super::noting(|| super::note(2));
        assert_eq!(inner, std::collections::BTreeSet::from([2]));
    });
    assert_eq!(outer, std::collections::BTreeSet::from([0, 2]));
    let (_, none) = super::noting(|| ());
    assert!(none.is_empty());
}

/// verify-b2-part1-fixes V3: a head read whose thread panics lets go of its
/// turn. Before, nothing cleared it, and every read past the bound went to
/// the record with no head read again for the life of the process.
#[test]
fn a_head_read_that_panics_lets_the_next_one_be_made() {
    let bound = Bound::new(
        Arc::new(ManualClock::at(1_700_000_000 * SECOND)) as Arc<dyn Clock>,
        Duration::from_secs(6),
        || HELD,
        |_| panic!("the head read's statement panicked"),
    );
    assert_eq!(bound.answers(), Answer::Record);
    assert_eq!(bound.answers(), Answer::Record);
    assert_eq!(bound.head_reads(), 2, "a second head read was made");
}
