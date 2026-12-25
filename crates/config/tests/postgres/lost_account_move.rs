//! M2 2.3, 4.5: an account's move in the record whose answer was lost has
//! three ends: made, not made, and not known. Its row holds no token, so one
//! that moved before reads the same moved away and back.

use super::account::moving_accounts;
use super::assignment::holder_of_seat;
use super::*;
use meridian_changes::account;
use meridian_changes::assignment::{Mover, NotSet};
use meridian_changes::scratch::unanswered;

/// ACC-1's move from P0 to P1 by `by`, its answer lost and the call come to
/// nothing; `meanwhile` is what the record saw before the read-back.
fn lost(
    url: &Scratch,
    by: &Mover,
    meanwhile: impl Fn(&mut postgres::Client) + Send + Sync + 'static,
) -> Result<String, NotSet> {
    let open = unanswered::once(url, "ownership_move_account", meanwhile);
    account::move_to(&Default::default(), &open, "ACC-1", "P0", "P1", by)
}

/// The account's row moved, as a member moves it.
fn moved(record: &mut postgres::Client, from: &str, to: &str, by: &Mover) {
    let (generation, epoch) = by.seat.stored().unwrap();
    record
        .query_one(
            "SELECT ownership_move_account('ACC-1', $1, $2, $3, $4, $5)",
            &[&from, &to, &by.holder, &generation, &epoch],
        )
        .unwrap();
}

fn not_known(answer: Result<String, NotSet>) {
    match answer {
        Err(NotSet::Failed(words)) if words.contains("not known whether it landed") => {}
        other => panic!("known: {other:?}"),
    }
}

/// Its row names the target: made. In the partition it was placed in and
/// never moved from, its caller's seat its own still: not made.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_made_or_not_made_where_its_row_says_so() {
    let (url, _store, [zero, _]) = moving_accounts("own_lost_acc");
    match lost(&url, &zero, |_| {}) {
        Err(NotSet::Refused(words)) if words.contains("not made: its answer was lost") => {}
        other => panic!("not said as not made: {other:?}"),
    }
    let by = zero.clone();
    let made = lost(&url, &zero, move |record| moved(record, "P0", "P1", &by));
    assert_eq!(made.unwrap(), "P1");
}

/// It landed, and the account was moved on from the target: not known.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_not_known_once_the_account_moved_on() {
    let (url, _store, [zero, one]) = moving_accounts("own_lost_acc_on");
    let by = zero.clone();
    not_known(lost(&url, &zero, move |record| {
        moved(record, "P0", "P1", &by);
        moved(record, "P1", "P2", &one);
    }));
}

/// It landed, and the target's writer moved the account back: its row and
/// its caller's seat are as they were, and it is not known.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_not_known_once_the_account_moved_back() {
    let (url, _store, [zero, one]) = moving_accounts("own_lost_acc_back");
    let by = zero.clone();
    let back = one.clone();
    not_known(lost(&url, &zero, move |record| {
        moved(record, "P0", "P1", &by);
        moved(record, "P1", "P0", &back);
    }));
    // Moved before this move was asked for: its row can't tell them apart.
    not_known(lost(&url, &zero, |_| {}));
}

/// The row as it was read, under a seat its caller holds no more.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_not_known_once_its_seat_is_taken() {
    let (url, _store, [zero, _]) = moving_accounts("own_lost_acc_seat");
    not_known(lost(&url, &zero, |record| {
        holder_of_seat(record, "bor", 0, "bor-9");
    }));
}
