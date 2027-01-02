//! M2 2.3, 4.5: an account's move in the record names the newest change its
//! caller read of the account (DL 2026-12-25, "CTO batch 1225v", 1). One
//! asked for after another changed the account is refused, there and back
//! even; one whose answer was lost has three ends: made, not made, and not
//! known.

use super::account::{moving_accounts, newest};
use super::assignment::{holder_of_seat, opener};
use super::ownership::client;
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
    let read = newest(url);
    let lost = unanswered::once(url, "ownership_move_account", meanwhile);
    let open = lost.open();
    account::move_to(&Default::default(), &open, "ACC-1", "P0", "P1", by, read)
}

/// The account's row moved, as a member that has just read it moves it.
fn moved(record: &mut postgres::Client, from: &str, to: &str, by: &Mover) {
    let (generation, epoch) = by.seat.stored().unwrap();
    let read = account::last_change(record, "ACC-1").unwrap();
    record
        .query_one(
            "SELECT ownership_move_account('ACC-1', $1, $2, $3, $4, $5, $6)",
            &[&from, &to, &by.holder, &generation, &epoch, &read],
        )
        .unwrap();
}

/// ACC-1's move from P0 to P1 by `by`, of a request that read `read`.
fn asked(url: &Scratch, by: &Mover, read: Option<i64>) -> Result<String, NotSet> {
    let open = opener(url);
    account::move_to(&Default::default(), &open, "ACC-1", "P0", "P1", by, read)
}

fn not_known(answer: Result<String, NotSet>) {
    match answer {
        Err(NotSet::Failed(words)) if words.contains("not known whether it landed") => {}
        other => panic!("known: {other:?}"),
    }
}

fn not_made(answer: Result<String, NotSet>) {
    match answer {
        Err(NotSet::Refused(words)) if words.contains("not made: its answer was lost") => {}
        other => panic!("not said as not made: {other:?}"),
    }
}

fn changed_since(answer: Result<String, NotSet>) {
    match answer {
        Err(NotSet::Refused(words)) if words.contains("another changed it since") => {}
        other => panic!("not refused as changed since: {other:?}"),
    }
}

/// Asked for by what was read before the account moved there and back: its
/// row and the seat are as they were, and it is refused, nothing written.
#[test]
fn an_accounts_move_asked_for_after_it_moved_there_and_back_is_refused() {
    let (url, _store, [zero, one]) = moving_accounts("own_late_acc");
    let read = newest(&url);
    let mut record = client(&url);
    moved(&mut record, "P0", "P1", &zero);
    moved(&mut record, "P1", "P0", &one);
    let since = newest(&url);
    changed_since(asked(&url, &zero, read));
    assert_eq!(newest(&url), since, "nothing written");
    let held = account::now(&mut record, "ACC-1").unwrap();
    assert_eq!(held.as_deref(), Some("P0"));
    assert_eq!(asked(&url, &zero, since).as_deref(), Ok("P1"));
}

/// Two requests that read one newest change: one move made, the other
/// refused, the row then in its target.
#[test]
fn two_moves_of_an_account_that_read_one_change_are_made_once() {
    let (url, _store, [zero, _]) = moving_accounts("own_twice_acc");
    let read = newest(&url);
    let answers = std::thread::scope(|threads| {
        [(); 2]
            .map(|()| threads.spawn(|| asked(&url, &zero, read)))
            .map(|one| one.join().unwrap())
    });
    let made = answers.iter().filter(|one| one.is_ok()).count();
    assert_eq!(made, 1, "{answers:?}");
    let refused = answers
        .iter()
        .any(|one| matches!(one, Err(NotSet::Refused(_))));
    assert!(refused, "{answers:?}");
    let mut record = client(&url);
    let moves: i64 = record
        .query_one(
            "SELECT count(*) FROM ownership_change WHERE what = 'account:ACC-1'
                AND cause = 'AccountMoved'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(moves, 1);
    let held = account::now(&mut record, "ACC-1").unwrap();
    assert_eq!(held.as_deref(), Some("P1"));
}

/// An account the record holds no change of is moved by a request that
/// read none; one with a change is not.
#[test]
fn an_account_never_changed_is_moved_by_what_read_no_change() {
    let (url, _store, [zero, _]) = moving_accounts("own_none_acc");
    changed_since(asked(&url, &zero, None));
    let mut record = client(&url);
    record
        .execute("INSERT INTO ownership_account VALUES ('ACC-2', 'P0')", &[])
        .unwrap();
    assert_eq!(account::last_change(&mut record, "ACC-2"), Ok(None));
    let open = opener(&url);
    let asked =
        |read| account::move_to(&Default::default(), &open, "ACC-2", "P0", "P1", &zero, read);
    changed_since(asked(Some(1)));
    assert_eq!(asked(None).as_deref(), Ok("P1"));
}

/// 0043's form names no change: refused by name, saying what to do.
#[test]
fn an_accounts_move_that_names_no_change_is_refused() {
    let (url, _store, [zero, _]) = moving_accounts("own_six_acc");
    let (generation, epoch) = zero.seat.stored().unwrap();
    let mut record = client(&url);
    let before = newest(&url);
    let answer = record.query_one(
        "SELECT ownership_move_account('ACC-1', 'P0', 'P1', $1, $2, $3)",
        &[&zero.holder, &generation, &epoch],
    );
    let words = answer
        .err()
        .and_then(|failed| failed.as_db_error().map(|db| db.message().to_string()))
        .unwrap_or_default();
    for says in [
        account::MOVE_REFUSED,
        "names no change of account ACC-1",
        "ownership_account_last_change",
    ] {
        assert!(words.contains(says), "{says}: {words:?}");
    }
    assert_eq!(newest(&url), before, "nothing written");
}

/// Its newest change as it was read: not made. Its row names the target:
/// made.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_made_or_not_made_where_its_row_says_so() {
    let (url, _store, [zero, _]) = moving_accounts("own_lost_acc");
    not_made(lost(&url, &zero, |_| {}));
    let by = zero.clone();
    let made = lost(&url, &zero, move |record| moved(record, "P0", "P1", &by));
    assert_eq!(made.unwrap(), "P1");
}

/// The account moved before this move was asked for, and its newest change
/// is that one still: known not made.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_not_made_though_the_account_moved_before() {
    let (url, _store, [zero, one]) = moving_accounts("own_lost_acc_before");
    let mut record = client(&url);
    moved(&mut record, "P0", "P1", &zero);
    moved(&mut record, "P1", "P0", &one);
    not_made(lost(&url, &zero, |_| {}));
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
    not_known(lost(&url, &zero, move |record| {
        moved(record, "P0", "P1", &by);
        moved(record, "P1", "P0", &one);
    }));
}

/// The account not changed since, whoever holds the seat by then: a move
/// made writes a change, so this one was not.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_not_made_though_its_seat_is_taken() {
    let (url, _store, [zero, _]) = moving_accounts("own_lost_acc_seat");
    not_made(lost(&url, &zero, |record| {
        holder_of_seat(record, "bor", 0, "bor-9");
    }));
}

/// It landed, the account was moved back, and the seat taken: not known.
#[test]
fn an_accounts_move_whose_answer_was_lost_is_not_known_once_its_seat_is_taken() {
    let (url, _store, [zero, one]) = moving_accounts("own_lost_acc_taken");
    let by = zero.clone();
    not_known(lost(&url, &zero, move |record| {
        moved(record, "P0", "P1", &by);
        moved(record, "P1", "P0", &one);
        holder_of_seat(record, "bor", 0, "bor-9");
    }));
}
