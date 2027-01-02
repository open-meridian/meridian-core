//! M5 5.4, 5.5: what an account's move is answered once its close is made and
//! something follows it late, or does not: inside its caller's deadline, and
//! never as more than was read.

use super::super::routed::hold_ended;
use super::super::silent::{run, Swept};
use super::*;
use meridian_bor::moves::MOVE_ACCOUNT;
use meridian_bus::routing::asked::{self, Asked};
use meridian_bus::routing::{is_ownership_refusal, Token};
use meridian_changes::moves::points;
use meridian_changes::scratch::silence::Silence;
use meridian_domain::v1::AccountMoved;
use std::time::{Duration, Instant};

const CLOSED: &str = "book.account.closed";
const WAITS: Duration = Duration::from_secs(5);

/// A move of `account` to `to` under `message_id`, delivered on `any` to
/// group `group`'s member, its caller waiting `waits`.
fn delivered(
    h: &TwoDatabases,
    group: u32,
    asked: (&str, &str),
    message_id: &str,
    waits: Duration,
) -> Result<AccountMoved, String> {
    asked::within_any(|| moving(h, group, asked, message_id, waits))
}

/// [`delivered`]'s request, as the caller says it is delivered.
fn moving(
    h: &TwoDatabases,
    group: u32,
    (account, to): (&str, &str),
    message_id: &str,
    waits: Duration,
) -> Result<AccountMoved, String> {
    let (bus, book) = member_of(h, group);
    let now = bus.clock().now_ns();
    let ctx = meridian_bor::decide::Context {
        acting_for: PERSON.into(),
        message_id: message_id.into(),
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    };
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "to the other writer group".into(),
        idempotency_key: String::new(),
    };
    meridian_bus::read_after::within_deadline(Some(Instant::now() + waits), || {
        meridian_bor::moves::move_account(&bus, book.as_ref(), &ctx, &request)
            .map_err(|failed| failed.on_the_bus())
    })
}

/// `act` as another request's: on a thread of its own, in this runtime.
fn by_another<R: Send>(
    runtime: &tokio::runtime::Handle,
    act: impl FnOnce() -> Result<R, String> + Send,
) -> Result<R, String> {
    std::thread::scope(|scope| {
        let other = scope.spawn(|| {
            let _in = runtime.enter();
            act()
        });
        other.join().unwrap()
    })
}

/// The account's moves in its journal: each one's close and open.
fn moves_of(h: &TwoDatabases, account: &str) -> usize {
    let journal = h.zero.1.journal(account).unwrap();
    let moves = journal.iter().filter_map(meridian_bor::journal::moved_of);
    moves.count()
}

/// Its target's database frozen once it is closed, that partition's writer
/// with it: told to ask again before its caller stops waiting. Before, the
/// account's journal was read with no time left, and the caller heard
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_whose_targets_database_freezes_after_its_close_is_answered_by_its_deadline() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-LATE-FROZEN", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let frozen = Arc::new(std::sync::Mutex::new(None));
    let (freezes, urls) = (frozen.clone(), h.urls.clone());
    points::arm(
        CLOSED,
        &account,
        Arc::new(move |_| {
            *freezes.lock().unwrap() = Some(super::super::moves::silenced(&urls[1]));
            Ok(())
        }),
    );
    // Its writer answers nothing, so its open is waited for to the end.
    let asked = (MOVE_ACCOUNT.to_string(), 1);
    let serving = h.broker.groups.lock().unwrap().remove(&asked);
    assert!(serving.is_some(), "group 1 answered what it was asked");
    let waits = Duration::from_secs(3);
    let (answered, took) = blocking(|| {
        let began = Instant::now();
        let answered = delivered(&h, 0, (&account, &to), &unique("late-frozen"), waits);
        (answered, began.elapsed())
    });
    points::disarm(CLOSED, &account);
    let (release, locker) = frozen.lock().unwrap().take().expect("closed, then frozen");
    drop(release);
    locker.join().expect("the lock let go");
    let refused = answered.unwrap_err();
    assert!(took < waits, "answered after {took:?}: {refused}");
    hold_ended(&refused);
    assert!(refused.contains(&to), "names where it goes: {refused}");
    blocking(move || drop(h));
}

/// A request that finds the account closed for its move already, by one
/// before it, and is late to its switch: the move opened and undone
/// meanwhile, its answer is final, as the closing request's own is. Before,
/// it was told in words alone to ask again, which moved the account once
/// more.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_begun_from_a_standing_close_is_told_its_account_was_moved_since() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-LATE-STANDING", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let point = "book.account.found-closed";
    let (moving, there, back) = (h.clone(), to.clone(), from.clone());
    let runtime = tokio::runtime::Handle::current();
    points::arm(
        point,
        &account,
        Arc::new(move |account: &str| {
            points::disarm(point, account);
            by_another(&runtime, || {
                delivered(&moving, 0, (account, &there), &unique("late-there"), WAITS)?;
                delivered(&moving, 1, (account, &back), &unique("late-back"), WAITS)
            })
            .map(drop)
        }),
    );
    let late = blocking(|| delivered(&h, 0, (&account, &to), &unique("late"), WAITS));
    points::disarm(point, &account);
    let refused = late.unwrap_err();
    assert!(
        refused.contains(&format!("has been moved since: it is in {from}")),
        "{refused}"
    );
    assert_eq!(blocking(|| moves_of(&h, &account)), 4, "there and back");
    assert_eq!(blocking(|| held_in(&h, &account)), Some(from));
    blocking(move || drop(h));
}

/// M5 5.4: a move this request's own close began, opened by another and the
/// account moved back before this one is answered: made, as its open says,
/// and answered so at first and when sent again, by the request that closed
/// it or by one sent again from its own standing close. Before, the first
/// answer was final, that nothing more is done, and the next one "moved".
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_this_request_closed_is_answered_as_made_wherever_its_account_is_now() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    // Its answer lost after its switch, or its switch late: refused by the
    // record.
    for (tag, point, resent) in [
        ("own-close", "book.account.switched", false),
        ("own-standing", "book.account.found-closed", true),
    ] {
        let named = format!("ACC-LATE-{}", tag.to_uppercase());
        let account = accounts_in(&named, &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        let own = unique(tag);
        let ask = || blocking(|| delivered(&h, 0, (&account, &to), &own, WAITS));
        if resent {
            points::arm(
                CLOSED,
                &account,
                Arc::new(|_| Err("its member stopped".into())),
            );
            let stopped = ask();
            points::disarm(CLOSED, &account);
            assert!(stopped.is_err(), "stopped after its close: {stopped:?}");
        }
        let (moving, there, back) = (h.clone(), to.clone(), from.clone());
        let runtime = tokio::runtime::Handle::current();
        points::arm(
            point,
            &account,
            Arc::new(move |account: &str| {
                points::disarm(point, account);
                by_another(&runtime, || {
                    let through = u32::from(!resent);
                    let (on, off) = (unique("own-there"), unique("own-back"));
                    delivered(&moving, through, (account, &there), &on, WAITS)?;
                    delivered(&moving, 1, (account, &back), &off, WAITS)
                })
                .expect("opened, and moved back");
                match resent {
                    true => Ok(()),
                    false => Err("its answer is lost".into()),
                }
            }),
        );
        let first = ask();
        points::disarm(point, &account);
        assert_eq!(blocking(|| moves_of(&h, &account)), 4, "there and back");
        let again = ask().expect("answered as made");
        assert_eq!((&again.from_partition, &again.to_partition), (&from, &to));
        assert_eq!(first, Ok(again), "{tag}: at first, as when sent again");
        assert_eq!(blocking(|| moves_of(&h, &account)), 4, "nothing entered");
        assert_eq!(blocking(|| held_in(&h, &account)), Some(from.clone()));
    }
    blocking(move || drop(h));
}

/// The record silent once another request has made the move and undone it:
/// what became of the close is not known, and nothing else is said of it.
/// Before, the account was said to be closed still.
#[test]
fn a_move_whose_journal_is_not_read_again_says_its_open_is_not_known() {
    run(async {
        let silence = Arc::new(Silence::before(&url()));
        let h = std::mem::ManuallyDrop::new(Arc::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    2 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        })));
        let _swept = Swept::after(&h);
        let (from, to) = (partition_of(0, 0), partition_of(1, 0));
        let account = accounts_in("ACC-LATE-UNREAD", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        let (moving, there, back) = (Arc::clone(&h), to.clone(), from.clone());
        let runtime = tokio::runtime::Handle::current();
        points::arm(
            CLOSED,
            &account,
            Arc::new(move |account: &str| {
                points::disarm(CLOSED, account);
                by_another(&runtime, || {
                    delivered(
                        &moving,
                        0,
                        (account, &there),
                        &unique("unread-there"),
                        WAITS,
                    )?;
                    delivered(&moving, 1, (account, &back), &unique("unread-back"), WAITS)
                })?;
                silence.falls();
                Ok(())
            }),
        );
        let late = blocking(|| delivered(&h, 0, (&account, &to), &unique("unread"), WAITS));
        points::disarm(CLOSED, &account);
        let refused = late.unwrap_err();
        hold_ended(&refused);
        assert!(
            refused.contains("not known whether its open there was made")
                && !refused.contains("is closed for its move"),
            "{refused}"
        );
        Ok(())
    });
}

/// A move sent again under its own message ID, the account moved back since:
/// answered as it was first, and nothing moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_sent_again_under_its_message_id_is_answered_as_it_was_first() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-LATE-AGAIN", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let first = unique("again");
    blocking(|| {
        let ask = || delivered(&h, 0, (&account, &to), &first, WAITS);
        let moved = ask().expect("moved");
        delivered(&h, 1, (&account, &from), &unique("again-back"), WAITS).expect("moved back");
        assert_eq!(moves_of(&h, &account), 4);
        assert_eq!(ask(), Ok(moved), "as it was first");
        assert_eq!(moves_of(&h, &account), 4, "nothing entered");
        assert_eq!(held_in(&h, &account), Some(from.clone()));
    });
    blocking(move || drop(h));
}

/// M5 5.3, 5.4: a request that finds the account closed and switched already,
/// at a member of its new partition's group whose seat another has taken, is
/// told so as any act there is, addressed or on `any`: its asker asks the
/// owner. Before, it was told to ask again, and never of whom.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_found_closed_at_a_lost_seat_is_told_its_owner() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-LATE-SEAT", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let point = "book.account.switched";
        points::arm(
            point,
            &account,
            Arc::new(|_| Err("its member stopped".into())),
        );
        let stopped = delivered(&h, 0, (&account, &to), &unique("seat-first"), WAITS);
        points::disarm(point, &account);
        assert!(stopped.is_err(), "stopped after its switch");
        let next = moved_in::next_member(&h, 1);
        let taken = moved_in::token_in(&next.takes().expect("group 1's seat taken"), &to);
        let token = Token::new(taken.generation, taken.epoch);
        let ask = || moving(&h, 1, (&account, &to), &unique("seat-late"), WAITS);
        let refused = asked::within(Asked::new("g1", &[token.routed(&to)]), ask).unwrap_err();
        assert!(is_ownership_refusal(&refused), "addressed: {refused}");
        let Some(meridian_pb::v1::refusal_facts::Kind::Ownership(said)) =
            meridian_bus::refusal_facts(&refused).and_then(|facts| facts.kind)
        else {
            panic!("no ownership facts: {refused}");
        };
        assert_eq!((said.item, said.owner_segment), (to.clone(), "g1".into()));
        let refused = asked::within_any(ask).unwrap_err();
        assert!(is_ownership_refusal(&refused), "on any: {refused}");
    });
    blocking(move || drop(h));
}

/// M5 5.5: a request that finds the account closed, switches it and asks its
/// new partition's writer itself, which answers nothing, is told to ask again
/// in a moment. Before, it was told that writer's name, to ask it once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_that_switched_a_standing_close_is_never_told_not_the_owner() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-LATE-SWITCHES", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let asked = (MOVE_ACCOUNT.to_string(), 1);
    let serving = h.broker.groups.lock().unwrap().remove(&asked);
    assert!(serving.is_some(), "group 1 answered what it was asked");
    let waits = Duration::from_secs(3);
    let (answered, took) = blocking(|| {
        let began = Instant::now();
        let answered = delivered(&h, 0, (&account, &to), &unique("switches"), waits);
        (answered, began.elapsed())
    });
    let refused = answered.unwrap_err();
    hold_ended(&refused);
    assert!(took < waits, "answered after {took:?}: {refused}");
    assert_eq!(blocking(|| held_in(&h, &account)), Some(to), "switched");
    blocking(move || drop(h));
}

/// A move sent again under its own message ID, the account moved on to a
/// third partition since: answered as it was first by that partition's
/// writer, and nothing is entered. Before, its second close met the book's
/// one entry a message, and it was refused in the database's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_sent_again_is_answered_as_it_was_first_from_a_third_partition() {
    let h = blocking(two_databases);
    let (from, to, third) = (partition_of(0, 0), partition_of(1, 0), partition_of(0, 1));
    assert_ne!(from, third);
    let account = accounts_in("ACC-LATE-THIRD", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let first = unique("third");
    blocking(|| {
        let ask = || delivered(&h, 0, (&account, &to), &first, WAITS);
        let moved = ask().expect("moved");
        delivered(&h, 1, (&account, &third), &unique("third-on"), WAITS).expect("moved on");
        assert_eq!(moves_of(&h, &account), 4);
        assert_eq!(ask(), Ok(moved), "as it was first");
        assert_eq!(moves_of(&h, &account), 4, "nothing entered");
        assert_eq!(held_in(&h, &account), Some(third.clone()));
    });
    blocking(move || drop(h));
}

/// 1228e.7 a: a request's deadline ends no wait after the act's first write.
/// It passes as the account's close is made, or as a close made before is
/// found: the account is switched and opened all the same. Before, the
/// switch was refused for want of time, and the account stayed closed until
/// the sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_whose_deadline_passes_once_its_account_is_closed_still_opens_it() {
    const LEFT: Duration = Duration::from_millis(1_500);
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let accounts = accounts_in("ACC-LATE-OPEN", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    stopped_after_its_close(&h, 0, &accounts[1], &from, &to).await;
    for (account, point) in accounts.iter().zip([CLOSED, "book.account.found-closed"]) {
        let passes = Arc::new(|_: &str| {
            std::thread::sleep(LEFT);
            Ok(())
        });
        points::arm(point, account, passes);
        let moved = blocking(|| delivered(&h, 0, (account, &to), &unique("late-open"), LEFT));
        points::disarm(point, account);
        let moved = moved.unwrap_or_else(|refused| panic!("{point}: {refused}"));
        assert!(moved.opening_sequence > 0, "{point}: {moved:?}");
        assert_eq!(blocking(|| moves_of(&h, account)), 2, "{point}");
        let held = blocking(|| held_in(&h, account));
        assert_eq!(held.as_deref(), Some(to.as_str()), "{point}");
    }
    blocking(move || drop(h));
}

/// The digest of an account's copy differs, and its request's deadline has
/// passed by then: the abort and its finding are in the book's record all
/// the same. Before, the journal was refused for want of time, and only the
/// log said the digests differed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_digest_that_differs_past_its_requests_deadline_leaves_its_finding() {
    const LEFT: Duration = Duration::from_millis(1_000);
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let account = accounts_in("ACC-LATE-DIGEST", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let files = std::env::temp_dir().join(unique("bor-late-digest"));
    std::fs::create_dir_all(&files).unwrap();
    let (lag, digest) = (files.join("lag"), files.join("digest"));
    std::fs::write(&lag, "60000").unwrap();
    std::fs::write(&digest, "").unwrap();
    let settings = meridian_changes::moves::Settings {
        switch: 5 * LEFT,
        lag_file: Some(lag.clone()),
        digest_file: Some(digest),
        ..Default::default()
    };
    // The gate holds the move until its caller's time is spent.
    let lagged = std::thread::spawn(move || {
        std::thread::sleep(LEFT);
        std::fs::remove_file(&lag).unwrap();
    });
    let (bus, book) = member_of(&h, 0);
    let at_ns = bus.clock().now_ns();
    let ctx = meridian_bor::decide::Context {
        acting_for: PERSON.into(),
        received_at_ns: at_ns,
        ..Default::default()
    };
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: account.clone(),
        target_partition: to,
        reason: "a digest that differs".into(),
        idempotency_key: String::new(),
    };
    let refused = blocking(|| {
        meridian_bus::read_after::within_deadline(Some(Instant::now() + LEFT), || {
            meridian_bor::moves::move_account_with(&bus, book.as_ref(), &ctx, &request, &settings)
        })
    });
    lagged.join().unwrap();
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("digest differs"), "{refused}");
    let control = blocking(|| h.zero.1.journal(meridian_bor::store::CONTROL_ACCOUNT)).unwrap();
    for record in ["partition-move-aborted", "finding:move"] {
        let key = format!("control-record:{record}:{from}:{at_ns}");
        let kept = control.iter().any(|entry| entry.idempotency_key == key);
        assert!(kept, "{key} is not on control");
    }
    std::fs::remove_dir_all(&files).unwrap();
    blocking(move || drop(h));
}
