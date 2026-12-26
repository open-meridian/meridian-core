//! What the book answers a request the broker delivers on `any`, where no
//! member hands on what it does not own (M5 5.3, 5.4): who the owner is, so
//! that its asker reaches it in one re-route, or that it is to be asked
//! again. The member it is delivered to first is each test's to choose.

use super::*;

/// A request of `topic`, for `item` where its row names one, delivered on
/// `any` to `first` and re-routed once by a refusal's facts, `answer`
/// answering as each owner's member. The members asked, and the answer.
pub(super) fn on_any<R>(
    topic: &str,
    (item, account): (&str, bool),
    first: &str,
    answer: impl Fn(&str) -> Result<R, String>,
) -> (Vec<String>, Result<R, String>) {
    let (row, map) = (routing::row(topic).expect(topic), OwnerMap::new());
    let (mut retry, mut sent) = (Retry::default(), routing::Address::any());
    let mut owners = Vec::new();
    loop {
        let addressed = sent.owner != routing::ANY;
        let member = if addressed { &sent.owner } else { first }.to_string();
        owners.push(member.clone());
        let routed: Vec<_> = sent.routed.iter().cloned().collect();
        let answered = match addressed {
            true => asked::within(Asked::new(&member, &routed), || answer(&member)),
            false => asked::within_any(|| answer(&member)),
        };
        let heard = match &answered {
            Err(refused) if routing::is_ownership_refusal(refused) => {
                Heard::Ownership(Some(facts_in(refused)))
            }
            _ => Heard::Final,
        };
        match retry.after(&heard, &map, &row, item, account, &sent) {
            Next::Send(to) | Next::ReadFirst(to) => sent = to,
            _ => return (owners, answered),
        }
    }
}

const ORDER: &str = "platform.book.command.record-order";
const MOVE: &str = "platform.book.command.move-account";

/// An account's move closed here is never answered "not the owner", which
/// says nothing was recorded, though its open is another group's: its new
/// partition's writer is asked for that open, in the one call (CTO batch
/// 1226c, Q1). A second asking is told where it went, and enters nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_move_closed_here_on_any_is_never_not_the_owner() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-ANY-MOVE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let item = (account.as_str(), true);
        let ask = |first| {
            on_any(MOVE, item, first, |owner| {
                moved_at(&h, owner, &account, &to)
            })
        };
        let entries = || h.one.1.journal(&account).unwrap().len();
        let (owners, moved) = ask("g1");
        let moved = moved.expect("closed by its owner and opened by the next, in the one call");
        assert_eq!(owners, ["g1", "g0"]);
        assert!(moved.closing_sequence > 0 && moved.opening_sequence > 0);
        assert!(placing::opened_in(&h, &account, &to), "open at its answer");
        assert_eq!(h.broker.handed.load(Ordering::SeqCst), 1, "the open alone");
        let before = entries();
        let (owners, again) = ask("g0");
        assert_eq!(owners, ["g0", "g1"], "{again:?}");
        let again = again.expect("answered as it opened");
        assert_eq!(again.opening_sequence, moved.opening_sequence);
        assert_eq!(entries(), before, "opened once");
        assert_eq!(h.broker.handed.load(Ordering::SeqCst), 1);
    });
    blocking(move || drop(h));
}

/// The same, closed at the member it first reached: opened in the one call,
/// as the caller's is that was re-routed (CTO batch 1226a, point 4).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_move_closed_by_the_first_member_on_any_is_opened_in_the_one_call() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-ANY-ONE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let (owners, moved) = on_any(MOVE, (&account, true), "g0", |owner| {
            moved_at(&h, owner, &account, &to)
        });
        let moved = moved.expect("closed and opened in the one call");
        assert_eq!(owners, ["g0"], "asked of no second member");
        assert!(moved.opening_sequence > 0);
        assert!(placing::opened_in(&h, &account, &to), "open at its answer");
        assert_eq!(h.broker.handed.load(Ordering::SeqCst), 1, "the open alone");
    });
    blocking(move || drop(h));
}

/// The same, its new partition's writer silent: its open is said to be owed,
/// inside its caller's deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_move_closed_by_the_first_member_on_any_says_its_open_is_owed() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-ANY-CLOSE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let internal = (meridian_bor::writer::INTERNAL_COMMAND.to_string(), 1);
        let serving = h.broker.groups.lock().unwrap().remove(&internal);
        assert!(serving.is_some(), "group 1 answered what it was handed");
        let wait = std::time::Duration::from_secs(3);
        let until = std::time::Instant::now() + wait;
        let (owners, closed) = meridian_bus::read_after::within_deadline(Some(until), || {
            on_any(MOVE, (&account, true), "g0", |owner| {
                moved_at(&h, owner, &account, &to)
            })
        });
        let closed = closed.unwrap_err();
        hold_ended(&closed);
        assert!(closed.contains(&to), "names where it goes: {closed}");
        assert_eq!(owners, ["g0"], "asked of no second member");
    });
    blocking(move || drop(h));
}

/// A command its member does not own is "not the owner", with the item and
/// the owner and token the record names, and writes nothing; the owner
/// records it in the one re-route.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_on_any_is_told_its_owner_and_served_there_in_one_re_route() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-ANY-ACT", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let entries = || h.zero.1.journal(&account).unwrap().len();
        let before = entries();
        let refused = asked::within_any(|| acted(&h.one.1, &account)).unwrap_err();
        let (said, named) = (facts_of(&refused), token_of(&h, &partition));
        assert_eq!(
            (said.item.as_str(), said.owner_segment.as_str()),
            (partition.as_str(), "g0")
        );
        assert_eq!(
            (said.owner_generation, said.owner_epoch),
            (named.generation, named.epoch)
        );
        assert_eq!(entries(), before, "refused, nothing written");
        let (owners, served) = on_any(ORDER, (&account, true), "g1", |owner| {
            acted(&addressed(&h, owner).1, &account)
        });
        served.expect("served by its owner");
        assert_eq!(owners, ["g1", "g0"]);
        assert_eq!(entries(), before + 1, "recorded once");
    });
    blocking(move || drop(h));
}

/// The record unread, whether the account was found here before or never:
/// UNAVAILABLE, to be asked again, naming no owner, and nothing written.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_on_any_with_the_record_unread_is_told_to_ask_again() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in(
        "ACC-ANY-UNREAD",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    blocking(|| {
        let before = h.zero.1.journal(&account).unwrap().len();
        let ask = || asked::within_any(|| acted(&h.one.1, &account)).unwrap_err();
        let never = unread(&h.record, &READS, ask);
        assert!(routing::is_ownership_refusal(&ask()), "found, not owned");
        let found = unread(&h.record, &READS, ask);
        for refused in [&never, &found] {
            hold_ended(refused);
        }
        let moves =
            || asked::within_any(|| moved_at(&h, "g1", &account, &partition_of(1, 0))).unwrap_err();
        hold_ended(&unread(&h.record, &READS, moves));
        assert_eq!(h.zero.1.journal(&account).unwrap().len(), before);
    });
    blocking(move || drop(h));
}

/// Held by a move here past the hold: UNAVAILABLE with its retry-after, as
/// a command addressed to its owner is (M5 5.5).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_on_any_whose_hold_ran_out_is_told_to_ask_again() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-ANY-HELD", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        h.zero.1.database(0).hold_moving(&partition);
        let refused = asked::within_any(|| acted(&h.zero.1, &account)).unwrap_err();
        hold_ended(&refused);
        assert!(refused.contains(&partition), "{refused}");
    });
    blocking(move || drop(h));
}
