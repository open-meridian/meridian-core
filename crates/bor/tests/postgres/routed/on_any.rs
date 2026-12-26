//! What the book answers a request the broker delivers on `any`, where no
//! member hands on what it does not own (M5 5.3, 5.4): who the owner is, so
//! that its asker reaches it in one re-route, or that it is to be asked
//! again. The member it is delivered to first is each test's to choose.

#[path = "opens_alone.rs"]
mod opens_alone;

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

/// `account`'s move to `to`, answered by `h`'s member that `owner`
/// addresses, as the bus would carry it.
pub(super) fn moved_at(
    h: &TwoDatabases,
    owner: &str,
    account: &str,
    to: &str,
) -> Result<meridian_domain::v1::AccountMoved, String> {
    let (bus, book) = addressed(h, owner);
    let now = bus.clock().now_ns();
    // What the request names, as its asker's bus stamps it.
    let left = meridian_bus::read_after::deadline()
        .map(|at| at.saturating_duration_since(std::time::Instant::now()));
    let ctx = meridian_bor::decide::Context {
        acting_for: PERSON.into(),
        message_id: unique("move-routed"),
        received_at_ns: now,
        committed_at_ns: now,
        deadline_ns: left.map_or(0, |left| now + left.as_nanos() as i64),
        ..Default::default()
    };
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "to the other writer group".into(),
        idempotency_key: String::new(),
    };
    meridian_bor::moves::move_account(bus, book.as_ref(), &ctx, &request)
        .map_err(|failed| failed.on_the_bus())
}

/// `times` opens were asked in all, each of `owner` by the token the record
/// holds of `to`, for the person who moved the account, and none handed on.
fn opens_asked(h: &TwoDatabases, times: usize, owner: &str, to: &str) {
    let held = token_of(h, to);
    let asked = ADDRESSED.lock().unwrap();
    let opens = asked.iter().filter(|(_, meta)| meta.topic == MOVE);
    let opens: Vec<_> = opens
        .map(|(owner, meta)| {
            (
                owner.as_str(),
                &meta.acting_for_subject,
                &meta.routed_tokens,
            )
        })
        .collect();
    let one = (owner, &PERSON.to_string(), &vec![held.routed(to)]);
    assert_eq!(opens, vec![one; times]);
    assert_eq!(h.broker.handed.load(Ordering::SeqCst), 0, "none handed on");
}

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
        opens_asked(&h, 1, "g1", &to);
        let before = entries();
        let (owners, again) = ask("g0");
        assert_eq!(owners, ["g0", "g1"], "{again:?}");
        let again = again.expect("answered as it opened");
        assert_eq!(again.opening_sequence, moved.opening_sequence);
        assert_eq!(entries(), before, "opened once");
        opens_asked(&h, 1, "g1", &to);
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
        opens_asked(&h, 1, "g1", &to);
    });
    blocking(move || drop(h));
}

/// The same, its new partition's writer silent: its open is said to be owed,
/// inside its caller's deadline; and the sweep opens it once that writer
/// answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_move_closed_by_the_first_member_on_any_says_its_open_is_owed() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-ANY-CLOSE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let asked = (MOVE.to_string(), 1);
        let serving = h.broker.groups.lock().unwrap().remove(&asked);
        let serving = serving.expect("group 1 answered what it was asked");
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
        assert!(!placing::opened_in(&h, &account, &to));
        h.broker.groups.lock().unwrap().insert(asked, serving);
        assert!(
            placing::swept_until_opened(&h, &account, &to),
            "by the sweep"
        );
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

/// A partition moved to the group of the member first reached, since that
/// member last looked: the command is told its owner by the record's row,
/// read again, never by the view, and recorded there in the one re-route.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_on_any_for_a_partition_moved_here_since_its_member_looked_reads_its_owner_again()
{
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-ANY-CAME", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        asked::within_any(|| acted(&h.one.1, &account)).unwrap_err();
        let (ended, _) = super::moved_in::moved_counting_opens(&h, &partition, 1);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        let viewed = Store::writer_group_of(h.one.1.as_ref(), &account);
        assert_eq!(viewed, Some(0), "its view is from before the move");
        let before = h.one.1.journal(&account).unwrap().len();
        let (owners, served) = on_any(ORDER, (&account, true), "g1", |owner| {
            acted(&addressed(&h, owner).1, &account)
        });
        served.expect("served by its owner");
        assert_eq!(owners, ["g1", "g1"]);
        let held = h.one.1.journal(&account).unwrap().len();
        assert_eq!(held, before + 1, "recorded once");
    });
    blocking(move || drop(h));
}

/// A partition moved to the member first reached, whose view names no owner
/// of it: the owner is read before the command is refused, so it is served
/// there at once, its asker's one re-route unspent.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_on_any_for_a_partition_moved_here_that_no_view_names_is_served_at_once() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in(
        "ACC-ANY-UNNAMED",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    blocking(|| {
        let (ended, _) = super::moved_in::moved_counting_opens(&h, &partition, 1);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        h.one.1.database(0).groups().assign(&partition, None);
        let before = h.one.1.journal(&account).unwrap().len();
        let (owners, served) = on_any(ORDER, (&account, true), "g1", |owner| {
            acted(&addressed(&h, owner).1, &account)
        });
        served.expect("served by its owner");
        assert_eq!(owners, ["g1"], "asked once");
        let held = h.one.1.journal(&account).unwrap().len();
        assert_eq!(held, before + 1, "recorded once");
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

/// One database with both groups' items in it, and the record unread: a
/// command for an account its member found before, whose row it reads in
/// its own database, is "not the owner" naming the owner its view holds
/// from the record's row read then (M5 5.3, "the owner where known"), and
/// writes nothing; the owner records it in the one re-route. What the
/// member handed on by before, by its own row with the record not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_on_any_for_an_account_read_here_names_the_owner_last_read_with_the_record_unread(
) {
    let h = blocking(|| databases(1, None));
    let partition = partition_of(0, 0);
    let account = accounts_in(
        "ACC-ANY-OWN-ROW",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    blocking(|| {
        let entries = || h.zero.1.journal(&account).unwrap().len();
        let ask = || asked::within_any(|| acted(&h.one.1, &account)).unwrap_err();
        assert!(routing::is_ownership_refusal(&ask()), "found, not owned");
        let before = entries();
        let said = facts_of(&unread(&h.record, &READS, ask));
        assert_eq!(
            (said.item.as_str(), said.owner_segment.as_str()),
            (partition.as_str(), "g0")
        );
        assert_eq!(entries(), before, "refused, nothing written");
        let (owners, served) = unread(&h.record, &READS, || {
            on_any(ORDER, (&account, true), "g1", |owner| {
                acted(&addressed(&h, owner).1, &account)
            })
        });
        served.expect("served by its owner");
        assert_eq!(owners, ["g1", "g0"]);
        assert_eq!(entries(), before + 1, "recorded once");
    });
    blocking(move || drop(h));
}
