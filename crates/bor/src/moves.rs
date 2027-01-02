//! An account moved to another book partition (step 3d; the resilience
//! spec's section 6.8; W9.8 "An account moves between partitions by
//! continuation", W6.39; `MoveAccount` and `AccountMoved` approved by 1057,
//! fixtures/book/move-account.yaml).
//!
//! Two acts, each in its own partition, linked by value -- no act writes
//! two partitions (decisions/024):
//!
//! 1. **The close**, in the account's partition, by its writer: an entry
//!    carrying the move's `AccountMoved` (its old and new partitions, the
//!    closing sequence), which moves the account's placement to the new
//!    partition in its own transaction. From then on every act on the
//!    account is the new partition's, and is held -- refused UNAVAILABLE
//!    with a retry-after -- until the open.
//! 2. **The open**, in the new partition, by its writer: an entry carrying
//!    the same `AccountMoved`, now with its opening sequence. Where another
//!    writer group writes the new partition, the move is handed to it and
//!    it makes the open.
//!
//! The account's journal reads across both in the order written
//! ([`crate::journal::in_order`]), so it replays the same. The move is its
//! own record in the book's `control` partition: journalled by the control
//! partition's writer, as each takeover is, from every open not journalled
//! there yet ([`crate::control`]).

use crate::book::Book;
use crate::decide::{Context, Draft, Made};
use crate::journal::{Body, ACCOUNT_MOVED};
use crate::partition_moves::Silent;
use crate::store::{Result, StoreError};
use meridian_changes::answering::for_others;

pub use meridian_changes::moves::{
    held_until, hold, hold_now, ANSWERED_BEFORE, HELD_RETRY_SECONDS, HOLD_SECONDS, HOLD_SECONDS_VAR,
};

/// An act tried again while its account is held, for at most `limit`
/// (section 6.8, the hold): its writes wait for the move's open, never
/// refused inside the hold; past it, refused OVERLOADED with a retry-after.
pub fn holding<T>(limit: std::time::Duration, mut act: impl FnMut() -> Result<T>) -> Result<T> {
    let until = std::time::Instant::now() + limit;
    let mut wait = std::time::Duration::from_millis(5);
    loop {
        match act() {
            Err(StoreError::Held(_)) if std::time::Instant::now() + wait < held_until(until) => {
                std::thread::sleep(wait);
                wait = (wait * 2).min(std::time::Duration::from_millis(100));
            }
            other => return other,
        }
    }
}

/// The close's idempotency key: one close for each request to move the
/// account to that partition from where it is -- the request's message ID
/// in it, so a move back to a partition it once left is a move of its own,
/// never the first one's repeat (the review's C7). A request asked again
/// under its message ID finds its own close.
pub fn close_key(account_id: &str, from: &str, to: &str, message_id: &str) -> String {
    if message_id.is_empty() {
        format!("account-move:{account_id}:{from}:{to}")
    } else {
        format!("account-move:{account_id}:{from}:{to}:{message_id}")
    }
}

/// The open's idempotency key: one open for each close.
pub fn open_key(account_id: &str, from: &str, closing_sequence: u64) -> String {
    format!("account-open:{account_id}:{from}:{closing_sequence}")
}

/// The partition the close `key`, a move's open, is the open of was made
/// in: where the account is brought from.
pub fn opens_from(key: &str) -> Option<&str> {
    opens_close(key).map(|(from, _)| from)
}

/// [`opens_from`], and the close's sequence there. An account's ID may hold
/// a colon; a partition's name and a sequence hold none.
pub(crate) fn opens_close(key: &str) -> Option<(&str, u64)> {
    let mut parts = key.strip_prefix("account-open:")?.rsplitn(3, ':');
    let closing = parts.next()?.parse().ok()?;
    let from = parts.next()?;
    parts.next().map(|_| (from, closing))
}

/// Whether `key` is a move's open: the one act an account between its
/// close and its open takes.
pub fn is_open_key(key: &str) -> bool {
    key.starts_with("account-open:")
}

/// Whether `key` is a move's open kept by the book itself (M8 3.6): a
/// caller's key of the same shape is never taken for one.
pub fn is_book_open(key: &str, sender: &str) -> bool {
    is_open_key(key) && sender == crate::store::BOOK_SENDER
}

/// Whether `key` is shaped as a move's close or its open: the book's own
/// keys, which no caller's command is kept under.
pub fn is_move_key(key: &str) -> bool {
    key.starts_with("account-move:") || is_open_key(key)
}

/// Where an account's chain stands, read from its journal.
#[derive(Debug, Clone, PartialEq)]
pub enum Standing {
    /// Never moved, or its last move opened: in `partition`.
    In(String),
    /// Closed in its old partition, not yet opened in the new: the move.
    Between(meridian_domain::v1::AccountMoved),
}

/// Where `entries`, an account's journal in order, leave it.
pub fn standing(entries: &[crate::journal::Entry], placed: &str) -> Standing {
    match entries.iter().rev().find_map(|entry| {
        crate::journal::moved_of(entry).map(|moved| (entry.partition.clone(), moved))
    }) {
        Some((partition, moved)) if partition == moved.from_partition => Standing::Between(moved),
        Some((partition, _)) => Standing::In(partition),
        None => Standing::In(
            entries
                .last()
                .map(|entry| entry.partition.clone())
                .unwrap_or_else(|| placed.to_string()),
        ),
    }
}

/// The close: the book's own act in the account's partition, on a
/// deployment admin's word.
pub fn close(book: &Book, head: u64, ctx: &Context, to: &str, reason: &str) -> Result<Made> {
    ctx.justified(reason, "moving an account")?;
    if book.partition == to {
        return Err(StoreError::Malformed {
            fields: vec!["target_partition".into()],
            words: format!("account {} is in {to} already", book.account_id),
        });
    }
    let moved = meridian_domain::v1::AccountMoved {
        account_id: book.account_id.clone(),
        from_partition: book.partition.clone(),
        closing_sequence: head + 1,
        to_partition: to.to_string(),
        opening_sequence: 0,
        moved_by: ctx.acting_for.clone(),
        reason: reason.to_string(),
        moved_at_ns: ctx.received_at_ns,
    };
    entry(
        book,
        head,
        ctx,
        &moved,
        close_key(&book.account_id, &book.partition, to, &ctx.message_id),
        format!(
            "account {} moves from {} to {}: {reason}",
            book.account_id, book.partition, to
        ),
    )
}

/// The open: the book's own act in the new partition, continuing the chain
/// its close ended.
pub fn open(
    book: &Book,
    head: u64,
    ctx: &Context,
    closed: &meridian_domain::v1::AccountMoved,
) -> Result<Made> {
    let mut there = book.clone();
    there.partition = closed.to_partition.clone();
    let moved = meridian_domain::v1::AccountMoved {
        opening_sequence: head + 1,
        ..closed.clone()
    };
    entry(
        &there,
        head,
        ctx,
        &moved,
        open_key(
            &closed.account_id,
            &closed.from_partition,
            closed.closing_sequence,
        ),
        format!(
            "account {} continues in {} from {} at {}",
            closed.account_id, closed.to_partition, closed.from_partition, closed.closing_sequence
        ),
    )
}

fn entry(
    book: &Book,
    head: u64,
    ctx: &Context,
    moved: &meridian_domain::v1::AccountMoved,
    key: String,
    reason: String,
) -> Result<Made> {
    use prost::Message;
    let draft = Draft {
        entry_id: ctx.mint(crate::ids::ENTRY),
        kind: ACCOUNT_MOVED,
        effective_date: ctx.today(),
        reason,
        break_ids: Vec::new(),
        idempotency_key: key,
        actor: ctx.actor(),
        body: Body {
            record: Some((ACCOUNT_MOVED.to_string(), moved.encode_to_vec())),
            ..Default::default()
        },
    };
    crate::decide::made(book, head, ctx, draft)
}

// ── The act on the bus ──────────────────────────────────────────────────────

/// A deployment admin moves an account (W6.39; topic approved 2026-11-09).
pub const MOVE_ACCOUNT: &str = "platform.book.command.move-account";

/// The move's record in the book's `control` partition: its key there.
pub fn control_key(moved: &meridian_domain::v1::AccountMoved) -> String {
    format!(
        "control-record:account-moved:{}:{}:{}",
        moved.account_id, moved.from_partition, moved.closing_sequence
    )
}

/// Serve [`MOVE_ACCOUNT`]: answered by the writer of the account's partition
/// with the close, and by the writer of the new one with the open, the
/// request handed from one to the other where two groups write them.
pub fn serve(
    bus: &std::sync::Arc<meridian_bus::Bus>,
    store: &std::sync::Arc<dyn crate::store::Store>,
    clock: &std::sync::Arc<dyn meridian_clock::Clock>,
) {
    let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
    bus.serve(MOVE_ACCOUNT, move |envelope| {
        let request: meridian_domain::v1::MoveAccountRequest =
            crate::service::decode(&envelope, "meridian.v1.MoveAccountRequest")?;
        let ctx = crate::service::context_of(&envelope, clock.as_ref());
        let moved = match asked_by_the_book() {
            true => finish_move(&bus2, store.as_ref(), &ctx, &request),
            false => move_account(&bus2, store.as_ref(), &ctx, &request),
        };
        moved
            .map(|moved| {
                (
                    "meridian.v1.MoveAccountReply".to_string(),
                    prost::Message::encode_to_vec(&meridian_domain::v1::MoveAccountReply {
                        moved: Some(moved),
                    }),
                )
            })
            .map_err(|failed| failed.on_the_bus())
    });
}

fn invalid(field: &str, words: String) -> StoreError {
    StoreError::Malformed {
        fields: vec![field.to_string()],
        words,
    }
}

/// Whether the request this thread answers is another writer's of the
/// book's own ([`ask_for_the_open`]), by its verified sender and never by
/// what it says.
fn asked_by_the_book() -> bool {
    use meridian_bus::sender::{verified, Verified};
    matches!(verified(), Verified::Sender(by) if by.name == "bor")
}

/// A move finished and never begun: its close, which stands toward the
/// partition the request names, opened, or answered as it opened. Anything
/// else is refused FAILED_PRECONDITION, nothing recorded: what the book asks
/// of itself, whose late request must not close an account that has moved on
/// (CTO batch 1226f, point 1).
pub fn finish_move(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    ctx: &Context,
    request: &meridian_domain::v1::MoveAccountRequest,
) -> Result<meridian_domain::v1::AccountMoved> {
    moved_by(bus, store, ctx, request, None, &mut Close::default())
}

/// The move, from wherever it stands: closed where it was not, opened where
/// it was closed, answered as it opened where it is done.
pub fn move_account(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    ctx: &Context,
    request: &meridian_domain::v1::MoveAccountRequest,
) -> Result<meridian_domain::v1::AccountMoved> {
    move_account_with(
        bus,
        store,
        ctx,
        request,
        &meridian_changes::moves::Settings::from_env(),
    )
}

/// An account's move aborted before its close (step 3d; section 6.8;
/// ruled 2026-11-14): nothing changed, the account where it was, and
/// PartitionMoveAborted journalled on `~control` naming the account and its
/// target partition -- with an IntegrityFinding for a digest. Answered
/// OVERLOADED with a retry-after for lag and timeout, FAILED_PRECONDITION
/// naming `account_id` for a digest; the move may be asked again.
#[allow(clippy::too_many_arguments)]
fn aborted(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    ctx: &Context,
    account: &str,
    placed: &str,
    target: &str,
    cause: meridian_domain::v1::MoveAbortCause,
    warmed: Option<crate::store::Warmed>,
) -> StoreError {
    use meridian_domain::v1::MoveAbortCause;
    let at_ns = ctx.received_at_ns.max(ctx.event_time_ns);
    let record = meridian_domain::v1::PartitionMoveAborted {
        component: "bor".into(),
        partition: placed.to_string(),
        target_group: store.group_of_partition(target),
        account_id: account.to_string(),
        target_partition: target.to_string(),
        cause: cause as i32,
        aborted_at_ns: at_ns,
    };
    let finding = warmed.as_ref().map(|warmed| {
        let at = warmed
            .differs_at
            .as_ref()
            .map(|entry| format!(" from entry {entry}"))
            .unwrap_or_default();
        meridian_changes::records::finding(
            "bor",
            meridian_domain::v1::IntegrityCheck::MemberDigest,
            &meridian_changes::integrity::Finding {
                partition: placed.to_string(),
                sequence: 0,
                committed_at_ns: at_ns,
                what: format!(
                    "a move of account {account} to {target}: its copy's digest differs from \
                     the source's{at} ({} against {})",
                    meridian_changes::moves::short(&warmed.copy),
                    meridian_changes::moves::short(&warmed.source)
                ),
            },
            at_ns,
        )
    });
    // Ended, whatever is left of its request: its record is kept all the same.
    let ended = crate::partition_moves::Ended::Aborted(record, finding);
    for_others(|| crate::partition_moves::journal(bus, store, &ended));
    let why = match cause {
        MoveAbortCause::Lag => "its target's lag stayed above readyLagMs",
        MoveAbortCause::Timeout => "its close did not finish within moves.switchSeconds",
        _ => "the target's digest differs from the source's",
    };
    let words = format!(
        "the move of account {account} to {target} was aborted: {why}; the account stays in \
         {placed}; ask again"
    );
    match cause {
        MoveAbortCause::Digest => StoreError::Precondition {
            field: "account_id",
            words,
        },
        _ => StoreError::Overloaded(words),
    }
}

/// What a move's request is refused once its own act has closed the
/// account, whatever `failed` after it: never as one about ownership, which
/// is final and says nothing was recorded (M5 5.3), nor in words that leave
/// the close unsaid (M2 6.1). The close is made and the rest owed: an open
/// that is another group's was asked of that group ([`ask_for_the_open`])
/// and not made inside this request's deadline. Nothing asks again for the
/// caller: where it does, the owner names the partition the account went
/// to, and its writer opens it; otherwise the control group's sweep opens
/// it ([`finish_opens`]). An act of this process's own is answered as
/// before.
///
/// The account's journal is read again first, for `left` at most, since
/// `failed` may be how a move finished meanwhile ends here. The open of this
/// request's own close found there, made here or under its `message_id`, the
/// move is answered as made wherever the account is now, as it is when sent
/// again ([`made_under`]). That of another's `close` it went on from found,
/// the move is answered as made while the account is in `target`, and once
/// it has been moved since, the answer is final: an asker that repeats by
/// itself never makes again a move undone since. A journal not answered in
/// that time, or a close not read back, leaves the open not known, and it is
/// said so. Where the wait for the new partition's writer took all the time
/// there was, the journal is not read again, and the open is said not known.
fn owed_after(
    store: &dyn crate::store::Store,
    (account, target, message_id): (&str, &str, &str),
    close: &Close,
    left: std::time::Duration,
    failed: StoreError,
) -> Result<meridian_domain::v1::AccountMoved> {
    if !meridian_bus::routing::asked::delivered() {
        return Err(failed);
    }
    let read = || match (left.is_zero(), &close.moved) {
        (true, _) => Err("its caller's deadline left no time to read them".to_string()),
        (_, None) => Err("its close was not read back".to_string()),
        (false, Some(close)) => {
            let end = meridian_clock::Deadline::after(left);
            meridian_changes::answering::until(end, || store.journal(account))
                .map(|journal| (open_of(&journal, account, close), journal))
                .map_err(|unread| unread.to_string())
        }
    };
    let (opened, journal) = read().map_err(|unread| {
        tracing::warn!(
            account_id = account, target, %unread, %failed,
            "whether an account closed for its move was opened is not known"
        );
        StoreError::Held(format!(
            "account {account}'s close for its move to {target} is recorded, and it is not known \
             whether its open there was made ({failed}): ask again in a moment"
        ))
    })?;
    if let Some(own) = made_under(&journal, account, target, message_id) {
        return Ok(own);
    }
    if let Some(opened) = opened {
        if close.here {
            return Ok(opened);
        }
        let now = match standing(&journal, target) {
            // What it left is let go of by the sweep ([`finish_opens`]).
            Standing::In(partition) if partition == target => return Ok(opened),
            Standing::In(partition) => Some(format!("it is in {partition}")),
            // Closed for `target` again: owed as the first was.
            Standing::Between(moved) if moved.to_partition == target => None,
            Standing::Between(moved) => Some(format!(
                "it is closed for a move from {} to {}",
                moved.from_partition, moved.to_partition
            )),
        };
        if let Some(now) = now {
            return Err(StoreError::Precondition {
                field: "account_id",
                words: format!(
                    "account {account} was closed for its move to {target} and opened there, and \
                     has been moved since: {now}. This request does nothing more; ask for a move \
                     again if one is still wanted"
                ),
            });
        }
    }
    Err(StoreError::Held(format!(
        "account {account} is closed for its move to {target}, and what follows its close, its \
         open there first, is not finished ({failed}): ask again in a moment"
    )))
}

/// The open `journal` holds of `close`.
fn open_of(
    journal: &[crate::journal::Entry],
    account: &str,
    close: &meridian_domain::v1::AccountMoved,
) -> Option<meridian_domain::v1::AccountMoved> {
    let key = open_key(account, &close.from_partition, close.closing_sequence);
    let entry = journal.iter().rev().find(|e| e.idempotency_key == key)?;
    crate::journal::moved_of(entry)
}

/// The open `journal` holds of the close the request of `message_id` made of
/// `account` for `target`: the move it asks for, made already.
fn made_under(
    journal: &[crate::journal::Entry],
    account: &str,
    target: &str,
    message_id: &str,
) -> Option<meridian_domain::v1::AccountMoved> {
    if message_id.is_empty() {
        return None;
    }
    let own = journal
        .iter()
        .filter(|entry| entry.message_id == message_id);
    let close = own
        .filter_map(crate::journal::moved_of)
        .find(|moved| moved.to_partition == target && moved.opening_sequence == 0)?;
    open_of(journal, account, &close)
}

/// How long the request this thread answers may still take, as of now: to
/// its own deadline, as it was counted at its receipt, less `ANSWER_BACK`;
/// the bus's default wait where none is known.
fn left_to_answer(bus: &meridian_bus::Bus) -> std::time::Duration {
    let left = match meridian_bus::read_after::deadline() {
        Some(ends) => ends.saturating_duration_since(meridian_clock::steady_moment()),
        None => std::time::Duration::from_nanos(bus.deadline_from(0).unsigned_abs()),
    };
    meridian_bus::routing::hold_budget(left)
}

/// The close a request's move goes on from.
#[derive(Default)]
struct Close {
    /// Whether this request's own act made it.
    here: bool,
    /// Whether this request switched its row in the ownership record.
    switched: bool,
    /// The close that stands, once read: where from, and its number there.
    moved: Option<meridian_domain::v1::AccountMoved>,
}

/// The open of an account's move asked by the book as itself (M5 3.6, row
/// 2) of the writer of `partition`, the one this member was refused as
/// writer group `group`'s: by the source's writer, for a request delivered
/// to it, which nothing hands on (M5 5.3), of the partition the account goes
/// to; by the control group's sweep of that one or, its switch still owed,
/// of the source's. The ownership record is read for its token. `by` is the person
/// whose move it is. It stops being waited for after `within`, the bus's
/// default wait where none. Called with no lane held: the open's act has
/// ended, refused, before it.
fn ask_for_the_open(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    (partition, group): (&str, u32),
    request: &meridian_domain::v1::MoveAccountRequest,
    by: &meridian_bus::Stamp,
    within: Option<std::time::Duration>,
) -> std::result::Result<meridian_domain::v1::AccountMoved, String> {
    use prost::Message;
    let named = store.owner_named(partition, group);
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|_| "this member has no runtime to ask with".to_string())?;
    let (_, reply) = runtime
        .block_on(bus.call_named(
            MOVE_ACCOUNT,
            &named,
            "meridian.v1.MoveAccountRequest",
            request.encode_to_vec(),
            within,
            by,
        ))
        .map_err(|failed| failed.to_string())?;
    meridian_domain::v1::MoveAccountReply::decode(reply.as_slice())
        .ok()
        .and_then(|reply| reply.moved)
        .filter(|moved| moved.opening_sequence > 0)
        .ok_or_else(|| "its reply names no open".to_string())
}

/// The open of an account this request's own act closed, or switched, asked
/// of the `refused` partition's group for a request delivered to this writer (CTO batch 1226c, Q1):
/// until the request's deadline less `ANSWER_BACK`, the bus's default wait
/// where none is known. `None` where it was not made, said in the
/// log: [`owed_after`]'s answer then stands, and the sweep finishes it.
fn opened_by_its_writer(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    refused: (&str, u32),
    ctx: &Context,
    request: &meridian_domain::v1::MoveAccountRequest,
) -> Option<meridian_domain::v1::AccountMoved> {
    let left = left_to_answer(bus);
    let by = meridian_bus::Stamp {
        acting_for_subject: ctx.acting_for.clone(),
        acting_through_delegation: ctx.acting_through_delegation.clone(),
        acting_through_client: ctx.acting_through_client.clone(),
        ..Default::default()
    };
    let opened = match left.is_zero() {
        true => Err("the caller's deadline left no time to ask".into()),
        false => ask_for_the_open(bus, store, refused, request, &by, Some(left)),
    };
    opened
        .inspect_err(|failed| {
            tracing::warn!(
                account_id = request.account_id,
                group = refused.1,
                %failed,
                "an account's open asked of its new partition's writer is not made yet"
            )
        })
        .ok()
}

/// [`move_account`] under `settings` (`moves.switchSeconds`, readyLagMs,
/// CI's lag and digest files).
pub fn move_account_with(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    ctx: &Context,
    request: &meridian_domain::v1::MoveAccountRequest,
    settings: &meridian_changes::moves::Settings,
) -> Result<meridian_domain::v1::AccountMoved> {
    let mut close = Close::default();
    let moved = moved_by(bus, store, ctx, request, Some(settings), &mut close);
    moved.or_else(|failed| {
        // Another request's close, its row switched by another's too: a
        // refusal about ownership goes out as it was, for its asker to ask
        // the owner (M5 5.4). One that closed or switched it has recorded a
        // part of the move, and asked another group's writer for its open
        // itself: never told "not the owner".
        let own = close.here || close.switched;
        let elsewhere = !own && failed.is_about_ownership();
        if elsewhere || !(own || close.moved.is_some()) {
            return Err(failed);
        }
        let asked = (
            request.account_id.as_str(),
            request.target_partition.as_str(),
            ctx.message_id.as_str(),
        );
        owed_after(store, asked, &close, left_to_answer(bus), failed)
    })
}

/// What [`finish_move`] is refused where no close stands toward `target`.
fn no_open_owed(account: &str, target: &str, partition: &str) -> StoreError {
    StoreError::Precondition {
        field: "account_id",
        words: format!(
            "account {account} is in {partition}, and no move of it to {target} waits to be \
             opened: the book asks another of its writers for an open alone"
        ),
    }
}

/// [`move_account_with`]'s work, `found` set to the close it goes on from:
/// the one it found standing, or its own act's the moment that has closed
/// the account. With no `settings` it closes nothing ([`finish_move`]).
fn moved_by(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    ctx: &Context,
    request: &meridian_domain::v1::MoveAccountRequest,
    settings: Option<&meridian_changes::moves::Settings>,
    found: &mut Close,
) -> Result<meridian_domain::v1::AccountMoved> {
    use meridian_domain::v1::MoveAbortCause;
    let account = request.account_id.as_str();
    let target = request.target_partition.as_str();
    if !crate::store::is_account(account) {
        return Err(invalid(
            "account_id",
            format!("{account:?} is not an account a person moves"),
        ));
    }
    // The partitions the book holds a head of, as its databases say -- never
    // this member's count alone, which a member started before a raised
    // `bor.partitions` still holds (CI 43636763392, ha: "the book has no
    // partition P1: P0 to P0" after the raise to four). One that does not
    // answer is never read as "no such partition" (M2 section 5, rule 8).
    let count = store.partition_count();
    let held = (0..count).any(|n| crate::store::partition_named(n) == target)
        || (target != crate::store::CONTROL_PARTITION
            && store
                .heads()
                .map_err(StoreError::nothing_recorded)?
                .contains_key(target));
    if !held {
        return Err(invalid(
            "target_partition",
            format!(
                "the book has no partition {target:?}: P0 to P{}",
                count.saturating_sub(1)
            ),
        ));
    }
    // Before the journal, so that a close opened already is seen there, or
    // the account's newest change is no longer this one and its switch
    // below is refused (M2 4.5; DL 2026-12-25, "CTO batch 1225v", 1).
    // Until the close nothing of the move is recorded: a database that does
    // not answer a read here is to be asked again, the whole move with it.
    let unread = StoreError::nothing_recorded;
    let read = store.last_change(account).map_err(unread)?;
    let journal = store.journal(account).map_err(unread)?;
    if journal.is_empty() {
        return Err(invalid(
            "account_id",
            format!("the book holds no account {account}"),
        ));
    }
    let placed = store
        .partition_of(account)
        .unwrap_or_else(|| crate::store::FIRST_PARTITION.to_string());
    let standing = standing(&journal, &placed);
    // Addressed to the owner of the account it names (M5 5.2): checked
    // before its copy, its gate or an abort, and held where its partition is
    // let go and not switched, up to the hold or its caller's deadline, then
    // refused as held, nothing recorded (5.5). One closed and not opened is its new
    // partition's writer's, which its open's act checks.
    if let Standing::In(partition) = &standing {
        holding(hold_now(), || store.answers_as_routed(partition))?;
    }
    // Sent again under its own message ID, its move made: answered as it was
    // first, wherever the account has been moved since.
    if let Some(opened) = made_under(&journal, account, target, &ctx.message_id) {
        settle(store, account);
        return Ok(opened);
    }
    let closed = match standing {
        Standing::Between(moved) if moved.to_partition != target => {
            return Err(StoreError::Precondition {
                field: "account_id",
                words: format!(
                    "a move of account {account} to {} is under way: ask again once it is there",
                    moved.to_partition
                ),
            })
        }
        Standing::Between(moved) => {
            // What a test arms to open the move, and undo it, before this
            // request's switch.
            meridian_changes::moves::points::reached("book.account.found-closed", account)
                .map_err(StoreError::Unavailable)?;
            found.moved = Some(moved.clone());
            moved
        }
        Standing::In(partition) if partition == target => {
            // Done already, by this same request: answered as it opened.
            if let Some(opened) = journal
                .iter()
                .rev()
                .filter_map(crate::journal::moved_of)
                .find(|moved| moved.to_partition == target && moved.opening_sequence > 0)
                .filter(|moved| moved.reason == request.reason)
            {
                // Settled again: a member that stopped after the open may
                // not have let go where the account was (step 3d).
                settle(store, account);
                return Ok(opened);
            }
            if settings.is_none() {
                return Err(no_open_owed(account, target, &partition));
            }
            return Err(invalid(
                "target_partition",
                format!("account {account} is in {target} already"),
            ));
        }
        Standing::In(partition) => {
            let Some(settings) = settings else {
                return Err(no_open_owed(account, target, &partition));
            };
            // To another database, only once the book's rollout is
            // complete (ruled 2026-11-15): until then nothing is closed,
            // and it is answered OVERLOADED with a retry-after, as a move
            // aborted for lag is.
            let holds = store.rollout_holds(account, target);
            if let Some(behind) = holds.map_err(unread)? {
                return Err(StoreError::Overloaded(format!(
                    "the move of account {account} to {target} waits for a rollout in \
                     progress: {behind}; the account stays in {placed}; ask again"
                )));
            }
            // Gate: the target's lag under readyLagMs within switchSeconds
            // (section 6.8); else aborted before anything is held.
            let gate = std::time::Instant::now();
            while settings
                .injected_lag()
                .is_some_and(|lag| lag >= settings.ready_lag)
            {
                if gate.elapsed() >= settings.switch {
                    return Err(aborted(
                        bus,
                        store,
                        ctx,
                        account,
                        &placed,
                        target,
                        MoveAbortCause::Lag,
                        None,
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            // Warm, compare, close, within switchSeconds: across databases
            // the account's entries are copied to its target's and compared
            // there, and the close commits only where the account's last
            // entry is the one the copy was compared at -- the digest at the
            // close. An act since is copied and compared again; its
            // partition held past the bound aborts the move, nothing closed.
            let key = close_key(account, &placed, target, &ctx.message_id);
            let routed = meridian_bus::routing::asked::delivered();
            let switch = std::time::Instant::now();
            let timed_out = || {
                aborted(
                    bus,
                    store,
                    ctx,
                    account,
                    &placed,
                    target,
                    MoveAbortCause::Timeout,
                    None,
                )
            };
            let acted = loop {
                // The copy is no record of the move: made again with it.
                let warmed = store.warm_account(account, target).map_err(unread)?;
                if settings.digest_differs() || warmed.as_ref().is_some_and(|w| w.source != w.copy)
                {
                    let mut warmed = warmed.unwrap_or_default();
                    if settings.digest_differs() {
                        warmed.copy.push(0xff);
                    }
                    return Err(aborted(
                        bus,
                        store,
                        ctx,
                        account,
                        &placed,
                        target,
                        MoveAbortCause::Digest,
                        Some(warmed),
                    ));
                }
                let changed = std::cell::Cell::new(false);
                // A routed request's close is held as any routed act is
                // (M5 5.5), never for the switch's bound, which its caller
                // may not wait for.
                let left = match routed {
                    true => hold_now(),
                    false => settings.switch.saturating_sub(switch.elapsed()),
                };
                let acted = holding(left, || {
                    store.act(account, "", &key, key.as_bytes(), &mut |book, head| {
                        if let Some(warmed) = &warmed {
                            let last = book.entries.last().map(|entry| entry.entry_id.as_str());
                            if last != Some(warmed.last_entry.as_str()) {
                                changed.set(true);
                                return Err(StoreError::Precondition {
                                    field: "account_id",
                                    words: format!(
                                        "account {account} changed since its copy was compared"
                                    ),
                                });
                            }
                        }
                        close(book, head, ctx, target, &request.reason)
                            .map(|made| crate::service::decided(made, Vec::new()))
                    })
                });
                match acted {
                    Err(_) if changed.get() && switch.elapsed() < settings.switch => continue,
                    Err(_) if changed.get() => return Err(timed_out()),
                    Err(StoreError::Held(_)) if !routed => return Err(timed_out()),
                    other => break other?,
                }
            };
            found.here = true;
            let entry = match acted {
                crate::store::Acted::Committed(decided) => {
                    crate::service::announce(bus, &decided, None, None);
                    decided.entry
                }
                // Closed by this same request, delivered twice at once, since
                // the journal was read: it goes on from that close.
                crate::store::Acted::Duplicate(_) => for_others(|| store.journal(account))?
                    .into_iter()
                    .rev()
                    .find(|entry| entry.idempotency_key == key)
                    .ok_or_else(|| {
                        StoreError::Unavailable("the move's close is not read back".into())
                    })?,
            };
            let closed = crate::journal::moved_of(&entry).ok_or_else(|| {
                StoreError::Unavailable("the move's close carries no move".into())
            })?;
            found.moved = Some(closed.clone());
            meridian_changes::moves::points::reached("book.account.closed", account)
                .map_err(StoreError::Unavailable)?;
            closed
        }
    };
    // The open, in the new partition: its writer's to make where another
    // group writes it.
    let key = open_key(account, &closed.from_partition, closed.closing_sequence);
    // Its row switched in the ownership record first, by the source's
    // writer, after the close (DL 2026-12-20, 4e option B; M2 4.2's last
    // paragraph): never for a close opened already -- a re-sent request
    // after the account moved on and back would move the record's row
    // again; opened since this read the journal, the record refuses it.
    // The close is made, so no wait from here on ends by the request's
    // deadline (CTO batch 1228e, 7 a).
    let opened_already = journal.iter().any(|entry| entry.idempotency_key == key);
    for_others(|| {
        if !opened_already {
            let (from, to) = (&closed.from_partition, &closed.to_partition);
            found.switched = store.switch_account(account, from, to, read)?;
        }
        // A member stopped between the switch and the open leaves the record
        // naming the target, not opened there (M2 4.2 step 5): a test stops
        // it here.
        meridian_changes::moves::points::reached("book.account.switched", account)
            .map_err(StoreError::Unavailable)
    })?;
    // The open is its own entry, not the request's: the close carries the
    // request's message ID, and the book holds a message once (its unique
    // book_entry_message). Within one database the open under the same ID
    // was refused "duplicate key ... book_entry_message" (CI 43621875619
    // and 43631481777). The open is kept once by its own key.
    let opening = Context {
        message_id: String::new(),
        ..ctx.clone()
    };
    let mut opens = |book: &Book, head: u64| {
        open(book, head, &opening, &closed).map(|made| crate::service::decided(made, Vec::new()))
    };
    let acted = for_others(|| store.act(account, "", &key, key.as_bytes(), &mut opens));
    let acted = match acted {
        // Delivered to this writer, addressed or on `any`, which closed
        // or switched it: nothing hands it on (M5 5.3), so its new partition's writer is asked for the open
        // here, the lane of the refused act let go: in what its caller's
        // time leaves.
        Err(StoreError::NotOwned { partition, group })
            if (found.here || found.switched) && meridian_bus::routing::asked::delivered() =>
        {
            match opened_by_its_writer(bus, store, (&partition, group), ctx, request) {
                Some(opened) => return Ok(opened),
                None => return Err(StoreError::NotOwned { partition, group }),
            }
        }
        other => other?,
    };
    let opened = match acted {
        crate::store::Acted::Committed(decided) => {
            crate::service::announce(bus, &decided, None, None);
            crate::journal::moved_of(&decided.entry)
        }
        crate::store::Acted::Duplicate(_) => for_others(|| store.journal(account))?
            .iter()
            .rev()
            .find(|entry| entry.idempotency_key == key)
            .and_then(crate::journal::moved_of),
    }
    .ok_or_else(|| StoreError::Unavailable("the move's open is not read back".into()))?;
    // Where it crossed databases, the one it left lets go of what it
    // projected of it (step 3d; section 6.4).
    for_others(|| {
        settle(store, account);
        // Its record in `control`, now where this writer holds it; the
        // control partition's writer journals it otherwise, from the open.
        record(bus, store, &opened);
    });
    Ok(opened)
}

/// [`crate::store::Store::settle_move`], after an open that stands: what
/// stops it never makes the move one that failed. What was not let go is
/// left to the sweep's next pass ([`finish_opens`]), or to the same request
/// sent again.
fn settle(store: &dyn crate::store::Store, account: &str) {
    if let Err(failed) = store.settle_move(account) {
        tracing::warn!(account, %failed, "an account's move is not settled yet: it is open where it went");
    }
}

/// The move's own record in the book's `control` partition, the book's own
/// act, idempotent by the move: where this member writes `control`.
pub fn record(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    moved: &meridian_domain::v1::AccountMoved,
) {
    let owed = crate::control::Owed {
        key: control_key(moved),
        kind: ACCOUNT_MOVED,
        body: prost::Message::encode_to_vec(moved),
        reason: format!(
            "account {} moved from {} to {}: {}",
            moved.account_id, moved.from_partition, moved.to_partition, moved.reason
        ),
    };
    if let Err(failed) = crate::control::journal_one(bus, store, &owed) {
        tracing::debug!(%failed, "the account's move is journalled in control by its writer");
    }
}

/// The databases asked for the open of `moved`, a close, before the sweep
/// makes it: those the record places the close's two partitions in now. An
/// open is in the chain of the partition it opened in, and moves with it.
/// Every one where the record is not wired, or places neither or only one.
fn asked_for_its_open<'a>(
    databases: &'a [std::sync::Arc<crate::postgres::PostgresStore>],
    moved: &meridian_domain::v1::AccountMoved,
) -> Result<Vec<&'a std::sync::Arc<crate::postgres::PostgresStore>>> {
    let Some(asks) = databases.first() else {
        return Ok(Vec::new());
    };
    let mut placed = std::collections::BTreeSet::new();
    for partition in [&moved.from_partition, &moved.to_partition] {
        match asks.database_in_record(partition)? {
            Some(there) => placed.insert(there as usize),
            None => return Ok(databases.iter().collect()),
        };
    }
    Ok(placed.iter().filter_map(|d| databases.get(*d)).collect())
}

/// Every account move closed and never opened, its open made (step 3d;
/// section 6.8): the control group's sweep, over every database of the
/// book, for a close committed before `before_ns` -- its member stopped,
/// or the open's answer lost, between the two. Through `store`, which hands
/// each open to its partition's writer. Says how many were opened. One
/// opened in another database, the account's row still where it closed, is
/// settled: its let-go failed.
pub fn finish_opens(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    databases: &[std::sync::Arc<crate::postgres::PostgresStore>],
    before_ns: i64,
) -> usize {
    opens_finished(bus, store, databases, before_ns, &mut Silent::default())
}

/// [`finish_opens`] in a sweep whose asks of the record are `silent`'s: none
/// once it does not answer, each close after left to the next sweep.
pub(crate) fn opens_finished(
    bus: &meridian_bus::Bus,
    store: &dyn crate::store::Store,
    databases: &[std::sync::Arc<crate::postgres::PostgresStore>],
    before_ns: i64,
    silent: &mut Silent,
) -> usize {
    let mut opened = 0;
    for database in databases {
        if silent.record {
            break;
        }
        let closes = match database.closes_without_opens(before_ns) {
            Ok(closes) => closes,
            Err(failed) => {
                tracing::warn!(%failed, "the account moves owed an open were not read");
                continue;
            }
        };
        for close in closes {
            if silent.record {
                break;
            }
            let Some(moved) = crate::journal::moved_of(&close) else {
                continue;
            };
            let key = open_key(
                &moved.account_id,
                &moved.from_partition,
                moved.closing_sequence,
            );
            let places = || asked_for_its_open(databases, &moved);
            let asked = match silent.ask_by_record(places) {
                Ok(asked) => asked,
                Err(failed) => {
                    tracing::warn!(
                        account_id = moved.account_id,
                        %failed,
                        "whether an account's move is opened was not read"
                    );
                    continue;
                }
            };
            let elsewhere = asked
                .iter()
                .any(|other| other.holds_entry(&moved.account_id, &key).unwrap_or(true));
            if elsewhere {
                match database.account_row_asked(&moved.account_id) {
                    Ok(Some(_)) => settle(store, &moved.account_id),
                    Ok(None) => {}
                    Err(failed) => tracing::warn!(
                        account_id = moved.account_id,
                        %failed,
                        "whether an account moved out is let go was not read"
                    ),
                }
                continue;
            }
            // Dated as the service dates a command it receives: the open's
            // entry and change carry its time, never 0 (decisions/031 rule
            // 3; re-review R1).
            let now = meridian_changes::now_ns();
            let ctx = Context {
                acting_for: moved.moved_by.clone(),
                received_at_ns: now,
                committed_at_ns: now,
                ..Default::default()
            };
            let request = meridian_domain::v1::MoveAccountRequest {
                account_id: moved.account_id.clone(),
                target_partition: moved.to_partition.clone(),
                reason: moved.reason.clone(),
                idempotency_key: String::new(),
            };
            let open = || match finish_move(bus, store, &ctx, &request) {
                // The partition it was refused for another group's, its new
                // one or, not switched yet, the one it closed in: asked of
                // that group's writer. The sweep answers no request, so nothing hands it
                // on for it (CI 43662032539: such an open stayed owed, and
                // the account unwritable).
                Err(StoreError::NotOwned { partition, group }) => {
                    let by = meridian_bus::Stamp {
                        acting_for_subject: moved.moved_by.clone(),
                        ..Default::default()
                    };
                    ask_for_the_open(bus, store, (&partition, group), &request, &by, None)
                        .map(|_| ())
                        .map_err(StoreError::Unavailable)
                }
                other => other.map(|_| ()),
            };
            match silent.ask_by_record(open) {
                Ok(()) => {
                    opened += 1;
                    tracing::info!(
                        account_id = moved.account_id,
                        to = moved.to_partition,
                        "an account's move closed and never opened is opened"
                    );
                }
                Err(failed) => tracing::warn!(
                    account_id = moved.account_id,
                    %failed,
                    "an account's move closed and never opened is not opened yet"
                ),
            }
        }
    }
    opened
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// v32 item 15 (M3 4.3: "no wall clock is compared after receipt"): what
    /// is left for an answer is read of this member's own deadline, never of
    /// a time the asker's clock names.
    #[test]
    fn what_is_left_to_answer_is_counted_on_this_members_own_deadline() {
        let clock = std::sync::Arc::new(meridian_clock::ManualClock::at(1_000));
        let backend = std::sync::Arc::new(meridian_bus::MemoryBackend::new());
        let bus = meridian_bus::Bus::single("bor-1", backend, clock);
        let left = |ends| meridian_bus::read_after::within_deadline(ends, || left_to_answer(&bus));
        let second = Duration::from_secs(1);
        let named = left(Some(std::time::Instant::now() + second));
        assert!(named <= second - Duration::from_millis(250), "{named:?}");
        assert!(named > Duration::ZERO);
        // None known: the bus's default wait, less the way back.
        assert_eq!(left(None), Duration::from_millis(4_750));
    }

    /// The hold it began with is past the drain: its caller would be told
    /// nothing (M5 5.5).
    #[test]
    fn an_act_held_as_a_drain_begins_is_answered_before_the_drain_ends() {
        let ends = std::time::Instant::now() + Duration::from_secs(1);
        let answered = holding(Duration::from_secs(5), || {
            meridian_changes::moves::draining(Some(ends));
            Err::<(), _>(StoreError::Held("its move is under way".into()))
        });
        meridian_changes::moves::draining(None);
        assert!(matches!(answered, Err(StoreError::Held(_))), "{answered:?}");
        assert!(std::time::Instant::now() < ends);
    }

    /// An act held while its account moves is tried again until the open,
    /// never refused inside the hold; past it, refused OVERLOADED with a
    /// retry-after (section 6.8).
    #[test]
    fn a_held_act_waits_for_the_open_and_past_the_hold_is_overloaded() {
        let mut tries = 0;
        let acted = holding(Duration::from_secs(5), || {
            tries += 1;
            if tries < 3 {
                Err(StoreError::Held("moving".into()))
            } else {
                Ok(tries)
            }
        });
        assert_eq!(acted.unwrap(), 3);
        let started = std::time::Instant::now();
        let held = holding(Duration::from_millis(60), || -> Result<()> {
            Err(StoreError::Held("account ACC-1 is moving to P1".into()))
        })
        .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(1));
        let said = held.on_the_bus();
        assert_eq!(
            meridian_bus::refusal_retry_after(&said),
            Some(HELD_RETRY_SECONDS),
            "{said}"
        );
        assert!(
            said.contains(&(meridian_pb::v1::RefusalReason::Overloaded as i32).to_string()),
            "{said}"
        );
        // Addressed to an owner value, UNAVAILABLE (M5 5.5); a move
        // refused for load stays OVERLOADED.
        let routed = meridian_bus::routing::asked::Asked::new("g0", &[]);
        meridian_bus::routing::asked::within(routed, || {
            let said = held.on_the_bus();
            let status = meridian_bus::read_refusal_status(&said).map(|(status, _, _)| status);
            assert_eq!(status, Some(meridian_bus::RefusalStatus::Unavailable));
            assert_eq!(
                meridian_bus::refusal_retry_after(&said),
                Some(HELD_RETRY_SECONDS)
            );
            let load = StoreError::Overloaded("its target's lag".into()).on_the_bus();
            assert_eq!(
                meridian_bus::read_refusal(&load).map(|(reason, _)| reason),
                Some(meridian_pb::v1::RefusalReason::Overloaded as i32),
                "{load}"
            );
        });
        // Anything else is answered at once.
        let mut once = 0;
        let refused = holding(Duration::from_secs(5), || -> Result<()> {
            once += 1;
            Err(StoreError::Invalid("no".into()))
        });
        assert!(refused.is_err() && once == 1);
        assert_eq!(hold(), Duration::from_secs(HOLD_SECONDS));
    }
}
