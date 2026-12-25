//! An account's partition in the record (M2 2.2, 2.5, 4.5): the calls of
//! `ownership_seed_accounts`, `ownership_place_account` and
//! `ownership_account_now` (configuration migration 0041), and
//! `ownership_account_last_change` and `ownership_move_account` (0048).
//!
//! The record's `account` row is the index of where an account lives: its
//! partition, fixed at its first placement and changed only by its move.
//! The journals' close and open entries are the source it is seeded and
//! rebuilt from. It is read on a member's cache miss only, never per act;
//! only the book's login writes it (M2 2.1, A12).

use std::sync::Arc;

use crate::as_read::{Asks, OpenRecord};
use crate::assignment::{Mover, NotSet};
use crate::changed::{changed, Came};
use crate::generation::said;

/// Every refusal of the accounts' seed begins with this.
pub const SEED_REFUSED: &str = "account seed refused:";

/// Every refusal of a first placement begins with this.
pub const PLACEMENT_REFUSED: &str = "account placement refused:";

/// Every refusal of an account's move begins with this.
pub const MOVE_REFUSED: &str = "account move refused:";

/// The cause of a first placement's change row (M2 4.5): the one cause
/// that places an account again where its partition's database holds no
/// row of it ([`Recorded::placed_first`]).
pub const FIRST_PLACEMENT: &str = "first-placement";

/// Seed the accounts' rows from the book's journals (M2 2.5): each
/// `(account, partition)` the partition its open entry names. Set-based,
/// one call a batch. An account the record places already keeps its row,
/// and one the journals place elsewhere is answered as a difference (4.5:
/// the record's row wins); one named in two partitions is refused by name,
/// and nothing is written. One in a partition the record holds no book
/// item for is the check's to refuse ([`crate::seat::check_seed`]), once
/// every database has seeded. Answers how many rows it made, each with its
/// change row, marked backfilled with no valid time ([`seed_valid_from`]
/// gives each one), and the differences.
pub fn seed(client: &mut postgres::Client, placed: &[(String, String)]) -> Result<Seeded, String> {
    let placed: Vec<Placed> = placed
        .iter()
        .map(|(account, partition)| Placed {
            account: account.clone(),
            partition: partition.clone(),
            valid_from_ns: None,
        })
        .collect();
    seed_valid_from(client, &placed)
}

/// An account's place as the journals keep it: its partition, and the
/// time of its open entry there -- its first entry where it never moved --
/// none where the journals keep none (a move closed and not yet opened).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placed {
    pub account: String,
    pub partition: String,
    pub valid_from_ns: Option<i64>,
}

/// What an accounts' seed did: how many rows it made, and, for each account
/// the record places already in another partition than the journals do,
/// the difference, for the migrate to report: the record's row is kept (M2
/// 4.5: the record's row wins).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Seeded {
    pub made: u64,
    pub differences: Vec<String>,
}

/// [`seed`], each account's change row marked backfilled with its open
/// entry's time as its valid time (M2 2.4, T14).
pub fn seed_valid_from(client: &mut postgres::Client, placed: &[Placed]) -> Result<Seeded, String> {
    let accounts: Vec<&str> = placed.iter().map(|one| one.account.as_str()).collect();
    let partitions: Vec<&str> = placed.iter().map(|one| one.partition.as_str()).collect();
    let valid: Vec<Option<i64>> = placed.iter().map(|one| one.valid_from_ns).collect();
    client
        .query_one(
            "SELECT made, differs FROM ownership_seed_accounts($1, $2, $3)",
            &[&accounts, &partitions, &valid],
        )
        .and_then(|row| {
            Ok(Seeded {
                made: u64::try_from(row.try_get::<_, i64>(0)?).unwrap_or_default(),
                differences: row.try_get(1)?,
            })
        })
        .map_err(|failed| match failed.as_db_error() {
            Some(db) if db.message().starts_with(SEED_REFUSED) => db.message().to_string(),
            _ => format!(
                "the seed of {} accounts' rows (SELECT ownership_seed_accounts): {}",
                placed.len(),
                said(&failed)
            ),
        })
}

/// Place `account` in `partition` for the first time (M2 4.5): its row
/// and its change row, the record of the placement. The row is unique: an
/// account placed already answers the partition it was placed in, and
/// nothing is written. Answers the account's partition.
pub fn place(
    client: &mut postgres::Client,
    account: &str,
    partition: &str,
) -> Result<String, String> {
    #[cfg(feature = "scratch")]
    crate::scratch::read_only::writes(client);
    client
        .query_one(
            "SELECT ownership_place_account($1, $2)",
            &[&account, &partition],
        )
        .and_then(|row| row.try_get::<_, String>(0))
        .map_err(|failed| match failed.as_db_error() {
            Some(db) if db.message().starts_with(PLACEMENT_REFUSED) => db.message().to_string(),
            _ => crate::seat::silent_where_cancelled(format!(
                "the first placement of account {account} (SELECT ownership_place_account): {}",
                said(&failed)
            )),
        })
}

/// `account`'s partition, as the record holds it; none where it was never
/// placed: the read on a member's cache miss (M2 4.5).
pub fn now(client: &mut postgres::Client, account: &str) -> Result<Option<String>, String> {
    Ok(recorded(client, account)?.map(|held| held.partition))
}

/// An account's row in the record as a miss reads it ([`recorded`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
    /// The partition the record holds it in.
    pub partition: String,
    /// The cause of its newest change row; none where the record keeps
    /// none.
    pub cause: Option<String>,
    /// The database the record's item row names for that partition (M2
    /// 2.3); none where it holds no book item of it, or names none.
    pub database: Option<u32>,
}

impl Recorded {
    /// Whether its newest change is its first placement: where its
    /// partition's database holds no row of it, it is placed there again
    /// (DL 2026-12-20, rows part 5 item 4, Q1). Any other cause, or none,
    /// is a move's or a seed's, and only the book's own open makes that
    /// row.
    pub fn placed_first(&self) -> bool {
        self.cause.as_deref() == Some(FIRST_PLACEMENT)
    }
}

/// `account`'s row in the record, with the cause of its newest change row
/// and its partition's database, in one statement (M2 4.5; DL 2026-12-20,
/// rows part 5 item 4, Q1); none where it was never placed: the read on a
/// member's cache miss, never per act.
pub fn recorded(client: &mut postgres::Client, account: &str) -> Result<Option<Recorded>, String> {
    client
        .query_one(
            "SELECT partition, cause, database FROM ownership_account_now($1)",
            &[&account],
        )
        .and_then(|row| {
            Ok(row
                .try_get::<_, Option<String>>(0)?
                .map(|partition| Recorded {
                    partition,
                    cause: row.get(1),
                    database: row
                        .get::<_, Option<i32>>(2)
                        .and_then(|d| u32::try_from(d).ok()),
                }))
        })
        .map_err(|failed| {
            crate::seat::silent_where_cancelled(format!(
                "the read of account {account}'s partition (SELECT ownership_account_now): {}",
                said(&failed)
            ))
        })
}

/// The sequence of `account`'s newest change row; none where the record
/// keeps none. Its row holds no token, and every write of it writes one
/// change row under its lock: an account whose newest change is as it was
/// read has not moved since, there and back even (M2 4.5; DL 2026-12-25,
/// "CTO batch 1225v", 1). What [`move_to`] is given, read before the
/// account's journal.
pub fn last_change(client: &mut postgres::Client, account: &str) -> Result<Option<i64>, String> {
    client
        .query_opt(
            "SELECT sequence FROM ownership_account_last_change($1)",
            &[&account],
        )
        .and_then(|row| row.map(|row| row.try_get(0)).transpose())
        .map_err(|failed| {
            crate::seat::silent_where_cancelled(format!(
                "the read of account {account}'s newest change (SELECT \
                 ownership_account_last_change): {}",
                said(&failed)
            ))
        })
}

/// The partition the record holds each of `accounts` in, in one read; one
/// never placed is not among them.
pub fn among(
    client: &mut impl postgres::GenericClient,
    accounts: &[String],
) -> Result<std::collections::BTreeMap<String, String>, String> {
    client
        .query(
            "SELECT named.account_id, held.partition
               FROM unnest($1::text[]) AS named (account_id),
                    LATERAL ownership_account_now(named.account_id) AS held
              WHERE held.partition IS NOT NULL",
            &[&accounts],
        )
        .map(|rows| rows.iter().map(|row| (row.get(0), row.get(1))).collect())
        .map_err(|failed| {
            format!(
                "the read of the accounts' partitions (SELECT ownership_account_now): {}",
                said(&failed)
            )
        })
}

/// `account`'s row moved from partition `from` to `to` (M2 4.2's last
/// paragraph, 4.5; DL 2026-12-20, 4e option B): one compare-and-set, made
/// after the account's close in `from` and before its open in `to`, won
/// only by `holder`, the record's current holder of the seat of the writer
/// group `from` is in, at the token it holds it under, under the book's
/// login, and only while the account's newest change is `read`
/// ([`last_change`]), read before the journal its close was found in: one
/// asked for late, its account moved on and back, is refused. On a session `open` makes, in the time a change has
/// ([`crate::changed`]), counted by `asks`; an answer not known is read back
/// on another, the lost session ended first (M2 2.3). It has three ends:
/// - made, the row naming `to`: answers it;
/// - [`NotSet::Refused`], known not made: the account's newest change is
///   `read` still, whoever holds the seat now;
/// - [`NotSet::Failed`], not known: a later change, the row not in `to`:
///   this move made and the account moved on, or another's alone.
pub fn move_to(
    asks: &Asks,
    open: &Arc<OpenRecord>,
    account: &str,
    from: &str,
    to: &str,
    holder: &Mover,
    read: Option<i64>,
) -> Result<String, NotSet> {
    let (generation, epoch) = holder
        .seat
        .stored()
        .map_err(|odd| NotSet::Refused(format!("{MOVE_REFUSED} the holder's token {odd}")))?;
    let owned = [account, from, to].map(String::from);
    let ([account, _, to], by) = (owned.clone(), holder.holder.clone());
    let calls = move |client: &mut postgres::Client| {
        let [account, from, to] = owned;
        moves(
            client,
            [&account, &from, &to],
            (&by, generation, epoch),
            read,
        )
    };
    changed(asks, open, calls, move |client, words| {
        if last_change(client, &account)? == read {
            return Ok(Err(NotSet::Refused(format!(
                "{MOVE_REFUSED} not made: its answer was lost ({words}), and the read-back finds \
                 account {account} not changed since this move read it"
            ))));
        }
        if let Some(held) = now(client, &account)?.filter(|held| *held == to) {
            return Ok(Ok(held));
        }
        Ok(Err(NotSet::Failed(format!(
            "{words}; not known whether it landed: account {account} was changed since this move \
             read it, and is not in {to}"
        ))))
    })
}

/// The one call of [`move_to`].
fn moves(
    client: &mut postgres::Client,
    [account, from, to]: [&str; 3],
    (by, generation, epoch): (&str, i32, i64),
    read: Option<i64>,
) -> Result<Came<String>, NotSet> {
    use postgres::error::SqlState;
    let called = format!("the move of account {account}'s row (SELECT ownership_move_account)");
    let answered = client.query_one(
        "SELECT ownership_move_account($1, $2, $3, $4, $5, $6, $7)",
        &[&account, &from, &to, &by, &generation, &epoch, &read],
    );
    let failed = match answered.and_then(|row| row.try_get(0)) {
        Ok(moved) => return Ok(Came::To(moved)),
        Err(failed) => failed,
    };
    match failed.as_db_error() {
        Some(db)
            if db.code() == &SqlState::RAISE_EXCEPTION
                && db.message().starts_with(MOVE_REFUSED) =>
        {
            Err(NotSet::Refused(db.message().to_string()))
        }
        Some(db)
            if db.code() == &SqlState::INSUFFICIENT_PRIVILEGE
                || db.code() == &SqlState::UNDEFINED_FUNCTION =>
        {
            Err(NotSet::Failed(format!(
                "{called}: not made (configuration migration 0048, and the login's right to call \
                 it): {}",
                db.message()
            )))
        }
        _ => Ok(Came::NotKnown(format!("{called}: {}", said(&failed)))),
    }
}
