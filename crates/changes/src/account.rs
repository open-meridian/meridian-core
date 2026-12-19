//! An account's partition in the record (M2 2.2, 2.5, 4.5): the calls of
//! `ownership_seed_accounts`, `ownership_place_account` and
//! `ownership_account_now` (configuration migration 0041).
//!
//! The record's `account` row is the index of where an account lives: its
//! partition, fixed at its first placement and changed only by its move.
//! The journals' close and open entries are the source it is seeded and
//! rebuilt from. It is read on a member's cache miss only, never per act;
//! only the book's login writes it (M2 2.1, A12).

use crate::generation::said;

/// Every refusal of the accounts' seed begins with this.
pub const SEED_REFUSED: &str = "account seed refused:";

/// Every refusal of a first placement begins with this.
pub const PLACEMENT_REFUSED: &str = "account placement refused:";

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
    client
        .query_one("SELECT ownership_account_now($1)", &[&account])
        .and_then(|row| row.try_get::<_, Option<String>>(0))
        .map_err(|failed| {
            crate::seat::silent_where_cancelled(format!(
                "the read of account {account}'s partition (SELECT ownership_account_now): {}",
                said(&failed)
            ))
        })
}
