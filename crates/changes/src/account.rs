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
/// one call a batch. An account the record places already keeps its row;
/// one the journals place elsewhere, one named twice in two partitions and
/// one in a partition the record holds no book item for are refused by
/// name, and nothing is written. Answers how many rows it made, each with
/// its change row.
pub fn seed(client: &mut postgres::Client, placed: &[(String, String)]) -> Result<u64, String> {
    let (accounts, partitions): (Vec<&str>, Vec<&str>) = placed
        .iter()
        .map(|(account, partition)| (account.as_str(), partition.as_str()))
        .unzip();
    client
        .query_one(
            "SELECT ownership_seed_accounts($1, $2)",
            &[&accounts, &partitions],
        )
        .and_then(|row| row.try_get::<_, i64>(0))
        .map(|made| u64::try_from(made).unwrap_or_default())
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
            _ => format!(
                "the first placement of account {account} (SELECT ownership_place_account): {}",
                said(&failed)
            ),
        })
}

/// `account`'s partition, as the record holds it; none where it was never
/// placed: the read on a member's cache miss (M2 4.5).
pub fn now(client: &mut postgres::Client, account: &str) -> Result<Option<String>, String> {
    client
        .query_one("SELECT ownership_account_now($1)", &[&account])
        .and_then(|row| row.try_get::<_, Option<String>>(0))
        .map_err(|failed| {
            format!(
                "the read of account {account}'s partition (SELECT ownership_account_now): {}",
                said(&failed)
            )
        })
}
