//! An account's partition through the ownership record (M2 4.5; DL
//! 2026-12-20, "CONSENSUS: rows 4d L9 ... and 4e", option B): the record is
//! the index. A first placement is the record's `account` row and its
//! `AccountPlaced` record, written under the book's login before the
//! book's own `book_account` row; the row is unique, so a second first
//! placement answers the first's partition. A member that has not seen an
//! account reads the record's row on its cache miss only, never per act. A silent control database stops
//! first placements, naming it (T12). Where no record is wired -- a sole
//! writer, which takes no seat -- nothing is placed or read here.

use std::sync::Arc;

use meridian_changes::assignment::Seated;
use meridian_changes::seat::silent;

use super::*;
use crate::partition_moves::OpenRecord;

/// The ownership record a writer places and looks up its accounts
/// through, and its own seat in it as held at each ask.
pub(super) struct Placing {
    open: Arc<OpenRecord>,
    #[allow(dead_code)]
    seated: Arc<Seated>,
}

impl PostgresStore {
    /// Each first placement made through the ownership record `open` makes
    /// sessions on, and each account this store has not seen looked up
    /// there (M2 4.5), this writer's seat as `seated` answers it at each
    /// ask. Set once.
    pub fn places_through_record(&self, open: Arc<OpenRecord>, seated: Arc<Seated>) {
        let _ = self.placing.set(Placing { open, seated });
    }

    /// `account_id` placed in `partition` in the record first (M2 4.5):
    /// the partition the record holds it in, the first placement's where it
    /// was placed already. `partition` itself where no record is wired. A
    /// record that does not answer refuses the placement, naming the
    /// control database (T12); nothing is placed in the book then.
    pub(crate) fn placed_in_record(&self, account_id: &str, partition: &str) -> Result<String> {
        let Some(placing) = self.placing.get() else {
            return Ok(partition.to_string());
        };
        let placed_not = |words: String| {
            StoreError::Unavailable(format!("account {account_id} cannot be placed: {words}"))
        };
        let mut client = (placing.open)().map_err(|failed| placed_not(silent(&failed)))?;
        meridian_changes::account::place(&mut client, account_id, partition).map_err(placed_not)
    }

    /// `account_id`'s row in this database's book, in `partition` (`key`
    /// its placement key): fixed at its creation, so an account placed
    /// already keeps its own. Answers its partition.
    pub(crate) fn place_first_at(
        &self,
        account_id: &str,
        key: &str,
        partition: &str,
    ) -> Result<String> {
        let mut conn = self.conn()?;
        conn.execute(
            "INSERT INTO book_account (account_id, partition, placement_key) VALUES ($1, $2, $3)
             ON CONFLICT (account_id) DO NOTHING",
            &[&account_id, &partition, &key],
        )
        .map_err(unavailable)?;
        let placed: String = conn
            .query_one(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .map_err(unavailable)?
            .get(0);
        self.place(account_id, &placed);
        Ok(placed)
    }
}
