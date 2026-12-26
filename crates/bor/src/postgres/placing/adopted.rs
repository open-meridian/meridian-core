//! An account this database holds a row of and the record none: placed
//! before the record's seed and never written, so the seed, which reads the
//! journals, left it out.

use super::*;

impl PostgresStore {
    /// This database's own row of `account_id`: within a bound where another
    /// database could be the silent one.
    pub(super) fn own_row(&self, account_id: &str) -> Result<Option<String>> {
        if self.other_databases().is_empty() {
            self.account_row(account_id)
        } else {
            self.account_row_asked(account_id)
        }
    }

    /// Whether `account_id`, which the record holds no row of, needs
    /// placing: it does where this database holds none either. One it holds
    /// is the account's, written in the record before anything is acted on
    /// by it, so another group's member finds it there and never places it
    /// first by its key, elsewhere where the partition count or its owner
    /// label changed since. Placed elsewhere meanwhile, it is asked again,
    /// and the record's row decides.
    pub(crate) fn placement_needed_or_recorded(&self, account_id: &str) -> Result<bool> {
        if self.partitions < 2 || self.placement_cached(account_id).is_some() {
            return Ok(false);
        }
        let Some(here) = self.own_row(account_id)? else {
            return Ok(true);
        };
        let recorded = self.placed_in_record(account_id, &here)?;
        if recorded != here {
            return Err(StoreError::NotPlaced(format!(
                "account {account_id} was placed in {recorded} as it was asked: ask again"
            )));
        }
        self.place(account_id, &here);
        Ok(false)
    }
}
