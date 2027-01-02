//! What an account's own move reads its entries by: where the ownership
//! record places each partition now, and how far its database holds it.

use std::collections::BTreeMap;

use meridian_changes::assignment::{self, Assigned};

use super::super::PostgresStore;
use crate::store::{Result, StoreError};

impl PostgresStore {
    /// Every partition's row in the record, in one statement and past this
    /// member's map of it; none where no record is wired. One that does not
    /// answer refuses, to be asked again.
    pub(crate) fn partitions_in_record(&self) -> Result<Option<BTreeMap<String, Assigned>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let listed = placing
            .asked(|mut client| assignment::list(&mut client, "bor", None))
            .map_err(|words| {
                StoreError::RecordUnread(meridian_changes::serving::to_ask_again(format!(
                    "where the book's partitions are cannot be read: {words}"
                )))
            })?;
        let rows = listed.items.into_iter();
        Ok(Some(rows.map(|row| (row.item, row.assigned)).collect()))
    }

    /// The sequence each of `partitions`' heads is at here, asked
    /// in bounded time ([`Self::asked_or`]).
    pub(crate) fn heads_in_time(&self, partitions: &[String]) -> Result<BTreeMap<String, u64>> {
        let partitions = partitions.to_vec();
        let rows = self.asked_or(
            |why| StoreError::Unavailable(why.to_string()),
            move |tx| {
                tx.query(
                    "SELECT partition, sequence FROM book_partition_head
                      WHERE partition = ANY($1)",
                    &[&partitions],
                )
            },
        )?;
        Ok(rows
            .iter()
            .map(|row| {
                (
                    row.get(0),
                    u64::try_from(row.get::<_, i64>(1)).unwrap_or_default(),
                )
            })
            .collect())
    }
}
