//! A partition moved into this writer's group, opened by it from the
//! record before anything of it is answered (M2 4.2 step 5).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use meridian_changes::assignment::Assigned;
use meridian_changes::token::Token;

use super::PostgresStore;
use crate::store::{partition_named, Result, CONTROL_PARTITION};

/// The token a partition is held at here, and the one the view holds of it.
type At = (Token, Option<Token>);

/// Each partition's tokens as its head was last found open here: the head
/// is looked at again once either differs. Its lock is held through its
/// open, so askers at once open it once.
#[derive(Default)]
pub(super) struct FoundOpen(Mutex<BTreeMap<String, Arc<Mutex<Option<At>>>>>);

impl FoundOpen {
    fn of(&self, partition: &str) -> Arc<Mutex<Option<At>>> {
        let mut found = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(found.entry(partition.to_string()).or_default())
    }
}

impl PostgresStore {
    fn held_at_tokens(&self, partition: &str) -> At {
        (self.fence.token_of(partition), self.groups.token(partition))
    }

    /// `partition`'s head let go here, opened from the record where its row
    /// is this writer's to open ([`Self::open_from_record`]); else nothing.
    /// The first step of an act's or a read's hold, before the partition's
    /// lane is taken, so no other command waits on the record. Refused as
    /// the open is. A head whose database does not answer is left to the act
    /// or the read, which asks it next.
    pub(crate) fn opens_first(&self, partition: &str) -> Result<()> {
        if !self.looks_up_in_record() || partition == CONTROL_PARTITION {
            return Ok(());
        }
        let found = self.found_open.of(partition);
        let mut found = found.lock().unwrap_or_else(PoisonError::into_inner);
        if *found == Some(self.held_at_tokens(partition)) {
            return Ok(());
        }
        let open = match self.tip(partition) {
            Ok(Some(tip)) if tip.let_go => {
                self.good_on_this_timeline(partition)?
                    && self.open_from_record(partition)?.is_some()
            }
            Ok(Some(_)) => true,
            Ok(None) | Err(_) => false,
        };
        if open {
            *found = Some(self.held_at_tokens(partition));
        }
        Ok(())
    }

    /// Whether what this writer presents for `partition` was made good on the
    /// timeline its database is on now (M2 3.3). Between a take and its raise
    /// here it is not, and nothing is opened: the act is refused under the
    /// head's lock, and its look raises first.
    fn good_on_this_timeline(&self, partition: &str) -> Result<bool> {
        let Some(good_on) = self.fence.presented(partition).1 else {
            return Ok(false);
        };
        let now = format!("SELECT {}", meridian_changes::timeline::IDENTITY);
        let row = self
            .conn()?
            .query_one(&now, &[])
            .map_err(super::unavailable)?;
        Ok(row.get::<_, String>(0) == good_on)
    }

    /// Each partition the view gives this writer's group in this database,
    /// opened where it is not ([`Self::opens_first`]): the follower's.
    pub fn opens_owned(&self) {
        let here = Some(self.database_number());
        for partition in (0..self.partitions).map(partition_named) {
            if !self.groups.owns(&partition) || self.groups.database(&partition) != here {
                continue;
            }
            if let Err(failed) = self.opens_first(&partition) {
                tracing::debug!(partition, %failed, "a partition of this writer group's is not opened yet");
            }
        }
    }

    /// The record's `row` of `partition`, read just now, in this store's view.
    pub(crate) fn sees_row(&self, partition: &str, row: &Assigned) {
        self.groups.place(partition, row.writer_group, row.database);
        self.groups.hold_token(partition, Some(row.token));
    }
}
