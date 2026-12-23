//! What a move of a partition between databases copied into one it is not
//! written in, let go there (M2 4.2, Abort): by the ownership record's word
//! for where the partition is, never by the copy's own head -- a target
//! never written holds an open one, made with its database (DL 2026-12-22,
//! "rows PR 1b session 3's traces", ruling 3).

use meridian_changes::assignment;

use super::{Item, Mover, PostgresStore, Result};
use crate::store::StoreError;

/// Where a partition's accounts are held whole, as the record says it.
enum Written {
    /// No record is wired: the heads alone say it.
    Unwired,
    /// Not to be told now: its row `moving`, or none, or its item held
    /// unserved until it is reconciled (M2 4.7).
    Untold,
    /// Its row open, naming this database.
    In(usize),
}

impl Mover {
    /// The database `partition`'s row in the record is open in, asked by the
    /// mover holding its seat.
    fn written_in(&self, partition: &str) -> Result<Written> {
        let Some((open, seated)) = &self.record else {
            return Ok(Written::Unwired);
        };
        Self::seated(seated).map_err(StoreError::Unavailable)?;
        let mut client = open()
            .map_err(|failed| StoreError::Unavailable(meridian_changes::seat::silent(&failed)))?;
        let item = Item {
            store: "bor".into(),
            item: partition.to_string(),
        };
        let row = assignment::now(&mut client, &item).map_err(StoreError::Unavailable)?;
        let named = row
            .filter(|row| row.moving_to.is_none())
            .and_then(|row| row.database)
            .map(|d| d as usize)
            .filter(|d| {
                self.stores
                    .get(*d)
                    .is_some_and(|store| store.serves(partition).is_ok())
            });
        Ok(named.map_or(Written::Untold, Written::In))
    }

    /// `partition`'s accounts let go in every database but the one the
    /// record's open row names: what a move copied there before an abort
    /// (the review's M4), or left behind before its source forgot them
    /// (C5). Says how many accounts. Under the one-at-a-time lock: no move
    /// of this mover's copies into a database while they go.
    pub(super) fn let_go_copies(&self, partition: &str) -> Result<usize> {
        let _alone = self.one.lock().expect("moves poisoned");
        let written = match self.written_in(partition)? {
            Written::Unwired => return self.let_go_by_heads(partition),
            Written::Untold => return Ok(0),
            Written::In(written) => written,
        };
        let mut gone = 0;
        for (d, store) in self.stores.iter().enumerate() {
            if d != written {
                gone += store.forget_partition(partition, &self.stores[written])?;
            }
        }
        Ok(gone)
    }

    /// What an aborted move from `source` copied into `to` of `partition`'s
    /// accounts let go there, its caller holding the one-at-a-time lock;
    /// left to the sweep where the record does not say yet where the
    /// partition is (the review's M4, C5).
    pub(super) fn let_go_aborted(
        &self,
        source: &PostgresStore,
        to: &PostgresStore,
        partition: &str,
    ) {
        let let_go = self
            .written_in(partition)
            .and_then(|written| match written {
                Written::Unwired if self.is_written(to, partition) => Ok(0),
                Written::Unwired => to.forget_partition(partition, source),
                Written::Untold => Ok(0),
                Written::In(d) if std::ptr::eq(self.stores[d].as_ref(), to) => Ok(0),
                Written::In(d) => to.forget_partition(partition, &self.stores[d]),
            });
        if let Err(failed) = let_go {
            tracing::warn!(partition, %failed, "an aborted move's copies are let go on the sweep");
        }
    }

    /// Whether `to`'s head of `partition` is open and names its owner: all
    /// that says it is written there where no record is wired.
    fn is_written(&self, to: &PostgresStore, partition: &str) -> bool {
        to.tip(partition).ok().flatten().is_some_and(|tip| {
            !tip.let_go && tip.writer_group == Some(self.owner_now(partition).unwrap_or(u32::MAX))
        })
    }

    /// [`Self::let_go_copies`] where no record is wired: in each database
    /// whose head of the partition is a move's pointer, once its owner's
    /// home has opened it.
    fn let_go_by_heads(&self, partition: &str) -> Result<usize> {
        let owner = self.owner_now(partition)?;
        let home = meridian_changes::databases::of_group(owner, self.stores.len() as u32) as usize;
        let opened = self.stores[home]
            .tip(partition)?
            .filter(|tip| !tip.let_go)
            .map(|tip| tip.head);
        let Some(opened) = opened else {
            return Ok(0);
        };
        let mut gone = 0;
        for (d, store) in self.stores.iter().enumerate() {
            if d == home {
                continue;
            }
            let pointer = store
                .tip(partition)?
                .is_some_and(|tip| tip.let_go && tip.head <= opened);
            if pointer {
                gone += store.forget_partition(partition, &self.stores[home])?;
            }
        }
        Ok(gone)
    }
}
