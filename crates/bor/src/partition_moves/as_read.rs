//! What the mover's acts go by, and the lettings go of accounts it asks
//! for: each decided again under the head's lock (M2 4.2).

use super::*;
use meridian_changes::as_read::AsRead;

impl Mover {
    /// What an act of this mover's on `partition` goes by: `row`, as it read
    /// it, and the seat it holds now. None where the moves are not run
    /// through the record.
    pub(super) fn reading(&self, partition: &str, row: &Assigned) -> Result<Option<AsRead>> {
        let Some((open, seated)) = &self.record else {
            return Ok(None);
        };
        Ok(Some(AsRead::new(
            Arc::clone(open),
            Item {
                store: "bor".into(),
                item: partition.to_string(),
            },
            row.clone(),
            meridian_changes::seat::Seat {
                store: "bor".into(),
                writer_group: 0,
                writer_groups: self.groups.count(),
            },
            Self::seated(seated).map_err(StoreError::Unavailable)?,
        )))
    }

    /// `partition`'s row in the record now, as [`Self::reading`] takes it.
    fn reading_now(&self, partition: &str) -> Result<Option<AsRead>> {
        if self.record.is_none() {
            return Ok(None);
        }
        let row = self.assigned_now(partition)?.ok_or_else(|| {
            StoreError::Unavailable(format!("the record holds no row of {partition}"))
        })?;
        self.reading(partition, &row)
    }

    /// `partition`'s row in the record now, none where it has none or none
    /// is wired.
    pub(super) fn assigned_now(&self, partition: &str) -> Result<Option<Assigned>> {
        let Some((open, _)) = &self.record else {
            return Ok(None);
        };
        let item = Item {
            store: "bor".into(),
            item: partition.to_string(),
        };
        let open = Arc::clone(open);
        meridian_changes::as_read::in_time(move || {
            let mut client = open().map_err(|failed| meridian_changes::seat::silent(&failed))?;
            assignment::now(&mut client, &item)
        })
        .map_err(StoreError::Unavailable)
    }

    /// `partition`'s head in `there`, asked under its lock in another
    /// database: in the time a read of the record there has.
    fn tip_elsewhere(there: &Arc<PostgresStore>, partition: &str) -> Result<Option<Tip>> {
        let (there, of) = (Arc::clone(there), partition.to_string());
        meridian_changes::as_read::elsewhere_in_time(move || there.tip(&of))
            .map_err(StoreError::Unavailable)?
    }

    /// The words `partition` is held unserved with at `home`, the database
    /// that is to hold it whole, until it is reconciled there (M2 4.7), said
    /// where it is: it is not known to be whole there, and no copy of it
    /// elsewhere is let go. A hold of its own move's, not opened yet, says
    /// nothing against what `home` holds.
    pub(super) fn unreconciled(home: &PostgresStore, partition: &str) -> bool {
        let held = home.serves(partition).err();
        let Some(why) = held.filter(|why| !meridian_changes::moves::is_opened_not_yet(why)) else {
            return false;
        };
        tracing::warn!(
            partition,
            %why,
            "a partition is held unserved at its home: its accounts elsewhere are kept"
        );
        true
    }

    /// A move of `partition` let go and not switched, its row changed since
    /// by a take of its source's group: undone from the record, as the sweep
    /// undoes one. Left to the next sweep where that is refused.
    pub(super) fn undo_let_go(&self, partition: &str, intended: &Intended) {
        let Some(target) = intended.moving.moving_to else {
            return;
        };
        let ended = self.assigned_now(partition).and_then(|row| match row {
            Some(row) if intended.moving.only_taken_since(&row) => {
                self.finish_or_undo_one(partition, &row, target, true)
            }
            _ => Ok(None),
        });
        if let Err(failed) = ended {
            tracing::warn!(partition, %failed, "a move let go and not switched is left to the next sweep");
        }
    }

    /// The database `partition` is written in now: the one its row in the
    /// record names, its owner's home where none is named.
    pub(super) fn written_in(&self, partition: &str) -> Result<&PostgresStore> {
        let (owner, database) = self.placed_now(partition)?;
        let written = match database {
            Some(here) => self.named(partition, here as usize)?,
            None => self.database_of(owner),
        };
        Ok(written)
    }

    /// `partition`'s accounts let go in `source`, which it moved out of,
    /// where `to` has it open at least as far (4.2 step 5), and does not
    /// hold it unserved ([`Self::unreconciled`]).
    pub(super) fn let_go_moved(
        &self,
        source: &PostgresStore,
        to: &Arc<PostgresStore>,
        partition: &str,
    ) -> Result<usize> {
        let read = self.reading_now(partition)?;
        source.forget_partition(partition, read.as_ref(), &|at| {
            if Self::unreconciled(to, partition) {
                return Ok(None);
            }
            let tip = Self::tip_elsewhere(to, partition)?;
            Ok(tip
                .filter(|tip| !tip.let_go && tip.head >= at)
                .map(|_| to.as_ref()))
        })
    }

    /// `partition`'s accounts let go in each database whose head of it is
    /// a move's pointer, once its owner's home has opened it: what a move
    /// copied there before an abort (the review's M4), or left behind
    /// before its source forgot them (C5). Through the record, once that
    /// home is open under the record's token for it (M2 4.2 step 5): one
    /// open there under an older token is not known to be the one its last
    /// move opened, and the copy let go may be the only whole one. The home
    /// is read under each pointer's lock, after the record. Says how many
    /// accounts.
    pub fn let_go_copies(&self, partition: &str) -> Result<usize> {
        let owner = self.owner_now(partition)?;
        let home = meridian_changes::databases::of_group(owner, self.stores.len() as u32) as usize;
        let open_at_home = || -> Result<Option<Head>> {
            let of = partition.to_string();
            self.elsewhere(move |stores| {
                Ok(stores[home]
                    .heads_held()?
                    .remove(&of)
                    .filter(|head| !head.let_go))
            })
        };
        // Held unserved there until it is reconciled (M2 4.7), it is not
        // known to be whole there.
        if open_at_home()?.is_none() || self.stores[home].serves(partition).is_err() {
            return Ok(0);
        }
        let read = self.reading_now(partition)?;
        if read.as_ref().is_some_and(|read| {
            read.row().moving_to.is_some() || read.row().database != Some(home as u32)
        }) {
            return Ok(0);
        }
        let mut gone = 0;
        for (d, store) in self.stores.iter().enumerate() {
            if d == home || !store.tip(partition)?.is_some_and(|tip| tip.let_go) {
                continue;
            }
            gone += store.forget_partition(partition, read.as_ref(), &|at| {
                let open = open_at_home()?.filter(|open| {
                    at <= open.sequence
                        && read
                            .as_ref()
                            .is_none_or(|read| read.row().token == open.token)
                });
                Ok(open.map(|_| self.stores[home].as_ref()))
            })?;
        }
        Ok(gone)
    }

    /// What an aborted move copied into `to` of `partition`'s accounts let
    /// go there, where its head is let go (the review's M4, C5). Kept where
    /// `source` is not known to hold the partition through its last move's
    /// close, `closed`, or as far as `to` does: `to`'s may be the one whole
    /// copy. Kept too where either head was not read, the record says
    /// otherwise by now than `read`, or `source` holds it unserved
    /// ([`Self::unreconciled`]).
    pub(super) fn let_go_aborted(
        &self,
        source: &Arc<PostgresStore>,
        to: &PostgresStore,
        partition: &str,
        closed: Option<u64>,
        read: Option<&AsRead>,
    ) {
        let gone = to.forget_partition(partition, read, &|there| {
            if Self::unreconciled(source, partition) {
                return Ok(None);
            }
            let holds = Self::tip_elsewhere(source, partition)?.map(|tip| tip.head);
            let whole = holds.is_some_and(|holds| holds >= closed.unwrap_or(0).max(there));
            if !whole {
                tracing::warn!(
                    partition,
                    holds,
                    closed,
                    there,
                    "an aborted move's source holds less than its last move closed at, or than its \
                     target: the target's accounts are kept"
                );
            }
            Ok(whole.then_some(source.as_ref()))
        });
        if let Err(failed) = gone {
            tracing::warn!(partition, %failed, "an aborted move's copies are let go on the sweep");
        }
    }
}
