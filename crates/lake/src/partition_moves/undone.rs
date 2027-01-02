//! A range's move undone after its source let go (M2 4.2, Abort).

use super::*;

impl Mover {
    /// A move of `partition` let go and not switched, its row changed since
    /// by a take of its source's group: undone from the record, as the sweep
    /// undoes one. Left to the next sweep where that is refused.
    pub(super) fn undo_taken(&self, partition: &str, intended: &Intended) {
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

    /// A range's move, `moving` as `read`, whose source let go and which
    /// is not finished (`why`), undone after the let-go (M2 4.2, Abort):
    /// the record's abort -- open under its group, its token unchanged --
    /// then the source opened again from its own rows under that token,
    /// never from a copy. Not where its group is past the count, lowered
    /// since: the record alone, its row left let go. The group that row
    /// names is the one whose place in the write-ahead stream the range's
    /// writes wait at, and an open under a group nobody writes for would
    /// give the range to the group the count places it in, past them. Its
    /// open is owed then, and made by the next sweep. Nor where the source
    /// let its latest versions go, back at an earlier stay's row by a
    /// failover: the record alone too. Whether it is open.
    pub(super) fn undo_let_go(
        &self,
        partition: &str,
        reading: &AsRead,
        item: &Item,
        why: &str,
    ) -> Result<bool> {
        let (_, seated) = self.record.as_ref().expect("moves through the record");
        let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
        let read = reading.row();
        if read.moving_to.map(|(_, database)| database) == read.database {
            // No other side is fenced, so nothing asked this under a lock: a
            // row another holds locked is waited for as a read's is.
            crate::postgres::at_look("lake.look.undo", partition)
                .map_err(StoreError::Unavailable)?;
            reading.still().map_err(StoreError::Unavailable)?;
        }
        let abort = Change::Abort { read: read.clone() };
        self.set(item, &abort, &mover).map_err(not_set)?;
        tracing::info!(
            partition,
            from = read.writer_group,
            why,
            "a range's move its mover stopped in after its source let go is undone from the record"
        );
        if read.writer_group >= self.groups.count() {
            return Ok(false);
        }
        let here = self.database_named(partition, read.database)?;
        self.reopen(partition, &reading.aborted(), &|_, by| {
            Self::latest_kept(partition, here, by)
        })
        .map(|()| true)
    }

    /// Why `partition`'s move is undone and not finished where `source` let
    /// its latest versions go, back at an earlier stay's row by a failover,
    /// and `to` does not hold the range whole: a copy from there brings
    /// none, nor has an open within its database. Asked under no lock,
    /// however long the look takes.
    // INTERIM(v33): a source is asked for a range's latest versions once, before the copy of a move finished from the record, and before the intent of one on from a group past the count; a failover of it between that look and the move's switch, back to a row an earlier stay left, is not seen, so the range can be opened with its every row and without their latest versions, its latest reads short; ended by a range's latest versions made again from its rows
    pub(super) fn undone_without_latest(
        partition: &str,
        source: &PostgresStore,
        to: &PostgresStore,
    ) -> Result<Option<&'static str>> {
        let left = Self::latest_in_neither(partition, source, to)?;
        Ok(left.map(|_| "its source let its latest versions go"))
    }

    /// `partition`'s row let go in the database its `row` names, opened
    /// again there from that database's own rows under the row's token,
    /// named its group (M2 4.2, Abort: the source reopened under its
    /// unchanged token); refused as fenced where the row is held at a token
    /// above it. A target's row let go elsewhere at the same head, naming
    /// another group, then names this group again, so its database never
    /// answers the range (as a lost commit's).
    ///
    /// Only where `settled`, asked under its lock with the record, has
    /// nothing against it: what another database holds of it.
    pub(super) fn reopen(
        &self,
        partition: &str,
        read: &AsRead,
        settled: &dyn Fn(&RangeTip, meridian_clock::Deadline) -> Result<()>,
    ) -> Result<()> {
        let row = read.row();
        let here = self.database_named(partition, row.database)?;
        let epoch =
            here.reopen_settled(partition, row.writer_group, row.token, Some(read), settled)?;
        let closing = here.range_tip(partition)?.map_or(0, |tip| tip.head);
        self.groups.assign(partition, Some(row.writer_group));
        for there in self.stores.iter().filter(|there| !Arc::ptr_eq(there, here)) {
            let pointed = there
                .range_tip(partition)
                .ok()
                .flatten()
                .is_some_and(|tip| {
                    tip.let_go && tip.head == closing && tip.writer_group != Some(row.writer_group)
                });
            if pointed {
                if let Err(failed) =
                    there.point_moved_in(here, partition, closing, row.writer_group, Some(read))
                {
                    tracing::warn!(
                        partition,
                        %failed,
                        "a target's row let go by an undone move still names the target"
                    );
                }
            }
        }
        tracing::info!(
            partition,
            group = row.writer_group,
            epoch,
            "a range let go by a move that did not switch is open again, from its own rows"
        );
        Ok(())
    }
}
