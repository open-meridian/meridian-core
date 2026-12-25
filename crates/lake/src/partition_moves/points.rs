//! The take-back points left beside a range whose move is over (spec 6.1):
//! its mover stopped between the target's open and the delete of the point
//! that open used, or the move was undone after its source let go. Left, a
//! point holds the write-ahead stream's age bound for good
//! ([`crate::write_ahead::lowest_place`]), so the sweep ends it.

use super::*;

impl Mover {
    /// Each database's points, in the order of the stores: none of one that
    /// does not answer, or did not already, in `silent`, whose points are
    /// ended by a later sweep.
    pub(super) fn points_kept(&self, silent: &Silent) -> Vec<Vec<(String, String)>> {
        let kept = self.stores.iter().enumerate().map(|(d, store)| {
            if silent.contains(&d) {
                return Vec::new();
            }
            store.points_kept().unwrap_or_else(|failed| {
                tracing::debug!(%failed, "a lake database's take-back points were not read");
                Vec::new()
            })
        });
        kept.collect()
    }

    /// The points among `points` for `partition`, its row `row` the record
    /// holds `open`, ended: each under the lock of the range's row beside it
    /// and on the record's word, and only where the range's row in the
    /// database the record names is open there, read after both. That open
    /// took its group's place back in the commit that made it, or was the
    /// undone move's source's, which takes nothing back. Anything else, a
    /// database that does not answer among it, and the point stays.
    pub(super) fn end_points(
        &self,
        partition: &str,
        row: &Assigned,
        points: &[Vec<(String, String)>],
    ) {
        for (store, kept) in self.stores.iter().zip(points) {
            for (key, _) in kept.iter().filter(|(_, of)| of == partition) {
                let ended = self.reading(partition, row).and_then(|read| {
                    store.end_point(partition, key, Some(&read), &|by| {
                        self.opened(partition, row, by)
                    })
                });
                if let Err(failed) = ended {
                    tracing::info!(partition, %failed, "a take-back point left beside its range stays");
                }
            }
        }
    }

    /// Whether `partition`'s row in the database its open `row` names is
    /// open there as the record says: its group, its token, and no shorter
    /// than its last move's close. No other database is asked, and one not
    /// answered by `by` says nothing.
    fn opened(
        &self,
        partition: &str,
        row: &Assigned,
        by: meridian_clock::Deadline,
    ) -> Result<bool> {
        let here = self.database_named(partition, row.database)?;
        let held = owed::row_held(here, partition, by);
        Ok(held.token() == Some(row.token)
            && held.tip().is_some_and(|tip| {
                !tip.let_go
                    && tip.writer_group == Some(row.writer_group)
                    && row.closed_sequence.is_none_or(|closed| tip.head >= closed)
            }))
    }
}
