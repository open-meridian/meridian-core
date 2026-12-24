//! A range let go by a move that did not switch, opened again from its
//! own rows (M2 4.2, Abort); the let-go ranges the record's sweep looks
//! at; and the fence of a range's row in a move's other database (DL
//! 2026-12-19, M2 batch 1219b item 1).

use super::*;

impl PostgresStore {
    /// Range `partition`'s row here, let go by a move that was then
    /// undone, opened again from this database's own rows (M2 4.2, Abort):
    /// at the head it let go at, its rows here reaching it -- never a row
    /// behind them -- named writer group `group`'s, under `token`, the
    /// record's for the range. Never brought down: a row held at a token
    /// above `token` is refused as fenced, nothing changed (3.3, lower).
    /// One transaction. Answers the epoch.
    pub fn reopen_let_go(
        &self,
        partition: &str,
        group: u32,
        token: meridian_changes::token::Token,
    ) -> Result<u64> {
        let database = self.database;
        let tip = self.range_tip(partition)?.ok_or_else(|| {
            StoreError::Unavailable(format!(
                "{partition} has no row in lake database {database}: nothing to reopen"
            ))
        })?;
        if !tip.let_go || tip.closed {
            return Err(StoreError::Unavailable(format!(
                "{partition}'s row in lake database {database} is not let go by a move: nothing to \
                 reopen"
            )));
        }
        if tip.held != tip.head {
            return Err(StoreError::Unavailable(format!(
                "{partition}'s row in lake database {database} is at sequence {} and its rows here \
                 reach {}: not reopened",
                tip.head, tip.held
            )));
        }
        let mut conn = self.pool.get().map_err(unavailable)?;
        let epoch = transaction::write(&mut conn, unavailable, |tx| {
            let reopened = tx
                .execute(
                    "UPDATE lake_partition
                        SET state = 'open', writer_group = $2, epoch = $3, generation = $4
                      WHERE dataset = $1 AND state = 'let-go' AND head = $5
                        AND (generation, epoch) <= ($4, $3)",
                    &[
                        &partition,
                        &(group as i32),
                        &(token.epoch as i64),
                        &i32::try_from(token.generation).unwrap_or(i32::MAX),
                        &(tip.head as i64),
                    ],
                )
                .map_err(unavailable)?;
            if reopened == 1 {
                return Ok(token.epoch);
            }
            let held = tx
                .query_opt(
                    "SELECT generation, epoch FROM lake_partition WHERE dataset = $1",
                    &[&partition],
                )
                .map_err(unavailable)?
                .map(|row| meridian_changes::token::Token {
                    generation: u32::try_from(row.get::<_, i32>(0)).unwrap_or_default(),
                    epoch: row.get::<_, i64>(1) as u64,
                });
            match held {
                Some(head) if head > token => {
                    Err(meridian_changes::Fenced { mine: token, head }.into())
                }
                _ => Err(StoreError::Unavailable(format!(
                    "{partition}'s row in lake database {database} changed since it was read: not \
                     reopened"
                ))),
            }
        })?;
        self.groups.assign(partition, Some(group));
        // Open again here: served by this writer (M2 4.2, Abort).
        self.serve([partition]);
        Ok(epoch)
    }

    /// How this database holds each range's row, read at once.
    pub fn heads_held(&self) -> Result<std::collections::BTreeMap<String, Head>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, state, head, generation, epoch, writer_group FROM lake_partition",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                (
                    row.get(0),
                    Head {
                        let_go: row.get::<_, &str>(1) == meridian_changes::moves::LET_GO,
                        sequence: row.get::<_, i64>(2).max(0) as u64,
                        token: meridian_changes::captured::stored(row.get(3), row.get(4)),
                        writer_group: row.get::<_, Option<i32>>(5).map(|group| group as u32),
                    },
                )
            })
            .collect())
    }

    /// Range `partition`'s row here fenced at generation `generation`, epoch
    /// 0, in one transaction here, where it is held below that generation
    /// (DL 2026-12-19, M2 batch 1219b item 1: a move between databases
    /// finished or undone under a generation above the row's, the side that
    /// opens first fences the range's row in the other database), its state
    /// and group unchanged: a commit, open or reopen under an older token is
    /// refused after (3.3, lower). Some(false) where it was let go;
    /// Some(true) where it was open naming writer group `named` -- opened
    /// from a change the record lost: the range is named, and the opener
    /// does not open. None where nothing was fenced: no row here, one at
    /// that generation or above, or an open row naming another group, which
    /// is not the move's.
    pub fn fence_head(&self, partition: &str, generation: u32, named: u32) -> Result<Option<bool>> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        transaction::write(&mut conn, unavailable, |tx| {
            let Some(held) = tx
                .query_opt(
                    "SELECT generation, state, writer_group FROM lake_partition
                      WHERE dataset = $1 FOR UPDATE",
                    &[&partition],
                )
                .map_err(unavailable)?
            else {
                return Ok(None);
            };
            let open = held.get::<_, &str>(1) != meridian_changes::moves::LET_GO;
            let below = u32::try_from(held.get::<_, i32>(0)).unwrap_or_default() < generation;
            let the_moves = held.get::<_, Option<i32>>(2) == Some(named as i32);
            if !below || (open && !the_moves) {
                return Ok(None);
            }
            tx.execute(
                "UPDATE lake_partition SET generation = $2, epoch = 0 WHERE dataset = $1",
                &[&partition, &i32::try_from(generation).unwrap_or(i32::MAX)],
            )
            .map_err(unavailable)?;
            Ok(Some(open))
        })
    }

    /// Hold `item` unserved by this store's writer, with why, beside those
    /// held already ([`meridian_changes::Fence::hold_one`]). In `ha` the
    /// words say what waits with it: the group's writer goes no further in
    /// its stream than the range's first write refused.
    pub fn hold_one(&self, item: &str, why: String) {
        self.fence.hold_one(item, self.with_its_stream(why));
    }

    /// [`Self::hold_one`], for a reason read that may last until a person
    /// acts ([`meridian_changes::Fence::hold_stated`]).
    pub fn hold_stated(&self, item: &str, why: String) {
        self.fence.hold_stated(item, self.with_its_stream(why));
    }

    /// `why`, a hold's words, and in `ha` what waits with it.
    pub(super) fn with_its_stream(&self, why: String) -> String {
        match self.stream_identity() {
            Some(_) => format!("{why}; its writer group's write-ahead stream waits behind it"),
            None => why,
        }
    }

    /// The number of the lake database this store writes, of the
    /// deployment's databases.
    pub fn database_number(&self) -> u32 {
        self.database
    }
}
