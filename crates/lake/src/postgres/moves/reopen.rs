//! A range let go by a move that did not switch, opened again from its
//! own rows (M2 4.2, Abort), and the let-go ranges the record's sweep
//! looks at.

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
        Ok(epoch)
    }

    /// The ranges whose row this database holds let go by a move (M2 3.3),
    /// read at once.
    pub fn let_go_ranges(&self) -> Result<std::collections::BTreeSet<String>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset FROM lake_partition WHERE state = 'let-go'",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }
}
