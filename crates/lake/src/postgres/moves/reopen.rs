//! A range let go by a move that did not switch, opened again from its
//! own rows (M2 4.2, Abort); the let-go ranges the record's sweep looks
//! at; and the fence of a range's row in a move's other database (DL
//! 2026-12-19, M2 batch 1219b item 1).

use meridian_clock::Deadline;

use super::*;
use crate::postgres::heads::{Locked, NotMade};

impl PostgresStore {
    /// Range `partition`'s row here, let go by a move that was then
    /// undone, opened again from this database's own rows (M2 4.2, Abort):
    /// at the head it let go at, its rows here reaching it -- never a row
    /// behind them -- named writer group `group`'s, under `token`, the
    /// record's for the range. Never brought down: a row held at a token
    /// above `token` is refused as fenced, nothing changed (3.3, lower).
    /// Behind its last move's close, as `read` has it: held unserved by
    /// name, not opened. One transaction, `read` asked of the record again
    /// under the row's lock. Answers the epoch.
    pub fn reopen_let_go(
        &self,
        partition: &str,
        group: u32,
        token: meridian_changes::token::Token,
        read: Option<&AsRead>,
    ) -> Result<u64> {
        self.reopen_settled(partition, group, token, read, &|_, _| Ok(()))
    }

    /// [`Self::reopen_let_go`], only where `settled` has nothing against the
    /// row as it is under its lock, asked after the record and answered by
    /// the time given it: what another database holds of the range (M2 4.7
    /// step 5).
    pub(crate) fn reopen_settled(
        &self,
        partition: &str,
        group: u32,
        token: meridian_changes::token::Token,
        read: Option<&AsRead>,
        settled: &dyn Fn(&RangeTip, Deadline) -> Result<()>,
    ) -> Result<u64> {
        let database = self.database;
        let mut conn = self.pool.get().map_err(unavailable)?;
        let mut short = None;
        let epoch = transaction::write(&mut conn, unavailable, |tx| {
            let by = self
                .lock_as_read("lake.look.reopen", tx, partition, read, Some(token))?
                .by;
            let tip = range_tip_of(&mut **tx, partition)?.ok_or_else(|| {
                StoreError::Unavailable(format!(
                    "{partition} has no row in lake database {database}: nothing to reopen"
                ))
            })?;
            if !tip.let_go || tip.closed {
                return Err(StoreError::Unavailable(format!(
                    "{partition}'s row in lake database {database} is not let go by a move: \
                     nothing to reopen"
                )));
            }
            if let Some(words) = read.and_then(|read| {
                read.row()
                    .short_of_close(partition, &self.named_here(), tip.head)
            }) {
                short = Some(words.clone());
                return Err(StoreError::Unavailable(words));
            }
            // INTERIM(v32): a price range with no row of its own (a split's child, or one retention emptied) is not opened again after a move of it is undone, and every write to it is refused; mended before the release: a row that says it keeps none says its rows reach its head
            if tip.held != tip.head {
                return Err(StoreError::Unavailable(format!(
                    "{partition}'s row in lake database {database} is at sequence {} and its rows \
                     here reach {}: not reopened",
                    tip.head, tip.held
                )));
            }
            settled(&tip, by)?;
            tx.execute(
                "UPDATE lake_partition
                    SET state = 'open', writer_group = $2, epoch = $3, generation = $4
                  WHERE dataset = $1",
                &[
                    &partition,
                    &(group as i32),
                    &(token.epoch as i64),
                    &i32::try_from(token.generation).unwrap_or(i32::MAX),
                ],
            )
            .map_err(unavailable)?;
            Ok(token.epoch)
        });
        if let Some(words) = short {
            self.hold_stated(partition, words);
        }
        let epoch = epoch?;
        self.groups.assign(partition, Some(group));
        // Open again here: served by this writer (M2 4.2, Abort).
        self.serve([partition]);
        Ok(epoch)
    }

    /// What `decide` makes of `partition`'s row here, none where it has
    /// none, under that row's lock and once the record is asked again: what
    /// it reads of another database is read after both, by the time given it
    /// (M2 4.2). `then` follows while the lock is still held, and nothing is written.
    pub(crate) fn under_its_lock<T>(
        &self,
        partition: &str,
        read: &AsRead,
        decide: impl FnOnce(Option<RangeTip>, Deadline) -> Result<T>,
        then: impl FnOnce(&T),
    ) -> Result<T> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let by = self
                .lock_as_read("lake.look.owed", tx, partition, Some(read), None)?
                .by;
            let decided = decide(range_tip_of(&mut **tx, partition)?, by)?;
            // Read for longer than the lock is held, it is not held now.
            tx.batch_execute("").map_err(unavailable)?;
            then(&decided);
            // Nothing written: its end waits for no standby.
            tx.undo();
            Ok(decided)
        })
    }

    /// `partition`'s row here, let go, raised to the token of the record's
    /// row, `moving` by this mover's own intent as `read` has it, and let go
    /// still: what a take of the row's group does, where that group is past
    /// the count and nobody takes for it (M2 4.2 step 2). Under the row's
    /// lock, the record asked again; only a head whole, exactly at the row's
    /// close and below its token. Any other is left as it is.
    pub(crate) fn raise_let_go(&self, partition: &str, read: &AsRead) -> Result<()> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held = self
                .lock_as_read("lake.look.raise", tx, partition, Some(read), None)?
                .held;
            let (tip, row) = (range_tip_of(&mut **tx, partition)?, read.row());
            let whole = tip.is_some_and(|tip| {
                !tip.closed && tip.held == tip.head && row.closed_sequence == Some(tip.head)
            });
            if !whole || !held.is_some_and(|held| held.let_go && held.token < row.token) {
                tx.undo();
                return Ok(());
            }
            tx.execute(
                "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
                &[
                    &partition,
                    &i32::try_from(row.token.generation).unwrap_or(i32::MAX),
                    &(row.token.epoch as i64),
                ],
            )
            .map_err(unavailable)?;
            Ok(())
        })
    }

    /// The token `partition`'s row here is held at, none where it has none.
    pub(crate) fn token_held(
        &self,
        partition: &str,
    ) -> Result<Option<meridian_changes::token::Token>> {
        self.listed(|conn| token_of(&mut **conn, partition))
    }

    /// How this database holds each range's row, read at once.
    pub fn heads_held(&self) -> Result<std::collections::BTreeMap<String, Head>> {
        let held = self.listed(|conn| {
            conn.query(
                "SELECT dataset, state, head, generation, epoch, writer_group FROM lake_partition",
                &[],
            )
            .map_err(unavailable)
        })?;
        Ok(held
            .iter()
            .map(|row| (row.get(0), Head::of(row, 1)))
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
    /// An answer inside where the record, asked again under the row's lock,
    /// is not as `read`: why, nothing fenced.
    #[allow(clippy::type_complexity)]
    pub fn fence_head(
        &self,
        partition: &str,
        generation: u32,
        named: u32,
        read: Option<&AsRead>,
    ) -> Result<std::result::Result<Option<bool>, String>> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held = match self.lock_as_read("lake.look.fence", tx, partition, read, None) {
                Ok(Locked {
                    held: Some(held), ..
                }) => held,
                Ok(_) => {
                    tx.undo();
                    return Ok(Ok(None));
                }
                Err(NotMade::Record(words)) => {
                    tx.undo();
                    return Ok(Err(words));
                }
                Err(NotMade::Store(failed)) => return Err(failed),
            };
            let the_moves = held.writer_group == Some(named);
            if held.token.generation >= generation || (!held.let_go && !the_moves) {
                tx.undo();
                return Ok(Ok(None));
            }
            tx.execute(
                "UPDATE lake_partition SET generation = $2, epoch = 0 WHERE dataset = $1",
                &[&partition, &i32::try_from(generation).unwrap_or(i32::MAX)],
            )
            .map_err(unavailable)?;
            Ok(Ok(Some(!held.let_go)))
        })
    }

    /// Hold `item` unserved by this store's writer, with why, beside those
    /// held already ([`meridian_changes::Fence::hold_one`]). In `ha` the
    /// words say what waits with it: the group's writer goes no further in
    /// its stream than the range's first write refused.
    pub fn hold_one(&self, item: &str, why: String) {
        self.fence.hold_one(item, self.with_its_stream(why));
    }

    /// [`Self::hold_one`], for what the mover found of a range whose last
    /// move is owed, or that another database holds open
    /// ([`meridian_changes::Fence::hold_owed`]).
    pub(crate) fn hold_owed(&self, item: &str, why: String, mismatch: bool) {
        self.fence
            .hold_owed(item, self.with_its_stream(why), mismatch);
    }

    /// The words `item` is held with as a mismatch, where it is.
    pub(crate) fn mismatch(&self, item: &str) -> Option<String> {
        self.fence.mismatch(item)
    }

    /// The mover's own hold of `item` ends, and no other.
    pub(crate) fn settled(&self, item: &str) {
        self.fence.settled(item);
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

/// [`PostgresStore::token_held`], as `client` reads it.
pub(super) fn token_of(
    client: &mut impl GenericClient,
    partition: &str,
) -> Result<Option<meridian_changes::token::Token>> {
    Ok(client
        .query_opt(
            "SELECT state, head, generation, epoch, writer_group FROM lake_partition
              WHERE dataset = $1",
            &[&partition],
        )
        .map_err(unavailable)?
        .map(|row| Head::of(&row, 0).token))
}
