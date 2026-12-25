//! The one way an act on the ownership record's word reaches a range's row
//! (M2 4.2, 3.3): the row's lock, then the record's row and the actor's
//! seat as they are then, then the act. Nothing is done where either
//! changed since the act was decided, or the record does not answer in
//! time. The order in this database is the group's row, the range's row,
//! the record. The book's is the same (`meridian-bor`'s `heads`).

use meridian_clock::Deadline;

use meridian_changes::as_read::{AsRead, ANSWERS_WITHIN};
use meridian_changes::token::Token;

use super::*;

/// How long an act's transaction waits for a row's lock, and stands idle
/// holding it: above the read of the record it makes meanwhile
/// ([`meridian_changes::as_read::ANSWERS_WITHIN`]).
const ACT_BOUND: std::time::Duration = std::time::Duration::from_secs(1);

/// A range's row as an act locked it.
pub(super) struct Locked {
    /// As it is held here: none where it has no row.
    pub held: Option<Head>,
    /// When everything the act reads elsewhere under the lock is answered
    /// by, the record's read counted: below [`ACT_BOUND`] together.
    pub by: Deadline,
}

/// Why an act on a range's row is not made.
pub(super) enum NotMade {
    /// This database, or the token its row is held at.
    Store(StoreError),
    /// The record: changed since it was read, or silent.
    Record(String),
}

impl From<StoreError> for NotMade {
    fn from(failed: StoreError) -> Self {
        Self::Store(failed)
    }
}

impl From<NotMade> for StoreError {
    fn from(not: NotMade) -> Self {
        match not {
            NotMade::Store(failed) => failed,
            NotMade::Record(words) => Self::Unavailable(words),
        }
    }
}

/// A test's stop at `act`'s look at the record, by its name in the table of
/// them (`moves/closes/looks.rs` in the lake's tests), before it takes a
/// lock for it. Compiled out of a release build.
pub(crate) fn at_look(act: &str, partition: &str) -> std::result::Result<(), String> {
    if cfg!(debug_assertions) {
        return meridian_changes::moves::points::reached(act, partition);
    }
    Ok(())
}

impl PostgresStore {
    /// `partition`'s row here locked in `tx`, none where it has none, and
    /// what the act goes by asked of the record again under that lock.
    /// `read` is none only where no record is wired. `tx` stands idle no
    /// longer than [`ACT_BOUND`] from here on. An open at `under` meeting a
    /// row held above it is fenced, whatever the record says or whether it
    /// answers (M2 3.3, lower; 4.1 step 4). `tx` commits on the synchronous
    /// standby where this database has one, though the lake's batches do not
    /// (4.2 step 2). `act` names the act to a test ([`at_look`]).
    // INTERIM(v32): a move's commit whose wait for the standby was cancelled is taken as made, since no notice handler is installed to see the warning, and is lost only by a failover to a server without it, until v32 item 2's own connection driver reads it
    pub(super) fn lock_as_read(
        &self,
        act: &str,
        tx: &mut postgres::Transaction<'_>,
        partition: &str,
        read: Option<&AsRead>,
        under: Option<Token>,
    ) -> std::result::Result<Locked, NotMade> {
        at_look(act, partition).map_err(StoreError::Unavailable)?;
        tx.batch_execute(&format!(
            "SET LOCAL lock_timeout = {bound};
             SET LOCAL idle_in_transaction_session_timeout = {bound};
             SET LOCAL synchronous_commit = on",
            bound = ACT_BOUND.as_millis()
        ))
        .map_err(unavailable)?;
        let held = tx
            .query_opt(
                "SELECT state, head, generation, epoch, writer_group FROM lake_partition
                  WHERE dataset = $1 FOR UPDATE",
                &[&partition],
            )
            .map_err(unavailable)?
            .map(|row| Head::of(&row, 0));
        let by = Deadline::after(ANSWERS_WITHIN);
        if let (Some(held), Some(mine)) = (&held, under) {
            if held.token > mine {
                let head = held.token;
                return Err(StoreError::from(meridian_changes::Fenced { mine, head }).into());
            }
        }
        if let Some(read) = read {
            read.still().map_err(|changed| {
                NotMade::Record(format!(
                    "{partition}'s row in {} is left as it is: {changed}",
                    self.named_here()
                ))
            })?;
        }
        Ok(Locked { held, by })
    }

    /// The first act of a copy of `partition` into this database: its row
    /// here locked, on the record's word, before any row of it is written.
    /// A copy owed under an open row never goes over a range open here at
    /// that row's token or a later one, whole at its close. No lock is held
    /// while it copies.
    pub(crate) fn begin_copy(&self, partition: &str, read: &AsRead) -> Result<()> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held = self
                .lock_as_read("lake.look.begin-copy", tx, partition, Some(read), None)?
                .held;
            let row = read.row();
            let whole = held
                .as_ref()
                .is_some_and(|held| held.sequence >= row.closed_sequence.unwrap_or(0));
            if row.moving_to.is_none() && whole {
                self.not_open_under(held.as_ref(), partition, Some(row.token))?;
            }
            tx.undo();
            Ok(())
        })
    }

    /// What this member holds of `partition` after an act on it was refused:
    /// as its row here says now, never as the act would have left it. Let
    /// go, it is held until it opens (M2 4.2 step 5). Open, by a mover that
    /// was first, a move's hold of it ends; one for another reason stays.
    pub(crate) fn held_as_found(&self, partition: &str) {
        let Ok(Some(tip)) = self.range_tip(partition) else {
            return;
        };
        let moving =
            meridian_changes::not_served(partition, meridian_changes::moves::OPENED_NOT_YET);
        match self.fence.serves(partition) {
            Ok(()) if tip.let_go => self.hold_moving(partition),
            Err(_) if !tip.let_go => self
                .fence
                .serve_held_for(&BTreeMap::from([(partition.to_string(), moving)])),
            _ => {}
        }
    }
}
