//! What a move brings to its switch from the ownership record, and what a
//! switch never does with it: let go of a source, or point over a row,
//! that says more was held (M2 4.2 step 5; I7).

use super::*;

/// The ownership record's switch of a move (M2 4.2 step 4), as the mover
/// asks it: the item's new token, or why not. `named`, where the record
/// names the target's group and database already: the token its row holds,
/// which `switch` answers with nothing changed there.
pub struct Switching<'a> {
    pub switch:
        &'a (dyn Fn(u64) -> std::result::Result<meridian_changes::token::Token, String> + 'a),
    pub named: Option<meridian_changes::token::Token>,
    /// The range's row in the record, and the mover's seat, as it read them.
    pub read: &'a meridian_changes::as_read::AsRead,
}

impl Switching<'_> {
    /// Whether a source held at `closing` is short of the sequence the
    /// range's last move closed at: not let go ([`Switched::Short`]).
    pub(super) fn short(&self, closing: u64) -> bool {
        self.read
            .row()
            .closed_sequence
            .is_some_and(|closed| closing < closed)
    }

    /// Asked under the source's row's lock right before its let-go in `tx`:
    /// the record and the mover's seat are still as the move read them (M2
    /// 4.2 step 2), and, where an open is owed, the row is not open under
    /// the record's token or a later one, which a mover after this one
    /// opened it under. A range the record names its target for already is
    /// open at its source under that token between databases.
    pub(super) fn let_go(
        &self,
        store: &PostgresStore,
        tx: &mut postgres::Transaction<'_>,
        partition: &str,
        same: bool,
    ) -> Result<()> {
        let held = store.lock_as_read("lake.look.let-go", tx, partition, Some(self.read), None)?;
        if self.read.row().moving_to.is_some() || !(same || self.named.is_none()) {
            return Ok(());
        }
        store.not_open_under(held.as_ref(), partition, Some(self.read.row().token))
    }
}

impl PostgresStore {
    /// `partition`'s row here, as `held` read it under its lock, never
    /// pointed over at `closing` where it is past that: opened and written
    /// since the copy was asked for, by a mover after this one, or let go
    /// further on by an earlier move.
    pub(super) fn not_past(
        &self,
        held: Option<&Head>,
        partition: &str,
        closing: u64,
    ) -> Result<()> {
        if held.is_none_or(|row| row.sequence <= closing) {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is past sequence {closing}: not copied over",
            self.named_here()
        )))
    }

    /// `partition`'s row here, as `held` read it under its lock, not open under `token`, the record's as the mover
    /// read it, or a later one (3.3).
    pub(in crate::postgres) fn not_open_under(
        &self,
        held: Option<&Head>,
        partition: &str,
        token: Option<meridian_changes::token::Token>,
    ) -> Result<()> {
        let (Some(row), Some(token)) = (held, token) else {
            return Ok(());
        };
        let at = row.token;
        if row.let_go || at < token {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is open under {at}, and this move read {token} in the \
             ownership record: left open",
            self.named_here()
        )))
    }
}
