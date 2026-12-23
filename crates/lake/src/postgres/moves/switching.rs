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
    /// The range's row in the record as the mover read it.
    pub read: &'a meridian_changes::assignment::Assigned,
}

impl Switching<'_> {
    /// Whether a source held at `closing` is short of the sequence the
    /// range's last move closed at: not let go ([`Switched::Short`]).
    pub(super) fn short(&self, closing: u64) -> bool {
        self.read
            .closed_sequence
            .is_some_and(|closed| closing < closed)
    }

    /// An open owed within one database: its row, held here, is not let go
    /// where it is open under the record's token or a later one, which a
    /// mover after this one opened it under.
    pub(super) fn not_opened_since(
        &self,
        client: &mut impl GenericClient,
        store: &PostgresStore,
        partition: &str,
    ) -> Result<()> {
        if self.read.moving_to.is_some() {
            return Ok(());
        }
        let row = client
            .query_opt(
                "SELECT generation, epoch, state FROM lake_partition WHERE dataset = $1",
                &[&partition],
            )
            .map_err(unavailable)?;
        store.not_open_under(row.as_ref(), partition, Some(self.read.token))
    }
}

impl PostgresStore {
    /// [`Self::point_moved_in`] for a move through the ownership record,
    /// whose row of the range, as its mover read it, holds `token`: never
    /// over a row open here under that token or a later one.
    pub(super) fn point_under(
        &self,
        from: &PostgresStore,
        partition: &str,
        closing: u64,
        group: u32,
        token: Option<meridian_changes::token::Token>,
    ) -> Result<()> {
        self.moved_in(from, partition, closing, group, true, None, token)?;
        Ok(())
    }

    /// `partition`'s row here, as `held` read it under its lock, never
    /// pointed over at `closing` where it is past that: opened and written
    /// since the copy was asked for, by a mover after this one, or let go
    /// further on by an earlier move.
    pub(super) fn not_past(
        &self,
        held: Option<&postgres::Row>,
        partition: &str,
        closing: u64,
    ) -> Result<()> {
        if held.is_none_or(|row| row.get::<_, i64>(4) <= closing as i64) {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is past sequence {closing}: not copied over",
            self.named_here()
        )))
    }

    /// `partition`'s row here, as `held` read it under its lock (generation,
    /// epoch, state), not open under `token`, the record's as the mover
    /// read it, or a later one (3.3).
    pub(super) fn not_open_under(
        &self,
        held: Option<&postgres::Row>,
        partition: &str,
        token: Option<meridian_changes::token::Token>,
    ) -> Result<()> {
        let (Some(row), Some(token)) = (held, token) else {
            return Ok(());
        };
        let at = meridian_changes::captured::stored(row.get(0), row.get(1));
        if row.get::<_, &str>(2) == meridian_changes::moves::LET_GO || at < token {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is open under {at}, and this move read {token} in the \
             ownership record: left open",
            self.named_here()
        )))
    }
}
