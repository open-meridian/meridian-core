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
    /// The sequence the range's last move closed at: a source that holds
    /// less is not let go ([`Switched::Short`]).
    pub closed: Option<u64>,
}

impl Switching<'_> {
    /// Whether a source held at `closing` is short of the range's close.
    pub(super) fn short(&self, closing: u64) -> bool {
        self.closed.is_some_and(|closed| closing < closed)
    }
}

impl PostgresStore {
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
}
