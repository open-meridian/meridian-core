//! What a database's heads show of a token this writer holds: the reads
//! that confirm what it keeps in memory (M2 section 5 rule 5; the bound,
//! [`meridian_changes::held`]).

use meridian_changes::held::Shown;
use meridian_changes::token::Token;

use super::{unavailable, PostgresStore, CONTROL_PARTITION};
use crate::store::Result;

impl PostgresStore {
    /// The seat's head, for [`crate::Store::head_shows`].
    pub(super) fn seat_head_shows(&self, held: Token) -> Result<Shown> {
        // Neither row is one a move lets go. The control head is group 0's
        // own row in every database, and a take raises it in each (3.3).
        if self.groups.several() && !self.groups.holds_control() {
            // A group past the first: its own row's (step 3d).
            let mine = self.groups.mine() as i32;
            self.shown("book_writer_group WHERE writer_group = $3", &mine, held)
        } else {
            self.partition_head_shows(CONTROL_PARTITION, held)
        }
    }

    /// `partition`'s own head, for [`crate::Store::partition_shows`]: one a
    /// move let go never shows the token held.
    pub(super) fn partition_head_shows(&self, partition: &str, held: Token) -> Result<Shown> {
        self.shown(
            "book_partition_head WHERE partition = $3 AND state <> 'let-go'",
            &partition,
            held,
        )
    }

    /// The whole token compared in the statement (review-b2-part1 F8), with
    /// the one row `of` names by `key`.
    fn shown(
        &self,
        of: &str,
        key: &(dyn postgres::types::ToSql + Sync),
        held: Token,
    ) -> Result<Shown> {
        // A token outside the stored range is never one held.
        let Ok((generation, epoch)) = held.stored() else {
            return Ok(Shown::Other);
        };
        let row = self
            .conn()?
            .query_opt(
                &format!(
                    "SELECT (generation, epoch) = ($1::integer, $2::bigint), \
                            (generation, epoch) > ($1::integer, $2::bigint) \
                       FROM {of}"
                ),
                &[&generation, &epoch, key],
            )
            .map_err(unavailable)?;
        Ok(row.map_or(Shown::Other, |row| {
            Shown::from_compared(row.get(0), row.get(1))
        }))
    }
}
