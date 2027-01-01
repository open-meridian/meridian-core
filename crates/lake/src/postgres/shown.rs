//! What a database's heads show of a token this writer holds: the reads
//! that confirm what it keeps in memory (M2 section 5 rule 5; the bound,
//! [`meridian_changes::held`]).

use meridian_changes::held::Shown;
use meridian_changes::token::Token;

use super::{unavailable, PostgresStore};
use crate::store::Result;

impl PostgresStore {
    /// The seat's head, for [`crate::Store::head_shows`]: its group's own
    /// row in this database ([`super::look::own_row`]).
    pub(super) fn seat_head_shows(&self, held: Token) -> Result<Shown> {
        match super::look::own_row(self.groups, self.database) {
            None => {
                let control = meridian_changes::CONTROL;
                self.shown("lake_change_head WHERE partition = $3", &control, held)
            }
            Some(mine) => self.shown("lake_writer_group WHERE writer_group = $3", &mine, held),
        }
    }

    /// `range`'s own head, for [`crate::Store::range_shows`]: one a move
    /// let go never shows the token held.
    pub(super) fn range_head_shows(&self, range: &str, held: Token) -> Result<Shown> {
        self.shown(
            "lake_partition WHERE dataset = $3 AND state <> 'let-go'",
            &range,
            held,
        )
    }

    /// For [`crate::Store::standing_ranges`], a lake of one
    /// database's.
    pub(super) fn ranges_standing(&self, dataset: &str) -> Result<Vec<(String, usize)>> {
        let standing = self.standing_here(dataset)?;
        let named = standing.into_iter().map(|(range, _)| (range, 0));
        Ok(named.collect())
    }

    /// The ranges of `dataset` with a head here that no split closed, each
    /// with whether it is open.
    pub(crate) fn standing_here(&self, dataset: &str) -> Result<Vec<(String, bool)>> {
        let rows = self
            .conn()?
            .query(
                "SELECT dataset, state = 'open' FROM lake_partition \
                  WHERE (dataset = $1 OR starts_with(dataset, $1 || '/')) \
                    AND closed_at IS NULL",
                &[&dataset],
            )
            .map_err(unavailable)?;
        let named = rows.iter().map(|row| (row.get(0), row.get(1)));
        let its = named.filter(|(range, _): &(String, bool)| crate::range::is_of(range, dataset));
        Ok(its.collect())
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
