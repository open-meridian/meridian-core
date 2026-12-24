//! A row the record does not name, open beside the open one it does (M2
//! 4.2, Crashes; I8): a move's source whose let-go a failover lost, let go
//! again by the sweep, or a mismatch, held and named. The rule is the
//! stores' one ([`back_open::stray_of`]); no such row is ever opened.

use meridian_changes::back_open::{self, Stray};

use super::owed::row_held;
use super::*;

/// A range's rows in two databases as a move compares them: how many, and
/// their digest, in each.
type Digests = ((i64, Vec<u8>), (i64, Vec<u8>));

impl Mover {
    /// Each row of `partition` open in another database than its `row`
    /// names, as `heads` lists each database's, let go there or held as a
    /// mismatch. Whether nothing is left against the range: not so where a
    /// database was not listed, or the one the row names is not open under
    /// it yet.
    // INTERIM(v32): a range is served at a new generation before its row is compared with every database, so a restore's lost change is found only by this look, once it is open; ended by the restore reconciling each item before it is served
    pub(super) fn strays(
        &self,
        partition: &str,
        row: &Assigned,
        heads: &[Option<BTreeMap<String, Head>>],
    ) -> Result<bool> {
        let here = row.database.unwrap_or(0) as usize;
        let (mut clear, mut mismatch) = (true, None);
        for (there, heads) in heads.iter().enumerate().filter(|(d, _)| *d != here) {
            let Some(heads) = heads else {
                clear = false;
                continue;
            };
            // At 0 it holds nothing.
            let open = |head: &&Head| !head.let_go && head.sequence > 0;
            if heads.get(partition).filter(open).is_none() {
                continue;
            }
            match self.stray(partition, row, here, there)? {
                Some(Stray::LetGo) => tracing::warn!(
                    partition,
                    database = there,
                    "a move's source open again, its let-go lost, is let go: the range is open \
                     where the record names it"
                ),
                Some(Stray::Mismatch(words)) => mismatch = Some(words),
                None => clear = false,
            }
        }
        match mismatch {
            Some(words) => Err(StoreError::Unavailable(words)),
            None => Ok(clear),
        }
    }

    /// What becomes of `partition`'s row in database `there`, decided and
    /// done under that row's lock, the record asked again first. The two
    /// databases' rows are compared before the lock is taken, however long
    /// that is: a row at or before a head does not change, and under the
    /// lock the head has to be the one they were compared at.
    fn stray(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        there: usize,
    ) -> Result<Option<Stray>> {
        let named = self.database_named(partition, Some(here as u32))?;
        let stray = &self.stores[there];
        let words = |found: Stray| match found {
            Stray::LetGo => Stray::LetGo,
            Stray::Mismatch(why) => Stray::Mismatch(meridian_changes::not_served(
                partition,
                &format!(
                    "the record names {}, where its row is open, and it is open in another: \
                     unserved until it is reconciled ({why})",
                    named.named_here()
                ),
            )),
        };
        let held_now = |store: &Arc<PostgresStore>| -> Result<Option<back_open::Held>> {
            let tip = store
                .range_tip(partition)?
                .zip(store.token_held(partition)?);
            Ok(tip.map(|(tip, token)| tip.held_in(&store.named_here(), token)))
        };
        let Some((open, its)) = held_now(named)?.zip(held_now(stray)?) else {
            return Ok(None);
        };
        let mut compared: Option<(u64, Digests)> = None;
        let found = back_open::stray_of(row, &open, &its, |at| {
            let digests = self.digests_through(partition, named, stray, at)?;
            compared = Some((at, digests.clone()));
            Ok::<_, StoreError>(digests)
        })?;
        if found.is_none() {
            return Ok(None);
        }
        let read = self.reading(partition, row)?;
        meridian_changes::moves::points::reached("lake.stray.compared", partition)
            .map_err(StoreError::Unavailable)?;
        stray.settle_stray(
            partition,
            &read,
            |its, by| {
                let again = || {
                    StoreError::Unavailable(format!(
                        "{partition}'s rows in the lake's databases changed since they were \
                         compared: asked again by the next sweep"
                    ))
                };
                let now = row_held(named, partition, by);
                let Some((tip, token)) = now.tip().zip(now.token()) else {
                    return Err(again());
                };
                let open = tip.held_in(&named.named_here(), token);
                let found = back_open::stray_of(row, &open, its, |at| {
                    let compared = compared.filter(|(then, _)| *then == at && open.rows >= at);
                    compared.map(|(_, digests)| digests).ok_or_else(again)
                })?;
                Ok(found.map(words))
            },
            |words| {
                for store in [stray, named] {
                    store.hold_owed(partition, words.to_string(), true);
                }
            },
        )
    }

    /// `partition`'s rows up to `at` in `stray`'s database and in `named`'s,
    /// from the first that both keep: each database's retention removes a
    /// range's oldest at its own time.
    fn digests_through(
        &self,
        partition: &str,
        named: &PostgresStore,
        stray: &PostgresStore,
        at: u64,
    ) -> Result<Digests> {
        let firsts = (stray.first_kept(partition)?).zip(named.first_kept(partition)?);
        let after = firsts.map_or(0, |(its, the_named)| its.max(the_named).min(at));
        // One keeps none up to there: compared whole, and never alike.
        let after = after.saturating_sub(1);
        Ok((
            stray.digest_between(partition, after, at)?,
            named.digest_between(partition, after, at)?,
        ))
    }
}
