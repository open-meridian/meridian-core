//! A row the record does not name, open beside the open one it does (M2
//! 4.2, Crashes; I8): a move's source whose let-go a failover lost, let go
//! again by the sweep, or a mismatch, held and named. The rule is the
//! stores' one ([`back_open::stray_of`]); no such row is ever opened.

use meridian_changes::back_open::{self, Stray};

use meridian_changes::token::Token;

use super::owed::{read_by, row_held};
use super::*;

/// A range's rows in two databases as a move compares them: how many, and
/// their digest, in each.
type Digests = ((i64, Vec<u8>), (i64, Vec<u8>));

/// A stray's compare with the named database's rows: no digests while it is
/// asked for and not made. Kept in the mover's memory alone: a mismatch is
/// compared again only where what it was made of changes, or the process
/// starts again.
pub(super) struct Compared {
    /// The record's row, both heads' tokens and the stray's head.
    of: (Assigned, Token, Token, u64),
    digests: Option<Digests>,
}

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
    /// databases' rows are compared before the lock is taken, and with no
    /// move waiting ([`Self::compare_strays`]), however long that is: a row
    /// at or before a head does not change, and under the lock the head has
    /// to be the one they were compared at. Refused here until they are.
    ///
    /// Where the named database's retention has removed every row up to the
    /// stray's head there is nothing left to compare: it is let go, said so,
    /// and its rows kept.
    // INTERIM(v32): the rows of a source let go uncompared, its named database keeping none as old, stay in its database until a person removes them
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
        let mut uncompared = false;
        let found = back_open::stray_of(row, &open, &its, |at| {
            uncompared = named.first_kept(partition)?.is_some_and(|first| at < first);
            if uncompared {
                return Ok(Digests::default());
            }
            let of = (row.clone(), open.token, its.token, at);
            let digests = self.known(partition, there, of)?;
            compared = Some((at, digests.clone()));
            Ok::<_, StoreError>(digests)
        })?;
        if found.is_none() {
            return Ok(None);
        }
        let read = self.reading(partition, row)?;
        meridian_changes::moves::points::reached("lake.stray.compared", partition)
            .map_err(StoreError::Unavailable)?;
        let settled = stray.settle_stray(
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
                    if uncompared {
                        let first = read_by(named, partition, by, |named, of| named.first_kept(of));
                        let below = matches!(first, Ok(Some(first)) if at < first);
                        return below.then(Digests::default).ok_or_else(again);
                    }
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
        )?;
        if let Some(Stray::LetGo) = settled {
            let mut known = self.compared.lock().expect("compares poisoned");
            known.remove(&(partition.to_string(), there));
            // Its latest versions are the sweep's to let go ([`copies`]).
            self.copied(partition);
            if uncompared {
                tracing::warn!(
                    partition,
                    database = there,
                    head = its.head,
                    "a move's source open again is let go uncompared: the database the record \
                     names keeps no row as old as its last; its rows stay"
                );
            }
        }
        Ok(settled)
    }

    /// The digests of `partition`'s stray in database `there` and of the
    /// named rows, as compared of `of`. Asked for, and refused, where they
    /// are not.
    fn known(
        &self,
        partition: &str,
        there: usize,
        of: (Assigned, Token, Token, u64),
    ) -> Result<Digests> {
        let mut known = self.compared.lock().expect("compares poisoned");
        let key = (partition.to_string(), there);
        let made = known.get(&key).filter(|made| made.of == of);
        if let Some(digests) = made.and_then(|made| made.digests.clone()) {
            return Ok(digests);
        }
        known.insert(key, Compared { of, digests: None });
        Err(StoreError::Unavailable(format!(
            "{partition}'s rows in lake database {there} are not compared yet with those of the \
             database the record names"
        )))
    }

    /// The compares asked for and not made, made: each range's name. One not
    /// made is asked for again by the next sweep.
    pub(super) fn compare_strays(&self) -> BTreeSet<String> {
        let asked: Vec<_> = (self.compared.lock().expect("compares poisoned").iter())
            .filter(|(_, compared)| compared.digests.is_none())
            .map(|(key, compared)| (key.clone(), compared.of.0.database, compared.of.3))
            .collect();
        let mut made = BTreeSet::new();
        for (key, database, at) in asked {
            let (partition, there) = &key;
            let digests = self
                .database_named(partition, database)
                .and_then(|named| self.digests_through(partition, named, &self.stores[*there], at));
            let mut known = self.compared.lock().expect("compares poisoned");
            match digests {
                Ok(digests) => {
                    if let Some(compared) = known.get_mut(&key) {
                        compared.digests = Some(digests);
                    }
                    made.insert(partition.clone());
                }
                Err(failed) => {
                    known.remove(&key);
                    tracing::warn!(
                        partition,
                        %failed,
                        "a range's rows in two databases were not compared"
                    );
                }
            }
        }
        made
    }

    /// `partition`'s rows up to `at` in `stray`'s database and in `named`'s,
    /// from the first that both keep: each database's retention removes a
    /// range's oldest at its own time. Refused, to be asked again, where one
    /// did as they were read: a digest then lacks rows the other's has.
    fn digests_through(
        &self,
        partition: &str,
        named: &PostgresStore,
        stray: &PostgresStore,
        at: u64,
    ) -> Result<Digests> {
        let kept = || {
            let its = stray.first_kept(partition)?;
            Ok::<_, StoreError>((its, named.first_kept(partition)?))
        };
        let read = kept()?;
        meridian_changes::moves::points::reached("lake.stray.kept", partition)
            .map_err(StoreError::Unavailable)?;
        let firsts = read.0.zip(read.1);
        let after = firsts.map_or(0, |(its, the_named)| its.max(the_named).min(at));
        // One keeps none up to there: compared whole, and never alike.
        let after = after.saturating_sub(1);
        let digests = (
            stray.digest_between(partition, after, at)?,
            named.digest_between(partition, after, at)?,
        );
        if kept()? != read {
            return Err(StoreError::Unavailable(format!(
                "{partition}'s oldest rows were removed as they were compared: asked again by the \
                 next sweep"
            )));
        }
        Ok(digests)
    }
}
