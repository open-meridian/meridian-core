//! What database 0 keeps about the lake's rows -- closed-day re-checks and
//! quality assessments -- copied into the databases that hold their
//! datasets, and where those are: by the ownership record's map, wherever
//! one is wired (M2 2.3; section 5 rules 2 to 4; DL 2026-12-25 00:19, 2). A
//! silent database holds up only what the record places in it (M2 6.2).

use std::collections::{BTreeMap, BTreeSet};

use super::{Repaired, Spread};
use crate::postgres::PostgresStore;
use crate::store::{Result, Store, StoreError};

/// A page of database 0's annotations read at once by a reconcile.
const RECONCILE_PAGE: usize = 2_000;

/// Annotations by the database to hold them.
type ByDatabase<T> = BTreeMap<u32, Vec<T>>;

impl Spread {
    /// Database 0's aliases, closed-day re-checks and assessments copied
    /// into every other database that should hold them, where missing:
    /// answers what each database was missing. Run whenever a member starts
    /// and at each sweep, and after each annotation database 0 keeps, so a
    /// crash between databases is repaired. What one database's silence, or
    /// one dataset that cannot be placed, leaves uncopied keeps nothing else
    /// from being copied, and the first such failure is answered after it.
    pub fn reconcile(&self) -> Result<Vec<Repaired>> {
        let (repaired, failed) = self.reconciled()?;
        failed.map_or(Ok(repaired), Err)
    }

    /// [`Self::reconcile`]: what each database was missing and was copied,
    /// beside the first failure gone on past.
    pub(super) fn reconciled(&self) -> Result<(Vec<Repaired>, Option<StoreError>)> {
        let mut repaired = vec![Repaired::default(); self.stores.len()];
        if self.stores.len() < 2 {
            return Ok((repaired, None));
        }
        let mut first = None;
        let mut copied = |into: &mut u64, done: Result<u64>| match done {
            Ok(more) => *into += more,
            Err(failed) => first = first.take().or(Some(failed)),
        };
        let aliases = self.home().alias_rows()?;
        for (d, store) in self.stores.iter().enumerate().skip(1) {
            copied(&mut repaired[d].aliases, store.copy_aliases(&aliases));
        }
        let amendments = self.home().closed_day_amendments()?;
        for chunk in amendments.chunks(RECONCILE_PAGE) {
            let (told, untold) = self.by_database(chunk, |a| &a.dataset);
            for (d, part) in told.into_iter().filter(|(d, _)| *d != 0) {
                let done = self.database(d).copy_amendments(&part);
                copied(&mut repaired[d as usize].amendments, done);
            }
            for failed in untold.into_values() {
                copied(&mut 0, Err(failed));
            }
        }
        let assessments = self.home().assessments()?;
        for chunk in assessments.chunks(RECONCILE_PAGE) {
            let (told, untold) = self.by_database(chunk, |a| &a.dataset);
            for (d, part) in told.into_iter().filter(|(d, _)| *d != 0) {
                let done = self.database(d).copy_assessments(&part);
                copied(&mut repaired[d as usize].assessments, done);
            }
            for failed in untold.into_values() {
                copied(&mut 0, Err(failed));
            }
        }
        Ok((repaired, first))
    }

    /// The databases that hold `dataset`: where the ownership record is
    /// wired, those it names for the dataset or, once split, for its ranges,
    /// each head read there and held to the token the record routed it by,
    /// as a read's are, and refused as a read is ([`Self::standing`]). A
    /// dataset it holds no item of is its owner's home's. Where no record is
    /// wired, the one [`Self::of`] finds. A database in `silent` is not
    /// asked again, and one that does not answer joins it.
    fn holders(&self, dataset: &str, silent: &mut BTreeMap<u32, String>) -> Result<BTreeSet<u32>> {
        if self.stores.len() == 1
            || dataset == meridian_changes::CONTROL
            || self.own().record_open().is_none()
        {
            return Ok(BTreeSet::from([self.of(dataset)?]));
        }
        self.standing_one(dataset, true, |databases, answered| {
            for d in databases {
                if let Some(words) = silent.get(d) {
                    return Err(StoreError::Unavailable(words.clone()));
                }
                let rows = self.database(*d).standing_of(dataset, false);
                let rows = rows.map_err(|failed| {
                    let failed = crate::postgres::whereabouts_unread(dataset, *d, &failed);
                    silent.insert(*d, failed.to_string());
                    failed
                })?;
                answered.0.borrow_mut().extend(rows);
            }
            Ok(databases.clone())
        })
    }

    /// `items` by the databases that hold their datasets
    /// ([`Self::holders`]), each dataset asked once; and why, for each
    /// dataset whose databases cannot be told.
    // INTERIM(v32): a move copies no closed-day re-check and no quality assessment, so a range moved to another database reads its rows with the old flag until the next reconcile, and where no ownership record is wired a split dataset's go to one database alone, until v32 item 2's stage 2 copies each with its range
    fn by_database<T: Clone>(
        &self,
        items: &[T],
        dataset: impl Fn(&T) -> &String,
    ) -> (ByDatabase<T>, BTreeMap<String, StoreError>) {
        let mut silent = BTreeMap::new();
        let mut held: BTreeMap<&String, BTreeSet<u32>> = BTreeMap::new();
        let mut untold = BTreeMap::new();
        let mut told: ByDatabase<T> = BTreeMap::new();
        for item in items {
            let of = dataset(item);
            if untold.contains_key(of) {
                continue;
            }
            if !held.contains_key(of) {
                match self.holders(of, &mut silent) {
                    Ok(databases) => held.insert(of, databases),
                    Err(failed) => {
                        untold.insert(of.clone(), failed);
                        continue;
                    }
                };
            }
            for d in &held[of] {
                told.entry(*d).or_default().push(item.clone());
            }
        }
        (told, untold)
    }

    /// `items`, recorded in database 0, copied by `copy` into each
    /// database that holds a range of theirs. One not copied is said, as
    /// `what`, and the next reconcile copies it: one whose databases cannot
    /// be told keeps no other from its own.
    pub(super) fn copied_out<T: Clone>(
        &self,
        items: &[T],
        dataset: impl Fn(&T) -> &String,
        what: &str,
        copy: impl Fn(&PostgresStore, &[T]) -> Result<u64>,
    ) {
        let (told, untold) = self.by_database(items, dataset);
        for (dataset, failed) in untold {
            tracing::warn!(dataset, %failed, "{what} were not copied into their dataset's lake database; the next reconcile copies them");
        }
        for (d, part) in told.into_iter().filter(|(d, _)| *d != 0) {
            if let Err(failed) = copy(self.database(d), &part) {
                tracing::warn!(database = d, %failed, "{what} were not copied into a lake database; the next reconcile copies them");
            }
        }
    }
}
