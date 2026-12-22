//! A member's take of its group's seat over the lake's several databases
//! (M2 4.1 step 2): which it raises, those that did not answer, and those
//! raised again.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::Spread;
use crate::postgres::PostgresStore;
use crate::store::{Result, Store, StoreError};

impl Spread {
    /// The databases past this member's own where its group holds a range
    /// further on than at home: the database count was raised and they are
    /// not moved home yet (step 3d; ruled 2026-11-14). Its group's epoch is
    /// adopted, or taken over, in each, as at home.
    pub(super) fn ahead_away(&self) -> Result<Vec<&Arc<PostgresStore>>> {
        let own = self.own();
        let mut away = Vec::new();
        for store in &self.stores {
            if Arc::ptr_eq(store, own) {
                continue;
            }
            if self.ahead_in(store)? {
                away.push(store);
            }
        }
        Ok(away)
    }

    /// Whether `store`, not home, holds one of this member's group's ranges
    /// further on than home does ([`Self::ahead_away`]).
    fn ahead_in(&self, store: &Arc<PostgresStore>) -> Result<bool> {
        let own = self.own();
        for (range, head) in store.open_ranges_of(self.groups.mine())? {
            let home = own.range_tip(&range)?.map_or(0, |tip| tip.head);
            if head > home {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The take's databases that did not answer its raise, raised again
    /// (M2 4.1 step 2, E3): each that answers now has its datasets served by
    /// every database's writer. Whether one answered. Refused where the
    /// raise is (a newer take: [`StoreError::Fenced`]).
    pub(super) fn raise_again(&self) -> Result<bool> {
        let Some((by, silent)) = self.unraised.take() else {
            return Ok(false);
        };
        let mut answered = false;
        for d in silent {
            match self.database(d).take_over(&by) {
                Ok(_) => {
                    let items = self.unraised.answered(&by, d);
                    for store in &self.stores {
                        store.serve(items.iter().map(String::as_str));
                    }
                    answered = true;
                }
                Err(StoreError::Unavailable(_)) => {}
                Err(other) => return Err(other),
            }
        }
        Ok(answered)
    }

    /// The member's take, raised in each of its databases it reaches
    /// ([`Store::take_over`]). Answers the epoch.
    pub(super) fn raise_all(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        // One transaction per database, in parallel (M2 4.1 step 2): home;
        // each database the record names for one of the group's items, its
        // items raised there and only there. A take not answered with its
        // items (no seat through the record) raises too where a range of
        // its group is ahead of home (step 3d); one answered with them is
        // never held up by a database the record names for none (E3).
        // In whatever order they answer, M2 section 5 rule 5's bound holds:
        // each held item is gated on the bound of each database it came
        // from as well as on its member's own
        // ([`meridian_changes::held::Seat::answers_for`]), so a deposed
        // writer answers none from memory past one lease duration after the
        // raise at the item's database.
        let own = (0..self.stores.len())
            .find(|d| Arc::ptr_eq(&self.stores[*d], self.own()))
            .unwrap_or_default() as u32;
        let named = by.databases();
        let by_record = !by.items.is_empty();
        let every: Vec<u32> = (0..self.stores.len() as u32).collect();
        let mut epoch = None;
        let mut refused = None;
        let mut silent = BTreeMap::new();
        for (d, answered) in meridian_changes::databases::in_parallel(&every, |d| {
            let store = &self.stores[d as usize];
            if d != own && !named.contains(&d) && (by_record || !self.ahead_in(store)?) {
                return Ok(None);
            }
            store.take_over(by).map(Some)
        }) {
            match answered {
                Ok(raised) if d == own => epoch = raised,
                Ok(_) => {}
                // Another of the group's databases silent at the raise
                // (E3; T11; 6.2): the member serves the others' datasets,
                // and refuses each of its datasets by name until it answers.
                Err(StoreError::Unavailable(why)) if d != own => {
                    silent.insert(d, meridian_changes::databases::not_raised("lake", d, &why));
                }
                // Home silent: the seat is not served from a database its
                // member does not reach (4.1.1(a)); refused, naming it.
                Err(StoreError::Unavailable(why)) => {
                    refused.get_or_insert(StoreError::Unavailable(
                        meridian_changes::databases::not_raised("lake", d, &why),
                    ));
                }
                Err(other) => {
                    refused.get_or_insert(other);
                }
            }
        }
        let epoch = match (refused, epoch) {
            (Some(refused), _) => return Err(refused),
            (None, Some(epoch)) => epoch,
            (None, None) => {
                return Err(StoreError::Unavailable(
                    meridian_changes::databases::not_raised("lake", own, "no answer"),
                ))
            }
        };
        if !silent.is_empty() {
            tracing::warn!(
                databases = ?silent.keys().collect::<Vec<_>>(),
                "a lake database did not answer the takeover's raise: its datasets are refused \
                 by name until it answers, and the others' are served"
            );
        }
        let unserved = self.unraised.keep(by, silent);
        for store in &self.stores {
            store.hold_unserved(unserved.clone());
        }
        Ok(epoch)
    }
}
