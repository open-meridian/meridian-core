//! A member's take of its group's seat over the book's several databases
//! (M2 4.1 step 2): which it raises, those that did not answer, and those
//! raised again.

use std::sync::Arc;

use super::Spread;
use crate::postgres::PostgresStore;
use crate::store::{Result, Store, StoreError};

impl Spread {
    /// Every database's store but this member's own.
    pub(super) fn away(&self) -> impl Iterator<Item = &Arc<PostgresStore>> {
        let own = self.own();
        self.stores
            .iter()
            .filter(move |store| !Arc::ptr_eq(store, own))
    }

    /// The databases past this member's own where its group holds a
    /// partition further on than at home: the database count was raised and
    /// they are not moved home yet (step 3d; ruled 2026-11-14). Its group's
    /// epoch is adopted, or taken over, in each, as at home, so a writer of
    /// its group before is fenced there too.
    pub(super) fn ahead_away(&self) -> Result<Vec<&Arc<PostgresStore>>> {
        let mut away = Vec::new();
        for store in self.away() {
            if self.ahead_in(store)? {
                away.push(store);
            }
        }
        Ok(away)
    }

    /// The take's databases that did not answer its raise, raised again
    /// (M2 4.1 step 2, E3): each that answers now has its items served by
    /// every database's writer. Whether one answered. Refused where the
    /// raise is (a newer take: [`StoreError::Fenced`]).
    pub(super) fn raise_again(&self) -> Result<bool> {
        let Some((by, silent)) = self.unraised.take() else {
            return Ok(false);
        };
        let mut answered = false;
        for d in silent {
            match self.database(d).raise_held(&by) {
                Ok(false) => {}
                Ok(true) => {
                    let items = self.unraised.answered(&by, d);
                    for store in &self.stores {
                        store.serve_held_for(&items);
                    }
                    answered = true;
                }
                Err(StoreError::Unavailable(_)) => {}
                Err(other) => return Err(other),
            }
        }
        Ok(answered)
    }

    /// Whether `store`, not home, holds one of this member's group's
    /// partitions further on than home does ([`Self::ahead_away`]).
    pub(super) fn ahead_in(&self, store: &Arc<PostgresStore>) -> Result<bool> {
        let own = self.own();
        {
            let ahead = (0..self.partition_count())
                .map(crate::store::partition_named)
                .filter(|partition| self.groups.owns(partition))
                .try_fold(false, |ahead, partition| -> Result<bool> {
                    if ahead {
                        return Ok(true);
                    }
                    let there = store.tip(&partition)?;
                    // A head a move let go is never written there.
                    let named_mine = there.as_ref().is_some_and(|tip| {
                        !tip.let_go
                            && tip
                                .writer_group
                                .is_none_or(|group| group == self.groups.mine())
                    });
                    let head_there = there.map_or(0, |tip| tip.head);
                    let head_home = own.tip(&partition)?.map_or(0, |tip| tip.head);
                    Ok(named_mine && head_there > head_home)
                })?;
            Ok(ahead)
        }
    }

    /// The member's take, raised in each of its databases it reaches
    /// ([`Store::take_over`]). Answers the epoch.
    pub(super) fn raise_all(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        // One transaction per database, in parallel (M2 4.1 step 2): home;
        // each database the record names for one of the group's items, its
        // items raised there and only there. A take not answered with its
        // items (no seat through the record) raises too where a head of
        // its group is ahead of home (step 3d); one answered with them is
        // never held up by a database the record names for none (E3).
        // In whatever order they answer, M2 section 5 rule 5's bound holds:
        // each held item is gated on the bound of each database it came
        // from as well as on its member's own
        // ([`meridian_changes::held::Seat::answers_for`]), so a deposed
        // writer answers none from memory past one lease duration after the
        // raise at the item's database.
        let own = self.own().database_number();
        let named = by.databases();
        let by_record = !by.items.is_empty();
        let every: Vec<u32> = (0..self.count()).collect();
        let mut epoch = None;
        let mut refused = None;
        let mut raised = std::collections::BTreeSet::new();
        let mut silent = std::collections::BTreeMap::new();
        for (d, answered) in meridian_changes::databases::in_parallel(&every, |d| {
            let store = self.database(d);
            // Held with no identity until raised there, and where it is not
            // raised, until a look does: nothing the writer commits there
            // passes before (M2 3.3, 4.6).
            store.hold_taken(by);
            if d != own && !named.contains(&d) && (by_record || !self.ahead_in(store)?) {
                return Ok(None);
            }
            store.take_over(by).map(Some)
        }) {
            if matches!(answered, Ok(Some(_))) {
                raised.insert(d);
            }
            match answered {
                Ok(token) if d == own => epoch = token,
                Ok(_) => {}
                // Another of the group's databases silent at the raise
                // (E3; T11; 6.2): the member serves the others' items, and
                // refuses each of its items by name until it answers.
                Err(StoreError::Unavailable(why)) if d != own => {
                    silent.insert(d, meridian_changes::databases::not_raised("book", d, &why));
                }
                // Home silent: the seat is not served from a database its
                // member does not reach (4.1.1(a)); refused, naming it.
                Err(StoreError::Unavailable(why)) => {
                    refused.get_or_insert(StoreError::Unavailable(
                        meridian_changes::databases::not_raised("book", d, &why),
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
                    meridian_changes::databases::not_raised("book", own, "no answer"),
                ))
            }
        };
        if !silent.is_empty() {
            tracing::warn!(
                databases = ?silent.keys().collect::<Vec<_>>(),
                "a book database was not raised by the takeover: its items are refused by name \
                 until it is, and the others' are served"
            );
        }
        let unserved = self.unraised.keep(by, silent);
        for (d, store) in self.stores.iter().enumerate() {
            // A database this take was raised in holds its own items its
            // raise passed by: the silent ones' beside them. In another, a
            // take before this one's holds are replaced.
            if raised.contains(&(d as u32)) && by.token.is_some() {
                for (item, why) in &unserved {
                    store.hold_one(item, why.clone());
                }
            } else {
                store.hold_unserved(unserved.clone());
            }
        }
        Ok(epoch)
    }
}
