//! What memory answers of a dataset, held to each of its ranges' own heads
//! beside the seat's (M2 section 5 rule 5; DL 2026-12-27, "CONSENSUS
//! 1227y.1"): a move lets one range go on the mover's own connection, and
//! neither the seat's head nor a commit in another range says so.
//!
//! - **The ranges** are the dataset's as its first key is loaded, each with
//!   the token it was held at then ([`Items`]). Every key held of it is
//!   loaded after, so one confirmation of a range speaks for them all.
//! - **Every one of them** is to be confirmed: which range a key's rows are
//!   in, a key with none in particular, memory does not know.
//! - **A dataset never written** has none, and is the record's to answer. A
//!   commit in a range they lack, or in another store database, drops the
//!   dataset, to be loaded again with it.

use std::collections::BTreeSet;
use std::sync::Arc;

use meridian_changes::held::items::{Items, Says, Sent, Under};

use super::taken::partition_of;
use super::{Came, HotStore};
use crate::store::{Recorded, Store};

/// A dataset's ranges, each with what its rows are held under.
pub(super) type Ranges = Arc<Vec<(String, Under)>>;

/// The ranges of the seat's member, over its store.
pub(super) fn items_of(seat: &Arc<meridian_changes::held::Seat>, store: &Arc<dyn Store>) -> Items {
    let (held, head) = (Arc::clone(store), Arc::clone(store));
    Items::new(
        Arc::clone(seat),
        move |range, database| held.range_token(range, database),
        move |range, database, token| {
            head.range_shows(range, database, token)
                .map_err(|failed| failed.to_string())
        },
    )
}

impl HotStore {
    /// How many reads of a range's head its answers were confirmed or let
    /// go by, past the bound.
    pub fn range_head_reads(&self) -> u64 {
        self.ranges.get().map_or(0, Items::head_reads)
    }

    /// `dataset`'s ranges now, each under the token held for it: before a
    /// key of it is loaded. None where they could not be read; empty where
    /// this layer is held to no bound.
    // INTERIM(v33): a dataset held in memory whose range another process moved home between two databases of its writer group, this member told nothing, is answered by the store alone from a lease's duration on, right and never from memory, until this member's next commit in it or its eviction: each ask costs a head read and a store read; ended by dropping a dataset the record answers from none of the databases its ranges are held in
    pub(super) fn ranges_now(&self, dataset: &str) -> Option<Ranges> {
        let Some(items) = self.ranges.get() else {
            return Some(Ranges::default());
        };
        let ranges = self.inner.standing_ranges(dataset).ok()?;
        let sent = items.sending(ranges.iter().map(|(range, _)| range.as_str()));
        let under = |(range, database): (String, usize)| {
            let under = items.under(&sent, &range, &BTreeSet::from([database]));
            (range, under)
        };
        Some(Arc::new(ranges.into_iter().map(under).collect()))
    }

    /// Taken before a commit to `datasets` is sent: what it confirms of the
    /// ranges memory holds of them.
    pub(super) fn sent(&self, datasets: &[&str]) -> Option<Sent> {
        let items = self.ranges.get()?;
        let layer = self.layer();
        let held = datasets.iter().filter_map(|of| layer.taken.ranges(of));
        let held: Vec<Ranges> = held.collect();
        drop(layer);
        let ranges = held.iter().flat_map(|ranges| ranges.iter());
        Some(items.sending(ranges.map(|(range, _)| range.as_str())))
    }

    /// `parts`, one commit's to `dataset`, confirm their ranges among
    /// `ranges`, those held of it. False where one is in none of them: the
    /// dataset is to be dropped from memory.
    pub(super) fn confirms(
        &self,
        dataset: &str,
        parts: &[&Recorded],
        came: &Came,
        ranges: Option<Ranges>,
    ) -> bool {
        let (Some(items), Some(ranges)) = (self.ranges.get(), ranges) else {
            return true;
        };
        let written = parts
            .iter()
            .flat_map(|done| (0..done.rows.len()).map(|at| partition_of(dataset, done, at)));
        let written: BTreeSet<&str> = written.collect();
        for partition in written {
            let mut its = ranges.iter().filter(|(range, _)| range == partition);
            if !its.any(|(_, under)| came.from.is_empty() || under.is_within(&came.from)) {
                return false;
            }
            // Over several, which of them admitted it is not said here.
            if let Some(sent) = came.sent.as_ref().filter(|_| came.from.len() < 2) {
                items.confirmed(sent, partition, &came.from);
            }
        }
        true
    }

    /// Whether every range of the datasets `came` names was confirmed within
    /// the bound, its head read where it was not. What memory holds of a
    /// dataset another writes a range of is dropped first.
    pub(super) fn ranges_answer(&self, came: &Came) -> bool {
        let Some(items) = self.ranges.get() else {
            return true;
        };
        for (dataset, ranges) in &came.ranges {
            for (range, under) in ranges.iter() {
                match items.answers(range, under) {
                    Says::Memory => {}
                    // Under a later token, what is held is from before it.
                    Says::Record if items.held_under(range, under) => return false,
                    Says::Record | Says::DropItem => {
                        self.evict_dataset(dataset);
                        return false;
                    }
                    Says::DropSeat => {
                        self.evict_all();
                        return false;
                    }
                }
            }
        }
        came.ranges.iter().all(|(_, ranges)| !ranges.is_empty())
    }

    /// Whether every window [`Self::ranges_answer`] and the seat's bound
    /// found still holds: compared last, no read after it.
    pub(super) fn windows_hold(&self, came: &Came) -> bool {
        let (Some(items), Some(seat)) = (self.ranges.get(), self.bound.get()) else {
            return true;
        };
        let mut ranges = came.ranges.iter().flat_map(|(_, ranges)| ranges.iter());
        seat.within_for(&came.from) && ranges.all(|(range, under)| items.stands(range, under))
    }
}
