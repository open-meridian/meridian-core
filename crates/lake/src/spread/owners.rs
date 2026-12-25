//! The ownership record's map of the lake's items, as a member over several
//! databases holds it (M2 2.3, the feed: list-then-watch; section 5 rules 2
//! to 4). A read of an item the map holds takes it as it was last swapped
//! in and never waits for the record (M2 6.1; DL 2026-12-25 02:12, 3): the
//! map is followed under a lock of its own, as [`meridian_changes::reach`]
//! follows it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use meridian_changes::as_read::Asks;
use meridian_changes::assignment::Assigned;
use meridian_changes::feed::Follower;
use meridian_changes::seat::{silent, silent_where_cancelled};

use super::LAKE;
use crate::partition_moves::OpenRecord;
use crate::store::{Result, StoreError};

/// The lake's items by name, each as the record's row for it says.
#[derive(Default)]
pub(super) struct Items(BTreeMap<String, Assigned>);

impl Items {
    /// `dataset`'s items: the dataset's own and each of its ranges'.
    pub(super) fn of(&self, dataset: &str) -> Vec<(String, Assigned)> {
        self.0
            .range(dataset.to_string()..)
            .take_while(|(item, _)| item.starts_with(dataset))
            .filter(|(item, _)| crate::range::is_of(item, dataset))
            .map(|(item, assigned)| (item.clone(), assigned.clone()))
            .collect()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&String, &Assigned)> {
        self.0.iter()
    }
}

/// A cache of the record's feed. A stale one costs a read made again, never
/// an answer without a range's rows.
#[derive(Default)]
pub(super) struct Owners {
    /// The items as last followed, swapped whole: none until the record was
    /// read once.
    items: RwLock<Option<Arc<Items>>>,
    followed: Mutex<Followed>,
    /// How many looks at the record were begun, and how many ended.
    begun: AtomicU64,
    ended: AtomicU64,
    /// The looks not answered yet, counted for this map alone: a record that
    /// never answers a read's look refuses no write's.
    asks: Asks,
}

/// The follower, and what the last look answered.
#[derive(Default)]
struct Followed {
    follower: Option<Follower>,
    last: Option<std::result::Result<Arc<Items>, String>>,
}

impl Owners {
    /// The items as last followed; none where the record was never read.
    pub(super) fn held(&self) -> Option<Arc<Items>> {
        self.items
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether the items as last followed have one of `dataset`'s.
    pub(super) fn holds(&self, dataset: &str) -> bool {
        self.held()
            .is_some_and(|items| !items.of(dataset).is_empty())
    }

    /// The items as of the record's last change when this was asked, or
    /// later. One look at a time, each waited for no longer than
    /// [`Asks::in_time`] waits, whatever the record's server does. Those who
    /// ask while one is under way share the next, its failure too, and that
    /// one's failure where it fails: a record that does not answer holds
    /// none of them longer than one look. A look begun before the ask may
    /// have read before a change the asker knows of, and its items are not
    /// shared. A record that does not answer refuses, naming the control
    /// database (T12); the map held is kept as it was.
    pub(super) fn follow(&self, open: &Arc<OpenRecord>) -> Result<Arc<Items>> {
        let (begun, ended) = (&self.begun, &self.ended);
        let asked = (begun.load(Ordering::SeqCst), ended.load(Ordering::SeqCst));
        let mut followed = self.followed.lock().unwrap_or_else(PoisonError::into_inner);
        let begun_since = begun.load(Ordering::SeqCst) != asked.0;
        let ended_since = ended.load(Ordering::SeqCst) != asked.1;
        // None after a look that panicked: made again.
        let last = followed.last.take();
        let looked = match last.filter(|last| begun_since || (ended_since && last.is_err())) {
            Some(shared) => shared,
            None => {
                begun.fetch_add(1, Ordering::SeqCst);
                let looked = followed.look(&self.asks, open);
                if let Ok(items) = &looked {
                    *self.items.write().unwrap_or_else(PoisonError::into_inner) =
                        Some(Arc::clone(items));
                }
                ended.fetch_add(1, Ordering::SeqCst);
                looked
            }
        };
        followed.last = Some(looked.clone());
        looked.map_err(StoreError::Unavailable)
    }
}

impl Followed {
    /// The follower followed to the record's last change, listed where it
    /// was never read, and its items by name. The look has a copy: one given
    /// up on ends when its connection does, and holds nothing here.
    fn look(
        &mut self,
        asks: &Asks,
        open: &Arc<OpenRecord>,
    ) -> std::result::Result<Arc<Items>, String> {
        let (open, held) = (Arc::clone(open), self.follower.clone());
        let looked = asks.in_time(move || {
            let mut client = open().map_err(|failed| silent(&failed))?;
            let Some(mut follower) = held else {
                return Follower::list(&mut client, LAKE, None).map_err(silent_where_cancelled);
            };
            follower
                .follow(&mut client)
                .map_err(silent_where_cancelled)?;
            Ok(follower)
        });
        let follower = looked
            .unwrap_or_else(|unanswered| Err(silent(&unanswered)))
            .map_err(|failed| {
                format!("where the lake's ranges are could not be read: {failed}: ask again")
            })?;
        let items = follower
            .items()
            .iter()
            .map(|each| (each.item.clone(), each.assigned.clone()))
            .collect();
        self.follower = Some(follower);
        Ok(Arc::new(Items(items)))
    }
}
