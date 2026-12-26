//! What of a store's items the ownership record places in a database its
//! member does not run (M2 section 5; DL 2026-12-23, "A store of one
//! database asks the record too"): the store's databases were lowered, or
//! its release rolled back, with items left in one past the count. Each is
//! refused by name, on reads and writes, until the count is raised again;
//! everything else is served.
//!
//! The record is listed once, then followed ([`crate::feed`]), so a read
//! or a write asks no database: where nothing is out of reach, it looks at
//! an empty map.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::feed::Follower;

/// A member's items out of reach, by the record as last followed.
pub struct Reach {
    store: &'static str,
    followed: Mutex<Option<Follower>>,
    /// Each item the record places past the count, with its database: none
    /// until the record was read once.
    out: RwLock<Option<Arc<Out>>>,
}

/// The items out of reach, each with the database the record names.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Out {
    store: &'static str,
    items: BTreeMap<String, u32>,
}

impl Reach {
    /// Of `store`'s items, as the record names it: `lake` or `bor`.
    pub const fn new(store: &'static str) -> Self {
        Self {
            store,
            followed: Mutex::new(None),
            out: RwLock::new(None),
        }
    }

    /// The items out of reach as last read, or as `open`'s record says now
    /// where it was never read. A record that does not answer then is
    /// refused, never taken for one that names nothing out of reach.
    pub fn out<C: postgres::GenericClient>(
        &self,
        open: impl FnOnce() -> Result<C, String>,
        databases: u32,
    ) -> Result<Arc<Out>, String> {
        match self.known() {
            Some(out) => Ok(out),
            None => self.look(&mut open()?, databases),
        }
    }

    /// The items out of reach as last read; none where the record was never
    /// read. What a write asks: with the control database silent, an item
    /// begun here is written on (M2 6.1, T12), and one not begun here asks
    /// the record itself.
    pub fn known(&self) -> Option<Arc<Out>> {
        self.out
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The record followed to its last change by a member of `databases`
    /// databases, and what is out of its reach now: said in its log where
    /// that changed, once, with how many. On a failure what was held stays.
    pub fn look(
        &self,
        client: &mut impl postgres::GenericClient,
        databases: u32,
    ) -> Result<Arc<Out>, String> {
        // Not held while the record is asked: one that never answers would
        // hold every look behind this one.
        let followed = || self.followed.lock().unwrap_or_else(PoisonError::into_inner);
        let held = followed().clone();
        let now = Follower::now(held, client, self.store)?;
        let mut followed = followed();
        let items: BTreeMap<String, u32> = now
            .kept(&mut followed)
            .items()
            .iter()
            .filter_map(|held| {
                let database = held.assigned.database.filter(|d| *d >= databases)?;
                Some((held.item.clone(), database))
            })
            .collect();
        let now = Arc::new(Out {
            store: self.store,
            items,
        });
        let before = self
            .out
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(Arc::clone(&now));
        if before.as_deref() != Some(&*now) {
            now.say(before.is_some_and(|before| !before.items.is_empty()));
        }
        Ok(now)
    }
}

impl Out {
    /// Whether nothing is: every item is in a database the member runs.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// How many are out of reach.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Why `item` is refused, where it is out of reach.
    pub fn refuses(&self, item: &str) -> Option<String> {
        self.items
            .get(item)
            .map(|database| out_of_reach(self.store, item, *database))
    }

    /// Why a read over the items `of` names is refused: the first of them
    /// out of reach, and how many are.
    pub fn refuses_among(&self, of: impl Fn(&str) -> bool) -> Option<String> {
        let mut out = self.items.iter().filter(|(item, _)| of(item));
        let (item, database) = out.next()?;
        let why = out_of_reach(self.store, item, *database);
        Some(match out.count() {
            0 => why,
            more => format!("{why}; {more} more are out of reach too"),
        })
    }

    fn say(&self, was_short: bool) {
        match self.items.iter().next() {
            Some((item, database)) => tracing::warn!(
                store = self.store,
                items = self.items.len(),
                first = item,
                database,
                "items are in a database this member does not run: each is refused by name until \
                 the store's databases are raised again"
            ),
            None if was_short => tracing::info!(
                store = self.store,
                "every item is in a database this member runs again"
            ),
            None => {}
        }
    }
}

/// Why `item` of `store` is refused where the ownership record places it in
/// `database`, which the member does not run, and the way back.
pub fn out_of_reach(store: &str, item: &str, database: u32) -> String {
    format!(
        "{item} is in database {database} by the ownership record, and this member runs no such \
         database: the count was lowered while {item} was there, and nothing of it is lost. Next: \
         set {store}.databases to {} or more again, with the writer groups it had, then ask again",
        database + 1
    )
}
