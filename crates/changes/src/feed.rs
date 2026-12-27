//! The ownership record's feed (M2 2.3, "the feed"): a reader lists the
//! record at watermark W, then follows the changes after W (list-then-watch).
//! The map it holds is the *owner map*, a cache: a stale one costs a refusal
//! and one more read, never a wrong write (3.3).
//!
//! Built once, here (rows plan, part 3a): part 5's timer views of the
//! record and B2's map read follow it rather than reading the record their
//! own way. A change's `sequence` is taken under the feed's one head row,
//! held to the commit, so the changes become visible in sequence order and
//! a follower reading after its watermark misses none. Each read is one
//! statement: no session state, no transaction held across a wait
//! (decisions 41, 42).

use crate::assignment::{self, ItemToken};

/// The most changes one follow reads; a follower further behind follows
/// again, or lists again.
pub const MOST: u32 = 1000;

/// One row of the feed: an owner change, as the record wrote it
/// (decisions/031).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub sequence: u64,
    /// What changed: `seat:<store>/<group>`, `assignment:<store>/<item>`,
    /// `shape:<store>`, `shard:<instance>/<shard>`, `account:<id>`,
    /// `seed:<store>` (its seed passed) or `generation`.
    pub what: String,
    pub was: Option<String>,
    pub became: String,
    pub cause: String,
}

impl Change {
    /// Whether this change can alter `store`'s owner map: its items, its
    /// seats, its shape, or the generation every token carries. An
    /// account's placement is not in the map (M5 5.1: the feed's listers
    /// never list account rows).
    pub fn touches(&self, store: &str) -> bool {
        let of = |prefix: &str| {
            self.what
                .strip_prefix(prefix)
                .is_some_and(|rest| rest == store || rest.starts_with(&format!("{store}/")))
        };
        self.what == "generation" || of("seat:") || of("assignment:") || of("shape:")
    }
}

fn said(failed: &postgres::Error) -> String {
    match failed.as_db_error() {
        Some(db) => db.message().to_string(),
        None => failed.to_string(),
    }
}

/// The changes after `after`, in sequence order, at most `most` (and at
/// most [`MOST`]), in one statement (`ownership_changes_after`).
pub fn changes_after(
    client: &mut impl postgres::GenericClient,
    after: u64,
    most: u32,
) -> Result<Vec<Change>, String> {
    const READ: &str = "the record's changes (SELECT ownership_changes_after)";
    let rows = client
        .query(
            "SELECT sequence, what, was, became, cause FROM ownership_changes_after($1, $2)",
            &[
                &i64::try_from(after).unwrap_or(i64::MAX),
                &i32::try_from(most.min(MOST)).unwrap_or(i32::MAX),
            ],
        )
        .map_err(|failed| format!("{READ}: {}", said(&failed)))?;
    rows.iter()
        .map(|row| {
            Ok(Change {
                sequence: u64::try_from(row.try_get::<_, i64>(0)?).unwrap_or_default(),
                what: row.try_get(1)?,
                was: row.try_get(2)?,
                became: row.try_get(3)?,
                cause: row.try_get(4)?,
            })
        })
        .collect::<Result<_, postgres::Error>>()
        .map_err(|failed| format!("{READ}: {}", said(&failed)))
}

/// What one [`Follower::follow`] did: how many changes it read, and
/// whether one of them made it list its store's items again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Followed {
    pub read: usize,
    pub relisted: bool,
}

/// A store's owner map, of one writer group or every group's, kept by
/// list-then-watch.
#[derive(Debug, Clone)]
pub struct Follower {
    store: String,
    writer_group: Option<u32>,
    watermark: u64,
    items: Vec<ItemToken>,
}

impl Follower {
    /// List `store`'s items, of `writer_group` where one is named, at the
    /// feed's watermark (one snapshot).
    pub fn list(
        client: &mut impl postgres::GenericClient,
        store: &str,
        writer_group: Option<u32>,
    ) -> Result<Self, String> {
        let listed = assignment::list(client, store, writer_group)?;
        Ok(Self {
            store: store.to_string(),
            writer_group,
            watermark: listed.watermark,
            items: listed.items,
        })
    }

    /// The feed's sequence the map is as of.
    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    /// The items, each with its group, database and token, as of
    /// [`Follower::watermark`].
    pub fn items(&self) -> &[ItemToken] {
        &self.items
    }

    /// Follow the changes after the watermark: one that touches the store
    /// ([`Change::touches`]) lists its items again, in one snapshot at a
    /// watermark at or past every change read; any other moves the
    /// watermark past it. On a failure the map and the watermark are as
    /// they were.
    pub fn follow(
        &mut self,
        client: &mut impl postgres::GenericClient,
    ) -> Result<Followed, String> {
        let changes = changes_after(client, self.watermark, MOST)?;
        let read = changes.len();
        if changes.iter().any(|change| change.touches(&self.store)) {
            let listed = assignment::list(client, &self.store, self.writer_group)?;
            self.watermark = listed.watermark.max(self.watermark);
            self.items = listed.items;
            return Ok(Followed {
                read,
                relisted: true,
            });
        }
        if let Some(last) = changes.last() {
            self.watermark = last.sequence;
        }
        Ok(Followed {
            read,
            relisted: false,
        })
    }

    /// [`Self::follow`], to the feed's end: a follower more than [`MOST`]
    /// changes behind reads on until none are left.
    pub fn follow_to_end(
        &mut self,
        client: &mut impl postgres::GenericClient,
    ) -> Result<(), String> {
        loop {
            let followed = self.follow(client)?;
            if followed.relisted || followed.read < MOST as usize {
                return Ok(());
            }
        }
    }

    /// `held` as it stands now -- `store`'s items listed where there is
    /// none -- every item of it to the feed's end. The caller holds no lock
    /// meanwhile, and keeps the answer by [`Self::kept`].
    pub fn now(
        held: Option<Self>,
        client: &mut impl postgres::GenericClient,
        store: &str,
    ) -> Result<Self, String> {
        let Some(mut follower) = held else {
            return Self::list(client, store, None);
        };
        follower.follow_to_end(client)?;
        Ok(follower)
    }

    /// This in `held`'s place, unless one asked beside it is further on.
    pub fn kept(self, held: &mut Option<Self>) -> &Self {
        let kept = match held.take() {
            Some(further) if further.watermark > self.watermark => further,
            _ => self,
        };
        held.insert(kept)
    }
}
