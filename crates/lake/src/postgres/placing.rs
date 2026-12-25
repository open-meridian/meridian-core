//! A new lake dataset placed in the ownership record before its first
//! write (M2 10.7, amended: DL 2026-12-20, "CONSENSUS: rows 4d L9"): the
//! writer reads the record's count, computes the dataset's rendezvous owner
//! over it, and inserts the dataset's row only where that owner is its own
//! group, under its own seat; another group's dataset is answered "not the
//! owner", naming that group. The row first, then the head, made at the
//! generation the insert answered (3.3, N1) by the write's own
//! transaction: a crash between the two is finished by the next write,
//! which finds the row naming its group. No lake transaction is held
//! across the record's calls (pooler-safe). With one writer group, nothing
//! is placed here.

use std::sync::Arc;

use meridian_changes::assignment::{self, Assigned, Change, Item, NotSet, Seated};
use meridian_changes::generation::Unread;
use meridian_changes::seat::{silent, silent_where_cancelled, Seat};
use meridian_changes::token::Token;

use super::*;
use crate::partition_moves::OpenRecord;

/// The ownership record a writer places its new datasets through, and its
/// own seat in it as held at each ask.
pub(super) struct Placing {
    open: Arc<OpenRecord>,
    seated: Arc<Seated>,
}

/// How the pin opens the session it reads the record's rows on
/// ([`PostgresStore::names_through_record`]): one refused for a right its
/// login lacks told by its type.
pub type OpenByType = dyn Fn() -> std::result::Result<postgres::Client, Unread> + Send + Sync;

/// The record's store name for the lake's items.
const LAKE: &str = "lake";

impl PostgresStore {
    /// Each new dataset this writer is asked to write placed first in the
    /// ownership record `open` makes sessions on, under this writer's seat
    /// as `seated` answers it at each ask (M2 10.7; L9). Set once; with one
    /// writer group, nothing is placed.
    pub fn places_through_record(&self, open: Arc<OpenRecord>, seated: Arc<Seated>) {
        let _ = self.placing.set(Placing { open, seated });
    }

    /// The pin's read of the record ([`Self::named_by_record`]) made on
    /// sessions `open` makes, in place of the placing's: the same sessions
    /// in a binary, one refused for a right its login lacks told by its
    /// type. Set once.
    pub fn names_through_record(&self, open: Arc<OpenByType>) {
        let _ = self.naming.set(open);
    }

    /// The writer group the record's row names for each of the lake's
    /// items -- under a move, its source's, which owns it until the switch
    /// (M2 4.2) -- in one statement; none where no record is wired. Nothing
    /// is named by a record not read. A session not opened, or
    /// not passed by its look, is refused naming the control database's
    /// silence, and so is a read that ran past its timeout; one refused for a right its login lacks (SQLSTATE
    /// 42501, by its type where [`Self::names_through_record`] is wired) is
    /// never called silence: its words are the server's, its code kept,
    /// naming the right (the take-over's rule B as re-ruled, condition 2;
    /// CTO 2026-12-24). A read refused so keeps the server's words too.
    pub(super) fn named_by_record(&self) -> Result<Option<BTreeMap<String, u32>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "the lake's unnamed ranges are not named their writer groups: the ownership \
                 record's rows of them cannot be read ({words}): nothing is pinned"
            ))
        };
        let opened = match self.naming.get() {
            Some(open) => open(),
            None => (placing.open)().map_err(Unread::Failed),
        };
        let mut client = opened.map_err(|failed| match failed {
            Unread::NoRight(words) => unread(format!(
                "this login lacks a right the read needs, which its grant gives: {words}"
            )),
            Unread::Failed(words) => unread(silent(&words)),
        })?;
        let listed = assignment::list(&mut client, LAKE, None)
            .map_err(|failed| unread(silent_where_cancelled(failed)))?;
        Ok(Some(
            listed
                .items
                .into_iter()
                .map(|held| (held.item, held.assigned.writer_group))
                .collect(),
        ))
    }

    /// Each of `datasets` not yet begun in this database placed in the
    /// record, before the write's transaction, on `conn` with none open.
    pub(super) fn placed_first(&self, conn: &mut Connection, datasets: &[&str]) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        if !self.groups.several() {
            return Ok(());
        }
        for dataset in datasets {
            if self
                .placed
                .lock()
                .expect("placed poisoned")
                .contains_key(*dataset)
            {
                continue;
            }
            // Begun in this database already: placed by the record's seed,
            // or by an earlier write.
            let begun = conn
                .query_opt(
                    "SELECT 1 FROM lake_partition WHERE dataset = $1",
                    &[dataset],
                )
                .map_err(unavailable)?
                .is_some();
            let token = if begun {
                None
            } else {
                Some(self.place(placing, dataset)?)
            };
            self.placed
                .lock()
                .expect("placed poisoned")
                .insert(dataset.to_string(), token);
        }
        Ok(())
    }

    /// The token a dataset with no head here was placed under, where the
    /// writer places through the record: its head is made at its
    /// generation, epoch 0 (N1), and raised by the commit's compare. None
    /// where nothing is placed here: one writer group, no record, or a
    /// split's child. A child's head is made by its split beside its
    /// parent's, under the parent's token, and the record holds no row of
    /// it: a known gap, its own short proposal (DL 2026-12-20, CTO 4d L9
    /// 1.5); its move is refused by name, its routing rides its parent's.
    pub(super) fn placed_at(&self, partition: &str) -> Result<Option<Token>> {
        if self.placing.get().is_none()
            || !self.groups.several()
            || crate::range::dataset_of(partition) != partition
        {
            return Ok(None);
        }
        let mut placed = self.placed.lock().expect("placed poisoned");
        match placed.get(partition).copied() {
            Some(Some(token)) => Ok(Some(token)),
            _ => {
                placed.remove(partition);
                Err(StoreError::Unavailable(format!(
                    "dataset {partition} is not placed in the ownership record yet: ask again"
                )))
            }
        }
    }

    /// `dataset` placed again at its next write: its head was not made
    /// under the token it was placed under (M2 3.3 N1), which the record
    /// answers no more.
    pub(super) fn unplace(&self, dataset: &str) {
        self.placed.lock().expect("placed poisoned").remove(dataset);
    }

    /// `item`'s token learnt from the record's row for it, where this
    /// writer finds its head held above the token it holds for it (M2 2.3:
    /// a token per item, from the record; 4.2 step 5; 7.1: the refreshed
    /// map is the learn; DL 2026-12-20, ruling A): a range moved into this
    /// writer's group, its head opened under the switch's token. Three
    /// ways:
    ///
    /// - **Learnt** where the row is open naming this writer's group and
    ///   this database, and this member still holds its group's seat at the
    ///   token it took it under, read after the row: read before a later
    ///   take of the seat, the row's token is this seat's or a move's; read
    ///   after one, the seat names the later take, and a writer deposed
    ///   never learns its successor's token.
    /// - **Refused** -- nothing learnt, and the head decides as before --
    ///   where the record is not wired, holds no row of it, or its row
    ///   names another group or database, a move, or a seat taken since.
    /// - **Not read** where the record does not answer: that item's write
    ///   alone is refused, to be asked again, naming the control database
    ///   and the item -- never compared, so never fenced, and its writer
    ///   never steps down (M2 6.1, "commits and reads go on under the
    ///   tokens members hold"; 4.1; section 5 rule 8; T12).
    ///
    /// The book's writer learns the same way.
    pub(super) fn learn_from_record(&self, item: &str) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "{item}'s token is not learnt: the control database's row of it cannot be read \
                 ({words}): ask again"
            ))
        };
        let mut client = (placing.open)().map_err(|failed| unread(silent(&failed)))?;
        let mine = self.groups.mine();
        let held = Item {
            store: LAKE.into(),
            item: item.to_string(),
        };
        let Some(row) = assignment::now(&mut client, &held).map_err(unread)? else {
            return Ok(());
        };
        if row.moving_to.is_some()
            || row.writer_group != mine
            || row.database != Some(self.database)
        {
            return Ok(());
        }
        let Some(seated) = (placing.seated)() else {
            return Ok(());
        };
        let seat = Seat {
            store: LAKE.into(),
            writer_group: mine,
            writer_groups: self.groups.count(),
        };
        let now = meridian_changes::seat::now(&mut client, &seat)
            .map_err(|failed| unread(silent_where_cancelled(failed)))?;
        if now.holder.as_deref() == Some(seated.holder.as_str())
            && (now.generation, now.epoch) == (seated.seat.generation, seated.seat.epoch)
        {
            self.fence.learn(item, row.token, row.database);
            self.groups.assign(item, Some(mine));
        }
        Ok(())
    }

    /// `dataset` placed: its row as the record holds it where there is one,
    /// else inserted for this group where the record's count makes it this
    /// group's; within the write's deadline, the record's calls each
    /// bounded by its session's statement timeout (6.4).
    fn place(&self, placing: &Placing, dataset: &str) -> Result<Token> {
        let begun_not = |words: String| {
            StoreError::Unavailable(format!("dataset {dataset} cannot be begun: {words}"))
        };
        // Within the write's own deadline (10.7): answered before it, as a
        // held write is ([`meridian_changes::moves::hold_now`]).
        if meridian_changes::moves::hold_now().is_zero() {
            return Err(begun_not(
                "the write's deadline is too near for the ownership record to place it: ask \
                 again"
                    .into(),
            ));
        }
        let item = Item {
            store: LAKE.into(),
            item: dataset.to_string(),
        };
        let mine = self.groups.mine();
        let mut client = (placing.open)().map_err(|failed| begun_not(silent(&failed)))?;
        let held = assignment::now(&mut client, &item)
            .map_err(|failed| begun_not(silent_where_cancelled(failed)))?;
        let assigned = match held {
            Some(assigned) => assigned,
            None => {
                // The owner over the record's count, never this member's
                // configured one (4.3 step 5).
                let seat = Seat {
                    store: LAKE.into(),
                    writer_group: mine,
                    writer_groups: self.groups.count(),
                };
                let count = meridian_changes::seat::now(&mut client, &seat)
                    .map_err(|failed| begun_not(silent_where_cancelled(failed)))?
                    .writer_groups
                    .ok_or_else(|| {
                        begun_not("the ownership record holds no count for the lake yet".into())
                    })?;
                drop(client);
                let owner = meridian_changes::groups::owner(dataset, count);
                if owner != mine {
                    meridian_bus::owners::hand_to(owner);
                    return Err(StoreError::NotOwned {
                        partition: dataset.to_string(),
                        group: owner,
                    });
                }
                self.insert(placing, &item, begun_not)?
            }
        };
        self.placed_here(dataset, &assigned)
    }

    /// The dataset's row inserted for this group in this database, under
    /// this writer's seat; on a refusal, the row the record holds read
    /// back: the winner's, where another took it first.
    fn insert(
        &self,
        placing: &Placing,
        item: &Item,
        begun_not: impl Fn(String) -> StoreError,
    ) -> Result<Assigned> {
        let dataset = item.item.as_str();
        let by = (placing.seated)()
            .ok_or_else(|| begun_not("this writer holds no seat in the ownership record".into()))?;
        meridian_changes::moves::points::reached("lake.place.assign", dataset)
            .map_err(StoreError::Unavailable)?;
        let change = Change::Assign {
            writer_group: self.groups.mine(),
            database: self.database,
        };
        match assignment::set(&*placing.open, item, &change, &by) {
            Ok(token) => {
                meridian_changes::moves::points::reached("lake.place.assigned", dataset)
                    .map_err(StoreError::Unavailable)?;
                Ok(Assigned {
                    writer_group: self.groups.mine(),
                    database: Some(self.database),
                    moving_to: None,
                    token,
                })
            }
            Err(NotSet::Failed(words)) => Err(begun_not(words)),
            Err(NotSet::Refused(words)) => {
                let mut client = (placing.open)().map_err(|failed| begun_not(silent(&failed)))?;
                assignment::now(&mut client, item)
                    .map_err(|failed| begun_not(silent_where_cancelled(failed)))?
                    .ok_or_else(|| begun_not(words))
            }
        }
    }

    /// The row the record holds of `dataset`, answered for this writer: its
    /// token where it names this group in this database; another group's,
    /// "not the owner" naming it; another database's, or one under a move,
    /// refused naming where.
    fn placed_here(&self, dataset: &str, assigned: &Assigned) -> Result<Token> {
        let mine = self.groups.mine();
        if assigned.writer_group != mine {
            self.groups.assign(dataset, Some(assigned.writer_group));
            meridian_bus::owners::hand_to(assigned.writer_group);
            return Err(StoreError::NotOwned {
                partition: dataset.to_string(),
                group: assigned.writer_group,
            });
        }
        if assigned.database != Some(self.database) || assigned.moving_to.is_some() {
            return Err(StoreError::Unavailable(format!(
                "dataset {dataset} cannot be begun in the lake's database {}: the ownership \
                 record places it in database {}{}: ask again",
                self.database,
                assigned
                    .database
                    .map_or_else(|| "none".to_string(), |d| d.to_string()),
                if assigned.moving_to.is_some() {
                    ", under a move"
                } else {
                    ""
                }
            )));
        }
        self.groups.assign(dataset, Some(mine));
        Ok(assigned.token)
    }
}
