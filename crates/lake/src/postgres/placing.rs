//! A new lake dataset placed in the ownership record before its first
//! write (M2 10.7, amended: DL 2026-12-20, "CONSENSUS: rows 4d L9"): the
//! writer reads the record's count, computes the dataset's rendezvous owner
//! over it, and inserts the dataset's row only where that owner is its own
//! group, under its own seat; another group's dataset is answered "not the
//! owner", naming that group. The row first, then the head, made at the
//! generation the insert answered (3.3, N1) by the write's own
//! transaction: a crash between the two is finished by the next write,
//! which finds the row naming its group. No lake transaction is held
//! across the record's calls (pooler-safe). With one writer group it is
//! placed the same way (2.1, 6.1; DL 2026-12-22, ruling 1(b)).

use std::sync::Arc;

use meridian_changes::assignment::{self, Assigned, Change, Item, NotSet, Seated};
use meridian_changes::reach::{out_of_reach, Reach};
use meridian_changes::seat::{silent, silent_where_cancelled, Seat};
use meridian_changes::token::Token;

use super::*;
use crate::partition_moves::OpenRecord;

/// The ownership record a writer places its new datasets through, and its
/// own seat in it as held at each ask.
pub(super) struct Placing {
    pub(super) open: Arc<OpenRecord>,
    pub(super) seated: Arc<Seated>,
    /// What this member does not reach.
    reach: Reach,
}

/// The record's store name for the lake's items.
pub(super) const LAKE: &str = "lake";

impl PostgresStore {
    /// Each new dataset this writer is asked to write placed first in the
    /// ownership record `open` makes sessions on, under this writer's seat
    /// as `seated` answers it at each ask (M2 10.7; L9), and each range it
    /// splits split there ([`super::split`]). Set once.
    pub fn places_through_record(&self, open: Arc<OpenRecord>, seated: Arc<Seated>) {
        let _ = self.placing.set(Placing {
            open,
            seated,
            reach: Reach::new(LAKE),
        });
    }

    /// The record followed for what this member does not reach
    /// ([`meridian_changes::reach`]): as it starts and every few seconds.
    /// Nothing where no record is wired.
    pub fn look_out_of_reach(&self) -> std::result::Result<(), String> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let mut client = (placing.open)()?;
        placing.reach.look(&mut client, self.databases).map(|_| ())
    }

    /// Refused where one of the ranges `of` names is in a database this
    /// member does not run, by the record as last followed: never answered
    /// without it, nor from what a move left of it here.
    pub(super) fn reaches(&self, of: impl Fn(&str) -> bool) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let out = placing
            .reach
            .out(|| (placing.open)(), self.databases)
            .map_err(|failed| {
                StoreError::Unavailable(format!(
                    "where the lake's ranges are could not be read: {}: ask again",
                    silent(&failed)
                ))
            })?;
        match out.refuses_among(of) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for a write to `partition`: by what is known, never
    /// asking the record ([`Reach::known`]).
    pub(super) fn writes_reach(&self, partition: &str) -> Result<()> {
        let known = self.placing.get().and_then(|placing| placing.reach.known());
        match known.and_then(|out| out.refuses(partition)) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for every range of `datasets`.
    pub(super) fn reaches_all_of(&self, datasets: &[String]) -> Result<()> {
        self.reaches(|item| {
            datasets
                .iter()
                .any(|dataset| crate::range::is_of(item, dataset))
        })
    }

    /// The ownership record this store's member reads where its items are
    /// (M2 2.3, the feed; 5 rules 2 to 4), where it is wired: the one its
    /// new datasets are placed through.
    pub(crate) fn record_open(&self) -> Option<Arc<OpenRecord>> {
        self.placing.get().map(|placing| Arc::clone(&placing.open))
    }

    /// Each of `datasets` not yet begun in this database placed in the
    /// record, before the write's transaction, on `conn` with none open;
    /// and any split of theirs owed there made first.
    pub(super) fn placed_first(&self, conn: &mut Connection, datasets: &[&str]) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        for dataset in datasets {
            self.writes_reach(dataset)?;
        }
        self.finish_owed_splits(datasets);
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
    /// where nothing is placed here: no record, or a split's child. A child's head is made by its split beside its
    /// parent's, under the parent's token, and its row in the record by that
    /// split too ([`super::split`]): it is never placed here.
    pub(super) fn placed_at(&self, partition: &str) -> Result<Option<Token>> {
        if self.placing.get().is_none() || crate::range::dataset_of(partition) != partition {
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

    /// The database the record names for `item`, as this writer's take, or
    /// what it placed or learnt since, answered it
    /// ([`meridian_changes::Fence::placed_in`]).
    pub fn placed_in(&self, item: &str) -> Option<u32> {
        self.fence.placed_in(item)
    }

    /// `item`'s token learnt from the record's row for it, where this
    /// writer finds its head held above the token it holds for it (M2 2.3:
    /// a token per item, from the record; 4.2 step 5; 7.1: the refreshed
    /// map is the learn; DL 2026-12-20, ruling A): a range moved into this
    /// writer's group, its head opened under the switch's token. Three
    /// ways:
    ///
    /// - **Learnt** where the row names this writer's group and this
    ///   database -- open, or moving from here: its source's under its
    ///   unchanged token until the let-go (4.2 steps 1 and 2), which every
    ///   caller reads under the head's lock before it compares -- and this
    ///   member still holds its group's seat at the
    ///   token it took it under, read after the row: read before a later
    ///   take of the seat, the row's token is this seat's or a move's; read
    ///   after one, the seat names the later take, and a writer deposed
    ///   never learns its successor's token.
    /// - **Refused** -- nothing learnt, and the head decides as before --
    ///   where the record is not wired, holds no row of it, or its row
    ///   names another group or database, or a seat taken since.
    /// - **Not read** where the record does not answer: that item's write
    ///   alone is refused, to be asked again, naming the control database
    ///   and the item -- never compared, so never fenced, and its writer
    ///   never steps down (M2 6.1, "commits and reads go on under the
    ///   tokens members hold"; 4.1; section 5 rule 8; T12).
    ///
    /// The record's row for it is its own, else that of the nearest range it
    /// was split from ([`crate::range::lineage`]): while its split is owed
    /// there ([`super::split`]) a child has none, and stays with its
    /// parent's group under the token its head was at (section 6.1).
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
        let mut row = None;
        for item in crate::range::lineage(item) {
            let held = Item {
                store: LAKE.into(),
                item,
            };
            row = assignment::now(&mut client, &held).map_err(unread)?;
            if row.is_some() {
                break;
            }
        }
        let Some(row) = row else {
            return Ok(());
        };
        if row.writer_group != mine || row.database != Some(self.database) {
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

    /// The `children` of `parent`'s split held as it is: named to its group
    /// `named` (section 6.1), in its database, and at the token learnt for it
    /// where that is above the seat's, which each child's head was made at:
    /// the record answers the same for a child once it holds the split, so
    /// none is asked for.
    pub(super) fn held_as_their_parent(
        &self,
        parent: &str,
        children: &[String],
        named: Option<u32>,
    ) {
        let token = self.fence.token_of(parent);
        let database = self.fence.placed_in(parent);
        for child in children {
            self.groups.assign(child, named);
            if token > self.fence.token() {
                self.fence.learn(child, token, database);
            } else if let Some(database) = database {
                self.fence.place(child, database);
            }
        }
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
                let held = assignment::now(&mut client, item)
                    .map_err(|failed| begun_not(silent_where_cancelled(failed)))?;
                if let Some(held) = held {
                    return Ok(held);
                }
                // Refused and still not there: split, its ranges held where
                // this member has not read them (DL 2026-12-22, follow-up 1).
                // Read now, so the write asked again goes to them.
                self.read_ranges_from_record(&mut client, dataset);
                Err(begun_not(format!("{words}: ask again")))
            }
        }
    }

    /// The writer group of each range of `dataset`, as the record names it,
    /// read into this member's view. Not read, the view is read again on its
    /// own timer.
    fn read_ranges_from_record(&self, client: &mut postgres::Client, dataset: &str) {
        match assignment::list(client, LAKE, None) {
            Ok(listed) => {
                for held in listed.items {
                    if held.item != dataset && crate::range::dataset_of(&held.item) == dataset {
                        self.groups
                            .assign(&held.item, Some(held.assigned.writer_group));
                    }
                }
            }
            Err(failed) => {
                tracing::warn!(dataset, %failed, "a split dataset's ranges were not read again")
            }
        }
    }

    /// The row the record holds of `dataset`, answered for this writer: its
    /// token where it names this group in this database; another group's,
    /// "not the owner" naming it; another database's, or one under a move,
    /// refused naming where.
    fn placed_here(&self, dataset: &str, assigned: &Assigned) -> Result<Token> {
        let mine = self.groups.mine();
        // Before its group, which the count may have left behind too.
        if let Some(database) = assigned.database.filter(|d| *d >= self.databases) {
            return Err(StoreError::Unavailable(out_of_reach(
                LAKE, dataset, database,
            )));
        }
        if assigned.writer_group != mine {
            self.groups.assign(dataset, Some(assigned.writer_group));
            meridian_bus::owners::hand_to(assigned.writer_group);
            return Err(StoreError::NotOwned {
                partition: dataset.to_string(),
                group: assigned.writer_group,
            });
        }
        // Routed there from now on ([`crate::spread::Spread::of`]).
        if let (Some(database), None) = (assigned.database, assigned.moving_to) {
            self.fence.place(dataset, database);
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
