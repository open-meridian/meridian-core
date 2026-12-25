//! The lake over several databases (step 3d; spec/a-deployment-scales-out-
//! and-fails-over-by-configuration section 6.4, ruled 2026-11-10 and
//! 2026-11-14): `lake.databases` databases, writer group `g` writing to
//! database `g mod count`.
//!
//! - **Writes** go to this member's own database alone, whose store refuses
//!   a dataset another group owns (it is handed on, section 6.7).
//! - **Reads** fan out to the databases holding the datasets asked for and
//!   merge here, each answer's watermark naming each partition as every
//!   answer already does. What is the whole store's -- priorities, wants,
//!   the configuration, switches, misses, aliases, the annotations' record
//!   -- is read from database 0, the store's home.
//! - **What database 0 decides about rows elsewhere** -- an alias, a
//!   closed-day re-check, a quality assessment -- is recorded and logged in
//!   database 0 as before, which is its outbox, and copied into the database
//!   holding those rows (an alias into every database), idempotently, at
//!   once and again by [`Spread::reconcile`] whenever a member starts and at
//!   each sweep: a database missing one is found, repaired and said, never
//!   silent (approved 2026-11-14).
//! - **What a database past the first records itself** -- its writer
//!   groups' takeovers, its ranges' splits, its datasets' gaps -- is in its
//!   own control journal, atomic with what it records, and relayed into
//!   database 0's by [`Spread::relay`], each once, keeping its own times:
//!   database 0's journal is the one the history and the followers read.
//!
//! With one database, the default, a lake member uses its one store as it
//! always has, and none of this is built.

use std::collections::BTreeMap;
use std::sync::Arc;

use meridian_changes::groups::Groups;
use meridian_changes::{ReadChangesReply, ReadError};
use meridian_domain::v1::{EntitlementsChangedEvent, SourcePriority};

mod named;

use crate::partition_moves::held;
use crate::postgres::{PostgresStore, Standing};
use crate::row::{DataType, Observation};
use crate::store::{force_order, shard_at, ShardStamp};
use crate::store::{
    Assessment, ClosedDayAmendment, Dropped, Query, Recorded, Removal, Result, Served, Stale,
    Store, StoreError, WantChange, WriteAheadBatch, WriteAheadPosition,
};

/// A lake member's stores, one per database, database 0 first.
pub struct Spread {
    stores: Vec<Arc<PostgresStore>>,
    groups: Groups,
    /// Each range found at its owner's home database, by owner: written and
    /// read there from then on, as only a move takes it away -- to another
    /// group, so another owner (step 3d; ruled 2026-11-14).
    settled: std::sync::Mutex<std::collections::BTreeSet<(String, u32)>>,
    /// Each dataset a read found begun in no database, by owner: its
    /// owner's home answers its reads, empty, until it begins it
    /// ([`Self::follow_owners`]). A read's alone: a write begins a dataset
    /// only from a look of its own ([`Self::of`]).
    nowhere: std::sync::Mutex<std::collections::BTreeSet<(String, u32)>>,
    /// The take's databases that did not answer its raise (M2 E3): their
    /// datasets unserved, each raised again when a write is refused for one.
    unraised: meridian_changes::databases::Unraised,
    /// The ownership record's map of the lake's items, where the record is
    /// wired: listed at the first read, followed on a miss and on a read a
    /// move went by (M2 2.3, the feed; section 5 rules 2 to 4).
    owners: std::sync::Mutex<Owners>,
}

/// The lake's items as the ownership record's feed gives them (M2 2.3): a
/// cache, kept by list-then-watch. A stale one costs a read made again,
/// never an answer without a range's rows.
#[derive(Default)]
struct Owners {
    follower: Option<meridian_changes::feed::Follower>,
    /// The follower's items by name, made again whenever it lists them.
    by_item: BTreeMap<String, meridian_changes::assignment::Assigned>,
}

impl Owners {
    fn index(&mut self) {
        self.by_item = self
            .follower
            .iter()
            .flat_map(|follower| follower.items())
            .map(|each| (each.item.clone(), each.assigned.clone()))
            .collect();
    }

    /// `dataset`'s items: the dataset's own and each of its ranges'.
    fn of(&self, dataset: &str) -> Vec<(String, meridian_changes::assignment::Assigned)> {
        self.by_item
            .range(dataset.to_string()..)
            .take_while(|(item, _)| item.starts_with(dataset))
            .filter(|(item, _)| crate::range::is_of(item, dataset))
            .map(|(item, assigned)| (item.clone(), assigned.clone()))
            .collect()
    }
}

/// The record's store name for the lake's items.
const LAKE: &str = "lake";

/// Where one read goes by the ownership record's map ([`Spread::by_record`]):
/// each dataset's databases, and each item routed, at the database the
/// record names for it and the token it holds it under.
struct Routed {
    followed: BTreeMap<String, std::collections::BTreeSet<u32>>,
    items: BTreeMap<String, (u32, meridian_changes::token::Token)>,
    /// Those of them the record's row says had rows there
    /// ([`named::rows_were_there`]): no row of one there is its place lost
    /// or not copied yet, never one not written.
    begun: std::collections::BTreeSet<String>,
    /// Why a split dataset's range among them is refused, and the way back,
    /// where its writer group is past the count.
    past_the_count: Option<String>,
}

/// What the databases one read asked answered of its datasets' ranges,
/// each from the snapshot its rows came from ([`Spread::asked`]).
#[derive(Default)]
struct Answered(std::cell::RefCell<Vec<Standing>>);

/// How many times a write's rows are routed again to the database their
/// range's head is in: once moved home, it is there.
const ROUTED_AGAIN: usize = 3;

/// `failed`, one database's refusal of its part of a write, made the write's
/// answer: over what the others recorded, and over a refusal the stream's
/// place moves past where this one holds it
/// ([`crate::postgres::write_ahead_refusal`]), so rows recorded nowhere are
/// never hidden behind another database's answer.
fn refused(answer: &mut Option<Result<Recorded>>, failed: StoreError) {
    let holds = |failed: &StoreError| crate::postgres::write_ahead_refusal([failed]).is_some();
    if !matches!(answer, Some(Err(held)) if holds(held) || !holds(&failed)) {
        *answer = Some(Err(failed));
    }
}

/// `more`, another database's part of the same write, added to `into`.
fn merged(dataset: &str, into: &mut Recorded, more: Recorded) {
    if !into.partitions.is_empty() || !more.partitions.is_empty() {
        into.partitions.resize(into.rows.len(), dataset.to_string());
        let mut named = more.partitions;
        named.resize(more.rows.len(), dataset.to_string());
        into.partitions.extend(named);
    }
    into.unchanged_in.extend(more.unchanged_in);
    // A range is written in one database: its epoch is that part's.
    for (range, epoch) in more.epochs {
        into.committed_under(&range, epoch);
    }
    into.rows.extend(more.rows);
    into.recorded += more.recorded;
    into.restated += more.restated;
    into.unchanged += more.unchanged;
    into.head = into.head.max(more.head);
}

/// What [`Spread::reconcile`] found missing and copied, per database.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Repaired {
    pub aliases: u64,
    pub amendments: u64,
    pub assessments: u64,
}

impl Repaired {
    pub fn any(&self) -> bool {
        self.aliases + self.amendments + self.assessments > 0
    }
}

impl Answered {
    /// Whether the ranges of `dataset` the databases answered are the whole
    /// of it, each open and written in one of them, once ([`Self::whole`]):
    /// a move's pointer at its target is not, its rows' last place unread.
    fn all_of(&self, dataset: &str) -> bool {
        let mut open: Vec<(u32, u32)> = self
            .0
            .borrow()
            .iter()
            .filter(|row| row.written && row.served && !row.closed)
            .map(|row| crate::range::parse(&row.partition))
            .filter(|(of, ..)| *of == dataset)
            .map(|(_, lo, hi)| (u32::from(lo), u32::from(hi)))
            .collect();
        open.sort_unstable();
        let next = open.into_iter().fold(
            0,
            |next, (lo, hi)| {
                if lo <= next {
                    next.max(hi + 1)
                } else {
                    next
                }
            },
        );
        next > u32::from(crate::range::TOP) && self.whole().is_ok()
    }

    /// Whether the databases read answered each range once: every range
    /// open in one of them was answered by exactly one, from a row at or
    /// past every move's pointer of it the others hold.
    ///
    /// - **A pointer** is an open row its database did not answer and is
    ///   not written in: where a move let the range go.
    /// - **Behind a pointer**, a row answers nothing that counts: a
    ///   written row a failed move left stands for nothing.
    /// - **Answered by none**: let go under the read, to a database it was
    ///   not sent to; or split where it moved to, which a closed row there
    ///   at or past the pointer says, its halves answered in its place.
    /// - **Answered by two**: read between a switch's pointing it in at
    ///   its target and its source's letting it go, where both hold it.
    fn whole(&self) -> Result<()> {
        let rows = self.0.borrow();
        let mut pointed: BTreeMap<&str, u64> = BTreeMap::new();
        for row in rows
            .iter()
            .filter(|row| !row.closed && !row.written && !row.served)
        {
            let at = pointed.entry(row.partition.as_str()).or_insert(row.head);
            *at = (*at).max(row.head);
        }
        let past = |row: &Standing| {
            row.served && row.head >= pointed.get(row.partition.as_str()).copied().unwrap_or(0)
        };
        let mut open: BTreeMap<&str, std::collections::BTreeSet<u32>> = BTreeMap::new();
        for row in rows.iter().filter(|row| !row.closed) {
            let by = open.entry(row.partition.as_str()).or_default();
            if past(row) {
                by.insert(row.database);
            }
        }
        for (partition, by) in open {
            let split = || {
                rows.iter()
                    .any(|row| row.closed && row.partition == partition && past(row))
            };
            let how = match by.len() {
                1 => continue,
                0 if split() => continue,
                0 => "none",
                _ => "more than one",
            };
            return Err(StoreError::Unavailable(format!(
                "range {partition} was answered by {how} of the databases read, a move of it under way or gone by under the read: ask again"
            )));
        }
        Ok(())
    }
}

impl Answered {
    /// Whether each item a read went to by the ownership record's map was
    /// open, in its read's own snapshot, in the database the record names
    /// for it, under the token the map routed it by (M2 section 5 rules 3
    /// and 4): a row let go there is a move under way or gone by since the
    /// read was routed, and its rows were not answered there; a head under
    /// another token is an owner change the map had not seen, and the
    /// answer is not given under a token it was not routed by. An item
    /// with no row there was never written, unless the record says it had
    /// rows there: its rows are missing from the answer (DL 2026-12-24
    /// 23:16, 4).
    fn under(&self, routed: &Routed) -> Result<()> {
        let rows = self.0.borrow();
        for (item, (database, held)) in &routed.items {
            let Some(row) = rows
                .iter()
                .find(|row| row.database == *database && row.partition == *item)
            else {
                if routed.begun.contains(item) {
                    return Err(named::no_row_of(item, *database));
                }
                continue;
            };
            if !row.written && !row.closed {
                return Err(StoreError::Unavailable(format!(
                    "range {item} is let go in database {database}, where the ownership record \
                     named it when the read was routed: a move of it under way or gone by under \
                     the read: ask again"
                )));
            }
            if !row.closed && row.token != *held {
                return Err(StoreError::Unavailable(format!(
                    "range {item}'s head in database {database} is at token ({}, {}), not the \
                     ({}, {}) the ownership record routed the read by: its owner changed under \
                     the read: ask again",
                    row.token.generation, row.token.epoch, held.generation, held.epoch
                )));
            }
        }
        Ok(())
    }
}

/// A page of database 0's annotations read at once by a reconcile.
const RECONCILE_PAGE: usize = 2_000;

impl Spread {
    /// The stores of every database, database 0 first, for a member of
    /// `groups`.
    pub fn new(stores: Vec<Arc<PostgresStore>>, groups: Groups) -> Self {
        assert!(!stores.is_empty(), "a lake has a database");
        for store in &stores {
            store.link_databases(&stores);
        }
        Self {
            stores,
            groups,
            settled: Default::default(),
            nowhere: Default::default(),
            unraised: Default::default(),
            owners: Default::default(),
        }
    }

    /// How many databases.
    pub fn count(&self) -> u32 {
        self.stores.len() as u32
    }

    /// The store of database `d`.
    pub fn database(&self, d: u32) -> &Arc<PostgresStore> {
        &self.stores[d as usize]
    }

    /// This member's own database's store: where its group writes.
    pub fn own(&self) -> &Arc<PostgresStore> {
        self.database(meridian_changes::databases::of_group(
            self.groups.mine(),
            self.count(),
        ))
    }

    /// The databases past this member's own where its group holds a range
    /// further on than at home: the database count was raised and they are
    /// not moved home yet (step 3d; ruled 2026-11-14). Its group's epoch is
    /// adopted, or taken over, in each, as at home.
    fn ahead_away(&self) -> Result<Vec<&Arc<PostgresStore>>> {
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

    /// The furthest position writer group `group` keeps under `key` in any
    /// database, never one beside a move's pointer naming the group (the
    /// review of item 191's finding 4): a range's switch between databases
    /// keeps there, under the target's own key, the place its target takes
    /// the range's rows from -- the source's, which the target has not
    /// committed to. Taken for the group's own, a fresh target skipped its
    /// own ranges' writes up to it with no gap.
    fn furthest_position(&self, key: &str, group: u32) -> Result<Option<WriteAheadPosition>> {
        let mut furthest: Option<WriteAheadPosition> = None;
        for store in &self.stores {
            if let Some(at) = store.write_ahead_position(key)? {
                if store.points_to(group)? {
                    continue;
                }
                if furthest.is_none_or(|held| at.sequence > held.sequence) {
                    furthest = Some(at);
                }
            }
        }
        Ok(furthest)
    }

    /// `partition` routed again by its head from now on: a write found it
    /// moved home.
    fn route_again(&self, partition: &str) {
        self.settled
            .lock()
            .expect("settled poisoned")
            .retain(|(held, _)| held != partition);
    }

    /// The database each of `rows` of `dataset` is written in: its range's
    /// head's, for a range this member's group writes; this member's own
    /// for another group's, which its store hands on. One for every row
    /// where the dataset's ranges are in one database. Refused where one of
    /// them cannot be told ([`Self::of`]), or its rows' ranges are not read
    /// ([`crate::service::ranges_of_rows`]).
    fn write_dbs(&self, dataset: &str, rows: &[Observation]) -> Result<Vec<u32>> {
        let mine = self.groups.mine();
        let own = meridian_changes::databases::of_group(mine, self.count());
        let leaves = crate::range::leaves(&self.groups.ranges_of(dataset));
        let ranges: Vec<String> = if leaves.is_empty() {
            vec![dataset.to_string()]
        } else {
            leaves
                .into_iter()
                .map(|(range, _)| range.partition)
                .collect()
        };
        let dbs: BTreeMap<String, u32> = ranges
            .into_iter()
            .map(|range| {
                let d = if self.groups.owner_by(&range, dataset) == mine {
                    self.of(&range)?
                } else {
                    own
                };
                Ok((range, d))
            })
            .collect::<Result<_>>()?;
        let distinct: std::collections::BTreeSet<u32> = dbs.values().copied().collect();
        if distinct.len() <= 1 {
            return Ok(vec![distinct.first().copied().unwrap_or(own); rows.len()]);
        }
        Ok(
            crate::service::ranges_of_rows(self.groups, self, dataset, rows)?
                .into_iter()
                .map(|range| dbs.get(&range).copied().unwrap_or(own))
                .collect(),
        )
    }

    /// `parts` of `dataset` written where each row's range's head is, by
    /// `write` on each database's store: each part's answer, its rows'
    /// parts in several databases merged. A part found moved home is
    /// routed again (the same-group fence), never refused for it.
    ///
    /// Each part's plugin shard stamp, by its place in `parts`, goes with
    /// every database's piece of it (step 3d, checkpoint 5, item 32): each
    /// database checks it against its own `lake_shard_fence`.
    fn routed(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<ShardStamp>],
        write: impl Fn(
            &PostgresStore,
            Vec<Vec<Observation>>,
            &[Option<ShardStamp>],
        ) -> Vec<Result<Recorded>>,
    ) -> Vec<Result<Recorded>> {
        let mine = self.groups.mine();
        let mut answers: Vec<Option<Result<Recorded>>> = (0..parts.len()).map(|_| None).collect();
        let mut pending: Vec<(usize, Vec<Observation>)> = parts.into_iter().enumerate().collect();
        // Whether the take's silent databases were raised again for this
        // write, and whether one answered (E3): once per write.
        let mut raised_again: Option<bool> = None;
        for round in 0..=ROUTED_AGAIN {
            if pending.is_empty() {
                break;
            }
            let mut by_db: BTreeMap<u32, Vec<(usize, Vec<Observation>)>> = BTreeMap::new();
            for (at, rows) in pending.drain(..) {
                let dbs = match self.write_dbs(dataset, &rows) {
                    Ok(dbs) => dbs,
                    Err(failed) => {
                        refused(&mut answers[at], failed);
                        continue;
                    }
                };
                let mut split: BTreeMap<u32, Vec<Observation>> = BTreeMap::new();
                for (row, d) in rows.into_iter().zip(dbs) {
                    split.entry(d).or_default().push(row);
                }
                for (d, rows) in split {
                    by_db.entry(d).or_default().push((at, rows));
                }
            }
            for (d, subs) in by_db {
                let (places, rows): (Vec<usize>, Vec<Vec<Observation>>) = subs.into_iter().unzip();
                let kept = rows.clone();
                let stamps: Vec<Option<ShardStamp>> = places
                    .iter()
                    .map(|at| shard_at(shards, *at).cloned())
                    .collect();
                let done = write(self.database(d), rows, &stamps);
                for ((at, result), rows) in places.into_iter().zip(done).zip(kept) {
                    match result {
                        Err(StoreError::NotOwned { partition, group })
                            if group == mine && round < ROUTED_AGAIN =>
                        {
                            self.route_again(&partition);
                            pending.push((at, rows));
                        }
                        // It needs a dataset whose database did not answer
                        // the take's raise (E3): that database raised again,
                        // once, and the part goes on where it now answers;
                        // else refused, naming the dataset and the database.
                        Err(StoreError::Unavailable(words))
                            if meridian_changes::is_not_served(&words)
                                && round < ROUTED_AGAIN
                                && raised_again != Some(false) =>
                        {
                            let answered = match raised_again {
                                Some(answered) => Ok(answered),
                                None => self.raise_again(),
                            };
                            raised_again = Some(matches!(answered, Ok(true)));
                            match answered {
                                Ok(true) => pending.push((at, rows)),
                                Ok(false) => {
                                    refused(&mut answers[at], StoreError::Unavailable(words))
                                }
                                Err(failed) => refused(&mut answers[at], failed),
                            }
                        }
                        Ok(recorded) => match &mut answers[at] {
                            Some(Ok(into)) => merged(dataset, into, recorded),
                            // INTERIM(v32): a write's rows of one dataset recorded in one database beside a refusal of the rest in another are answered by the refusal alone and are not published live, so live readers hear them only by catching up, and sent again those kept are found unchanged and not published either, and those served and not kept are served and numbered again; until what a database recorded is published whatever another refused
                            Some(Err(_)) => {}
                            none => *none = Some(Ok(recorded)),
                        },
                        Err(failed) => refused(&mut answers[at], failed),
                    }
                }
            }
        }
        answers
            .into_iter()
            .map(
                |answer| match answer.unwrap_or_else(|| Ok(Recorded::default())) {
                    Err(StoreError::Unavailable(failed)) => Err(self.refused(dataset, failed)),
                    answer => answer,
                },
            )
            .collect()
    }

    /// A write of `dataset` not taken, `failed` its store's words: with why
    /// and the way back where a range of it stands away from this member's
    /// database under a writer group past the count.
    fn refused(&self, dataset: &str, failed: String) -> StoreError {
        let mine = self.groups.mine();
        let own = meridian_changes::databases::of_group(mine, self.count());
        for (range, _) in crate::range::leaves(&self.groups.ranges_of(dataset)) {
            if self.groups.owner_by(&range.partition, dataset) != mine {
                continue;
            }
            let Some(d) = self.of(&range.partition).ok().filter(|d| *d != own) else {
                continue;
            };
            let tip = self.database(d).range_tip(&range.partition);
            let named = tip.ok().flatten().and_then(|tip| tip.writer_group);
            if let Some(words) = self.past_the_count(&range.partition, (named, d)) {
                return StoreError::Unavailable(format!("{words} ({failed})"));
            }
        }
        StoreError::Unavailable(failed)
    }

    /// Why `partition`, a split dataset's range that `group` holds in
    /// database `d`, is refused: `group` is past the count.
    fn past_the_count(&self, partition: &str, (group, d): (Option<u32>, u32)) -> Option<String> {
        let group = group.filter(|group| *group >= self.groups.count())?;
        held::of_a_split(partition)
            .then(|| held::past_the_count(partition, (group, d), self.groups.count(), self.count()))
    }

    /// The take's databases that did not answer its raise, raised again
    /// (M2 4.1 step 2, E3): each that answers now has its datasets served by
    /// every database's writer. Whether one answered. Refused where the
    /// raise is (a newer take: [`StoreError::Fenced`]).
    fn raise_again(&self) -> Result<bool> {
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

    /// Database 0's store: the store's home.
    fn home(&self) -> &Arc<PostgresStore> {
        &self.stores[0]
    }

    /// The database holding `partition`'s head (a dataset or one of its
    /// ranges; `control` is database 0's; step 3d, ruled 2026-11-14): among
    /// the databases whose open row of it names its owner, the one furthest
    /// on, its owner's home where two stand level -- a move home switched.
    /// Once home, it is there until its owner changes.
    ///
    /// - **The record's database first** (M2 2.2, A11), for an item of this
    ///   member's group whose row it has read: where its head is open there,
    ///   or it has none yet, no other database is asked, as the book's
    ///   routing asks none. A head let go there is a move this member has
    ///   not read, and is followed by the heads.
    /// - **Begun nowhere only where every database said so**, in this look:
    ///   then its owner's home, and nothing is settled by it. One that did
    ///   not answer may hold the head, and is never one that holds none
    ///   (section 5 rule 8; DL 2026-12-22, "rows PR 1b session 3's traces",
    ///   ruling 1): refused, to be asked again, naming the item and that
    ///   database.
    /// - **One with a row at its owner's home waits for no other** (DL
    ///   2026-12-23, PR 257): open there, or closed there by a split, it is
    ///   not begun again there, and that database's store asks the rest
    ///   itself before it commits ([`PostgresStore`]'s same-group fence).
    ///   Nothing is settled by it.
    /// - **A row that is not written** -- let go, closed by a split,
    ///   or another group's -- is a head too: its database refuses the write
    ///   by what the row says, and the item is not begun beside it.
    pub fn of(&self, partition: &str) -> Result<u32> {
        if partition == meridian_changes::CONTROL {
            return Ok(0);
        }
        let dataset = crate::range::dataset_of(partition);
        let owner = self.groups.owner_by(partition, dataset);
        let home = meridian_changes::databases::of_group(owner, self.count());
        let key = (partition.to_string(), owner);
        if self.stores.len() == 1
            || self
                .settled
                .lock()
                .expect("settled poisoned")
                .contains(&key)
        {
            return Ok(home);
        }
        let count = self.groups.count();
        let looked = |d: u32| {
            self.database(d)
                .range_tip(partition)
                .map_err(|failed| match failed {
                    StoreError::Unavailable(_) => {
                        crate::postgres::whereabouts_unread(partition, d, &failed)
                    }
                    other => other,
                })
        };
        let written = |tip: &crate::postgres::RangeTip| {
            let named = tip
                .writer_group
                .filter(|group| *group < count)
                .unwrap_or_else(|| meridian_changes::groups::owner(dataset, count));
            named == owner && !tip.closed && !tip.let_go
        };
        let settled = |d: u32| {
            if d == home {
                self.settled
                    .lock()
                    .expect("settled poisoned")
                    .insert(key.clone());
            }
            Ok(d)
        };
        if let Some(named) = self
            .own()
            .placed_in(partition)
            .filter(|named| *named < self.count() && owner == self.groups.mine())
        {
            match looked(named)? {
                Some(tip) if written(&tip) => return settled(named),
                Some(_) => {}
                None => return Ok(named),
            }
        }
        // INTERIM(v32): every lake database is asked for a dataset's head before it is begun, and an item that the ownership record does not name and that has no row at its owner's home is refused while one is silent, until a missing row in the record proves the dataset begun nowhere (DL 2026-12-22, rows PR 1b session 3's traces, ruling 1)
        let mut tips = Vec::new();
        let mut unread = None;
        for d in 0..self.count() {
            match looked(d) {
                Ok(tip) => tips.extend(tip.map(|tip| (d, tip))),
                Err(failed) => unread = unread.or(Some(failed)),
            }
        }
        if let Some(failed) = unread {
            let stands = |(d, tip): &(u32, crate::postgres::RangeTip)| {
                *d == home && !tip.let_go && (tip.closed || written(tip))
            };
            return tips.iter().any(stands).then_some(home).ok_or(failed);
        }
        // The furthest on, home where two stand level.
        let furthest = |among: &mut dyn Iterator<Item = &(u32, crate::postgres::RangeTip)>| {
            among
                .max_by_key(|(d, tip)| (tip.head, *d == home))
                .map(|(d, _)| *d)
        };
        if let Some(d) = furthest(&mut tips.iter().filter(|(_, tip)| written(tip))) {
            return settled(d);
        }
        if tips.iter().any(|(d, _)| *d == home) {
            return Ok(home);
        }
        Ok(furthest(&mut tips.iter()).unwrap_or(home))
    }

    /// The databases a read of `dataset` asks first: its owner's home and
    /// each of its ranges' owners', by this member's view. Named, never
    /// looked for: where a partition stands in every database
    /// ([`Self::of`]) is a write's to find, on each pool's own wait, and a
    /// read's own look says more ([`Self::follow_owners`]; the review of
    /// 2026-11-23 of this routing, findings 1 and 2).
    fn homes(&self, dataset: &str) -> std::collections::BTreeSet<u32> {
        let home = |owner| meridian_changes::databases::of_group(owner, self.count());
        let mut out =
            std::collections::BTreeSet::from([home(self.groups.owner_by(dataset, dataset))]);
        for (_, owner) in self.groups.ranges_of(dataset) {
            out.insert(home(owner));
        }
        out
    }

    /// The databases one read of `dataset` asks, by the rows of it just
    /// read, where this member's view of its ranges' owners was read
    /// before a move (step 3d; sections 5 and 6.4; the book's stale read of
    /// merge-queue run 45104369464, the same shape here). A member reads
    /// the writer groups at its start, every few seconds and on a write
    /// routed again, and a reader writes nothing: until its next look, a
    /// read went by the view to a range's source, which answers nothing of
    /// a range it let go, while the read's `read_after` had passed on the
    /// target's head. Each database answers the ranges its own rows say
    /// are read there, so a read needs only the right databases.
    ///
    /// - **Its owners' homes asked first** ([`Self::homes`]), one read of
    ///   each, on the pool's own wait as the read's rows are: theirs where
    ///   they have begun the dataset and each range one of them let go is
    ///   held by another of them, at or past where it was let go.
    /// - **Every other's on that wait too** where the homes have begun
    ///   nothing of the dataset: held away from home -- the database count
    ///   raised, the dataset not moved home yet -- it is read where it is
    ///   held, a database the read needs as it needs its home (the review
    ///   of 2026-11-23 of this routing, finding 1).
    /// - **A dataset no database has begun** is its home's to answer,
    ///   empty: asked of every other once, none holding a row of it, the
    ///   member keeps that for its reads, and asks its home alone until
    ///   its home begins it or its owner changes. Main answered so once it had looked (the same review,
    ///   finding 6).
    /// - **Every other's for 1 s at most** only where a home holds a
    ///   move's pointer of a range none of them holds: each holding a
    ///   range of the dataset is asked as well. A range a split closed
    ///   sends no read on: it moves nowhere, and where it was split in the
    ///   database it moved to, its closed row there is what its source's
    ///   pointer is held by.
    /// - **Refused UNAVAILABLE** where such a database cannot be asked:
    ///   never answered without a range a move took there or a dataset
    ///   held there, nor held for a pool's 30 s by the outage of a
    ///   database only a pointer names (the review of 2026-11-23, finding
    ///   4).
    /// - **This read's alone**: the view is never written here (the same
    ///   review, finding 3). A reader's replicas share it with its own
    ///   stores, and one behind a move would write the owner before it.
    ///
    /// Where no ownership record is wired only: with one, the record's map
    /// routes the read ([`Self::by_record`]) and no database is asked
    /// where a range is.
    ///
    /// INTERIM(v32): a stop-gap for a view of the owners read on a timer, where no ownership record is wired; gone when every member is wired the record (DL 2026-12-20, CTO batch 2026-12-20b, P1)
    fn follow_owners(&self, dataset: &str) -> Result<std::collections::BTreeSet<u32>> {
        let mut databases = self.homes(dataset);
        if self.stores.len() == 1 || dataset == meridian_changes::CONTROL {
            return Ok(databases);
        }
        // Each row read where it is: written there, or a move's pointer to
        // a group whose home it is (its target, not opened yet).
        let mut rows: Vec<Standing> = Vec::new();
        for d in &databases {
            rows.extend(self.database(*d).standing_of(dataset, false)?);
        }
        // Each range's row furthest on among those read where they are: a
        // written row a failed move left behind a pointer stands for
        // nothing (the review of the book's fix, finding 1). One a split
        // closed where it moved to stands for it as an open one does, at
        // or past its source's pointer (the review of 2026-11-23 of this
        // routing, finding 4).
        let mut held: BTreeMap<&str, u64> = BTreeMap::new();
        for row in rows.iter().filter(|row| row.served) {
            let at = held.entry(row.partition.as_str()).or_insert(row.head);
            *at = (*at).max(row.head);
        }
        let begun = rows.iter().any(|row| row.head > 0 && row.served);
        let astray = rows.iter().any(|row| {
            !row.closed
                && !row.served
                && held
                    .get(row.partition.as_str())
                    .is_none_or(|at| *at < row.head)
        });
        // Begun nowhere when every database was last asked: its home's
        // answer is the read's.
        let key = (dataset.to_string(), self.groups.owner_by(dataset, dataset));
        let nowhere = rows.is_empty()
            && self
                .nowhere
                .lock()
                .expect("nowhere poisoned")
                .contains(&key);
        if (!begun && !nowhere) || astray {
            let others: Vec<u32> = (0..self.count())
                .filter(|d| !databases.contains(d))
                .collect();
            for d in others {
                // On the short wait only where a pointer sent the read on.
                let asked = self.database(d).standing_of(dataset, astray).map_err(|failed| {
                    StoreError::Unavailable(format!(
                        "dataset {dataset}'s ranges in database {d}, which may hold one, could not be read ({failed}): ask again"
                    ))
                })?;
                if asked.iter().any(|row| !row.closed && row.served) {
                    databases.insert(d);
                }
                rows.extend(asked);
            }
        }
        if rows.is_empty() {
            self.nowhere.lock().expect("nowhere poisoned").insert(key);
        }
        Ok(databases)
    }

    /// `read` of `datasets`, each in the databases its items are in, held
    /// to what those databases answered: each range once, from the
    /// snapshot its rows came from ([`Self::asked`], [`Answered::whole`]).
    /// Each database answers from its own snapshot the ranges its rows say
    /// are read there, so a range let go between this read's routing and a
    /// database's snapshot was answered by neither -- its rows from long
    /// before lost -- and one taken between two databases' snapshots, or
    /// standing between a switch's two commits, by both.
    ///
    /// - **Where the ownership record is wired** ([`Self::by_record`]):
    ///   routed by the record's map, and the items' heads read in each
    ///   read's own snapshot (M2 section 5 rules 3 and 4). A read a move
    ///   went by is discarded and, where `again`, made again once with a
    ///   fresh map, then refused retryably. Never again where `again` is
    ///   not said: a read handing its rows on as it goes has handed them.
    /// - **Where it is not**: followed to its databases by every database's
    ///   rows ([`Self::follow_owners`]) and refused UNAVAILABLE where what
    ///   they answered is not each range once (the review of 2026-11-23,
    ///   finding 1; of this routing, findings 3, 5 and 6): no second look,
    ///   which another snapshot again could not hold the rows to.
    ///
    /// Nothing is held back to say so: a caller handed rows before a
    /// refusal drops them with it, as on any failed read.
    fn standing<T>(
        &self,
        datasets: &[String],
        again: bool,
        mut read: impl FnMut(&BTreeMap<String, std::collections::BTreeSet<u32>>, &Answered) -> Result<T>,
    ) -> Result<T> {
        if self.stores.len() > 1 && datasets.iter().all(|d| d != meridian_changes::CONTROL) {
            if let Some(open) = self.own().record_open() {
                return self.by_record(&*open, datasets, again, read);
            }
        }
        // INTERIM(v32): a read where no ownership record is wired -- a writer with no Lease takes no seat, and a reader is wired none -- is routed by every database's rows and refused, never read again, until every member is wired the record (DL 2026-12-20, CTO batch 2026-12-20b, P1) and the record alone routes it
        let mut followed = BTreeMap::new();
        for dataset in datasets {
            if !followed.contains_key(dataset) {
                followed.insert(dataset.clone(), self.follow_owners(dataset)?);
            }
        }
        let answered = Answered::default();
        if self.stores.len() == 1 {
            return read(&followed, &answered);
        }
        for dataset in followed.keys() {
            // What a test arms to move a range between the two.
            meridian_changes::moves::points::reached("lake.read.routed", dataset)
                .map_err(StoreError::Unavailable)?;
        }
        let answer = read(&followed, &answered)?;
        answered.whole()?;
        Ok(answer)
    }

    /// [`Self::standing`] where the ownership record is wired (M2 2.3, the
    /// feed; section 5 rules 2 to 4): routed by the record's map, read on a
    /// miss and kept, never by asking a database where a range is; each
    /// item's head read in the read's own snapshot, in the database the
    /// record named, and the answer given only where each is open there
    /// and each range was answered once. Else discarded, and made again
    /// once with the map followed to the record's last change where
    /// `again`; refused retryably after that, or at once where not
    /// `again`, the map followed for the next ask. A record that does not
    /// answer refuses where the map must be read, naming the control
    /// database (section 5 rule 8; 6.1; T12): reads go on under the map
    /// held.
    fn by_record<T>(
        &self,
        open: &crate::partition_moves::OpenRecord,
        datasets: &[String],
        again: bool,
        mut read: impl FnMut(&BTreeMap<String, std::collections::BTreeSet<u32>>, &Answered) -> Result<T>,
    ) -> Result<T> {
        let mut fresh = false;
        loop {
            let routed = self.routed_by_record(open, datasets, fresh)?;
            for dataset in routed.followed.keys() {
                // What a test arms to move a range between the two (T7).
                meridian_changes::moves::points::reached("lake.read.routed", dataset)
                    .map_err(StoreError::Unavailable)?;
            }
            let answered = Answered::default();
            let answer = read(&routed.followed, &answered)?;
            match answered
                .where_named(&routed.items)
                .and_then(|()| answered.whole())
                .and_then(|()| answered.under(&routed))
            {
                Ok(()) => return Ok(answer),
                Err(_) if again && !fresh => fresh = true,
                Err(crossed) => {
                    if !fresh {
                        // For the next ask: refused, it is not read again.
                        let _ = self.owner_map(open, datasets, true);
                    }
                    // Lowered past its group, asking again does not help.
                    // INTERIM(v32): past a lowered count of writer groups, in a lake of several databases, a range that the group the count places it in has written is refused to every read until the count is raised again, its head above the token of the record's row for it; ended by rows part 6, a lowering refused while a going group holds an item (M2 4.3 step 8)
                    return Err(match routed.past_the_count {
                        Some(words) => StoreError::Unavailable(words),
                        None => crossed,
                    });
                }
            }
        }
    }

    /// Where a read of `datasets` goes by the record's map, followed first
    /// where `fresh`: each dataset to the databases the record names for
    /// its items, and each item at its database and token. A dataset the
    /// record holds no item of, the map followed, was never begun: its
    /// owner's home answers it, empty. An item the record places in no
    /// database is unserved, refused by name (M2 T22).
    fn routed_by_record(
        &self,
        open: &crate::partition_moves::OpenRecord,
        datasets: &[String],
        fresh: bool,
    ) -> Result<Routed> {
        let mut routed = Routed {
            followed: BTreeMap::new(),
            items: BTreeMap::new(),
            begun: Default::default(),
            past_the_count: None,
        };
        for (dataset, items) in self.owner_map(open, datasets, fresh)? {
            let mut databases = std::collections::BTreeSet::new();
            for (item, assigned) in items {
                let database = match assigned.database {
                    Some(database) if database < self.count() => database,
                    Some(past) => {
                        return Err(StoreError::Unavailable(
                            meridian_changes::reach::out_of_reach(LAKE, &item, past),
                        ))
                    }
                    None => {
                        return Err(StoreError::Unavailable(format!(
                            "range {item} is in no database the ownership record names: ask again"
                        )))
                    }
                };
                databases.insert(database);
                if routed.past_the_count.is_none() {
                    routed.past_the_count =
                        self.past_the_count(&item, (Some(assigned.writer_group), database));
                }
                if named::rows_were_there(&item, &assigned) {
                    routed.begun.insert(item.clone());
                }
                routed.items.insert(item, (database, assigned.token));
            }
            if databases.is_empty() {
                let home = meridian_changes::databases::of_group(
                    self.groups.owner_by(&dataset, &dataset),
                    self.count(),
                );
                databases.insert(home);
            }
            routed.followed.insert(dataset, databases);
        }
        Ok(routed)
    }

    /// `owners` followed to the record's last change, listed where it was
    /// never read (M2 2.3, the feed: list-then-watch). A record that does
    /// not answer refuses, naming the control database (T12); the map
    /// held is kept as it was.
    fn followed(owners: &mut Owners, open: &crate::partition_moves::OpenRecord) -> Result<()> {
        let unread = |failed: String| {
            StoreError::Unavailable(format!(
                "where the lake's ranges are could not be read: {}: ask again",
                meridian_changes::seat::silent_where_cancelled(failed)
            ))
        };
        let mut client =
            open().map_err(|failed| unread(meridian_changes::seat::silent(&failed)))?;
        match owners.follower.as_mut() {
            Some(follower) => {
                follower.follow(&mut client).map_err(unread)?;
            }
            None => {
                owners.follower = Some(
                    meridian_changes::feed::Follower::list(&mut client, LAKE, None)
                        .map_err(unread)?,
                );
            }
        }
        owners.index();
        Ok(())
    }

    /// Each of `datasets`' items as the record's map holds them: listed at
    /// the first ask, followed to the record's last change where `fresh`,
    /// or where one of `datasets` has no item in it (a miss: placed since
    /// the map was read, or never). A record that does not answer refuses,
    /// naming the control database (T12); the map held is kept.
    #[allow(clippy::type_complexity)]
    fn owner_map(
        &self,
        open: &crate::partition_moves::OpenRecord,
        datasets: &[String],
        fresh: bool,
    ) -> Result<
        Vec<(
            String,
            Vec<(String, meridian_changes::assignment::Assigned)>,
        )>,
    > {
        let mut owners = self.owners.lock().expect("owners poisoned");
        let missed = |owners: &Owners| datasets.iter().any(|dataset| owners.of(dataset).is_empty());
        if fresh || owners.follower.is_none() || missed(&owners) {
            Self::followed(&mut owners, open)?;
        }
        let mut out: Vec<(
            String,
            Vec<(String, meridian_changes::assignment::Assigned)>,
        )> = Vec::new();
        for dataset in datasets {
            if !out.iter().any(|(held, _)| held == dataset) {
                out.push((dataset.clone(), owners.of(dataset)));
            }
        }
        Ok(out)
    }

    /// [`Self::standing`] for a read of one dataset, by its databases.
    fn standing_one<T>(
        &self,
        dataset: &str,
        again: bool,
        mut read: impl FnMut(&std::collections::BTreeSet<u32>, &Answered) -> Result<T>,
    ) -> Result<T> {
        self.standing(&[dataset.to_string()], again, |followed, answered| {
            read(&followed[dataset], answered)
        })
    }

    /// `read` of database `d`, what it answered of each range kept in
    /// `answered`: its rows of the read's datasets in `lake_partition`,
    /// from the snapshot the read's rows came from.
    fn asked<T>(
        &self,
        d: u32,
        answered: &Answered,
        read: impl FnOnce(&PostgresStore) -> Result<T>,
    ) -> Result<T> {
        let store = self.database(d);
        let (answer, noted) = crate::postgres::standing_during(|| read(store));
        answered
            .0
            .borrow_mut()
            .extend(noted.into_iter().filter(|row| row.database == d));
        // Its session's own words name no database.
        answer.map_err(|failed| match failed {
            StoreError::Unavailable(words) if !words.contains("ask again") => {
                StoreError::Unavailable(format!(
                    "lake database {d}, which this read needs, could not be read ({words}): ask \
                     again"
                ))
            }
            other => other,
        })
    }

    /// Database 0's own writes: refused on a member whose group writes
    /// another database (the store's own work is group 0's).
    fn home_writes(&self) -> Result<&Arc<PostgresStore>> {
        if !Arc::ptr_eq(self.own(), self.home()) {
            return Err(StoreError::Unavailable(format!(
                "the lake's own records are database 0's, which writer group {} does not write",
                self.groups.mine()
            )));
        }
        Ok(self.home())
    }

    /// `datasets` in order, in runs of one database each: a read answering
    /// them in order reads each run from its database in turn.
    fn runs(
        followed: &BTreeMap<String, std::collections::BTreeSet<u32>>,
    ) -> Vec<(u32, Vec<String>)> {
        let mut runs: Vec<(u32, Vec<String>)> = Vec::new();
        for (dataset, databases) in followed {
            // A dataset whose ranges are in several databases is read from
            // each, each answering its own ranges (step 3d).
            for d in databases {
                match runs.last_mut() {
                    Some((at, run)) if at == d => run.push(dataset.clone()),
                    _ => runs.push((*d, vec![dataset.clone()])),
                }
            }
        }
        runs
    }

    /// Database 0's aliases, closed-day re-checks and assessments copied
    /// into every other database that should hold them, where missing:
    /// answers what each database was missing. Run whenever a member starts
    /// and at each sweep, and after each annotation database 0 keeps, so a
    /// crash between databases is repaired.
    pub fn reconcile(&self) -> Result<Vec<Repaired>> {
        let mut repaired = vec![Repaired::default(); self.stores.len()];
        if self.stores.len() < 2 {
            return Ok(repaired);
        }
        let aliases = self.home().alias_rows()?;
        for (d, store) in self.stores.iter().enumerate().skip(1) {
            repaired[d].aliases = store.copy_aliases(&aliases)?;
        }
        let amendments = self.home().closed_day_amendments()?;
        for chunk in amendments.chunks(RECONCILE_PAGE) {
            for (d, part) in self.by_database(chunk, |a| &a.dataset)? {
                if d != 0 {
                    repaired[d as usize].amendments += self.database(d).copy_amendments(&part)?;
                }
            }
        }
        let assessments = self.home().assessments()?;
        for chunk in assessments.chunks(RECONCILE_PAGE) {
            for (d, part) in self.by_database(chunk, |a| &a.dataset)? {
                if d != 0 {
                    repaired[d as usize].assessments += self.database(d).copy_assessments(&part)?;
                }
            }
        }
        Ok(repaired)
    }

    /// [`Self::reconcile`], saying what any database was missing.
    pub fn reconcile_and_say(&self) {
        match self.reconcile() {
            Ok(repaired) => {
                for (d, found) in repaired.iter().enumerate() {
                    if found.any() {
                        tracing::warn!(
                            database = d,
                            aliases = found.aliases,
                            amendments = found.amendments,
                            assessments = found.assessments,
                            "a lake database was missing what database 0 kept about its rows: copied"
                        );
                    }
                }
            }
            Err(failed) => {
                tracing::warn!(%failed, "the lake's databases were not reconciled; again at the next sweep")
            }
        }
    }

    /// Each database past the first's own control journal relayed into
    /// database 0's, each record once: answers how many were new. Group
    /// 0's, which writes database 0.
    pub fn relay(&self) -> Result<usize> {
        let home = self.home_writes()?;
        let mut relayed = 0;
        for store in self.stores.iter().skip(1) {
            relayed += home.relay_control(&store.control_entries()?)?;
        }
        Ok(relayed)
    }

    // INTERIM(v32): closed-day re-checks and quality assessments go to the database of their dataset, not of the row's range, and a move copies neither, so a range moved to another database reads its rows with the old flag, one never split until the next reconcile and a split child until v32 item 2's stage 2 copies each to every database holding a range of its dataset, through `reconcile`
    fn by_database<T: Clone>(
        &self,
        items: &[T],
        dataset: impl Fn(&T) -> &String,
    ) -> Result<BTreeMap<u32, Vec<T>>> {
        let mut out: BTreeMap<u32, Vec<T>> = BTreeMap::new();
        for item in items {
            out.entry(self.of(dataset(item))?)
                .or_default()
                .push(item.clone());
        }
        Ok(out)
    }

    /// `items`, recorded in database 0, copied by `copy` into each one's
    /// dataset's own database. One not copied is said, as `what`, and the
    /// next reconcile copies it: one whose database cannot be told keeps no
    /// other from its own.
    fn copied_out<T: Clone>(
        &self,
        items: &[T],
        dataset: impl Fn(&T) -> &String,
        what: &str,
        copy: impl Fn(&PostgresStore, &[T]) -> Result<u64>,
    ) {
        let mut told: BTreeMap<u32, Vec<T>> = BTreeMap::new();
        for item in items {
            match self.of(dataset(item)) {
                Ok(d) => told.entry(d).or_default().push(item.clone()),
                Err(failed) => {
                    tracing::warn!(dataset = dataset(item), %failed, "{what} were not copied into their dataset's lake database; the next reconcile copies them")
                }
            }
        }
        for (d, part) in told {
            if d != 0 {
                if let Err(failed) = copy(self.database(d), &part) {
                    tracing::warn!(database = d, %failed, "{what} were not copied into a lake database; the next reconcile copies them");
                }
            }
        }
    }

    /// A read's rows from each run's database in turn, merged in the order
    /// one database answers them: by dataset, then as each answered.
    fn read_runs(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        self.standing(&query.datasets, false, |followed, answered| {
            self.read_routed(query, Self::runs(followed), answered, each)
        })
    }

    /// [`Self::read_runs`]' rows, from `runs`.
    fn read_routed(
        &self,
        query: &Query,
        runs: Vec<(u32, Vec<String>)>,
        answered: &Answered,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        if runs.len() <= 1 {
            let d = runs.first().map_or(0, |(d, _)| *d);
            return self.asked(d, answered, |store| store.read_each(query, each));
        }
        // A dataset read from several databases (step 3d): a key last
        // written before its range moved may be answered by the source's
        // database from the range's parent and by the target's once
        // restated there -- the one in force is the latest.
        let spans = {
            let mut seen = std::collections::BTreeSet::new();
            runs.iter()
                .flat_map(|(_, datasets)| datasets.iter())
                .any(|dataset| !seen.insert(dataset.clone()))
        };
        if spans && matches!(query.when, crate::store::When::Latest { .. }) {
            let mut latest: BTreeMap<(String, i16, String), Observation> = BTreeMap::new();
            for (d, datasets) in runs {
                let mut part = query.clone();
                part.datasets = datasets;
                let mut later = |row: Observation| {
                    let key = (
                        row.dataset().to_string(),
                        row.data_type().code(),
                        row.meta().row_key.clone(),
                    );
                    match latest.get(&key) {
                        Some(held) if force_order(held) >= force_order(&row) => {}
                        _ => {
                            latest.insert(key, row);
                        }
                    }
                    Ok(())
                };
                self.asked(d, answered, |store| store.read_each(&part, &mut later))?;
            }
            for row in latest.into_values() {
                each(row)?;
            }
            return Ok(());
        }
        for (d, datasets) in runs {
            let mut part = query.clone();
            part.datasets = datasets;
            self.asked(d, answered, |store| store.read_each(&part, each))?;
        }
        Ok(())
    }
}

impl Store for Spread {
    fn record(&self, dataset: &str, rows: Vec<Observation>, now_ns: i64) -> Result<Recorded> {
        // Where each range's head is (step 3d; ruled 2026-11-14).
        self.routed(dataset, vec![rows], &[], |store, mut parts, _| {
            vec![store.record(dataset, parts.pop().unwrap_or_default(), now_ns)]
        })
        .pop()
        .unwrap_or_else(|| Ok(Recorded::default()))
    }

    fn record_parts(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<ShardStamp>],
        now_ns: i64,
    ) -> Vec<Result<Recorded>> {
        self.routed(dataset, parts, shards, |store, parts, shards| {
            store.record_parts(dataset, parts, shards, now_ns)
        })
    }

    fn serve_unkept(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        readers: &[String],
        shard: Option<&ShardStamp>,
        now_ns: i64,
    ) -> Result<Recorded> {
        self.routed(
            dataset,
            vec![rows],
            &[shard.cloned()],
            |store, mut parts, shards| {
                vec![store.serve_unkept(
                    dataset,
                    parts.pop().unwrap_or_default(),
                    readers,
                    shard_at(shards, 0),
                    now_ns,
                )]
            },
        )
        .pop()
        .unwrap_or_else(|| Ok(Recorded::default()))
    }

    fn take_shard(
        &self,
        took: meridian_domain::v1::ShardTookOver,
        taking: &meridian_changes::shard_fence::Taking,
    ) -> Result<meridian_domain::v1::ShardTookOver> {
        // Numbered at home, where the control partition is; every other
        // database is raised by the group's raise (step 3d, item 32).
        self.own().take_shard(took, taking)
    }

    fn record_shard_take(&self, took: &meridian_domain::v1::ShardTookOver) -> Result<()> {
        self.own().record_shard_take(took)
    }

    fn raise_shard(
        &self,
        instance: &str,
        shard: u32,
        epoch: u64,
        admit: Option<meridian_changes::shard_fence::Admit>,
    ) -> Result<u64> {
        // Every database this group may write a part to: a range moved
        // between databases is written where its head is (step 3d).
        let mut held = 0;
        for store in &self.stores {
            held = held.max(store.raise_shard(instance, shard, epoch, admit)?);
        }
        Ok(held)
    }

    fn reseat_shards(&self) -> Result<usize> {
        // Every database, each from database 0's rows (review c5a L1,
        // c5a3 H1): a database added later holds them before it serves.
        let mut raised = 0;
        for store in &self.stores {
            raised += store.reseat_shards()?;
        }
        Ok(raised)
    }

    fn in_stream(&self, identity: i64) {
        for store in &self.stores {
            store.in_stream(identity);
        }
    }

    fn write_ahead_carried(&self, from: &str, to: &str, made_ns: i64) -> Result<bool> {
        // In every database: a group's places kept before the count was
        // raised are still its own (step 3d), each carried where it is.
        let mut carried = false;
        for store in &self.stores {
            carried |= store.write_ahead_carried(from, to, made_ns)?;
        }
        Ok(carried)
    }

    fn write_ahead_position(&self, stream: &str) -> Result<Option<WriteAheadPosition>> {
        if let Some(at) = self.own().write_ahead_position(stream)? {
            return Ok(Some(at));
        }
        // None at home: its group committed in another database before the
        // count was raised (step 3d; "lake loss is re-sent, never silent").
        // That position is carried home with nothing else, so the writer
        // goes on from it and a run the stream dropped past it is a gap --
        // never mistaken for a group's first start. Never a point a switch
        // kept beside a pointer, which is the source's (finding 4).
        let Some(at) = self.furthest_position(stream, self.groups.mine())? else {
            return Ok(None);
        };
        self.own().record_write_ahead(
            WriteAheadBatch {
                stream: stream.to_string(),
                after: None,
                through: at,
                ..Default::default()
            },
            meridian_changes::now_ns(),
        )?;
        self.own().write_ahead_position(stream)
    }

    fn read_owners_again(&self) -> Result<()> {
        if self.stores.len() == 1 {
            self.own().read_owners()?;
            return Ok(());
        }
        // Where the ownership record is wired, the view is a cache of its
        // feed (M2 2.3): the map followed to the record's last change, each
        // item's group as the record names it, and no lake database asked.
        if let Some(open) = self.own().record_open() {
            let named: Vec<(String, u32)> = {
                let mut owners = self.owners.lock().expect("owners poisoned");
                Self::followed(&mut owners, &*open)?;
                owners
                    .by_item
                    .iter()
                    .map(|(item, assigned)| (item.clone(), assigned.writer_group))
                    .collect()
            };
            for (item, group) in named {
                self.groups.assign(&item, Some(group));
            }
            return Ok(());
        }
        // Each range's group as its furthest row names it, a written row
        // before a move's pointer at the same head -- never the last
        // database read (the review's C4).
        let mut furthest: BTreeMap<String, ((u64, bool), Option<u32>)> = BTreeMap::new();
        for store in &self.stores {
            for (partition, named, head, written) in store.owner_rows()? {
                let at = (head, written);
                if furthest.get(&partition).is_none_or(|(held, _)| *held < at) {
                    furthest.insert(partition, (at, named));
                }
            }
        }
        for (partition, (_, named)) in furthest {
            if let Some(group) = named {
                self.groups.assign(&partition, Some(group));
            }
        }
        Ok(())
    }

    fn group_position(&self, key: &str, group: u32) -> Result<Option<WriteAheadPosition>> {
        // Where the group keeps it: at its home, else where it was before
        // the count was raised (step 3d). Its home's first, never the
        // furthest: a range's switch between databases keeps, beside the
        // source's pointer, the place its target takes the range's rows
        // from under the target's own key, which is the source's place and
        // not one the target has committed to.
        let home = meridian_changes::databases::of_group(group, self.count());
        if let Some(at) = self.database(home).write_ahead_position(key)? {
            return Ok(Some(at));
        }
        self.furthest_position(key, group)
    }

    fn least_point(&self, stream: &str) -> Result<crate::store::LeastPoint> {
        let mut least = crate::store::LeastPoint::default();
        for store in &self.stores {
            let point = store.least_point(stream)?;
            least.at = least.at.into_iter().chain(point.at).min();
            least.ranges.extend(point.ranges);
            // A test makes an open here, between the databases' reads.
            if cfg!(debug_assertions) {
                meridian_changes::moves::points::reached("lake.lowest.database", stream)
                    .map_err(crate::store::StoreError::Unavailable)?;
            }
        }
        Ok(least)
    }

    fn range_between(&self, dataset: &str) -> Result<bool> {
        if self.stores.len() == 1 {
            return Ok(false);
        }
        // Each of its ranges by its furthest row, a written one before a
        // move's pointer at the same head: a range whose furthest is a
        // pointer was let go and is not opened yet.
        let mut furthest: BTreeMap<String, (u64, bool)> = BTreeMap::new();
        for store in &self.stores {
            for (range, head, written) in store.rows_of(dataset)? {
                let at = (head, written);
                if furthest.get(&range).is_none_or(|held| *held < at) {
                    furthest.insert(range, at);
                }
            }
        }
        Ok(furthest.values().any(|(_, written)| !written))
    }

    fn write_ahead_part(
        &self,
        key: &str,
        group: u32,
        sequence: u64,
    ) -> Result<Option<crate::store::Counts>> {
        // Kept with the group's position, wherever that was at each take.
        let mut all: Option<crate::store::Counts> = None;
        for store in &self.stores {
            if let Some(part) = store.write_ahead_part(key, group, sequence)? {
                all.get_or_insert_with(Default::default).add(part);
            }
        }
        Ok(all)
    }

    fn write_ahead_refused(&self, key: &str, group: u32, sequence: u64) -> Result<Option<String>> {
        // Kept with the group's part, wherever its position was then.
        for store in &self.stores {
            if let Some(refused) = store.write_ahead_refused(key, group, sequence)? {
                return Ok(Some(refused));
            }
        }
        Ok(None)
    }

    fn record_write_ahead(
        &self,
        mut batch: WriteAheadBatch,
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        // Each part where its ranges' heads are (step 3d; ruled
        // 2026-11-14): those wholly this member's own database's with the
        // stream's position, in one transaction; the rest first, each in
        // its own database -- a batch refused after them is taken again,
        // and each row is recorded once.
        let mine = self.groups.mine();
        let own = meridian_changes::databases::of_group(mine, self.count());
        let mut answers: Vec<Option<Result<Recorded>>> =
            (0..batch.parts.len()).map(|_| None).collect();
        let mut parts = std::mem::take(&mut batch.parts);
        let shards = std::mem::take(&mut batch.shards);
        let sizes: Vec<usize> = parts.iter().map(|(_, rows)| rows.len()).collect();
        // Each counted write's parts by their places here; what its parts
        // committed elsewhere did, counted with them (spec 6.7), each range
        // by where its source stood when it last moved to this group.
        // INTERIM(v32): a database that does not say where a range's source stood when it moved here is taken as holding no such move, so rows of a write found unchanged that the source counted before the move are counted again; ended by rows PR 1b
        let taken_from = |range: &str| {
            self.stores
                .iter()
                .filter_map(|store| store.taken_from(&[range.to_string()]).ok())
                .filter_map(|taken| taken.get(range).copied())
                .max()
        };
        let mut round = 0;
        loop {
            let mut places = Vec::new();
            let mut here = Vec::new();
            for (at, (dataset, rows)) in parts.iter_mut().enumerate() {
                if answers[at].is_some() {
                    continue;
                }
                // INTERIM(v32): a key the lake holds no version of, in two writes of one batch, the stream's or two callers' in one lane, under a record and the one that replaced it, where one writer group writes the two subjects' ranges in two databases: each write is routed by its own subject, so the key is begun in both databases and both are answered a success, in the stream only where the first write's range is in the group's own database, which commits last; ended in v32.2 (A2) by `routed` taking a batch's anchors once over all its rows of the dataset, proved on both paths
                if self.write_dbs(dataset, rows)?.iter().all(|d| *d == own) {
                    places.push(at);
                    here.push((dataset.clone(), rows.clone()));
                    continue;
                }
                let shard = shard_at(&shards, at).cloned();
                let done = self
                    .routed(
                        dataset,
                        vec![std::mem::take(rows)],
                        &[shard],
                        |store, parts, shards| store.record_parts(dataset, parts, shards, now_ns),
                    )
                    .pop()
                    .unwrap_or_else(|| Ok(Recorded::default()));
                // Refused there: the batch refused whole before its position
                // commits, and taken again, as this member's own database
                // refuses it (step 3d; M2 section 5 rule 8).
                // INTERIM(v32): a row recorded in one database, its batch then refused for another, is found unchanged when the batch is taken again and is not published live a second time, so where the first take stopped before publishing it, live readers hear it only by catching up; until a row found recorded and never published is published as its write is taken again
                if let Some(refused) = crate::postgres::write_ahead_refusal(done.as_ref().err()) {
                    return Err(refused);
                }
                answers[at] = Some(done);
            }
            for counted in &mut batch.counted {
                let mut left = Vec::new();
                for place in std::mem::take(&mut counted.parts) {
                    match (&mut answers[place], &parts[place]) {
                        (None, _) => left.push(place),
                        (Some(Ok(done)), (dataset, _)) => {
                            let did = counted.did_and_answers(dataset, done, &taken_from);
                            counted.already.add(did);
                        }
                        // Refused there by the lake's rule 5: kept with
                        // the part, for the group answering the write.
                        (Some(Err(failed)), _) => counted.refuse(failed, sizes[place]),
                    }
                }
                counted.parts = left;
            }
            let mut mine_here = batch.clone();
            mine_here.parts = here;
            mine_here.shards = places
                .iter()
                .map(|at| shard_at(&shards, *at).cloned())
                .collect();
            for counted in &mut mine_here.counted {
                for place in &mut counted.parts {
                    *place = places.binary_search(place).unwrap_or(usize::MAX);
                }
            }
            match self.own().record_write_ahead(mine_here, now_ns) {
                // A part moved from home, or begun elsewhere, since it was
                // routed: nothing committed, and routed again.
                Err(StoreError::NotOwned { partition, group })
                    if group == mine && round < ROUTED_AGAIN =>
                {
                    self.route_again(&partition);
                    round += 1;
                }
                done => {
                    for (at, result) in places.into_iter().zip(done?) {
                        answers[at] = Some(result);
                    }
                    break;
                }
            }
        }
        Ok(answers
            .into_iter()
            .map(|answer| answer.unwrap_or_else(|| Ok(Recorded::default())))
            .collect())
    }

    fn write_ahead_found(&self, stream: &str) -> Result<(Vec<Dropped>, BTreeMap<String, i64>)> {
        // Every database's: a group's runs and valid times found before the
        // count was raised are still its own (step 3d).
        let (mut dropped, mut valid) = self.own().write_ahead_found(stream)?;
        for store in &self.stores {
            if Arc::ptr_eq(store, self.own()) {
                continue;
            }
            let (more, times) = store.write_ahead_found(stream)?;
            for run in more {
                if !dropped.iter().any(|held| held.first == run.first) {
                    dropped.push(run);
                }
            }
            for (dataset, at) in times {
                let held = valid.entry(dataset).or_insert(at);
                *held = (*held).max(at);
            }
        }
        dropped.sort_by_key(|run| run.first);
        Ok((dropped, valid))
    }

    fn record_gap(&self, gap: &meridian_domain::v1::DatasetGap) -> Result<()> {
        self.own().record_gap(gap)
    }

    fn dataset_gaps(&self) -> Result<Vec<meridian_domain::v1::DatasetGap>> {
        // Each database's own, a gap kept once in the one its dataset is in.
        let mut out = Vec::new();
        for store in &self.stores {
            out.extend(store.dataset_gaps()?);
        }
        out.sort_by_key(|gap| gap.recorded_at_ns);
        Ok(out)
    }

    fn record_switches(&self, switches: &[meridian_domain::v1::SourceSwitched]) -> Result<()> {
        self.home_writes()?.record_switches(switches)
    }

    fn record_assignments(&self, groups: Groups, at_ns: i64) -> Result<usize> {
        // Database 0's record of every database's datasets.
        let home = self.home_writes()?;
        let mut recorded = home.record_assignments(groups, at_ns)?;
        for store in self.stores.iter().skip(1) {
            recorded += home.record_assignments_of(store, groups, at_ns)?;
        }
        Ok(recorded)
    }

    fn source_switches(&self) -> Result<Vec<meridian_domain::v1::SourceSwitched>> {
        self.home().source_switches()
    }

    fn split_partition(
        &self,
        partition: &str,
        split_by: &str,
        reason: &str,
        now_ns: i64,
    ) -> Result<meridian_domain::v1::PartitionSplit> {
        self.own()
            .split_partition(partition, split_by, reason, now_ns)
    }

    fn splits(&self) -> Result<Vec<meridian_domain::v1::PartitionSplit>> {
        // Each split once: kept in its range's database, and relayed.
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for store in &self.stores {
            for split in store.splits()? {
                if seen.insert((split.parent.clone(), split.closing_sequence)) {
                    out.push(split);
                }
            }
        }
        out.sort_by_key(|split| split.split_at_ns);
        Ok(out)
    }

    fn read(&self, query: &Query) -> Result<Vec<Observation>> {
        // Collected before it is answered, so a read a move went by is made
        // again whole ([`Self::standing`]).
        self.standing(&query.datasets, true, |followed, answered| {
            let mut out = Vec::new();
            self.read_routed(query, Self::runs(followed), answered, &mut |row| {
                out.push(row);
                Ok(())
            })?;
            Ok(out)
        })
    }

    fn read_each(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        self.read_runs(query, each)
    }

    fn rows_at(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        self.rows_over(data_type, places, as_of_ns)
    }

    fn heads(&self) -> Result<BTreeMap<String, u64>> {
        // A range moved between databases has a head in each, its source's
        // stopped at the switch: the furthest is its own (step 3d).
        let mut out: BTreeMap<String, u64> = BTreeMap::new();
        for store in &self.stores {
            for (partition, head) in store.heads()? {
                let at = out.entry(partition).or_insert(head);
                *at = (*at).max(head);
            }
        }
        Ok(out)
    }

    fn counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        // A dataset whose ranges are in several databases: each database's
        // count of the ranges read there, summed (step 3d).
        self.summed(
            |store| store.counts(),
            |sum, (rows, unconverted)| {
                sum.0 += rows;
                sum.1 += unconverted;
            },
        )
    }

    fn rows_in_force(&self) -> Result<BTreeMap<String, u64>> {
        self.summed(|store| store.rows_in_force(), |sum, n| *sum += n)
    }

    fn unconverted_counts(&self) -> Result<BTreeMap<String, u64>> {
        self.summed(|store| store.unconverted_counts(), |sum, n| *sum += n)
    }

    fn lowest_kept(&self, dataset: &str) -> Result<Option<u64>> {
        self.holding(dataset)?.lowest_kept(dataset)
    }

    fn set_priority(
        &self,
        priority: &SourcePriority,
        against_updated_at_ns: i64,
    ) -> Result<std::result::Result<SourcePriority, Stale>> {
        self.home_writes()?
            .set_priority(priority, against_updated_at_ns)
    }

    fn priorities(&self) -> Result<Vec<SourcePriority>> {
        self.home().priorities()
    }

    fn priority_changes(&self) -> Result<Vec<SourcePriority>> {
        self.home().priority_changes()
    }

    fn record_want(&self, change: &WantChange) -> Result<()> {
        self.home_writes()?.record_want(change)
    }

    fn want_changes(&self) -> Result<Vec<WantChange>> {
        self.home().want_changes()
    }

    fn served(&self) -> Result<Vec<Served>> {
        let mut out = Vec::new();
        for store in &self.stores {
            out.extend(store.served()?);
        }
        out.sort_by_key(|served| served.at_ns);
        Ok(out)
    }

    fn remove_before(
        &self,
        dataset: &str,
        recorded_before_ns: i64,
        why: &str,
        now_ns: i64,
    ) -> Result<u64> {
        self.own()
            .remove_before(dataset, recorded_before_ns, why, now_ns)
    }

    fn removals(&self) -> Result<Vec<Removal>> {
        let mut out = Vec::new();
        for store in &self.stores {
            out.extend(store.removals()?);
        }
        out.sort_by_key(|removal| removal.at_ns);
        Ok(out)
    }

    fn count_miss(&self, instance: &str, at_ns: i64) -> Result<()> {
        self.home_writes()?.count_miss(instance, at_ns)
    }

    fn miss_counts(&self) -> Result<BTreeMap<String, u64>> {
        self.home().miss_counts()
    }

    fn keep_alias(&self, replaced: &str, stays: &str, at_ns: i64) -> Result<()> {
        // Kept and logged in database 0, then in every other database,
        // where rule 5 reads it in the record's own transaction; one that
        // does not take it now is repaired by the next reconcile.
        // INTERIM(v32): an alias not copied into one of the databases makes routing and placement differ there until the next reconcile copies it: a row under either record of the replacement is routed by the aliases database 0 keeps and judged or placed by those of the database it is written in, so a kept row restated under the other record is refused as another record's, and a row served and not kept is placed by its own subject's hash and not its key's anchor: refused as another writer group's, or served in another range of that database; no end is ruled
        self.home_writes()?.keep_alias(replaced, stays, at_ns)?;
        let alias = [(replaced.to_string(), stays.to_string(), at_ns)];
        for (d, store) in self.stores.iter().enumerate().skip(1) {
            if let Err(failed) = store.copy_aliases(&alias) {
                tracing::warn!(database = d, %failed, "an alias was not copied into a lake database; the next reconcile copies it");
            }
        }
        Ok(())
    }

    fn anchors(
        &self,
        dataset: &str,
        keys: &[(i16, String)],
    ) -> Result<BTreeMap<(i16, String), u16>> {
        // A key's latest is in the database of its range, so the databases
        // of the dataset's open ranges are asked -- where this member's
        // group writes its own, another's at its home -- and refuse where
        // one does not answer. Another is asked only where the ranges those
        // answered are not the whole dataset -- one not moved home yet, or a
        // move gone by -- and refuses only while what the rest answered is
        // not either: a database holding none of its ranges holds up nothing
        // (M2 6.2).
        let open = crate::range::leaves(&self.groups.ranges_of(dataset));
        let first: std::collections::BTreeSet<u32> = open
            .iter()
            .map(|(range, owner)| {
                // A guess at where to ask first: not told, its group's home.
                let home = meridian_changes::databases::of_group(*owner, self.count());
                match *owner == self.groups.mine() {
                    true => self.of(&range.partition).unwrap_or(home),
                    false => home,
                }
            })
            .collect();
        let others = (0..self.count()).filter(|d| !first.contains(d));
        let mut found = BTreeMap::new();
        let mut unread = None;
        let answered = Answered::default();
        for d in first.iter().copied().chain(others) {
            if !first.contains(&d) && answered.all_of(dataset) {
                return Ok(found);
            }
            let left: Vec<(i16, String)> = keys
                .iter()
                .filter(|key| !found.contains_key(*key))
                .cloned()
                .collect();
            if left.is_empty() {
                return Ok(found);
            }
            // Its ranges after its keys: one it still holds then, it held
            // when they were read.
            let store = self.database(d);
            let read = store
                .anchors(dataset, &left)
                .and_then(|anchors| Ok((anchors, store.standing_of(dataset, false)?)));
            match read {
                Ok((anchors, rows)) => {
                    found.extend(anchors);
                    answered.0.borrow_mut().extend(rows);
                }
                Err(failed) if first.contains(&d) => return Err(failed),
                Err(failed) => unread = Some(failed),
            }
        }
        match unread {
            Some(failed) if found.len() < keys.len() && !answered.all_of(dataset) => Err(failed),
            _ => Ok(found),
        }
    }

    fn aliases(&self) -> Result<BTreeMap<String, String>> {
        self.home().aliases()
    }

    fn keep_configuration(&self, event: &EntitlementsChangedEvent) -> Result<()> {
        self.home_writes()?.keep_configuration(event)
    }

    fn dated_range(&self, dataset: &str) -> Result<Option<(String, String)>> {
        self.dated_over(dataset)
    }

    fn dated_on(
        &self,
        dataset: &str,
        dates: &[String],
        after: u64,
        most: usize,
    ) -> Result<Vec<Observation>> {
        self.standing_one(dataset, true, |databases, answered| {
            let mut out = Vec::new();
            for d in databases {
                out.extend(self.asked(*d, answered, |store| {
                    store.dated_on(dataset, dates, after, most)
                })?);
            }
            if databases.len() > 1 {
                out.sort_by_key(|row| row.meta().sequence);
                out.truncate(most);
            }
            Ok(out)
        })
    }

    fn amend_closed_day(&self, amendments: &[ClosedDayAmendment]) -> Result<()> {
        // Recorded and logged in database 0, its outbox; copied into each
        // row's own database.
        self.home_writes()?.amend_closed_day(amendments)?;
        self.copied_out(
            amendments,
            |a| &a.dataset,
            "closed-day re-checks",
            |store, part| store.copy_amendments(part),
        );
        Ok(())
    }

    fn closed_day_amendments(&self) -> Result<Vec<ClosedDayAmendment>> {
        self.home().closed_day_amendments()
    }

    fn closed_day_counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        // Each counted where its rows are: a re-check database 0 keeps of
        // another database's row joins no row there.
        self.summed(
            |store| store.closed_day_counts(),
            |sum, (one, two)| {
                sum.0 += one;
                sum.1 += two;
            },
        )
    }

    fn quality_counts(&self) -> Result<BTreeMap<String, (u64, u64, u64)>> {
        self.summed(
            |store| store.quality_counts(),
            |sum, (fine, suspicious, invalid)| {
                sum.0 += fine;
                sum.1 += suspicious;
                sum.2 += invalid;
            },
        )
    }

    fn configuration(&self) -> Result<Option<EntitlementsChangedEvent>> {
        self.home().configuration()
    }

    fn read_dataset(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        published_as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        self.standing_one(dataset, true, |databases, answered| {
            let mut out = Vec::new();
            for d in databases {
                out.extend(self.asked(*d, answered, |store| {
                    store.read_dataset(dataset, data_type, as_of_ns, published_as_of_ns)
                })?);
            }
            Ok(out)
        })
    }

    fn read_dataset_each(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        self.standing_one(dataset, false, |databases, answered| {
            for d in databases {
                self.asked(*d, answered, |store| {
                    store.read_dataset_each(dataset, data_type, as_of_ns, each)
                })?;
            }
            Ok(())
        })
    }

    fn read_dataset_versions(
        &self,
        dataset: &str,
        data_type: DataType,
    ) -> Result<Vec<Observation>> {
        self.standing_one(dataset, true, |databases, answered| {
            let mut out = Vec::new();
            for d in databases {
                out.extend(self.asked(*d, answered, |store| {
                    store.read_dataset_versions(dataset, data_type)
                })?);
            }
            Ok(out)
        })
    }

    fn row_version(&self, dataset: &str, row_key: &str, version: u64) -> Result<Vec<Observation>> {
        // The key's range is in one of them; each is asked, so the answer
        // is held to what they all say of the dataset's ranges.
        self.standing_one(dataset, true, |databases, answered| {
            let mut out = Vec::new();
            for d in databases {
                let found = self.asked(*d, answered, |store| {
                    store.row_version(dataset, row_key, version)
                })?;
                if out.is_empty() {
                    out = found;
                }
            }
            Ok(out)
        })
    }

    fn assess(&self, assessments: &[Assessment]) -> Result<()> {
        self.home_writes()?.assess(assessments)?;
        self.copied_out(
            assessments,
            |a| &a.dataset,
            "assessments",
            |store, part| store.copy_assessments(part),
        );
        Ok(())
    }

    fn assessments(&self) -> Result<Vec<Assessment>> {
        self.home().assessments()
    }

    fn adopt(&self) -> Result<u64> {
        let epoch = self.own().adopt()?;
        // Where its ranges' heads are ahead of home (step 3d).
        for store in self.ahead_away()? {
            store.adopt()?;
        }
        Ok(epoch)
    }

    fn epoch(&self) -> u64 {
        self.own().epoch()
    }

    fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        // The record's answer, held in every database before any raise: until
        // each one's raise commits, no commit passes there (M2 3.3).
        for store in &self.stores {
            store.hold_taken(by);
        }
        // One transaction per database, in parallel (M2 4.1 step 2): home;
        // each database the record names for one of the group's items, its
        // items raised there and only there. A take not answered with its
        // items (no seat through the record) raises too where a range of
        // its group is ahead of home (step 3d); one answered with them is
        // never held up by a database the record names for none (E3).
        let own = (0..self.stores.len())
            .find(|d| Arc::ptr_eq(&self.stores[*d], self.own()))
            .unwrap_or_default() as u32;
        let named = by.databases();
        let by_record = !by.items.is_empty();
        let every: Vec<u32> = (0..self.stores.len() as u32).collect();
        let mut epoch = None;
        let mut refused = None;
        let mut raised = std::collections::BTreeSet::new();
        let mut silent = BTreeMap::new();
        for (d, answered) in meridian_changes::databases::in_parallel(&every, |d| {
            let store = &self.stores[d as usize];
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

    fn head_epoch(&self) -> Result<u64> {
        self.own().head_epoch()
    }

    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        self.own().follow_timeline()
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<ReadChangesReply, ReadError> {
        self.holding(partition)
            .map_err(|unread| ReadError::Unavailable(unread.to_string()))?
            .read_changes(partition, after, most_bytes)
    }
}
