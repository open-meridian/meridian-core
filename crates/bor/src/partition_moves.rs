//! A book partition moved to another writer group (step 3d; spec/a-
//! deployment-scales-out-and-fails-over-by-configuration section 6.8; W6.39;
//! `MoveBookPartition`, `PartitionMoved`, `PartitionMoveAborted` and
//! `MoveAbortCause` approved by 1057 and 2026-11-12; `writer_group` ruled
//! 2026-11-14; fixtures/book/move-book-partition.yaml).
//!
//! The control partition's group runs every move, one at a time: it holds
//! a store over every database and the control journal the records go to.
//!
//! 1. **Warm.** Within one database the target reads the same rows. Across
//!    databases the target's database first copies the partition (its
//!    entries, and every account it places), then its change log.
//! 2. **Gate.** The switch starts only while the target's lag is under
//!    `<store>.readyLagMs`; not within `moves.switchSeconds`, the move
//!    aborts, cause lag, nothing held.
//! 3. **Hold.** The switch holds the partition's lock: the source's batch in
//!    flight finishes first, and its next waits at most `moves.holdSeconds`
//!    (then OVERLOADED with a retry-after).
//! 4. **Switch.** In one transaction under that lock: the source's close at
//!    its head N, the target's digest at N compared with the source's, and
//!    `writer_group` set to the target, at the target's epoch. The held
//!    writes then find the target named and are handed to it, never
//!    fenced. Not finished within `moves.switchSeconds` of its start, it
//!    aborts, cause timeout; digests that differ abort it, cause digest,
//!    with an `IntegrityFinding`.
//!
//! The record -- `PartitionMoved` or `PartitionMoveAborted` -- is the
//! book's own act on `~control`, keyed by the move.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use meridian_changes::assignment::{self, Assigned, Change, Item, NotSet, Seated};
use meridian_changes::back_open;
use meridian_changes::groups::Groups;
use meridian_domain::v1::{
    IntegrityFinding, MoveAbortCause, MoveBookPartitionReply, MoveBookPartitionRequest,
    PartitionMoveAborted, PartitionMoved,
};
use prost::Message;

use crate::postgres::whole;
use crate::postgres::{Head, PostgresStore, Switched, Switching, Tip};
use crate::store::{Result, Store, StoreError};

/// The act's topic (W6.39; approved 2026-11-09).
pub const MOVE_PARTITION: &str = "platform.book.command.move-book-partition";

pub use meridian_changes::moves::{
    Asked, Settings, DIGEST_FILE_VAR, LAG_FILE_VAR, SWITCH_SECONDS, SWITCH_SECONDS_VAR,
};

/// The record kinds a move journals on `~control`.
pub const MOVED: &str = "meridian.v1.PartitionMoved";
pub const ABORTED: &str = "meridian.v1.PartitionMoveAborted";

mod as_read;
mod opens;
mod owed;
mod serving;
mod strays;
pub use opens::{follow_owners, opens_handed_on, serve_opens};
pub use serving::{journal, rebalance, serve, sweep_one_group};

/// How the mover opens a session on the ownership record.
pub type OpenRecord = dyn Fn() -> std::result::Result<postgres::Client, String> + Send + Sync;

/// How the mover hands a partition's open to the writer group the record
/// names for it after a move's switch: asked of that group's member, which
/// opens it from the record ([`serve_opens`]).
pub type HandOpen = dyn Fn(&str, u32) -> std::result::Result<(), String> + Send + Sync;

/// How a move ended.
#[derive(Debug, Clone, PartialEq)]
pub enum Ended {
    Moved(PartitionMoved),
    Aborted(PartitionMoveAborted, Option<IntegrityFinding>),
}

/// The book's moves, run by the control partition's group over every
/// database's store, one at a time.
pub struct Mover {
    stores: Vec<Arc<PostgresStore>>,
    groups: Groups,
    settings: Settings,
    /// How many partitions were last said to stand open past the count.
    standing: Mutex<usize>,
    /// The partitions a move is under way of.
    under_way: Mutex<BTreeSet<String>>,
    /// One move at a time (section 6.8).
    one: Mutex<()>,
    /// The deployment's clock, its records' times.
    clock: Arc<dyn meridian_clock::Clock>,
    /// Where each move's record is journalled before the move is let go of
    /// (the review's C8), where set.
    journalling: Option<(Arc<meridian_bus::Bus>, Arc<dyn Store>)>,
    /// The revision this member runs and how recently a member must have
    /// been seen to be waited on (step 3d; ruled 2026-11-15): a move home
    /// by a raised database count waits until every member seen within
    /// that long runs it. None set, nothing is waited on.
    rollout: Option<(String, std::time::Duration)>,
    /// How long the last switch took, part by part.
    switched: Mutex<Option<crate::postgres::SwitchTimes>>,
    /// The ownership record each move runs through, and the mover's seat
    /// in it as held at each ask (M2 4.2), where set: its intent, switch
    /// and abort are the record's compare-and-sets, won only by the holder
    /// of the store's group-0 seat at its token.
    record: Option<(Arc<OpenRecord>, Arc<Seated>)>,
    /// Its writer has no record named to it: no move is run.
    refuses: bool,
    /// How a partition switched in the record to another writer group is
    /// handed to that group's member to open (M2 4.2 step 5; DL
    /// 2026-12-20, ruling A), where set.
    handing: Option<Arc<HandOpen>>,
}

/// A move intended in the record (M2 4.2 step 1): its item, and its row as
/// the intent left it, which the switch or the abort compares.
struct Intended {
    item: Item,
    moving: Assigned,
}

impl Mover {
    /// How long this mover's last switch took, part by part: none before
    /// its first.
    pub fn last_switch(&self) -> Option<crate::postgres::SwitchTimes> {
        self.switched.lock().expect("moves poisoned").clone()
    }

    pub fn new(
        stores: Vec<Arc<PostgresStore>>,
        groups: Groups,
        settings: Settings,
        clock: Arc<dyn meridian_clock::Clock>,
    ) -> Self {
        assert!(!stores.is_empty(), "a book has a database");
        Self {
            stores,
            groups,
            settings,
            under_way: Mutex::default(),
            standing: Mutex::default(),
            one: Mutex::new(()),
            clock,
            journalling: None,
            rollout: None,
            switched: Mutex::default(),
            record: None,
            refuses: false,
            handing: None,
        }
    }

    /// Each partition a move through the record switched to another
    /// writer group handed to that group's member by `hand`, which opens
    /// it from the record (M2 4.2 step 5; DL 2026-12-20, ruling A: the
    /// handed-on open): once the move ends, and again by each sweep that
    /// finds its head still let go where the record names it. Before it
    /// opens, a read of it finds a let-go head; its writer's first write
    /// opens it too, handed or not.
    pub fn handing_opens(mut self, hand: Arc<HandOpen>) -> Self {
        self.handing = Some(hand);
        self
    }

    /// `partition`, which the record names `group` for, handed to that
    /// group's member to open, where it is another group's and a hand-on
    /// is set. One that is not answered is logged and handed again by the
    /// sweep: the move is made either way.
    fn hand_open(&self, partition: &str, group: u32) {
        let Some(hand) = self
            .handing
            .as_ref()
            .filter(|_| group != self.groups.mine())
        else {
            return;
        };
        match hand(partition, group) {
            Ok(()) => tracing::info!(
                partition,
                group,
                "a partition moved to another writer group is opened by its writer, handed on"
            ),
            Err(failed) => tracing::warn!(
                partition,
                group,
                %failed,
                "a partition moved to another writer group was not opened when handed on: its \
                 writer opens it on its next write, or handed again by the sweep"
            ),
        }
    }

    /// Each move run through the ownership record `open` reaches, by the
    /// holder of the store's group-0 seat as `seated` answers it at each
    /// compare-and-set (M2 4.2): intended there before it warms, switched
    /// there once the source has let go and before the target opens --
    /// under the token the switch answers -- and aborted there where it
    /// does not switch.
    pub fn through_record(mut self, open: Arc<OpenRecord>, seated: Arc<Seated>) -> Self {
        self.record = Some((open, seated));
        self
    }

    /// The mover of a writer no ownership record is named to: each move
    /// asked of it is refused by name, before anything is let go. Only
    /// tests run a move with neither this nor [`Self::through_record`].
    pub fn with_no_record(mut self) -> Self {
        self.refuses = true;
        self
    }

    /// The mover as `seated` answers it now: refused by name before its
    /// seat is taken.
    fn seated(seated: &Arc<Seated>) -> std::result::Result<assignment::Mover, String> {
        seated().ok_or_else(|| {
            "the mover holds no seat in the ownership record yet: a move is made only by the \
             holder of the book's group-0 seat"
                .to_string()
        })
    }

    /// The move's intent (M2 4.2 step 1): `partition`'s row `open` under
    /// its group -> `moving` to `target` in database `to_database`. None
    /// where the moves are not run through the record. Refused by name
    /// where the record holds no row for it, or refuses the intent, or
    /// where its source ([`Self::source_of`], `unnamed` where the row names
    /// none) holds it short of its last move's close.
    fn intend(
        &self,
        partition: &str,
        unnamed: &Arc<PostgresStore>,
        target: u32,
        to_database: u32,
        asked: &Asked,
    ) -> Result<Option<Intended>> {
        let Some((open, seated)) = &self.record else {
            if self.refuses {
                return Err(StoreError::Precondition {
                    field: "partition",
                    words: format!(
                        "{partition} is not moved: no ownership record is named to this writer \
                         (MERIDIAN_CONTROL_DATABASE_URL unset), and a move goes by its word"
                    ),
                });
            }
            return Ok(None);
        };
        let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
        let item = Item {
            store: "bor".into(),
            item: partition.to_string(),
        };
        let read = self
            .assigned_now(partition)?
            .ok_or_else(|| StoreError::Precondition {
                field: "partition",
                words: format!(
                    "the ownership record holds no row for {partition}: a move is made only of a \
                     partition the record places"
                ),
            })?;
        let source = self.source_of(partition, &read, unnamed)?;
        if let Some(refused) = self.short_of_close(partition, &read, source)? {
            return Err(refused);
        }
        self.nothing_owed(partition, &read, source)?;
        let to = (target, to_database);
        let why = if asked.reason.trim().is_empty() {
            "moved by the changed count of writer groups".to_string()
        } else {
            asked.reason.clone()
        };
        let intent = Change::Intent {
            read: read.clone(),
            to,
            why,
        };
        assignment::set(&**open, &item, &intent, &mover).map_err(not_set)?;
        Ok(Some(Intended {
            item,
            moving: Assigned {
                moving_to: Some(to),
                ..read
            },
        }))
    }

    /// Why `partition` is not moved from `source`, which holds it short of
    /// the close on its `row`: closed there, the record would say no more
    /// that anything is missing (M2 4.2 step 5; I7); or is not known to
    /// hold what that move copied. None where it holds it all, or no switch
    /// wrote a close.
    fn short_of_close(
        &self,
        partition: &str,
        row: &Assigned,
        source: &PostgresStore,
    ) -> Result<Option<StoreError>> {
        let tip = source.tip(partition)?.unwrap_or_default();
        if let Some(closed) = row.closed_sequence.filter(|closed| tip.head < *closed) {
            return Ok(Some(
                self.not_moved_short(partition, closed, source, tip.head),
            ));
        }
        let whole = whole::known_whole(row.closed_sequence, tip.head, tip.whole);
        Ok((!whole).then(|| StoreError::Precondition {
            field: "partition",
            words: whole::not_whole_words(partition, &source.named_here()),
        }))
    }

    /// The refusal of a move of `partition` from `source`, which holds it
    /// through `holds`: how far each database read holds it, said.
    fn not_moved_short(
        &self,
        partition: &str,
        closed: u64,
        source: &PostgresStore,
        holds: u64,
    ) -> StoreError {
        let read: Vec<(String, u64)> = self
            .stores
            .iter()
            .filter_map(|store| {
                let tip = store.tip(partition).ok().flatten()?;
                Some((store.named_here(), tip.head.min(tip.held)))
            })
            .collect();
        StoreError::Precondition {
            field: "partition",
            words: assignment::not_moved_short(
                partition,
                closed,
                &(source.named_here(), holds),
                &read,
            ),
        }
    }

    /// The record's switch of an intended move (M2 4.2 step 4), its source
    /// closed at `closed_sequence`: the item's new token.
    fn switch_record(
        &self,
        intended: &Intended,
        closed_sequence: u64,
    ) -> std::result::Result<meridian_changes::token::Token, String> {
        let (open, seated) = self.record.as_ref().expect("intended through the record");
        let switch = Change::Switch {
            read: intended.moving.clone(),
            kind: assignment::Moved::Partition,
            closed_sequence,
        };
        assignment::set(&**open, &intended.item, &switch, &Self::seated(seated)?)
            .map_err(|failed| failed.to_string())
    }

    /// The record's abort of an intended move that did not let go (M2 4.2,
    /// Abort): open under its group again, its token as the record holds it. Not made,
    /// the row stays `moving`, for the mover or the next holder of its seat
    /// to undo from the record (Crashes); said.
    fn abort_record(&self, intended: &Intended) {
        let (open, seated) = self.record.as_ref().expect("intended through the record");
        let abort = Change::Abort {
            read: intended.moving.clone(),
        };
        let aborted = Self::seated(seated).and_then(|mover| {
            let set = |change: &Change| assignment::set(&**open, &intended.item, change, &mover);
            let refused = match set(&abort) {
                Ok(_) => return Ok(()),
                Err(refused) => refused.to_string(),
            };
            // Its source's seat taken since: the same move under a new
            // token, undone as it is now.
            let now = self.assigned_now(&intended.item.item);
            match now.map_err(|failed| failed.to_string())? {
                Some(read) if intended.moving.only_taken_since(&read) => {
                    set(&Change::Abort { read }).map_err(|failed| failed.to_string())?;
                    Ok(())
                }
                _ => Err(refused),
            }
        });
        if let Err(failed) = aborted {
            tracing::warn!(
                partition = intended.item.item,
                %failed,
                "a move that did not switch is not aborted in the record yet: it stays moving, \
                 undone from the record"
            );
        }
    }

    /// Each move of the book the record holds `moving` -- intended by a
    /// mover that stopped before it switched or aborted -- finished or
    /// undone from the record, one at a time with the moves (M2 4.2,
    /// Crashes: the mover, or the next holder of its seat reading `moving`
    /// from the record, finishes or undoes it):
    /// - its source's head still open in the database the row names:
    ///   undone, the record's abort -- open under its group, its token
    ///   unchanged -- and what a move between databases copied let go;
    /// - its source let go at N, and the target's database holding the
    ///   partition through N at the source's digest (copied on to N first,
    ///   between databases): finished, switched in the record, the
    ///   target's head opened at N under the switch's token (4.2 steps 3-5);
    /// - its source let go, and its target past the count or not holding
    ///   the partition at the source's close: undone, the record's abort,
    ///   and the source opened again from its own chain under the row's
    ///   token (4.2, Abort); so too where the source is short of its last
    ///   move's close, but not opened: held unserved by name (step 5);
    /// - any other way: left `moving`, said.
    ///
    /// And each `open` row whose head in the database it names is let go
    /// -- an abort found after its source let go -- has that head opened
    /// again from its own chain under the row's token; and one whose head
    /// there is behind the sequence its last move closed at is copied there
    /// again ([`Self::copy_again`]). A head open in another database beside
    /// the open one the row names is let go there, or held
    /// ([`Self::strays`]).
    ///
    /// Each finished move's `PartitionMoved` journalled where this mover
    /// journals; answers them. Nothing where the moves are not run through
    /// the record.
    pub fn finish_or_undo(&self) -> Vec<Ended> {
        let Some((open, _)) = &self.record else {
            return Vec::new();
        };
        let _alone = self.one.lock().expect("moves poisoned");
        let listed = open()
            .map_err(|failed| meridian_changes::seat::silent(&failed))
            .and_then(|mut client| assignment::list(&mut client, "bor", None));
        let listed = match listed {
            Ok(listed) => listed,
            Err(failed) => {
                tracing::warn!(%failed, "the record's moves were not read: none finished or undone");
                return Vec::new();
            }
        };
        let count = self.stores[0].partition_count().max(1);
        // The heads each database holds, read once: an `open` row whose
        // head where it names is let go -- an abort found after its source
        // let go, a stale mover's let-go under a row already undone -- is
        // opened again there, from that database's own chain (4.2, Abort);
        // one behind its last move's close is copied again. Nothing is done
        // this time of a partition whose database is not read.
        let heads = self.listed();
        let mut finished = Vec::new();
        let mut standing = Vec::new();
        for held in listed.items {
            let partition = held.item;
            if !(0..count).any(|n| crate::store::partition_named(n) == partition) {
                continue;
            }
            let Some(to) = held.assigned.moving_to else {
                let here = held.assigned.database.unwrap_or(0) as usize;
                match self.owed(&partition, &held.assigned, &heads) {
                    // Owed nothing now. What an act refused before left held
                    // ends here where its open was committed after all, its
                    // answer lost, or another made it.
                    Ok(owed::Left::Nothing) => {
                        self.stores[here].held_as_found(&partition);
                        if self.past_the_count(&held.assigned) {
                            standing.push(held.assigned.writer_group);
                        }
                    }
                    // Owed to a writer group past the count.
                    Ok(owed::Left::On) => match self.moved_on(&partition, &held.assigned) {
                        Ok(ended) => {
                            if let Some((bus, store)) = &self.journalling {
                                journal(bus, store.as_ref(), &ended);
                            }
                            finished.push(ended);
                        }
                        Err(failed) => {
                            tracing::warn!(partition, %failed, "a partition is not moved on yet")
                        }
                    },
                    Err(failed) => tracing::warn!(
                        partition,
                        %failed,
                        "a head let go under a row the record holds open, or behind its last \
                         move's close, is not opened yet"
                    ),
                }
                continue;
            };
            match self.finish_or_undo_one(&partition, &held.assigned, to, false) {
                Ok(Some(ended)) => {
                    if let Ended::Moved(moved) = &ended {
                        self.hand_open(&partition, moved.to_group);
                    }
                    if let Some((bus, store)) = &self.journalling {
                        journal(bus, store.as_ref(), &ended);
                    }
                    finished.push(ended);
                }
                Ok(None) => {}
                Err(failed) => {
                    let databases = [held.assigned.database, Some(to.1)];
                    for database in databases.into_iter().flatten() {
                        if let Some(store) = self.stores.get(database as usize) {
                            store.held_as_found(&partition);
                        }
                    }
                    tracing::warn!(
                        partition,
                        %failed,
                        "a move the record holds moving was not finished or undone: it stays \
                         moving"
                    );
                }
            }
        }
        self.stand_past_the_count(standing);
        finished
    }

    /// Whether `row` names a writer group past the count of them.
    fn past_the_count(&self, row: &Assigned) -> bool {
        row.writer_group >= self.groups.count()
    }

    /// Says how many partitions stand open whose rows name the writer groups
    /// `named`, past the count: once, and again where that changes.
    fn stand_past_the_count(&self, named: Vec<u32>) {
        let mut said = self.standing.lock().expect("moves poisoned");
        if *said == named.len() {
            return;
        }
        *said = named.len();
        if let Some(most) = named.iter().max() {
            tracing::warn!(
                partitions = named.len(),
                count = self.groups.count(),
                "partitions the record names for writer groups past the count of them are \
                 written by the groups the count places them in, and are not moved: raise the \
                 count of writer groups to {} again",
                most + 1
            );
        }
    }

    /// The heads each of the book's databases holds, none for one that does
    /// not answer.
    fn listed(&self) -> Vec<Option<BTreeMap<String, Head>>> {
        let heads = |store: &Arc<PostgresStore>| match store.heads_held() {
            Ok(heads) => Some(heads),
            Err(failed) => {
                tracing::warn!(%failed, "a book database's heads were not read");
                None
            }
        };
        self.stores.iter().map(heads).collect()
    }

    /// [`Self::finish_or_undo`] of `partition`, its row `read` as the
    /// record holds it, `moving` to `(target, to_database)`: its move's
    /// ending where it is finished. Never finished where `undo`. One let go
    /// past its row's close for a writer group past the count since is held,
    /// neither finished nor undone, until the count is raised again.
    fn finish_or_undo_one(
        &self,
        partition: &str,
        read: &Assigned,
        (target, to_database): (u32, u32),
        undo: bool,
    ) -> Result<Option<Ended>> {
        let (open, seated) = self.record.as_ref().expect("moves through the record");
        let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
        let item = Item {
            store: "bor".into(),
            item: partition.to_string(),
        };
        let database = |d: Option<u32>| {
            d.and_then(|d| self.stores.get(d as usize)).ok_or_else(|| {
                StoreError::Unavailable(format!(
                    "the record names database {d:?} for {partition}, which this book does not \
                     reach"
                ))
            })
        };
        let source = database(read.database)?;
        let to = database(Some(to_database))?;
        let reading = self.reading(partition, read)?.expect("through the record");
        let across = !Arc::ptr_eq(source, to);
        let Some(tip) = source.tip(partition)? else {
            tracing::warn!(
                partition,
                "a move the record holds moving has no head in its source's database: it stays moving"
            );
            return Ok(None);
        };
        if !tip.let_go {
            let abort = Change::Abort { read: read.clone() };
            assignment::set(&**open, &item, &abort, &mover).map_err(not_set)?;
            if across {
                self.let_go_aborted(
                    source,
                    to,
                    partition,
                    read.closed_sequence,
                    Some(&reading.aborted()),
                );
            }
            tracing::info!(
                partition,
                from = read.writer_group,
                target,
                "a move its mover stopped in before its source let go is undone from the record"
            );
            return Ok(None);
        }
        let past = self.past_the_count(read);
        if past && read.closed_sequence != Some(tip.head) {
            let why = "a move of it was let go and not switched";
            let words = crate::postgres::past_the_count(partition, read, why);
            return Err(source.hold_as_found(partition, Some(&reading), Some(&tip), words));
        }
        // Let go: unserved on either side until it opens again or there
        // (M2 4.2 step 5 and Abort).
        // Asked first: the move's own hold takes the place of the one before.
        let unreconciled = Self::unreconciled(source, partition);
        source.hold_moving(partition);
        to.hold_moving(partition);
        meridian_changes::moves::points::reached("book.finish.held", partition)
            .map_err(StoreError::Unavailable)?;
        let closing = tip.head;
        // Short of its last move's close: never finished there, and what
        // its target holds is not copied over (4.2 step 5; I7).
        let short = read
            .short_of_close(partition, &source.named_here(), closing)
            .is_some();
        let at = if short {
            None
        } else if across {
            to.begin_finish(partition, &reading)?;
            let copied = to.tip(partition)?.map_or(0, |held| held.held);
            to.copy_partition_from(source, partition, copied)?;
            // Its head let go at the close as the copy's last commit left
            // it, or its accounts are not known to be there (4.2 step 3):
            // an earlier copy's, let go since, keeps its close.
            to.heads_held()?
                .get(partition)
                .filter(|held| held.let_go && held.whole && held.sequence == closing)
                .map(|_| to.chain_of(partition, 0, &[], closing))
                .transpose()?
                .and_then(std::result::Result::ok)
        } else {
            (tip.held == closing).then(|| tip.held_digest.clone())
        };
        // Past the count, one a mover left below its row's token is undone,
        // and moved on by a move that stamps it.
        let below = past
            && source
                .heads_held()?
                .get(partition)
                .is_some_and(|head| head.token < read.token);
        if undo || below || target >= self.groups.count() || at.as_ref() != Some(&tip.head_digest) {
            // Not to be finished: undone after its source let go (4.2,
            // Abort): the record's abort, then the source opened again
            // from its own chain under the row's token, never from the copy.
            if across {
                self.fence_other(
                    partition,
                    (to, target),
                    source,
                    mover.seat.generation,
                    &reading,
                )?;
                source.mark_source(partition, &reading, closing, whole::Before::Undo)?;
            }
            let abort = Change::Abort { read: read.clone() };
            assignment::set(&**open, &item, &abort, &mover).map_err(not_set)?;
            if across && !unreconciled {
                self.let_go_aborted(
                    source,
                    to,
                    partition,
                    read.closed_sequence,
                    Some(&reading.aborted()),
                );
            }
            tracing::info!(
                partition,
                from = read.writer_group,
                target,
                closing,
                short,
                "a move its mover stopped in after its source let go is undone from the record: its \
                 target does not hold the partition at the source's close, its source is short of \
                 its last move's, or its group is past the count"
            );
            // Let go before this move, for a group past the count: undone in
            // the record alone, its open owed as it was, never made for a
            // group nobody writes for. The next sweep moves it on.
            if whole::left_owed(read, closing, self.groups.count()) {
                to.serve([partition]);
                return Ok(None);
            }
            let undone = Assigned {
                moving_to: None,
                ..read.clone()
            };
            let reopened = self.reopen(partition, &undone);
            if across || reopened.is_ok() {
                to.serve([partition]);
            }
            return reopened.map(|()| None);
        }
        if across {
            self.fence_other(
                partition,
                (source, read.writer_group),
                to,
                mover.seat.generation,
                &reading,
            )?;
        }
        source.mark_source(
            partition,
            &reading,
            closing,
            whole::Before::Switch { across },
        )?;
        let switch = Change::Switch {
            read: read.clone(),
            kind: assignment::Moved::Partition,
            closed_sequence: closing,
        };
        let token = assignment::set(&**open, &item, &switch, &mover).map_err(not_set)?;
        self.groups.assign(partition, Some(target));
        // Another group's: its writer opens it from the record (4.2 step 5;
        // DL 2026-12-20, ruling A). The mover never opens at another group's
        // partition.
        let epoch = if target == self.groups.mine() {
            to.open_under(
                partition,
                closing,
                target,
                &tip.head_digest,
                Some(token),
                Some(&reading.switched(token, closing)),
            )?
        } else {
            token.epoch
        };
        to.serve([partition]);
        source.serve([partition]);
        // Opened here by this mover; another group's is not open yet, and
        // the sweep lets the source's accounts go once it is (4.2 step 5).
        if across && target == self.groups.mine() {
            if let Err(failed) = self.let_go_moved(source, to, partition) {
                tracing::warn!(
                    partition,
                    %failed,
                    "a partition moved out of a database: its projections are let go on the sweep"
                );
            }
        }
        tracing::info!(
            partition,
            from = read.writer_group,
            target,
            closing,
            epoch,
            "a move its mover stopped in after its source let go is finished from the record"
        );
        Ok(Some(Ended::Moved(PartitionMoved {
            component: "bor".into(),
            partition: partition.to_string(),
            from_group: read.writer_group,
            to_group: target,
            epoch,
            by_hand: false,
            moved_by: String::new(),
            reason: String::new(),
            moved_at_ns: self.clock.now_ns(),
        })))
    }

    /// `partition`'s target, in database `here` its `open` row names, let
    /// go as a copy's after the record's switch -- its open failed
    /// ([`Switched::LetGo`]) -- opened from the record (M2 4.2, Crashes,
    /// after step 4: the target finishes step 5) where the row names the
    /// mover's own group ([`PostgresStore::open_moved_in`]). Another
    /// group's is its writer's to open, on its next act (DL 2026-12-20,
    /// ruling A): the mover never opens at another group's partition.
    fn open_switched(&self, partition: &str, row: &Assigned, here: usize) -> Result<()> {
        if row.writer_group != self.groups.mine() {
            self.hand_open(partition, row.writer_group);
            return Ok(());
        }
        let epoch = self.stores[here].open_moved_in(
            partition,
            row,
            self.reading(partition, row)?.as_ref(),
        )?;
        tracing::info!(
            partition,
            group = row.writer_group,
            database = here,
            epoch,
            "a move switched in the record whose target's open failed is opened from the record"
        );
        Ok(())
    }

    /// `partition`'s head let go in the database its `row` names, opened
    /// again there from that database's own chain under the row's token,
    /// named its group (4.2, Abort: the source's head reopened under A's
    /// unchanged token). One its writer opened since it was listed is left
    /// as it is, and one the record says otherwise of by now is left let go;
    /// neither is held by this. Refused as fenced where the head is held at a
    /// token above the row's, and where it is open in another database, asked
    /// under the head's lock ([`Self::open_nowhere_else`]).
    fn reopen(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = row.database.unwrap_or(0) as usize;
        let source = self.stores.get(here).ok_or_else(|| {
            StoreError::Unavailable(format!(
                "the record names database {here} for {partition}, which this book does not reach"
            ))
        })?;
        let open = |tip: &Option<Tip>| tip.as_ref().is_some_and(|tip| !tip.let_go);
        let tip = source.tip(partition)?;
        if open(&tip) {
            return Ok(());
        }
        let holds = tip.as_ref().map_or(0, |tip| tip.head);
        let read = self.reading(partition, row)?;
        if let Some(words) = row.short_of_close(partition, &source.named_here(), holds) {
            return Err(source.hold_as_found(partition, read.as_ref(), tip.as_ref(), words));
        }
        meridian_changes::moves::points::reached("book.reopen.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let settled = || {
            let tip = tip.as_ref().ok_or_else(|| {
                StoreError::Unavailable(format!("{partition} has no head to reopen"))
            })?;
            self.open_nowhere_else(partition, row, here, tip)
        };
        let reopened = source.reopen_settled(
            partition,
            row.writer_group,
            row.token,
            read.as_ref(),
            &settled,
        );
        let epoch = match reopened {
            Ok(epoch) => epoch,
            // Opened by its writer since the read.
            Err(_) if open(&source.tip(partition)?) => {
                source.serve([partition]);
                return Ok(());
            }
            Err(failed) => return Err(failed),
        };
        source.serve([partition]);
        self.groups.assign(partition, Some(row.writer_group));
        tracing::info!(
            partition,
            group = row.writer_group,
            database = here,
            epoch,
            "a head let go by a move that did not switch is open again, from its own chain"
        );
        Ok(())
    }

    /// `partition`'s head in `other`, the move's other side, fenced before
    /// `opener` opens it ([`PostgresStore::fence_other_side`]).
    fn fence_other(
        &self,
        partition: &str,
        (other, named): (&PostgresStore, u32),
        opener: &PostgresStore,
        generation: u32,
        read: &meridian_changes::as_read::AsRead,
    ) -> Result<()> {
        opener.fence_other_side(partition, other, named, generation, Some(read))
    }

    /// Each move's record journalled through `bus` on `store`'s `~control`
    /// as it ends, before the partition is free to move again (the review's
    /// C8: never a window where a sweep finds a move without its record).
    pub fn journalling(mut self, bus: Arc<meridian_bus::Bus>, store: Arc<dyn Store>) -> Self {
        self.journalling = Some((bus, store));
        self
    }

    /// A partition is moved home to another database by a raised count only
    /// once every member of the book seen within `within` runs `revision`,
    /// this member's own (step 3d; ruled 2026-11-15, item 9).
    pub fn waiting_for_rollout(mut self, revision: String, within: std::time::Duration) -> Self {
        self.rollout = Some((revision, within));
        self
    }

    /// Whether the book's rollout is complete: no member seen lately runs
    /// another revision than this one. Not known -- its members not read --
    /// it is not.
    fn rolled_out(&self, partition: &str) -> bool {
        let Some((revision, within)) = &self.rollout else {
            return true;
        };
        match self.stores[0].members_behind(revision, self.clock.now_ns(), within.as_nanos() as i64)
        {
            Ok(behind) if behind.is_empty() => true,
            Ok(behind) => {
                tracing::info!(
                    partition,
                    revision,
                    behind = behind.len(),
                    member = behind[0].member,
                    runs = behind[0].revision,
                    "a partition is not moved home yet: a member seen lately runs another \
                     revision, and reads where the partition is now"
                );
                false
            }
            Err(failed) => {
                tracing::warn!(partition, %failed, "the members were not read: no partition moved home");
                false
            }
        }
    }

    /// A partition's move by hand to another database waits here until the
    /// book's rollout is complete (step 3d; ruled 2026-11-15): its reply
    /// said the move had begun, and it runs once no member seen lately runs
    /// another revision -- one that reads fewer databases would answer for
    /// the partition where it was as though it held nothing. Said once.
    fn wait_for_rollout(&self, partition: &str) {
        let Some((revision, within)) = &self.rollout else {
            return;
        };
        let mut said = false;
        loop {
            let behind = self.stores[0].members_behind(
                revision,
                self.clock.now_ns(),
                within.as_nanos() as i64,
            );
            match behind {
                Ok(behind) if behind.is_empty() => return,
                Ok(behind) if !said => tracing::info!(
                    partition,
                    revision,
                    member = behind[0].member,
                    runs = behind[0].revision,
                    "a partition's move to another database waits for the rollout: a member \
                     seen lately runs another revision"
                ),
                Err(failed) if !said => tracing::warn!(
                    partition,
                    %failed,
                    "a partition's move to another database waits: the members were not read"
                ),
                _ => {}
            }
            said = true;
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
    }

    fn database_of(&self, group: u32) -> &Arc<PostgresStore> {
        &self.stores
            [meridian_changes::databases::of_group(group, self.stores.len() as u32) as usize]
    }

    /// The database `partition` is to be opened in its owner's home from:
    /// another holding it further on than home, named its owner -- the
    /// database count was raised since it was written, or a move between
    /// databases let it go there and its target's open is owed (the
    /// review's C3) -- or home itself, where its head there is a move's
    /// pointer to its owner level with every other (step 3d; section 6.8).
    /// Through the record, only ever the database it names: another's head
    /// is what an earlier move left. So where the record's row is known to
    /// name one, `named`, no database is asked but that one and home.
    fn misplaced(&self, partition: &str, owner: u32, named: Option<u32>) -> Result<Option<usize>> {
        let home = meridian_changes::databases::of_group(owner, self.stores.len() as u32) as usize;
        let at_home = self.stores[home].tip(partition)?;
        let here = at_home.as_ref().map_or(0, |tip| tip.head);
        let owned_by = |tip: &crate::postgres::Tip| {
            tip.writer_group
                .unwrap_or_else(|| meridian_changes::groups::owner(partition, self.groups.count()))
        };
        for (d, store) in self.stores.iter().enumerate() {
            if d == home || named.is_some_and(|named| named as usize != d) {
                continue;
            }
            let Some(tip) = store.tip(partition)? else {
                continue;
            };
            // The record asked only of a partition found so.
            if owned_by(&tip) == owner && tip.head > here && self.in_record(partition, d)? {
                return Ok(Some(d));
            }
        }
        Ok(at_home
            .filter(|tip| tip.let_go && owned_by(tip) == owner)
            .map(|_| home))
    }

    /// The database a move of `partition` closes it in: the one its `row`
    /// names, wherever its owner's home is and whoever asks for the move (DL
    /// 2026-12-25 01:32); `unnamed` where the row names none yet.
    fn source_of<'a>(
        &'a self,
        partition: &str,
        row: &Assigned,
        unnamed: &'a Arc<PostgresStore>,
    ) -> Result<&'a Arc<PostgresStore>> {
        match row.database {
            Some(here) => self.named(partition, here as usize),
            None => Ok(unnamed),
        }
    }

    /// Whether the record's row of `partition` names database `d` now, or no
    /// row or no record says.
    fn in_record(&self, partition: &str, d: usize) -> Result<bool> {
        let named = self.assigned_now(partition)?.and_then(|row| row.database);
        Ok(named.is_none_or(|named| named as usize == d))
    }

    /// The group that owns `partition` now, as its row in the record names
    /// it (M2 2.3): no head is asked, an old one of an earlier move's among
    /// them. The record not answering is refused, to be asked again. No row,
    /// or no record: as its head in its owner's home names it.
    fn owner_now(&self, partition: &str) -> Result<u32> {
        self.placed_now(partition).map(|(group, _)| group)
    }

    /// [`Self::owner_now`], with the database its row names, read with it.
    fn placed_now(&self, partition: &str) -> Result<(u32, Option<u32>)> {
        let row = self.assigned_now(partition)?;
        let database = row.as_ref().and_then(|row| row.database);
        let guess = self.groups.owner(partition);
        let named = match &row {
            Some(row) => Some(row.writer_group),
            None => {
                let tip = self.database_of(guess).tip(partition)?;
                tip.and_then(|tip| tip.writer_group)
            }
        };
        let Some(group) = named.filter(|group| *group < self.groups.count()) else {
            return Ok((guess, database));
        };
        match row {
            Some(_) => self.groups.place(partition, group, database),
            None => self.groups.assign(partition, Some(group)),
        }
        Ok((group, database))
    }

    /// The move's request checked (fixtures/book/move-book-partition.yaml):
    /// answers the group that owns the partition now.
    pub fn check(&self, request: &MoveBookPartitionRequest) -> Result<u32> {
        let partition = request.partition.as_str();
        let count = self.stores[0].partition_count().max(1);
        if partition == crate::store::CONTROL_PARTITION
            || !(0..count).any(|n| crate::store::partition_named(n) == partition)
        {
            return Err(invalid(
                "partition",
                format!(
                    "the book has no partition {partition:?} to move: P0 to P{}",
                    count - 1
                ),
            ));
        }
        if request.target_group >= self.groups.count() {
            return Err(invalid(
                "target_group",
                format!(
                    "the book has {} writer group(s), numbered from 0: there is no group {}",
                    self.groups.count(),
                    request.target_group
                ),
            ));
        }
        let from = self.owner_now(partition)?;
        if from == request.target_group {
            return Err(invalid(
                "target_group",
                format!("writer group {from} owns {partition} already"),
            ));
        }
        if self
            .under_way
            .lock()
            .expect("moves poisoned")
            .contains(partition)
        {
            return Err(StoreError::Precondition {
                field: "partition",
                words: format!("a move of {partition} is under way: ask again once it ends"),
            });
        }
        if let Some(row) = self.assigned_now(partition)? {
            if let Some(refused) = self.open_past_the_count(partition, &row)? {
                return Err(refused);
            }
        }
        Ok(from)
    }

    /// `partition` marked as under way: refused another move until
    /// [`Mover::run`] ends.
    pub fn begin(&self, partition: &str) -> bool {
        self.under_way
            .lock()
            .expect("moves poisoned")
            .insert(partition.to_string())
    }

    /// The move, start to end, after [`Mover::check`] and [`Mover::begin`]:
    /// how it ended, its record made, not yet journalled. However it ends,
    /// `partition` is under way no more.
    pub fn run(&self, partition: &str, target: u32, asked: &Asked) -> Result<Ended> {
        let _freed = self.freed_after(partition);
        // To another database than the one it is written in, the record's
        // where its row names one: once every member reads both.
        if self.rollout.is_some() && self.stores.len() > 1 {
            let named = self.assigned_now(partition)?.and_then(|row| row.database);
            let written = match named {
                Some(d) => self.named(partition, d as usize)?,
                None => {
                    let from = self.owner_now(partition)?;
                    match self.misplaced(partition, from, None)? {
                        Some(d) => &self.stores[d],
                        None => self.database_of(from),
                    }
                }
            };
            if !Arc::ptr_eq(written, self.database_of(target)) {
                self.wait_for_rollout(partition);
            }
        }
        self.run_from(partition, target, asked, None)
    }

    /// [`Self::run`]. `from_database` is where its records are when not in
    /// its owner's home (a database count raised: a move to the owner's own
    /// database, its group unchanged): the source only where the record
    /// names none ([`Self::source_of`]).
    fn run_from(
        &self,
        partition: &str,
        target: u32,
        asked: &Asked,
        from_database: Option<usize>,
    ) -> Result<Ended> {
        let _alone = self.one.lock().expect("moves poisoned");
        let ended = self.run_alone(partition, target, asked, from_database);
        if let (Ok(done), Some((bus, store))) = (&ended, &self.journalling) {
            journal(bus, store.as_ref(), done);
        }
        ended
    }

    fn run_alone(
        &self,
        partition: &str,
        target: u32,
        asked: &Asked,
        from_database: Option<usize>,
    ) -> Result<Ended> {
        let from = self.owner_now(partition)?;
        let source = from_database.map_or_else(|| self.database_of(from), |d| &self.stores[d]);
        let to = self.database_of(target);
        let to_database = meridian_changes::databases::of_group(target, self.stores.len() as u32);
        let intended = self.intend(partition, source, target, to_database, asked)?;
        let source = match &intended {
            Some(intended) => self.source_of(partition, &intended.moving, source)?,
            None => source,
        };
        // A mover stopped here leaves the record `moving` and its source
        // open, undone from the record (M2 4.2, Crashes): a test stops it
        // here.
        meridian_changes::moves::points::reached("book.move.intended", partition)
            .map_err(StoreError::Unavailable)?;
        let switch_asked = std::cell::Cell::new(false);
        let reading = match &intended {
            Some(intended) => self.reading(partition, &intended.moving)?,
            None => None,
        };
        let across = !Arc::ptr_eq(source, to);
        let switch = |intended: &Intended, closing: u64| {
            // Let go by an earlier move, for a writer group past the count:
            // looked at under its lock as the sweep's finish does.
            if let Some(read) = reading
                .as_ref()
                .filter(|read| self.past_the_count(read.row()))
            {
                source
                    .mark_source(partition, read, closing, whole::Before::Switch { across })
                    .map_err(|failed| failed.to_string())?;
            }
            switch_asked.set(true);
            self.switch_record(intended, closing)
        };
        let switch = intended
            .as_ref()
            .map(|intended| move |closing: u64| switch(intended, closing));
        let switching = switch
            .as_ref()
            .zip(reading.as_ref())
            .map(|(switch, read)| Switching {
                switch,
                read,
                owed: None,
            });
        let ended = self.warm_and_switch(
            partition,
            target,
            asked,
            from,
            source,
            to,
            switching.as_ref(),
        );
        if let Some(intended) = &intended {
            // Not let go: aborted in the record too (M2 4.2, Abort). Let go
            // and not switched: the row stays `moving`, finished or undone
            // from the record (Crashes).
            let open_here = || matches!(source.tip(partition), Ok(Some(tip)) if !tip.let_go);
            match &ended {
                Ok(Ended::Aborted(..)) => self.abort_record(intended),
                Err(_) if !switch_asked.get() && open_here() => self.abort_record(intended),
                // The seat of its source's group taken since it was let go:
                // undone here, not at the next sweep (4.2, a take between
                // the two).
                Err(_)
                    if reading
                        .as_ref()
                        .is_some_and(|read| read.not_changed().is_err()) =>
                {
                    self.undo_let_go(partition, intended)
                }
                _ => {}
            }
        }
        ended
    }

    /// A move of `partition` let go and not switched, its row changed since
    /// by a take of its source's group: undone from the record, as the sweep
    /// undoes one. Left to the next sweep where that is refused.
    fn undo_let_go(&self, partition: &str, intended: &Intended) {
        let Some(target) = intended.moving.moving_to else {
            return;
        };
        let ended = self.assigned_now(partition).and_then(|row| match row {
            Some(row) if intended.moving.only_taken_since(&row) => {
                self.finish_or_undo_one(partition, &row, target, true)
            }
            _ => Ok(None),
        });
        if let Err(failed) = ended {
            tracing::warn!(partition, %failed, "a move let go and not switched is left to the next sweep");
        }
    }

    /// [`Self::run_alone`]'s warm, gate, hold and switch, `switching` the
    /// record's switch where the move runs through it.
    #[allow(clippy::too_many_arguments)]
    fn warm_and_switch(
        &self,
        partition: &str,
        target: u32,
        asked: &Asked,
        from: u32,
        source: &Arc<PostgresStore>,
        to: &Arc<PostgresStore>,
        switching: Option<&Switching<'_>>,
    ) -> Result<Ended> {
        let across = !Arc::ptr_eq(source, to);
        let read = switching.map(|switching| switching.read);
        let closed = read.and_then(|read| read.row().closed_sequence);
        let aborted = |cause: MoveAbortCause, finding: Option<IntegrityFinding>| {
            Ended::Aborted(
                PartitionMoveAborted {
                    component: "bor".into(),
                    partition: partition.to_string(),
                    target_group: target,
                    account_id: String::new(),
                    target_partition: String::new(),
                    cause: cause as i32,
                    aborted_at_ns: self.clock.now_ns(),
                },
                finding,
            )
        };
        // A finish's target is whole already: its mark and its accounts are
        // kept, whatever stops the finish.
        let finish = read.filter(|_| {
            switching.is_some_and(|switching| switching.owed == Some(back_open::Owed::Finish))
        });
        let not_changed = || crate::postgres::not_changed(partition, read);
        // Warm: across databases, the partition copied, then its change log.
        let mut copied = if across {
            match finish {
                Some(read) => to.begin_finish(partition, read)?,
                None => to.begin_copy(partition, read)?,
            }
            to.copy_partition_from(source, partition, 0)?
        } else {
            0
        };
        // Gate: the target's lag under readyLagMs within switchSeconds.
        // A target group whose writer has not taken over in its database
        // is not ready at all: it has no epoch, and a move never makes one
        // (CI 43820357549: an epoch no takeover recorded).
        let gate = Instant::now();
        let mut ready = false;
        loop {
            not_changed()?;
            ready = ready || to.group_ready(target)?;
            if !ready {
                if gate.elapsed() >= self.settings.switch {
                    tracing::warn!(
                        partition,
                        target,
                        "a partition's move did not switch: its target group's writer has not taken over"
                    );
                    return Ok(aborted(MoveAbortCause::Lag, None));
                }
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
            let lag = match self.settings.injected_lag() {
                Some(lag) => lag,
                None if !across => Duration::ZERO,
                None => {
                    // Against the copy's own watermark, never the most the
                    // target holds (the review's C1).
                    let s = source.tip(partition)?.unwrap_or_default();
                    if copied >= s.held {
                        Duration::ZERO
                    } else {
                        let t = to.held_at(partition, copied)?;
                        Duration::from_nanos((s.held_at_ns - t).max(1) as u64)
                    }
                }
            };
            if lag < self.settings.ready_lag {
                break;
            }
            if gate.elapsed() >= self.settings.switch {
                tracing::warn!(
                    partition,
                    target,
                    lag_ms = lag.as_millis() as u64,
                    "a partition's move did not switch: its target's lag stayed above readyLagMs"
                );
                return Ok(aborted(MoveAbortCause::Lag, None));
            }
            if across {
                copied = to.copy_partition_from(source, partition, copied)?;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        // Hold and switch, under the partition's lock.
        let switched = source.switch_partition_timed(
            to,
            partition,
            target,
            self.settings.switch,
            self.settings.digest_differs(),
            copied,
            switching,
        );
        let switched = match switched {
            Ok((switched, times)) => {
                *self.switched.lock().expect("moves poisoned") = Some(times);
                switched
            }
            Err(failed) => {
                // Its source let go: not aborted, but finished or undone
                // later, and the copy's accounts are what a finish opens
                // (M2 4.2, Crashes).
                if across
                    && finish.is_none()
                    && matches!(source.tip(partition), Ok(Some(tip)) if !tip.let_go)
                {
                    self.let_go_aborted(source, to, partition, closed, read);
                }
                return Err(failed);
            }
        };
        if across
            && finish.is_none()
            && !matches!(switched, Switched::Moved { .. } | Switched::LetGo { .. })
        {
            self.let_go_aborted(source, to, partition, closed, read);
        }
        match switched {
            Switched::Moved { closing, epoch } | Switched::LetGo { closing, epoch } => {
                // Another group's target is not open yet: its source keeps
                // the accounts until the sweep sees it open (M2 4.2 step 5).
                let opened = switching.is_none() || target == self.groups.mine();
                if across && opened && matches!(switched, Switched::Moved { .. }) {
                    // Moved, whatever comes of this: never an error that
                    // reads as the source still owning (the review's C8).
                    match self.let_go_moved(source, to, partition) {
                        Ok(gone) => tracing::info!(
                            partition,
                            accounts = gone,
                            "a partition moved out of a database: its projections let go, its entries kept"
                        ),
                        Err(failed) => tracing::warn!(
                            partition,
                            %failed,
                            "a partition moved out of a database: its projections are let go on the sweep"
                        ),
                    }
                }
                // Switched in the record to another group: handed to its
                // member to open (M2 4.2 step 5; DL 2026-12-20, ruling A).
                // One stopped before its open (`LetGo`) is handed on by
                // the sweep.
                if switching.is_some() && matches!(switched, Switched::Moved { .. }) {
                    self.hand_open(partition, target);
                }
                tracing::info!(
                    partition,
                    from,
                    target,
                    closing,
                    epoch,
                    "a partition moved to another writer group"
                );
                Ok(Ended::Moved(PartitionMoved {
                    component: "bor".into(),
                    partition: partition.to_string(),
                    from_group: from,
                    to_group: target,
                    epoch,
                    by_hand: asked.by_hand,
                    moved_by: asked.moved_by.clone(),
                    reason: asked.reason.clone(),
                    moved_at_ns: self.clock.now_ns(),
                }))
            }
            Switched::TimedOut => Ok(aborted(MoveAbortCause::Timeout, None)),
            Switched::Short { holds } => {
                Err(self.not_moved_short(partition, closed.unwrap_or(0), source, holds))
            }
            Switched::DigestDiffers {
                closing,
                source: theirs,
                target: ours,
                at_ns,
            } => {
                let found = meridian_changes::integrity::Finding {
                    partition: partition.to_string(),
                    sequence: closing,
                    committed_at_ns: at_ns,
                    what: format!(
                        "a move of {partition} to writer group {target}: the target's digest at \
                         sequence {closing} differs from the source's ({} against {})",
                        meridian_changes::moves::short(&ours),
                        meridian_changes::moves::short(&theirs)
                    ),
                };
                let mut finding = meridian_changes::records::finding(
                    "bor",
                    meridian_domain::v1::IntegrityCheck::MemberDigest,
                    &found,
                    self.clock.now_ns(),
                );
                finding.check = meridian_domain::v1::IntegrityCheck::MemberDigest as i32;
                Ok(aborted(MoveAbortCause::Digest, Some(finding)))
            }
        }
    }
}

/// A compare-and-set on the record that changed nothing, as the store says
/// it: refused by the record by name, or not answered.
fn not_set(failed: NotSet) -> StoreError {
    match failed {
        NotSet::Refused(words) => StoreError::Precondition {
            field: "partition",
            words,
        },
        NotSet::Failed(words) => StoreError::Unavailable(words),
    }
}

fn invalid(field: &str, words: String) -> StoreError {
    StoreError::Malformed {
        fields: vec![field.to_string()],
        words,
    }
}
