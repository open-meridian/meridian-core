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
use meridian_changes::groups::Groups;
use meridian_domain::v1::{
    IntegrityFinding, MoveAbortCause, MoveBookPartitionReply, MoveBookPartitionRequest,
    PartitionMoveAborted, PartitionMoved,
};
use prost::Message;

use crate::postgres::{Head, PostgresStore, Switched, Switching};
use crate::store::{Result, Store, StoreError};

/// The act's topic (W6.39; approved 2026-11-09).
pub const MOVE_PARTITION: &str = "platform.book.command.move-book-partition";

pub use meridian_changes::moves::{
    Asked, Settings, DIGEST_FILE_VAR, LAG_FILE_VAR, SWITCH_SECONDS, SWITCH_SECONDS_VAR,
};

/// The record kinds a move journals on `~control`.
pub const MOVED: &str = "meridian.v1.PartitionMoved";
pub const ABORTED: &str = "meridian.v1.PartitionMoveAborted";

mod opens;
pub use opens::{opens_handed_on, serve_opens};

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
            one: Mutex::new(()),
            clock,
            journalling: None,
            rollout: None,
            switched: Mutex::default(),
            record: None,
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
    /// where the record holds no row for it, or refuses the intent.
    fn intend(
        &self,
        partition: &str,
        target: u32,
        to_database: u32,
        asked: &Asked,
    ) -> Result<Option<Intended>> {
        let Some((open, seated)) = &self.record else {
            return Ok(None);
        };
        let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
        let item = Item {
            store: "bor".into(),
            item: partition.to_string(),
        };
        let mut client = open()
            .map_err(|failed| StoreError::Unavailable(meridian_changes::seat::silent(&failed)))?;
        let read = assignment::now(&mut client, &item)
            .map_err(StoreError::Unavailable)?
            .ok_or_else(|| StoreError::Precondition {
                field: "partition",
                words: format!(
                    "the ownership record holds no row for {partition}: a move is made only of a \
                     partition the record places"
                ),
            })?;
        drop(client);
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
    /// Abort): open under its group again, its token unchanged. Not made,
    /// the row stays `moving`, for the mover or the next holder of its seat
    /// to undo from the record (Crashes); said.
    fn abort_record(&self, intended: &Intended) {
        let (open, seated) = self.record.as_ref().expect("intended through the record");
        let abort = Change::Abort {
            read: intended.moving.clone(),
        };
        let aborted = Self::seated(seated).and_then(|mover| {
            assignment::set(&**open, &intended.item, &abort, &mover)
                .map(|_| ())
                .map_err(|failed| failed.to_string())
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
    ///   token (4.2, Abort);
    /// - any other way: left `moving`, said.
    ///
    /// And each `open` row whose head in the database it names is let go
    /// -- an abort found after its source let go -- has that head opened
    /// again from its own chain under the row's token; and one whose head
    /// there is behind the sequence its last move closed at is copied there
    /// again ([`Self::copy_again`]).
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
        // one behind its last move's close is copied again. A database not
        // read opens nothing this time.
        let heads: Vec<Option<BTreeMap<String, Head>>> = self
            .stores
            .iter()
            .map(|store| match store.heads_held() {
                Ok(heads) => Some(heads),
                Err(failed) => {
                    tracing::warn!(%failed, "a book database's heads were not read");
                    None
                }
            })
            .collect();
        let mut finished = Vec::new();
        for held in listed.items {
            let partition = held.item;
            if !(0..count).any(|n| crate::store::partition_named(n) == partition) {
                continue;
            }
            let Some(to) = held.assigned.moving_to else {
                let here = held.assigned.database.unwrap_or(0) as usize;
                let Some(heads) = heads.get(here).and_then(Option::as_ref) else {
                    continue;
                };
                if let Err(failed) = self.owed(&partition, &held.assigned, heads.get(&partition)) {
                    tracing::warn!(
                        partition,
                        %failed,
                        "a head let go under a row the record holds open, or behind its last \
                         move's close, is not opened yet"
                    );
                }
                continue;
            };
            match self.finish_or_undo_one(&partition, &held.assigned, to) {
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
                Err(failed) => tracing::warn!(
                    partition,
                    %failed,
                    "a move the record holds moving was not finished or undone: it stays moving"
                ),
            }
        }
        finished
    }

    /// [`Self::finish_or_undo`] of `partition`, its row `read` as the
    /// record holds it, `moving` to `(target, to_database)`: its move's
    /// ending where it is finished.
    fn finish_or_undo_one(
        &self,
        partition: &str,
        read: &Assigned,
        (target, to_database): (u32, u32),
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
                self.let_go_aborted(to, partition);
            }
            tracing::info!(
                partition,
                from = read.writer_group,
                target,
                "a move its mover stopped in before its source let go is undone from the record"
            );
            return Ok(None);
        }
        // Let go: unserved on either side until it opens again or there
        // (M2 4.2 step 5 and Abort).
        source.hold_moving(partition);
        to.hold_moving(partition);
        let closing = tip.head;
        let at = if across {
            let copied = to.tip(partition)?.map_or(0, |held| held.held);
            to.copy_partition_from(source, partition, copied)?;
            // Its head let go at the close as the copy's last commit left
            // it, or its accounts are not known to be there (4.2 step 3).
            to.tip(partition)?
                .filter(|held| held.let_go && held.head == closing)
                .map(|_| to.chain_of(partition, 0, &[], closing))
                .transpose()?
                .and_then(std::result::Result::ok)
        } else {
            (tip.held == closing).then(|| tip.held_digest.clone())
        };
        if target >= self.groups.count() || at.as_ref() != Some(&tip.head_digest) {
            // Not to be finished: undone after its source let go (4.2,
            // Abort): the record's abort, then the source opened again
            // from its own chain under the row's token, never from the copy.
            if across {
                self.fence_other(partition, to, target, source, mover.seat.generation)?;
            }
            let abort = Change::Abort { read: read.clone() };
            assignment::set(&**open, &item, &abort, &mover).map_err(not_set)?;
            if across {
                self.let_go_aborted(to, partition);
            }
            tracing::info!(
                partition,
                from = read.writer_group,
                target,
                closing,
                "a move its mover stopped in after its source let go is undone from the record: its \
                 target does not hold the partition at the source's close, or its group is past \
                 the count"
            );
            let undone = Assigned {
                moving_to: None,
                ..read.clone()
            };
            self.reopen(partition, &undone)?;
            to.serve([partition]);
            return Ok(None);
        }
        if across {
            self.fence_other(
                partition,
                source,
                read.writer_group,
                to,
                mover.seat.generation,
            )?;
        }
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
            to.open_under(partition, closing, target, &tip.head_digest, Some(token))?
        } else {
            token.epoch
        };
        to.serve([partition]);
        source.serve([partition]);
        // Opened here by this mover; another group's is not open yet, and
        // the sweep lets the source's accounts go once it is (4.2 step 5).
        if across && target == self.groups.mine() {
            if let Err(failed) = source.forget_partition(partition) {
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

    /// `partition`'s head let go in the database its `open` row names,
    /// opened again there ([`Self::reopen`]) where no other database holds
    /// its head open and written past sequence 0 (every database is made
    /// with an unwritten head of each partition). One that does is a
    /// mismatch the record does not settle
    /// (M2 4.7 step 5, T22: a lost `moving` commit -- the record taken back
    /// to the source while the target opened): the item is held unserved
    /// on both sides, naming the two databases, never guessed. A database
    /// not read reopens nothing this time.
    fn open_let_go(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = row.database.unwrap_or(0) as usize;
        for (d, other) in self.stores.iter().enumerate() {
            if d == here
                || !other
                    .tip(partition)?
                    .is_some_and(|tip| !tip.let_go && tip.head > 0)
            {
                continue;
            }
            let words = meridian_changes::not_served(
                partition,
                &format!(
                    "the record names book database {here}, where its head is let go, and its \
                     head is open in book database {d}: unserved until it is reconciled"
                ),
            );
            other.hold_one(partition, words.clone());
            if let Some(named) = self.stores.get(here) {
                named.hold_one(partition, words.clone());
            }
            return Err(StoreError::Unavailable(words));
        }
        let named = self.stores.get(here).ok_or_else(|| {
            StoreError::Unavailable(format!(
                "the record names database {here} for {partition}, which this book does not reach"
            ))
        })?;
        match named.tip(partition)? {
            // A copy's head, let go at the row's close naming its group:
            // the target of a move the record switched whose open failed
            // (`Switched::LetGo`).
            Some(tip)
                if tip.held != tip.head
                    || (row.closed_sequence == Some(tip.head)
                        && tip.writer_group == Some(row.writer_group)) =>
            {
                self.open_switched(partition, row, here)
            }
            _ => self.reopen(partition, row),
        }
    }

    /// What `partition`, its `row` open, is owed where its `head` in the
    /// database the row names is not open under it (M2 4.2 step 5): copied
    /// again where the head is behind its last move's close, or gone;
    /// opened where it is let go, or open exactly at the close under an
    /// older token naming another group, its let-go alone lost. Nothing
    /// where it is open.
    fn owed(&self, partition: &str, row: &Assigned, head: Option<&Head>) -> Result<()> {
        let here = row.database.unwrap_or(0) as usize;
        let Some(head) = head else {
            return match row.closed_sequence {
                Some(closed) => self.copy_again(partition, row, here, closed),
                None => Ok(()),
            };
        };
        match row.closed_sequence {
            Some(closed) if head.sequence < closed => self.copy_again(partition, row, here, closed),
            _ if head.let_go => self.open_let_go(partition, row),
            Some(closed)
                if head.sequence == closed
                    && head.token < row.token
                    && head
                        .writer_group
                        .is_some_and(|named| named != row.writer_group) =>
            {
                self.open_switched(partition, row, here)
            }
            _ => Ok(()),
        }
    }

    /// `partition` copied again into database `here`, which its open `row`
    /// names and which lost the end of the copy its move made there: step 3
    /// run again from the record's row (M2 4.2 step 5; DL 2026-12-23), from
    /// the one other database that holds it whole at `closed`, its last
    /// move's close, its accounts not let go there since
    /// ([`PostgresStore::forget_partition`]) -- its head let go there, or
    /// back open there under an older token, its let-go lost too, and let
    /// go again. The copy is compared as a move's is, the record is not
    /// written, and the row's group opens it: this mover its own, another
    /// group's writer its own.
    /// None such, or more than one: named with each database read, nothing
    /// copied. A database not read copies nothing this time.
    fn copy_again(&self, partition: &str, row: &Assigned, here: usize, closed: u64) -> Result<()> {
        let to = self.stores.get(here).ok_or_else(|| {
            StoreError::Unavailable(format!(
                "the record names database {here} for {partition}, which this book does not reach"
            ))
        })?;
        let mut whole = Vec::new();
        let mut read = Vec::new();
        for (d, store) in self.stores.iter().enumerate() {
            let head = store.heads_held()?.remove(partition).unwrap_or_default();
            let tip = store.tip(partition)?.unwrap_or_default();
            read.push((store.named_here(), tip.head.min(tip.held)));
            if d != here
                && (tip.head, tip.held) == (closed, closed)
                && tip.head_digest == tip.held_digest
                && (head.let_go || head.token < row.token)
            {
                whole.push(store);
            }
        }
        let [source] = whole[..] else {
            let words = assignment::close_held_by(partition, closed, whole.len(), &read);
            to.hold_one(partition, words.clone());
            return Err(StoreError::Unavailable(words));
        };
        if row.writer_group >= self.groups.count() {
            return Ok(());
        }
        let (_, seated) = self.record.as_ref().expect("moves through the record");
        let generation = Self::seated(seated)
            .map_err(StoreError::Unavailable)?
            .seat
            .generation;
        let from = source
            .tip(partition)?
            .and_then(|tip| tip.writer_group)
            .unwrap_or(row.writer_group);
        let switch = |closing: u64| -> std::result::Result<_, String> {
            if closing != closed {
                return Err(assignment::not_the_close(
                    partition,
                    &source.named_here(),
                    closed,
                    closing,
                ));
            }
            self.fence_other(partition, source, from, to, generation)
                .map_err(|failed| failed.to_string())?;
            Ok(row.token)
        };
        match self.warm_and_switch(
            partition,
            row.writer_group,
            &Asked::default(),
            from,
            source,
            to,
            Some(&switch),
        )? {
            Ended::Moved(_) => {
                tracing::warn!(
                    partition,
                    group = row.writer_group,
                    database = here,
                    closed,
                    "a partition whose move's copy was lost after its switch is copied again"
                );
                Ok(())
            }
            Ended::Aborted(..) => Err(StoreError::Unavailable(format!(
                "{partition} was not copied again into book database {here} at its last move's \
                 close {closed}: tried again by the next sweep"
            ))),
        }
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
        let epoch = self.stores[here].open_moved_in(partition, row)?;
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
    /// unchanged token). Refused as fenced where the head is held at a
    /// token above the row's.
    fn reopen(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = row.database.unwrap_or(0) as usize;
        let source = self.stores.get(here).ok_or_else(|| {
            StoreError::Unavailable(format!(
                "the record names database {here} for {partition}, which this book does not reach"
            ))
        })?;
        // Unserved until it opens again (M2 4.2, Abort).
        source.hold_moving(partition);
        let holds = source.tip(partition)?.map_or(0, |tip| tip.head);
        if let Some(words) = row.short_of_close(partition, &source.named_here(), holds) {
            source.hold_one(partition, words.clone());
            return Err(StoreError::Unavailable(words));
        }
        let epoch = source.reopen_let_go(partition, row.writer_group, row.token)?;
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
        other: &PostgresStore,
        named: u32,
        opener: &PostgresStore,
        generation: u32,
    ) -> Result<()> {
        opener.fence_other_side(partition, other, named, generation)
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
    fn misplaced(&self, partition: &str, owner: u32) -> Result<Option<usize>> {
        let home = meridian_changes::databases::of_group(owner, self.stores.len() as u32) as usize;
        let at_home = self.stores[home].tip(partition)?;
        let here = at_home.as_ref().map_or(0, |tip| tip.head);
        let named = |tip: &crate::postgres::Tip| {
            tip.writer_group
                .unwrap_or_else(|| meridian_changes::groups::owner(partition, self.groups.count()))
        };
        for (d, store) in self.stores.iter().enumerate() {
            if d == home {
                continue;
            }
            let Some(tip) = store.tip(partition)? else {
                continue;
            };
            if named(&tip) == owner && tip.head > here {
                return Ok(Some(d));
            }
        }
        Ok(at_home
            .filter(|tip| tip.let_go && named(tip) == owner)
            .map(|_| home))
    }

    /// `partition`'s accounts let go in each database whose head of it is
    /// a move's pointer, once its owner's home has opened it: what a move
    /// copied there before an abort (the review's M4), or left behind
    /// before its source forgot them (C5). Says how many accounts.
    fn let_go_copies(&self, partition: &str) -> Result<usize> {
        let owner = self.owner_now(partition)?;
        let home = meridian_changes::databases::of_group(owner, self.stores.len() as u32) as usize;
        let opened = self.stores[home]
            .tip(partition)?
            .filter(|tip| !tip.let_go)
            .map(|tip| tip.head);
        let Some(opened) = opened else {
            return Ok(0);
        };
        let mut gone = 0;
        for (d, store) in self.stores.iter().enumerate() {
            if d == home {
                continue;
            }
            let pointer = store
                .tip(partition)?
                .is_some_and(|tip| tip.let_go && tip.head <= opened);
            if pointer {
                gone += store.forget_partition(partition)?;
            }
        }
        Ok(gone)
    }

    /// The group that owns `partition` now, as its source database's head
    /// names it.
    fn owner_now(&self, partition: &str) -> Result<u32> {
        let guess = self.groups.owner(partition);
        let tip = self.database_of(guess).tip(partition)?;
        let named = tip.and_then(|tip| tip.writer_group);
        if let Some(group) = named.filter(|group| *group < self.groups.count()) {
            self.groups.assign(partition, Some(group));
            return Ok(group);
        }
        Ok(guess)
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
    /// how it ended, its record made, not yet journalled.
    pub fn run(&self, partition: &str, target: u32, asked: &Asked) -> Result<Ended> {
        // To another database than the one it is written in: once every
        // member reads both.
        if self.rollout.is_some() && self.stores.len() > 1 {
            let from = self.owner_now(partition)?;
            let written = match self.misplaced(partition, from)? {
                Some(d) => &self.stores[d],
                None => self.database_of(from),
            };
            if !Arc::ptr_eq(written, self.database_of(target)) {
                self.wait_for_rollout(partition);
            }
        }
        self.run_from(partition, target, asked, None)
    }

    /// [`Self::run`], from database `from_database` where its records are
    /// there rather than in its owner's (a database count raised: a move to
    /// the owner's own database, its group unchanged).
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
        self.under_way
            .lock()
            .expect("moves poisoned")
            .remove(partition);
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
        let intended = self.intend(partition, target, to_database, asked)?;
        // A mover stopped here leaves the record `moving` and its source
        // open, undone from the record (M2 4.2, Crashes): a test stops it
        // here.
        meridian_changes::moves::points::reached("book.move.intended", partition)
            .map_err(StoreError::Unavailable)?;
        let switch_asked = std::cell::Cell::new(false);
        let switch = |intended: &Intended, closing: u64| {
            switch_asked.set(true);
            self.switch_record(intended, closing)
        };
        let switching = intended
            .as_ref()
            .map(|intended| move |closing: u64| switch(intended, closing));
        let ended = self.warm_and_switch(
            partition,
            target,
            asked,
            from,
            source,
            to,
            switching
                .as_ref()
                .map(|switching| switching as &Switching<'_>),
        );
        if let Some(intended) = &intended {
            // Not let go: aborted in the record too (M2 4.2, Abort). Let go
            // and not switched: the row stays `moving`, finished or undone
            // from the record (Crashes).
            let open_here = || matches!(source.tip(partition), Ok(Some(tip)) if !tip.let_go);
            match &ended {
                Ok(Ended::Aborted(..)) => self.abort_record(intended),
                Err(_) if !switch_asked.get() && open_here() => self.abort_record(intended),
                _ => {}
            }
        }
        ended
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
        // Warm: across databases, the partition copied, then its change log.
        let mut copied = if across {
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
                if across {
                    self.let_go_aborted(to, partition);
                }
                return Err(failed);
            }
        };
        if across && !matches!(switched, Switched::Moved { .. } | Switched::LetGo { .. }) {
            self.let_go_aborted(to, partition);
        }
        match switched {
            Switched::Moved { closing, epoch } | Switched::LetGo { closing, epoch } => {
                // Another group's target is not open yet: its source keeps
                // the accounts until the sweep sees it open (M2 4.2 step 5).
                let opened = switching.is_none() || target == self.groups.mine();
                if across && opened && matches!(switched, Switched::Moved { .. }) {
                    // Moved, whatever comes of this: never an error that
                    // reads as the source still owning (the review's C8).
                    match source.forget_partition(partition) {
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

impl Mover {
    /// What an aborted move copied into `to` of `partition`'s accounts let
    /// go there, where its head is not written (the review's M4, C5).
    fn let_go_aborted(&self, to: &PostgresStore, partition: &str) {
        let written = to.tip(partition).ok().flatten().is_some_and(|tip| {
            !tip.let_go && tip.writer_group == Some(self.owner_now(partition).unwrap_or(u32::MAX))
        });
        if written {
            return;
        }
        if let Err(failed) = to.forget_partition(partition) {
            tracing::warn!(partition, %failed, "an aborted move's copies are let go on the sweep");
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

/// How a move ended journalled on `~control`, the book's own act, each
/// record once by its key.
pub fn journal(bus: &meridian_bus::Bus, store: &dyn Store, ended: &Ended) {
    let mut owed = Vec::new();
    match ended {
        Ended::Moved(moved) => owed.push(crate::control::Owed {
            // Keyed by when it moved, so a move back and forth is recorded
            // each time (the review's C8).
            key: format!(
                "control-record:partition-moved:{}:{}",
                moved.partition, moved.moved_at_ns
            ),
            kind: MOVED,
            body: moved.encode_to_vec(),
            reason: format!(
                "partition {} moved from writer group {} to {}",
                moved.partition, moved.from_group, moved.to_group
            ),
        }),
        Ended::Aborted(aborted, finding) => {
            owed.push(crate::control::Owed {
                key: format!(
                    "control-record:partition-move-aborted:{}:{}",
                    aborted.partition, aborted.aborted_at_ns
                ),
                kind: ABORTED,
                body: aborted.encode_to_vec(),
                reason: format!(
                    "a move of partition {} to writer group {} did not switch",
                    aborted.partition, aborted.target_group
                ),
            });
            if let Some(finding) = finding {
                owed.push(crate::control::Owed {
                    key: format!(
                        "control-record:finding:move:{}:{}",
                        finding.partition, aborted.aborted_at_ns
                    ),
                    kind: meridian_changes::records::FINDING,
                    body: finding.encode_to_vec(),
                    reason: format!("an integrity finding: {}", finding.detail),
                });
            }
        }
    }
    let at_ns = match ended {
        Ended::Moved(moved) => moved.moved_at_ns,
        Ended::Aborted(aborted, _) => aborted.aborted_at_ns,
    };
    for record in &owed {
        match crate::control::journal_one(bus, store, record) {
            Ok(_) => {}
            // A member of a group past the first (an account's move aborted
            // there): kept where it writes, for the control partition's
            // group to journal (step 3d; `book_control_owed`).
            Err(StoreError::NotOwned { .. }) => {
                if let Err(failed) = store.owe_control(record, at_ns) {
                    tracing::warn!(key = record.key, %failed, "a move's record was not kept for control");
                }
            }
            Err(failed) => {
                tracing::warn!(key = record.key, %failed, "a move's record was not journalled on control")
            }
        }
    }
}

/// Serve [`MOVE_PARTITION`] (the control partition's group's member):
/// checked and answered at once, then run in the background, its record
/// journalled when it ends.
pub fn serve(bus: &Arc<meridian_bus::Bus>, store: &Arc<dyn Store>, mover: &Arc<Mover>) {
    let (bus2, store, mover) = (bus.clone(), store.clone(), mover.clone());
    bus.serve(MOVE_PARTITION, move |envelope| {
        let request: MoveBookPartitionRequest =
            crate::service::decode(&envelope, "meridian.v1.MoveBookPartitionRequest")?;
        let meta = envelope.meta.clone().unwrap_or_default();
        if meta.acting_for_subject.is_empty() {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::PermissionDenied,
                &[],
                "a move is a deployment admin's to make, and this is sent for nobody",
            ));
        }
        if request.reason.trim().is_empty() {
            return Err(meridian_bus::refusal_naming(
                meridian_pb::v1::RefusalReason::ReasonRequired as i32,
                &["reason".to_string()],
                "reason: a move says why",
            ));
        }
        if request.reason.chars().count() > 2_000 {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &["reason".to_string()],
                "reason: at most 2,000 characters",
            ));
        }
        let from = mover
            .check(&request)
            .map_err(|failed| failed.on_the_bus())?;
        if !mover.begin(&request.partition) {
            return Err(StoreError::Precondition {
                field: "partition",
                words: format!(
                    "a move of {} is under way: ask again once it ends",
                    request.partition
                ),
            }
            .on_the_bus());
        }
        let started_at_ns = bus2.clock().now_ns();
        let asked = Asked {
            by_hand: true,
            moved_by: meta.acting_for_subject.clone(),
            reason: request.reason.clone(),
        };
        let (bus3, store, mover) = (bus2.clone(), store.clone(), mover.clone());
        std::thread::spawn(move || {
            match mover.run(&request.partition, request.target_group, &asked) {
                Ok(_) if mover.journalling.is_some() => {}
                Ok(ended) => journal(&bus3, store.as_ref(), &ended),
                Err(failed) => tracing::warn!(
                    partition = request.partition,
                    %failed,
                    "a partition's move stopped: the source still owns it"
                ),
            }
        });
        Ok((
            "meridian.v1.MoveBookPartitionReply".to_string(),
            MoveBookPartitionReply {
                from_group: from,
                started_at_ns,
            }
            .encode_to_vec(),
        ))
    });
}

/// The moves a changed count of writer groups calls for (section 6.8,
/// Triggers; question 10): each partition whose head names another group
/// than its rendezvous owner at the count now, moved to it one at a time,
/// warm-up first, by_hand false; each record journalled. A partition a move
/// is under way of is left to it. Says what each move ended as.
pub fn rebalance(bus: &meridian_bus::Bus, store: &dyn Store, mover: &Mover) -> Vec<Ended> {
    let count = mover.stores[0].partition_count().max(1);
    let mut ended = Vec::new();
    // Each head made since the start and not named yet -- a raised
    // `bor.partitions`, made by a member after this group's start -- named
    // its rendezvous owner at the count now, so a write handed for it is
    // handed on by the record's word, never refused as a guess (CI
    // 43636763392: "handed to this writer group, which does not own its
    // partition").
    for database in &mover.stores {
        if let Err(failed) = database.pin_owners() {
            tracing::warn!(%failed, "the partitions not named yet were not named");
        }
    }
    // Each move the record holds `moving` that no mover is under way of --
    // its mover stopped, or its abort not made -- finished or undone from
    // the record first (M2 4.2, Crashes).
    let finished = mover.finish_or_undo();
    if mover.journalling.is_none() {
        for done in &finished {
            journal(bus, store, done);
        }
    }
    ended.extend(finished);
    for n in 0..count {
        let partition = crate::store::partition_named(n);
        if !mover.begin(&partition) {
            continue;
        }
        // Decided and run under the one-at-a-time lock, the moves by hand
        // read then, so a move by hand that ended a moment ago is never
        // undone (the review's C8).
        let alone = mover.one.lock().expect("moves poisoned");
        let done = rebalance_one(mover, &partition);
        if let Some(Ok(done)) = &done {
            journal(bus, store, done);
        }
        drop(alone);
        mover
            .under_way
            .lock()
            .expect("moves poisoned")
            .remove(&partition);
        match done {
            Some(Ok(done)) => ended.push(done),
            Some(Err(failed)) => tracing::warn!(
                partition,
                %failed,
                "a partition's move by the changed count stopped: the source still owns it"
            ),
            None => {}
        }
        if let Err(failed) = mover.let_go_copies(&partition) {
            tracing::warn!(partition, %failed, "a moved partition's copies were not let go");
        }
    }
    // Each account's move closed and never opened, opened: a close older
    // than two switches' bound, so a move under way finishes its own.
    let before = mover.clock.now_ns() - 2 * mover.settings.switch.as_nanos() as i64;
    crate::moves::finish_opens(bus, store, &mover.stores, &mover.settings, before);
    ended
}

/// The control group's sweep with one writer group, at start and each
/// minute after: each move the record holds `moving` finished or undone
/// from the record first, whatever the count of groups (M2 4.2, Crashes),
/// each finished one journalled; then each account's move closed and never
/// opened, opened (step 3d). With several groups, [`rebalance`] does both.
/// Answers the moves it finished.
pub fn sweep_one_group(bus: &meridian_bus::Bus, store: &dyn Store, mover: &Mover) -> Vec<Ended> {
    let finished = mover.finish_or_undo();
    if mover.journalling.is_none() {
        for done in &finished {
            journal(bus, store, done);
        }
    }
    let before = mover.clock.now_ns() - 2 * mover.settings.switch.as_nanos() as i64;
    crate::moves::finish_opens(bus, store, &mover.stores, &mover.settings, before);
    finished
}

/// `partition` moved where the count now places it, or opened in its
/// owner's home: its move's ending, or none where it stays.
fn rebalance_one(mover: &Mover, partition: &str) -> Option<Result<Ended>> {
    // Where a deployment admin moved a partition by hand, it stays (section
    // 6.8): only a count lowered past its group moves it again.
    let by_hand = match mover.stores[0].moved_by_hand() {
        Ok(by_hand) => by_hand,
        Err(failed) => {
            tracing::warn!(%failed, "the moves by hand were not read: no partition moved by the count");
            return None;
        }
    };
    let wanted = meridian_changes::groups::owner(partition, mover.groups.count());
    let now = match mover.owner_now(partition) {
        Ok(now) => now,
        Err(failed) => {
            tracing::warn!(partition, %failed, "a partition's owner was not read");
            return None;
        }
    };
    let placed = by_hand
        .get(partition)
        .is_some_and(|group| *group == now && *group < mover.groups.count());
    // Its owner kept, its records in another database than its owner's (a
    // raised database count, or a move's open owed): moved there, its
    // group unchanged.
    let away = match mover.misplaced(partition, now) {
        Ok(away) => away,
        Err(failed) => {
            tracing::warn!(partition, %failed, "a partition's databases were not read");
            return None;
        }
    };
    if (now == wanted || placed) && away.is_none() {
        return None;
    }
    // Home from a database it is still written in -- the count of databases
    // raised -- only once every member reads both (ruled 2026-11-15). A
    // move that let it go there already, its open owed, is finished.
    if let Some(d) = away {
        let written_there = mover.stores[d]
            .tip(partition)
            .ok()
            .flatten()
            .is_some_and(|tip| !tip.let_go);
        if written_there && !mover.rolled_out(partition) {
            return None;
        }
    }
    let target = if away.is_some() { now } else { wanted };
    // Its group's writer not taken over in its database yet -- the count
    // raised, and it has not started: left to a later sweep, never moved
    // under an epoch no takeover recorded (CI 43820357549).
    match mover.database_of(target).group_ready(target) {
        Ok(true) => {}
        Ok(false) => {
            tracing::info!(
                partition,
                target,
                "a partition is not moved yet: its writer group's writer has not taken over"
            );
            return None;
        }
        Err(failed) => {
            tracing::warn!(partition, %failed, "a partition's target group was not read");
            return None;
        }
    }
    Some(mover.run_alone(partition, target, &Asked::default(), away))
}
