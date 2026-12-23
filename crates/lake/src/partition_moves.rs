//! A lake range moved to another writer group (step 3d; spec/a-deployment-
//! scales-out-and-fails-over-by-configuration section 6.8; W6.39;
//! `MoveLakePartition`, `PartitionMoved`, `PartitionMoveAborted` and
//! `MoveAbortCause` approved by 1057 and 2026-11-12; `writer_group` ruled
//! 2026-11-14; fixtures/lake/move-lake-partition.yaml). A dataset's full
//! range moves whole; once split, each child range moves on its own
//! (ruling 2 of 2026-11-14; the fixture's case "a split range").
//!
//! The control partition's group runs every move, one at a time, over every
//! database's store, and journals its record in the lake's `control`:
//! 1. **Warm.** Within one database the target reads the same rows.
//! 2. **Gate.** The switch starts only while the target's lag is under
//!    `lake.readyLagMs`; not within `moves.switchSeconds`, the move aborts,
//!    cause lag, nothing held.
//! 3. **Hold.** The switch holds the range's row: the source's batch in
//!    flight finishes first, and a batch after it leaves the range's parts
//!    to wait -- at most `moves.holdSeconds` -- while its sibling ranges'
//!    parts commit.
//! 4. **Switch.** Under that row: the source's close at its head N, the
//!    digests at N compared, the row named the target's at its group's
//!    epoch. The held parts then find the target named and are handed to
//!    it, never fenced.
//!
//! Through the ownership record (M2 4.2), where the mover is set to run
//! there: the move is intended in the record before it warms; the source
//! lets go at N, the record's switch answers the target's token, and the
//! target opens at N under it; a move that does not switch is aborted in
//! the record.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use meridian_changes::assignment::{self, Assigned, Change, Item, NotSet, Seated};
use meridian_changes::groups::Groups;
pub use meridian_changes::moves::{Asked, Settings};
use meridian_domain::v1::{
    IntegrityFinding, MoveAbortCause, MoveLakePartitionReply, MoveLakePartitionRequest,
    PartitionMoveAborted, PartitionMoved,
};
use prost::Message;

use crate::postgres::{Head, PostgresStore, Switched, Switching};
use crate::store::{Result, StoreError};

/// Whether the sweep owes the range the record's open `row` names anything
/// in the database it names, which holds it as `head`: let go there; behind
/// its last move's close, or gone; or open exactly at that close under an
/// older token naming another group ([`Mover::open_owed`]).
fn owes(row: &Assigned, head: Option<&Head>) -> bool {
    let Some(head) = head else {
        return row.closed_sequence.is_some();
    };
    head.let_go
        || row.closed_sequence.is_some_and(|closed| {
            head.sequence < closed
                || (head.sequence == closed
                    && head.token < row.token
                    && head
                        .writer_group
                        .is_some_and(|named| named != row.writer_group))
        })
}

/// A compare-and-set on the record that changed nothing, as the store says
/// it: refused by the record by name, or not answered.
fn not_set(failed: NotSet) -> StoreError {
    match failed {
        NotSet::Refused(words) => StoreError::FailedPrecondition {
            field: "partition",
            words,
        },
        NotSet::Failed(words) => StoreError::Unavailable(words),
    }
}

/// The act's topic (W6.39; approved 2026-11-09).
pub const MOVE_PARTITION: &str = "platform.lake.command.move-lake-partition";

/// The record kinds a move logs in the lake's `control`.
pub const MOVED: &str = "meridian.v1.PartitionMoved";
pub const ABORTED: &str = "meridian.v1.PartitionMoveAborted";

/// How the mover opens a session on the ownership record.
pub type OpenRecord = dyn Fn() -> std::result::Result<postgres::Client, String> + Send + Sync;

/// How a move ended.
#[derive(Debug, Clone, PartialEq)]
pub enum Ended {
    Moved(PartitionMoved),
    Aborted(PartitionMoveAborted, Option<IntegrityFinding>),
}

/// A move's request refused: its status, the field it names, its words.
#[derive(Debug, Clone, PartialEq)]
pub struct Refused {
    pub status: meridian_bus::RefusalStatus,
    pub field: &'static str,
    pub words: String,
}

impl Refused {
    /// As the bus says it.
    pub fn on_the_bus(&self) -> String {
        meridian_bus::refusal_with_status(self.status, &[self.field.to_string()], &self.words)
    }
}

/// The lake's moves, run by the control partition's group over every
/// database's store, one at a time.
pub struct Mover {
    stores: Vec<Arc<PostgresStore>>,
    groups: Groups,
    settings: Settings,
    /// The datasets a move is under way in.
    under_way: Mutex<BTreeSet<String>>,
    /// One move at a time (section 6.8).
    one: Mutex<()>,
    /// The deployment's clock, its records' times.
    clock: Arc<dyn meridian_clock::Clock>,
    /// Whether each move's record is logged as it ends, before its dataset
    /// is free to move again (the review's C8).
    logs: bool,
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
    /// of the lake's group-0 seat at its token.
    record: Option<(Arc<OpenRecord>, Arc<Seated>)>,
}

/// A move intended in the record (M2 4.2 step 1): its item, and its row as
/// the intent left it, which the switch or the abort compares.
struct Intended {
    item: Item,
    moving: Assigned,
}

/// How a move runs through the record: intended there now, or named there
/// already -- its row names the target's group and database, switched
/// before (its open owed) -- so the open is under the row's token.
enum Through {
    Intended(Intended),
    Named(meridian_changes::token::Token),
}

impl Mover {
    /// Each move's record logged in the lake's control as it ends, before
    /// its dataset is free to move again (the review's C8).
    pub fn logging(mut self) -> Self {
        self.logs = true;
        self
    }

    pub fn new(
        stores: Vec<Arc<PostgresStore>>,
        groups: Groups,
        settings: Settings,
        clock: Arc<dyn meridian_clock::Clock>,
    ) -> Self {
        assert!(!stores.is_empty(), "a lake has a database");
        Self {
            stores,
            groups,
            settings,
            under_way: Mutex::default(),
            one: Mutex::new(()),
            clock,
            logs: false,
            rollout: None,
            switched: Mutex::default(),
            record: None,
        }
    }

    /// Each move run through the ownership record `open` reaches, by the
    /// holder of the lake's group-0 seat as `seated` answers it at each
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
             holder of the lake's group-0 seat"
                .to_string()
        })
    }

    /// The move's intent (M2 4.2 step 1): `partition`'s row `open` under
    /// its group -> `moving` to `target` in database `to_database`. None
    /// where the moves are not run through the record; the row's token
    /// where the record names that group and database already (a range
    /// moved home to the database its row names, or a target its switch
    /// left let go): the open is under it. Refused by name where the record
    /// holds no row for it, or refuses the intent.
    fn intend(
        &self,
        partition: &str,
        target: u32,
        to_database: u32,
        asked: &Asked,
    ) -> Result<Option<Through>> {
        let Some((open, seated)) = &self.record else {
            return Ok(None);
        };
        let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
        let item = Item {
            store: "lake".into(),
            item: partition.to_string(),
        };
        let mut client = open()
            .map_err(|failed| StoreError::Unavailable(meridian_changes::seat::silent(&failed)))?;
        let read = assignment::now(&mut client, &item)
            .map_err(StoreError::Unavailable)?
            .ok_or_else(|| StoreError::FailedPrecondition {
                field: "partition",
                words: format!(
                    "the ownership record holds no row for {partition}: a move is made only of a \
                     range the record places"
                ),
            })?;
        drop(client);
        let to = (target, to_database);
        if (read.writer_group, read.database, read.moving_to) == (target, Some(to_database), None) {
            // Held nowhere as far as its last move closed: a failover lost
            // the end, and a move closing short of it would serve it short
            // (M2 4.2 step 5).
            let holds = self.owner_now(partition)?.map_or(0, |(_, tip)| tip.head);
            if let Some(words) = read.short_of_close(partition, "the lake", holds) {
                return Err(StoreError::Unavailable(words));
            }
            return Ok(Some(Through::Named(read.token)));
        }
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
        Ok(Some(Through::Intended(Intended {
            item,
            moving: Assigned {
                moving_to: Some(to),
                ..read
            },
        })))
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
                "a range's move that did not switch is not aborted in the record yet: it stays \
                 moving, undone from the record"
            );
        }
    }

    /// Each range of the lake the record holds `moving` -- intended by a
    /// mover that stopped before it switched or aborted -- finished or
    /// undone from the record, one at a time with the moves (M2 4.2,
    /// Crashes: the mover, or the next holder of its seat reading `moving`
    /// from the record, finishes or undoes it):
    /// - its source's row still open in the database the record names:
    ///   undone, the record's abort -- open under its group, its token
    ///   unchanged;
    /// - its source let go at N, its target's group within the count: the
    ///   switch run again from the record -- the target's database holding
    ///   the range through N at the source's digest (copied on to N first,
    ///   between databases), switched in the record, the target's row
    ///   opened at N under the switch's token (4.2 steps 3-5);
    /// - its source let go, and its target's group past the count or its
    ///   target not holding the range at the source's close: undone, the
    ///   record's abort, and the source opened again from its own rows
    ///   under the row's token (4.2, Abort);
    /// - any other way: left `moving`, said.
    ///
    /// And each range the record holds `open` whose row in the database it
    /// names is let go: a move's target let go after the record's switch,
    /// its open owed (4.2, Crashes, after step 4), opened there at its
    /// source's close under the row's token; else -- an abort found after
    /// its source let go, a stale mover's let-go under a row already undone
    /// -- opened again there from its own rows under the row's token.
    ///
    /// Each finished move logged in the lake's control; answers them.
    /// Nothing where the moves are not run through the record.
    pub fn finish_or_undo(&self) -> Vec<Ended> {
        let Some((open, _)) = &self.record else {
            return Vec::new();
        };
        let _alone = self.one.lock().expect("moves poisoned");
        let listed = open()
            .map_err(|failed| meridian_changes::seat::silent(&failed))
            .and_then(|mut client| assignment::list(&mut client, "lake", None));
        let listed = match listed {
            Ok(listed) => listed,
            Err(failed) => {
                tracing::warn!(%failed, "the record's moves were not read: none finished or undone");
                return Vec::new();
            }
        };
        // The rows each database holds, read once: a row the record holds
        // `open` is looked at only where it is let go in the database the
        // record names, behind its last move's close there, or gone, or its
        // let-go alone lost (`owes`). A database not read opens nothing this
        // time.
        let heads: Vec<Option<BTreeMap<String, Head>>> = self
            .stores
            .iter()
            .map(|store| match store.heads_held() {
                Ok(heads) => Some(heads),
                Err(failed) => {
                    tracing::warn!(%failed, "a lake database's rows were not read");
                    None
                }
            })
            .collect();
        let mut finished = Vec::new();
        for held in listed.items {
            let partition = held.item;
            let done = match held.assigned.moving_to {
                Some(to) => self.finish_or_undo_one(&partition, &held.assigned, to),
                None => {
                    let here = held.assigned.database.unwrap_or(0) as usize;
                    let Some(heads) = heads.get(here).and_then(Option::as_ref) else {
                        continue;
                    };
                    if !owes(&held.assigned, heads.get(&partition)) {
                        continue;
                    }
                    self.open_owed(&partition, &held.assigned).map(|()| None)
                }
            };
            match done {
                Ok(Some(ended)) => {
                    self.log(&ended);
                    finished.push(ended);
                }
                Ok(None) => {}
                Err(failed) => tracing::warn!(
                    partition,
                    %failed,
                    "a range's move the record holds moving, or whose open it owes, was not \
                     finished or undone: it stays as it is, for the next sweep"
                ),
            }
        }
        finished
    }

    /// The store of the database `database` the record names for
    /// `partition`: refused by name where this lake does not reach it.
    fn database_named(
        &self,
        partition: &str,
        database: Option<u32>,
    ) -> Result<&Arc<PostgresStore>> {
        database
            .and_then(|d| self.stores.get(d as usize))
            .ok_or_else(|| {
                StoreError::Unavailable(format!(
                    "the record names database {database:?} for {partition}, which this lake does \
                     not reach"
                ))
            })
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
        let item = Item {
            store: "lake".into(),
            item: partition.to_string(),
        };
        let source = self.database_named(partition, read.database)?;
        let to = self.database_named(partition, Some(to_database))?;
        let Some(tip) = source.range_tip(partition)? else {
            tracing::warn!(
                partition,
                "a range's move the record holds moving has no row in its source's database: it \
                 stays moving"
            );
            return Ok(None);
        };
        if !tip.let_go {
            let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
            let abort = Change::Abort { read: read.clone() };
            assignment::set(&**open, &item, &abort, &mover).map_err(not_set)?;
            tracing::info!(
                partition,
                from = read.writer_group,
                target,
                "a range's move its mover stopped in before its source let go is undone from the \
                 record"
            );
            return Ok(None);
        }
        // Let go: unserved on either side until it opens again or there
        // (M2 4.2 step 5 and Abort).
        source.hold_moving(partition);
        to.hold_moving(partition);
        // A move between databases finished or undone under a later
        // generation: the other side's row fenced first (DL 2026-12-19, M2
        // batch 1219b item 1).
        let across = !Arc::ptr_eq(source, to);
        let generation = Self::seated(seated)
            .map_err(StoreError::Unavailable)?
            .seat
            .generation;
        if target >= self.groups.count() {
            if across {
                self.fence_other(partition, to, target, source, generation)?;
            }
            self.undo_let_go(
                partition,
                read,
                &item,
                "its target's group is past the count",
            )?;
            to.serve([partition]);
            return Ok(None);
        }
        // The switch run again from the record: the source's row read under
        // its lock, the target's database copied on to its close and the
        // digests compared, the source's row in its database fenced where
        // that is another (never before: an abort after reopens it), the
        // record's switch, the open under its token.
        let intended = Intended {
            item: item.clone(),
            moving: read.clone(),
        };
        let switch = |closing: u64| {
            if across {
                self.fence_other(partition, source, read.writer_group, to, generation)
                    .map_err(|failed| failed.to_string())?;
            }
            self.switch_record(&intended, closing)
        };
        let ended = self.warm_and_switch(
            partition,
            target,
            &Asked::default(),
            read.writer_group,
            source,
            to,
            Some(&Switching {
                switch: &switch,
                named: None,
            }),
        )?;
        match ended {
            Ended::Moved(_) => {
                tracing::info!(
                    partition,
                    from = read.writer_group,
                    target,
                    "a range's move its mover stopped in after its source let go is finished from \
                     the record"
                );
                Ok(Some(ended))
            }
            Ended::Aborted(..) => {
                if across {
                    self.fence_other(partition, to, target, source, generation)?;
                }
                self.undo_let_go(
                    partition,
                    read,
                    &item,
                    "its target does not hold the range at the source's close",
                )?;
                to.serve([partition]);
                Ok(None)
            }
        }
    }

    /// A range's move, `moving` as `read`, whose source let go and which
    /// is not finished (`why`), undone after the let-go (M2 4.2, Abort):
    /// the record's abort -- open under its group, its token unchanged --
    /// then the source opened again from its own rows under that token,
    /// never from a copy.
    fn undo_let_go(&self, partition: &str, read: &Assigned, item: &Item, why: &str) -> Result<()> {
        let (open, seated) = self.record.as_ref().expect("moves through the record");
        let mover = Self::seated(seated).map_err(StoreError::Unavailable)?;
        let abort = Change::Abort { read: read.clone() };
        assignment::set(&**open, item, &abort, &mover).map_err(not_set)?;
        tracing::info!(
            partition,
            from = read.writer_group,
            why,
            "a range's move its mover stopped in after its source let go is undone from the record"
        );
        self.reopen(
            partition,
            &Assigned {
                moving_to: None,
                ..read.clone()
            },
        )
    }

    /// `partition`'s row in `other`, the move's other database, fenced
    /// before `opener` opens it, where the move is finished or undone under
    /// a generation above the one held there (DL 2026-12-19, M2 batch 1219b
    /// item 1; normal moves change nothing): a let-go row raised to
    /// `(generation, 0)`, its state unchanged, and the open goes on. An open
    /// row naming `named` -- opened from a change the record lost -- is
    /// fenced the same way, and the range is named and opened nowhere;
    /// `other` silent, the open waits for it. Either way the opener holds
    /// the range unserved, naming why, and the move stays as the record
    /// holds it.
    fn fence_other(
        &self,
        partition: &str,
        other: &PostgresStore,
        named: u32,
        opener: &PostgresStore,
        generation: u32,
    ) -> Result<()> {
        let d = other.database_number();
        let why = match other.fence_head(partition, generation, named) {
            Ok(None) | Ok(Some(false)) => return Ok(()),
            Ok(Some(true)) => format!(
                "its row in lake database {d} is open beside its move's, opened from a change \
                 the record lost: fenced there, and opened nowhere until it is reconciled"
            ),
            Err(failed) => format!(
                "lake database {d} did not answer the fence of its row there, which its open \
                 waits for: {failed}"
            ),
        };
        let words = meridian_changes::not_served(partition, &why);
        opener.hold_one(partition, words.clone());
        tracing::warn!(partition, database = d, %words, "a move's open waits on its other side");
        Err(StoreError::Unavailable(words))
    }

    /// `partition`'s row let go in the database its `row` names, opened
    /// again there from that database's own rows under the row's token,
    /// named its group (M2 4.2, Abort: the source reopened under its
    /// unchanged token); refused as fenced where the row is held at a token
    /// above it. A target's row let go elsewhere at the same head, naming
    /// another group, then names this group again, so its database never
    /// answers the range (as a lost commit's).
    fn reopen(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = self.database_named(partition, row.database)?;
        let closing = here.range_tip(partition)?.map_or(0, |tip| tip.head);
        // Unserved until it opens again (M2 4.2, Abort).
        here.hold_moving(partition);
        if let Some(words) = row.short_of_close(partition, &here.named_here(), closing) {
            here.hold_one(partition, words.clone());
            return Err(StoreError::Unavailable(words));
        }
        let epoch = here.reopen_let_go(partition, row.writer_group, row.token)?;
        self.groups.assign(partition, Some(row.writer_group));
        for there in self.stores.iter().filter(|there| !Arc::ptr_eq(there, here)) {
            let pointed = there
                .range_tip(partition)
                .ok()
                .flatten()
                .is_some_and(|tip| {
                    tip.let_go && tip.head == closing && tip.writer_group != Some(row.writer_group)
                });
            if pointed {
                if let Err(failed) =
                    there.point_moved_in(here, partition, closing, row.writer_group)
                {
                    tracing::warn!(
                        partition,
                        %failed,
                        "a target's row let go by an undone move still names the target"
                    );
                }
            }
        }
        tracing::info!(
            partition,
            group = row.writer_group,
            epoch,
            "a range let go by a move that did not switch is open again, from its own rows"
        );
        Ok(())
    }

    /// `partition`, its row `row` the record holds `open`, where its row in
    /// the database the record names is a move's target let go after the
    /// record's switch, its open owed (M2 4.2, Crashes, after step 4: the
    /// record says the target, which finishes step 5 from it): opened there
    /// at its source's close under the row's token, the switch run again.
    /// Its source is that row itself where the move stayed in its database
    /// (let go naming its own group, another group whose home is that
    /// database), else another database's row let go at the same head
    /// naming the row's group whose own rows there reach that head (a move
    /// between databases, whose rows both name the target; never a stale
    /// pointer, which holds none of them). Any other row: left as it is.
    /// Nothing opened where its row is open in another database (T22):
    /// the range held unserved there and here, named.
    ///
    /// Behind the sequence its last move closed at, or gone: a failover
    /// lost the end of its copy, and it is copied again from the one other
    /// database that holds it whole there ([`Self::whole_at`]; 4.2 step 5).
    /// Open exactly at that close under an older token, its let-go alone
    /// lost: let go again and opened, as its move would have.
    fn open_owed(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = self.database_named(partition, row.database)?;
        let tip = here.range_tip(partition)?;
        if tip.as_ref().is_some_and(|tip| tip.closed) {
            return Ok(());
        }
        let holds = tip.as_ref().map_or(0, |tip| tip.head);
        if let Some(closed) = row
            .closed_sequence
            .filter(|closed| tip.is_none() || holds < *closed)
        {
            here.hold_moving(partition);
            let (source, from) = self.whole_at(partition, row, here, closed)?;
            return self.switch_owed(partition, row, source, from, here);
        }
        let Some(tip) = tip else {
            return Ok(());
        };
        if !tip.let_go {
            return match tip.writer_group {
                Some(named)
                    if named != row.writer_group
                        && row.closed_sequence == Some(tip.head)
                        && Arc::ptr_eq(self.database_of(named), here) =>
                {
                    self.switch_owed(partition, row, here, named, here)
                }
                _ => Ok(()),
            };
        }
        // Its row open in another database: a mismatch the record does not
        // settle (M2 4.7 step 5, T22: a lost `moving` commit, the record
        // taken back to the source while the target opened). Held unserved
        // on both sides, naming the two databases, never guessed; a
        // database not read opens nothing this time.
        let named = here.database_number();
        for other in self.stores.iter().filter(|other| !Arc::ptr_eq(other, here)) {
            if !other
                .range_tip(partition)?
                .is_some_and(|open| !open.let_go && !open.closed)
            {
                continue;
            }
            let words = meridian_changes::not_served(
                partition,
                &format!(
                    "the record names lake database {named}, where its row is let go, and its \
                     row is open in lake database {}: unserved until it is reconciled",
                    other.database_number()
                ),
            );
            other.hold_one(partition, words.clone());
            here.hold_one(partition, words.clone());
            return Err(StoreError::Unavailable(words));
        }
        // Unserved until it opens (M2 4.2 step 5).
        here.hold_moving(partition);
        let group = row.writer_group;
        let source = match tip.writer_group {
            Some(named) if named != group && Arc::ptr_eq(self.database_of(named), here) => {
                Some((here, named))
            }
            Some(named) if named == group => self
                .stores
                .iter()
                .filter(|store| !Arc::ptr_eq(store, here))
                .find(|store| {
                    store
                        .range_tip(partition)
                        .ok()
                        .flatten()
                        .is_some_and(|other| {
                            other.let_go
                                && other.writer_group == Some(group)
                                && other.head == tip.head
                                && other.held == other.head
                        })
                })
                .map(|store| (store, group)),
            _ => None,
        };
        let Some((source, from)) = source else {
            // An abort found after its source let go, or a stale mover's
            // let-go under a row already undone: opened again from its own
            // rows (4.2, Abort).
            return self.reopen(partition, row);
        };
        self.switch_owed(partition, row, source, from, here)
    }

    /// The one database other than `here` that holds `partition` whole at
    /// `closed`, its last move's close, and the group its row there names:
    /// its row let go there, or back open there under a token below the
    /// `row`'s, its let-go lost too. None such, or more than one: the range
    /// held unserved, named with each database read (M2 4.2 step 5; 10.16).
    /// A database not read answers none this time.
    fn whole_at(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        closed: u64,
    ) -> Result<(&Arc<PostgresStore>, u32)> {
        let mut whole = Vec::new();
        let mut read = Vec::new();
        for store in &self.stores {
            let tip = store.range_tip(partition)?.unwrap_or_default();
            let head = store.heads_held()?.remove(partition).unwrap_or_default();
            read.push((store.named_here(), tip.head));
            if !Arc::ptr_eq(store, here)
                && (tip.head, tip.held) == (closed, closed)
                && (tip.let_go || head.token < row.token)
            {
                whole.push((store, tip.writer_group.unwrap_or(row.writer_group)));
            }
        }
        if let [one] = whole[..] {
            return Ok(one);
        }
        let words = assignment::close_held_by(partition, closed, whole.len(), &read);
        here.hold_one(partition, words.clone());
        Err(StoreError::Unavailable(words))
    }

    /// `partition`'s switch run again from its open `row`, from `source`,
    /// whose row names `from`, into `here`, the database the row names:
    /// copied and compared as a move's is, opened there under the row's
    /// token, the record not written.
    fn switch_owed(
        &self,
        partition: &str,
        row: &Assigned,
        source: &Arc<PostgresStore>,
        from: u32,
        here: &Arc<PostgresStore>,
    ) -> Result<()> {
        let group = row.writer_group;
        if group >= self.groups.count() {
            return Ok(());
        }
        // Its source's row in another database fenced before the open, where
        // this mover's generation is above it (DL 2026-12-19, M2 batch 1219b
        // item 1).
        let (_, seated) = self.record.as_ref().expect("moves through the record");
        let generation = Self::seated(seated)
            .map_err(StoreError::Unavailable)?
            .seat
            .generation;
        let token = row.token;
        let closed = row.closed_sequence;
        let switch = move |closing: u64| -> std::result::Result<_, String> {
            if let Some(closed) = closed.filter(|closed| closing < *closed) {
                return Err(assignment::not_the_close(
                    partition,
                    &source.named_here(),
                    closed,
                    closing,
                ));
            }
            if !Arc::ptr_eq(source, here) {
                self.fence_other(partition, source, from, here, generation)
                    .map_err(|failed| failed.to_string())?;
            }
            Ok(token)
        };
        match self.warm_and_switch(
            partition,
            group,
            &Asked::default(),
            from,
            source,
            here,
            Some(&Switching {
                switch: &switch,
                named: None,
            }),
        )? {
            Ended::Moved(_) => {
                tracing::info!(
                    partition,
                    group,
                    "a move's target let go after the record's switch is opened from the record"
                );
                Ok(())
            }
            Ended::Aborted(..) => Err(StoreError::Unavailable(format!(
                "{partition}'s target, let go after the record's switch, does not hold it at its \
                 source's close: not opened"
            ))),
        }
    }

    /// The control group's sweep, at start and each minute after: each move
    /// the record holds `moving` finished or undone, and each open it owes
    /// made, whatever the count of writer groups (M2 4.2, Crashes); with
    /// several, the moves a changed count calls for after
    /// ([`Self::rebalance`]). Says what each move ended as.
    pub fn sweep(&self) -> Vec<Ended> {
        if self.groups.several() {
            self.rebalance()
        } else {
            self.finish_or_undo()
        }
    }

    /// How long this mover's last switch took, part by part: none before
    /// its first.
    pub fn last_switch(&self) -> Option<crate::postgres::SwitchTimes> {
        self.switched.lock().expect("moves poisoned").clone()
    }

    /// A range is moved home to another database by a raised count only
    /// once every member of the lake seen within `within` runs `revision`,
    /// this member's own (step 3d; ruled 2026-11-15, item 9).
    pub fn waiting_for_rollout(mut self, revision: String, within: std::time::Duration) -> Self {
        self.rollout = Some((revision, within));
        self
    }

    /// Whether the lake's rollout is complete: no member seen lately runs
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
                    "a range is not moved home yet: a member seen lately runs another \
                     revision, and reads where the range is now"
                );
                false
            }
            Err(failed) => {
                tracing::warn!(partition, %failed, "the members were not read: no range moved home");
                false
            }
        }
    }

    /// A range's move by hand to another database waits here until the
    /// lake's rollout is complete (step 3d; ruled 2026-11-15): its reply
    /// said the move had begun, and it runs once no member seen lately runs
    /// another revision -- one that reads fewer databases would answer for
    /// the range where it was as though it held nothing. Said once.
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
                    "a range's move to another database waits for the rollout: a member \
                     seen lately runs another revision"
                ),
                Err(failed) if !said => tracing::warn!(
                    partition,
                    %failed,
                    "a range's move to another database waits: the members were not read"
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

    /// The group that owns `partition` now, as its database's row names
    /// it, and where it stands there; none where no database holds it.
    /// A range whose owner's database holds none of it, held in another's
    /// named its owner's (a database count raised; step 3d, section 6.8):
    /// its owner and that database.
    fn misplaced(&self, partition: &str) -> Result<Option<(u32, usize)>> {
        let dataset = crate::range::dataset_of(partition);
        for (d, store) in self.stores.iter().enumerate() {
            let Some(tip) = store.range_tip(partition)? else {
                continue;
            };
            let owner = tip
                .writer_group
                .filter(|group| *group < self.groups.count())
                .unwrap_or_else(|| meridian_changes::groups::owner(dataset, self.groups.count()));
            // Further on than at its owner's home: once moved home, the
            // home holds it level, and it is not moved again. Or level with
            // a home that is a move's pointer to it: its open owed (the
            // review's C3).
            let home = self.database_of(owner);
            let at_home = home.range_tip(partition)?;
            let pointed = at_home.as_ref().is_some_and(|at| at.let_go);
            if !Arc::ptr_eq(store, home)
                && !tip.closed
                && (at_home.as_ref().map_or(0, |at| at.head) < tip.head
                    || (pointed && at_home.as_ref().is_some_and(|at| at.head <= tip.head)))
            {
                return Ok(Some((owner, d)));
            }
        }
        Ok(None)
    }

    fn owner_now(&self, partition: &str) -> Result<Option<(u32, crate::postgres::RangeTip)>> {
        let dataset = crate::range::dataset_of(partition);
        let guess = self.groups.owner_by(partition, dataset);
        let mut asked = vec![self.database_of(guess)];
        asked.extend(self.stores.iter());
        for store in asked {
            let Some(tip) = store.range_tip(partition)? else {
                continue;
            };
            self.groups.assign(partition, tip.writer_group);
            let owner = tip
                .writer_group
                .filter(|group| *group < self.groups.count())
                .unwrap_or_else(|| meridian_changes::groups::owner(dataset, self.groups.count()));
            if Arc::ptr_eq(store, self.database_of(owner)) {
                return Ok(Some((owner, tip)));
            }
        }
        Ok(None)
    }

    /// The move's request checked (fixtures/lake/move-lake-partition.yaml):
    /// answers the group that owns the range now.
    pub fn check(&self, request: &MoveLakePartitionRequest) -> std::result::Result<u32, Refused> {
        let partition = request.partition.as_str();
        let invalid = |field: &'static str, words: String| Refused {
            status: meridian_bus::RefusalStatus::InvalidArgument,
            field,
            words,
        };
        if partition == meridian_changes::CONTROL {
            return Err(invalid(
                "partition",
                "the lake's control partition is group 0's, always: it is never moved".into(),
            ));
        }
        if request.target_group >= self.groups.count() {
            return Err(invalid(
                "target_group",
                format!(
                    "the lake has {} writer group(s), numbered from 0: there is no group {}",
                    self.groups.count(),
                    request.target_group
                ),
            ));
        }
        let unavailable = |failed: StoreError| Refused {
            status: meridian_bus::RefusalStatus::Unavailable,
            field: "partition",
            words: failed.to_string(),
        };
        let Some((from, tip)) = self.owner_now(partition).map_err(unavailable)? else {
            return Err(invalid(
                "partition",
                format!(
                    "the lake has no range {partition:?}: a dataset's ID, or one of its ranges"
                ),
            ));
        };
        if tip.closed {
            return Err(invalid(
                "partition",
                format!("{partition} was split: each of its ranges moves on its own"),
            ));
        }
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
            .contains(crate::range::dataset_of(partition))
        {
            return Err(Refused {
                status: meridian_bus::RefusalStatus::FailedPrecondition,
                field: "partition",
                words: format!(
                    "a move in dataset {} is under way: ask again once it ends",
                    crate::range::dataset_of(partition)
                ),
            });
        }
        Ok(from)
    }

    /// `partition`'s dataset marked as under way: refused another move
    /// until [`Mover::run`] ends.
    pub fn begin(&self, partition: &str) -> bool {
        self.under_way
            .lock()
            .expect("moves poisoned")
            .insert(crate::range::dataset_of(partition).to_string())
    }

    /// The move, start to end, after [`Mover::check`] and [`Mover::begin`]:
    /// how it ended, its record made, not yet logged.
    pub fn run(&self, partition: &str, target: u32, asked: &Asked) -> Result<Ended> {
        // To another database than the one it is written in: once every
        // member reads both.
        if self.rollout.is_some() && self.stores.len() > 1 {
            let written = match self.misplaced(partition)? {
                Some((_, d)) => Some(&self.stores[d]),
                None => self
                    .owner_now(partition)?
                    .map(|(from, _)| self.database_of(from)),
            };
            if written.is_some_and(|written| !Arc::ptr_eq(written, self.database_of(target))) {
                self.wait_for_rollout(partition);
            }
        }
        self.run_from(partition, target, asked, None)
    }

    /// [`Self::run`], from `away` -- the group and database whose rows hold
    /// the range where its owner's database holds none of it (a database
    /// count raised: a move to the owner's own database, its group
    /// unchanged).
    fn run_from(
        &self,
        partition: &str,
        target: u32,
        asked: &Asked,
        away: Option<(u32, usize)>,
    ) -> Result<Ended> {
        let _alone = self.one.lock().expect("moves poisoned");
        let ended = self.run_alone(partition, target, asked, away);
        if let (true, Ok(done)) = (self.logs, &ended) {
            self.log(done);
        }
        self.under_way
            .lock()
            .expect("moves poisoned")
            .remove(crate::range::dataset_of(partition));
        ended
    }

    fn run_alone(
        &self,
        partition: &str,
        target: u32,
        asked: &Asked,
        away: Option<(u32, usize)>,
    ) -> Result<Ended> {
        let (from, source) = match away {
            Some((group, d)) => (group, &self.stores[d]),
            None => {
                let (from, _) = self.owner_now(partition)?.ok_or_else(|| {
                    StoreError::Unavailable(format!("the lake has no range {partition}"))
                })?;
                (from, self.database_of(from))
            }
        };
        let to = self.database_of(target);
        let to_database = meridian_changes::databases::of_group(target, self.stores.len() as u32);
        let through = self.intend(partition, target, to_database, asked)?;
        // A mover stopped here leaves the record `moving` and its source
        // open, undone from the record (M2 4.2, Crashes): a test stops it
        // here.
        meridian_changes::moves::points::reached("lake.move.intended", partition)
            .map_err(StoreError::Unavailable)?;
        let switch_asked = std::cell::Cell::new(false);
        let switch = |through: &Through, closing: u64| {
            switch_asked.set(true);
            match through {
                Through::Intended(intended) => self.switch_record(intended, closing),
                Through::Named(token) => Ok(*token),
            }
        };
        // Named there already: guarded under the range's row before it is
        // let go (no intent to abort, were its open refused after).
        let named = match &through {
            Some(Through::Named(token)) => Some(*token),
            _ => None,
        };
        let switching = through
            .as_ref()
            .map(|through| move |closing: u64| switch(through, closing));
        let switching = switching.as_ref().map(|switch| Switching { switch, named });
        let ended = self.warm_and_switch(
            partition,
            target,
            asked,
            from,
            source,
            to,
            switching.as_ref(),
        );
        if let Some(Through::Intended(intended)) = &through {
            // Not let go: aborted in the record too (M2 4.2, Abort). Let go
            // and not switched: the row stays `moving`, finished or undone
            // from the record (Crashes).
            let open_here = || matches!(source.range_tip(partition), Ok(Some(tip)) if !tip.let_go);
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
        let aborted = |cause: MoveAbortCause, finding: Option<IntegrityFinding>| {
            Ended::Aborted(
                PartitionMoveAborted {
                    component: "lake".into(),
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
        // Warm: within one database the target reads the same rows; across
        // databases its database first copies the range, then its change
        // log (section 6.4).
        let across = !Arc::ptr_eq(source, to);
        let mut copied = if across {
            to.copy_range_from(source, partition, 0)?
        } else {
            0
        };
        // Gate: the target's lag under readyLagMs within switchSeconds.
        // A target group whose writer has not taken over in its database
        // is not ready at all: it has no epoch, and a move never makes one
        // (the book's CI 43820357549: an epoch no takeover recorded).
        let gate = Instant::now();
        let mut ready = false;
        loop {
            ready = ready || to.group_ready(target)?;
            if !ready {
                if gate.elapsed() >= self.settings.switch {
                    tracing::warn!(
                        partition,
                        target,
                        "a range's move did not switch: its target group's writer has not taken over"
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
                    // target holds (the review's C2).
                    let (s, t) = (
                        source.range_tip(partition)?.unwrap_or_default(),
                        to.range_tip_held(partition)?,
                    );
                    if copied >= s.held {
                        Duration::ZERO
                    } else {
                        Duration::from_nanos((s.held_at_ns - t.1).max(1) as u64)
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
                    "a range's move did not switch: its target's lag stayed above readyLagMs"
                );
                return Ok(aborted(MoveAbortCause::Lag, None));
            }
            if across {
                copied = to.copy_range_from(source, partition, copied)?;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        // Hold and switch, under the range's row.
        let (switched, times) = source.switch_range_timed(
            to,
            partition,
            target,
            self.settings.switch,
            self.settings.digest_differs(),
            copied,
            switching,
        )?;
        *self.switched.lock().expect("moves poisoned") = Some(times);
        match switched {
            Switched::Moved { closing, epoch } | Switched::LetGo { closing, epoch } => {
                tracing::info!(
                    partition,
                    from,
                    target,
                    closing,
                    epoch,
                    "a range moved to another writer group"
                );
                Ok(Ended::Moved(PartitionMoved {
                    component: "lake".into(),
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
                let finding = meridian_changes::records::finding(
                    "lake",
                    meridian_domain::v1::IntegrityCheck::MemberDigest,
                    &found,
                    self.clock.now_ns(),
                );
                Ok(aborted(MoveAbortCause::Digest, Some(finding)))
            }
        }
    }

    /// The moves a changed count of writer groups calls for (section 6.8,
    /// Triggers; question 10): each open range whose row names another
    /// group than its dataset's rendezvous owner at the count now, moved to
    /// it one at a time, by_hand false; each record logged. A range a move
    /// is under way in is left to it. Says what each move ended as.
    pub fn rebalance(&self) -> Vec<Ended> {
        // Each move the record holds `moving` that no mover is under way of
        // -- its mover stopped, or its abort not made -- finished or undone
        // from the record first (M2 4.2, Crashes).
        let mut ended = self.finish_or_undo();
        let mut seen = BTreeSet::new();
        for store in &self.stores {
            let ranges = match store.ranges() {
                Ok(ranges) => ranges,
                Err(failed) => {
                    tracing::warn!(%failed, "the lake's ranges were not read");
                    continue;
                }
            };
            for (partition, closed, _) in ranges {
                if closed || !seen.insert(partition.clone()) || !self.begin(&partition) {
                    continue;
                }
                // Decided and run under the one-at-a-time lock, the moves by
                // hand read then, so a move by hand that ended a moment ago
                // is never undone (the review's C8).
                let alone = self.one.lock().expect("moves poisoned");
                let done = self.rebalance_one(&partition);
                if let Some(Ok(done)) = &done {
                    self.log(done);
                }
                drop(alone);
                self.under_way
                    .lock()
                    .expect("moves poisoned")
                    .remove(crate::range::dataset_of(&partition));
                match done {
                    Some(Ok(done)) => ended.push(done),
                    Some(Err(failed)) => tracing::warn!(
                        partition,
                        %failed,
                        "a range's move by the changed count stopped: the source still owns it"
                    ),
                    None => {}
                }
            }
        }
        ended
    }

    /// `partition` moved where the count now places it, or opened in its
    /// owner's home: its move's ending, or none where it stays.
    fn rebalance_one(&self, partition: &str) -> Option<Result<Ended>> {
        // Where a deployment admin moved a range by hand, it stays (section
        // 6.8), and so do the ranges split from it since (C8): only a count
        // lowered past its group moves it again.
        let by_hand = match self.stores[0].moved_by_hand() {
            Ok(by_hand) => by_hand,
            Err(failed) => {
                tracing::warn!(%failed, "the moves by hand were not read: no range moved by the count");
                return None;
            }
        };
        let away = match self.misplaced(partition) {
            Ok(away) => away,
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's databases were not read");
                return None;
            }
        };
        // Its owner's database holds it behind another, or a move's open is
        // owed there: moved there, its group kept.
        if let Some(away) = away {
            // Home from a database it is still written in -- the count of
            // databases raised -- only once every member reads both (ruled
            // 2026-11-15). A move that let it go there already, its open
            // owed, is finished.
            let written_there = self.stores[away.1]
                .range_tip(partition)
                .ok()
                .flatten()
                .is_some_and(|tip| !tip.let_go);
            if written_there && !self.rolled_out(partition) {
                return None;
            }
            if !self.target_ready(partition, away.0) {
                return None;
            }
            return Some(self.run_alone(partition, away.0, &Asked::default(), Some(away)));
        }
        let now = match self.owner_now(partition) {
            Ok(Some((now, _))) => now,
            Ok(None) => return None,
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's owner was not read");
                return None;
            }
        };
        let wanted = meridian_changes::groups::owner(
            crate::range::dataset_of(partition),
            self.groups.count(),
        );
        // Its lineage as the database it was split in holds it: the longest.
        let lineage = self
            .stores
            .iter()
            .filter_map(|store| store.lineage_of(partition).ok())
            .max_by_key(Vec::len)
            .unwrap_or_else(|| vec![partition.to_string()]);
        let placed = lineage
            .iter()
            .find_map(|range| by_hand.get(range))
            .is_some_and(|group| *group == now && *group < self.groups.count());
        if now == wanted || placed || !self.target_ready(partition, wanted) {
            return None;
        }
        Some(self.run_alone(partition, wanted, &Asked::default(), None))
    }

    /// Whether writer group `target`'s writer has taken over in its
    /// database: else a range is left to a later sweep -- the count raised,
    /// its writer not started -- never moved under an epoch no takeover
    /// recorded (the book's CI 43820357549).
    fn target_ready(&self, partition: &str, target: u32) -> bool {
        match self.database_of(target).group_ready(target) {
            Ok(true) => true,
            Ok(false) => {
                tracing::info!(
                    partition,
                    target,
                    "a range is not moved yet: its writer group's writer has not taken over"
                );
                false
            }
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's target group was not read");
                false
            }
        }
    }

    /// How a move ended logged in the lake's `control` (database 0's), its
    /// finding beside an abort for a digest.
    pub fn log(&self, ended: &Ended) {
        let (records, at_ns) = match ended {
            Ended::Moved(moved) => (vec![(MOVED, moved.encode_to_vec())], moved.moved_at_ns),
            Ended::Aborted(aborted, finding) => {
                let mut records = vec![(ABORTED, aborted.encode_to_vec())];
                if let Some(finding) = finding {
                    records.push((meridian_changes::records::FINDING, finding.encode_to_vec()));
                }
                (records, aborted.aborted_at_ns)
            }
        };
        if let Err(failed) = self.stores[0].log_move(&records, at_ns) {
            tracing::warn!(%failed, "a move's record was not logged in the lake's control");
        }
    }
}

/// Serve [`MOVE_PARTITION`] (the control partition's group's writer):
/// checked and answered at once, then run in the background, its record
/// logged when it ends.
pub fn serve(bus: &Arc<meridian_bus::Bus>, mover: &Arc<Mover>) {
    let (bus2, mover) = (bus.clone(), mover.clone());
    bus.serve(MOVE_PARTITION, move |envelope| {
        if envelope.payload_type != "meridian.v1.MoveLakePartitionRequest" {
            return Err(format!(
                "expected meridian.v1.MoveLakePartitionRequest, got {}",
                envelope.payload_type
            ));
        }
        let request = MoveLakePartitionRequest::decode(envelope.payload.as_slice())
            .map_err(|failed| format!("a MoveLakePartitionRequest did not read: {failed}"))?;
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
            .map_err(|refused| refused.on_the_bus())?;
        if !mover.begin(&request.partition) {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::FailedPrecondition,
                &["partition".to_string()],
                format!(
                    "a move in dataset {} is under way: ask again once it ends",
                    crate::range::dataset_of(&request.partition)
                ),
            ));
        }
        let started_at_ns = bus2.clock().now_ns();
        let asked = Asked {
            by_hand: true,
            moved_by: meta.acting_for_subject.clone(),
            reason: request.reason.clone(),
        };
        let mover = mover.clone();
        std::thread::spawn(move || {
            match mover.run(&request.partition, request.target_group, &asked) {
                Ok(_) if mover.logs => {}
                Ok(ended) => mover.log(&ended),
                Err(failed) => tracing::warn!(
                    partition = request.partition,
                    %failed,
                    "a range's move stopped: the source still owns it"
                ),
            }
        });
        Ok((
            "meridian.v1.MoveLakePartitionReply".to_string(),
            MoveLakePartitionReply {
                from_group: from,
                started_at_ns,
            }
            .encode_to_vec(),
        ))
    });
}
