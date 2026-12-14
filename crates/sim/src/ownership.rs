//! The exhaustive `ownership` model (M2 7.3; roadmap v32 item 1): every
//! interleaving of the record's and the stores' actions, within each
//! scope's bounds, checked breadth first by stateright.
//!
//! Read from meridian-design main at fb4caccc,
//! `spec/ownership-is-one-record.md` (M2): 2.2 and 2.3 (the rows; one
//! sequence mints every epoch; a compare-and-set won, refused or not
//! known; an item's token computed by the record in one statement), 3.3
//! (the store's compare, `let-go`, the held-state check), 4.1 (the eager
//! raise and read per database), 4.2 (intent, let go, switch, open, abort),
//! 4.3 (the shape number, the target, the hand-over, a stale-shape member),
//! 4.6 (a store database on a new timeline re-taken through the record),
//! 4.7 (a restore: the generation above the floor kept outside, holders
//! cleared, every head stamped, reconcile), 6.4 (the control database on a
//! new timeline), and 7.1 to 7.3 (the invariants, the planted variants and
//! the exhaustive world). It models the design, not the code.
//!
//! The world (7.3): two members, two writer groups, two store databases
//! and the control database, two items. The Lease is an input that can lie
//! (7.4): any member may read a seat and try its compare-and-set at any
//! time. The mover is whichever member believes it holds group 0's seat.
//! A member's act decides from the folds of every item it serves (a
//! group-wide act, E5), and commits on one of them.
//!
//! Actions: a seat's read and its compare-and-set (won, refused, not
//! known), the read back after not known, the feed read, the raise and read
//! per database, a commit, the move's intent, let-go, switch, open and
//! abort (each compare-and-set won or not known), a crash and restart at
//! any counts, a store or control database silent and back, the control
//! database's failover with its tail lost, the generation raise of 6.4,
//! reconcile, a backup and a restore, a store database on a new timeline,
//! a shape target written and handed over. Each scope bounds them
//! ([`Scope`]); within the bounds every interleaving is checked.
//!
//! Checked on every state (7.1; each property names its invariant):
//! - I1: at each head, runs of tokens strictly increasing (a token's run is
//!   one holder's); the record's token for an item at or above every token
//!   its heads hold (A6: but before a control timeline's raise);
//! - I2: no member presents a token (at a raise or a commit) above the
//!   record's for the item, as written (A6: but before a control
//!   timeline's raise);
//! - I3: no two members answered the same token for one item;
//! - I5: the shape number never goes down within a generation; no item's
//!   seat holder at counts neither current nor target; no head of an item
//!   ever takes a token the record did not answer for it (raises = change
//!   rows);
//! - I7: every acknowledged commit is in the chain of the head the record
//!   names, once that head is open;
//! - I8: never two open heads for an item; and from every state, the
//!   protocol run on with no new fault (`settle`: silences over, seats no
//!   member holds re-taken, the move let go and switched or else aborted)
//!   ends with one open head per item, where the record names it, or the
//!   item held unserved by reconcile, named. stateright's `eventually` is
//!   not used: its own docs give false negatives where paths join;
//! - I9: after a restore or a 6.4 raise, no commit admitted under a
//!   generation below the one it must write (the checker keeps that number
//!   itself);
//! - I10: at a new generation, no item served under it before its row has
//!   passed reconcile at it (the checker keeps each item's last pass);
//! - E2: a member the record names as an item's holder never decides from
//!   a fold missing an acknowledged commit.
//!
//! Planted variants (7.2), each red where the tests say ([`Design`]).
//!
//! Readings for the model's review: where M2's text, read literally, is
//! red or not checked. Each red one has an amendment ([`Amend`]), off
//! unless a run turns it on: M2 with every amendment holds every invariant
//! in every scope, and M2 without one is red on its named invariant, the
//! trace showing the reading's own actions (tests.rs). An amendment is a
//! candidate reading under review, not M2's text.
//! - I9 is red on M2's own 6.4 (`control commit`). A 6.4 raise stamps
//!   nothing (4.7 step 3a: "no store database went back"), so a member
//!   holding an old-generation token commits on until the re-take raises
//!   each head; 4.7 step 4's refusal rests on the stamp.
//! - I5 is red on 4.3's cancel (`shape`): a target-count member takes a
//!   seat of the target shape (step 5), the rollback writes the old counts
//!   as the new target (step 3), and it owns that seat's items at counts
//!   neither current nor target until the rollout replaces it (6.6).
//! - I8 is red on a lowering (`shape`, 4.3 step 8; tolerant only, 4.3 step
//!   2): the group that goes was handed an item and its last current-count
//!   member restarted at the target counts; no member may take that seat
//!   (step 5), and the item's head is never opened again.
//! - E2 is red on a cross-group act (reading (11); `control commit`, two
//!   takes): a member holding both seats acts on one group's item from the
//!   other's fold. Between a control-database failover and its raise, the
//!   reverted record names it holder of a seat whose new holder committed
//!   under the lost take. M2 does not say an act reads within its seat's
//!   group (4.1's "makes the group's hot layer exclusive" presumes it).
//! - A move's target head first made after a restore (the backup taken
//!   between let-go and the copy) is not stamped by 3a: no row existed. The
//!   model gives it the copier's generation, epoch 0; M2 names no token.
//! - Between a control-database failover and its 6.4 raise, a member
//!   serves on the lost tail's assignment (a switch the reverted record
//!   does not have): an open head where the record does not name it. I10
//!   speaks of a new generation only, so this is not red; reconcile names
//!   the item after the raise and I8 accepts it named.
//! - I5's takeover bound (one per group plus one per moved item) is not
//!   checked: the Lease lies here, so takeovers are unbounded by design.
//!   Its second half, raises equal to change rows, is.
//! - Reconcile passes a row when no open head lies anywhere but where the
//!   record names it (4.7 step 5 says "exactly one open head"): a row
//!   switched but not yet opened, or let go and not switched, passes and
//!   the move finishes from the record (4.2).
//! - A move starts only to a group below the current count, and below the
//!   target's while one is written (4.3 steps 6 and 8).
//! - The 6.4 raise takes one past the greater of the record's generation
//!   and the floor kept outside (open line 10.3); it is won or not known,
//!   and the floor is written by its own step after it: nothing is answered
//!   under a generation until the floor holds it. A second failover can
//!   lose the raise (`control twice`). 10.3's two variants are planted:
//!   `RaiseFromRow` and `CleanCommitOnly`.
//! - I4 (reads) and E1, E3, E4, I6 are the seeded worlds' (7.3), session 2.

use stateright::{Model, Property};

mod amend;
mod control;
mod settle;
mod tests;

pub use amend::Amend;

pub const MEMBERS: usize = 2;
pub const GROUPS: usize = 2;
pub const DBS: usize = 2;
pub const ITEMS: usize = 2;

/// M2 as written, or one planted variant (7.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Design {
    /// M2 as written.
    Record,
    /// The token computed by the member as `max` of a seat epoch and an
    /// assignment it cached at different times (red on I2).
    CachedMax,
    /// A store that mints its own epoch on a new timeline: one past the
    /// greatest it can see (3.2; red on I3).
    StoreMints,
    /// A restore's generation taken from the restored record alone, the
    /// floor kept outside not read (red on I3).
    FloorIgnored,
    /// No generation raise after a cancelled COMMIT and a control-database
    /// failover (red on I3).
    NoGenerationRaise,
    /// A restore with no generation at all, and so no stamp (red on I9).
    NoGeneration,
    /// Today's member-row `Newer`: no shape check on a seat; a member at
    /// any counts takes a seat below them (red on I5b).
    Newer,
    /// Today's `held_apart`, planted apart from `Newer`: a member at one
    /// group takes over every item under its seat's epoch (the shape check
    /// kept).
    HeldApart,
    /// The lazy raise: a takeover reads and serves without raising; each
    /// commit raises its own head (red on E2).
    Lazy,
    /// The held-state check removed: a member trusts a fold it kept (red on
    /// E2).
    NoHeldCheck,
    /// Today's pointer-first switch: the target opens under its group's
    /// seat epoch once the source lets go, the record switched after (red on
    /// I1).
    PointerFirst,
    /// review-moves C3: the switch before the source lets go, the target
    /// opened from the source's open head (red on I8).
    TargetFirst,
    /// A lost `moving` commit served without reconcile (red on I8, I10).
    NoReconcile,
    /// Open line 10.3's first variant: the 6.4 raise from the record's row
    /// alone, the floor kept outside not read (red on I3).
    RaiseFromRow,
    /// Open line 10.3's second variant: no 6.4 raise; a token is used only
    /// from a transaction whose own COMMIT returned clean on the standby,
    /// the read back after not known included (I3's result recorded).
    CleanCommitOnly,
}

/// The bounds of one exhaustive run.
#[derive(Clone, Copy, Debug)]
pub struct Scope {
    pub name: &'static str,
    /// Starts at one writer group (4.3), else two.
    pub shape_world: bool,
    /// The Lease changes hands only on a lapse or a crash (A4), else it
    /// lies (7.4): any member may take any seat at any time.
    pub honest_lease: bool,
    /// Moves stay within their database (4.2: "and perhaps database"),
    /// else each changes database too.
    pub within_db: bool,
    pub budget: Budget,
    /// The sequence's ceiling for the run.
    pub epochs: u8,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Budget {
    /// Seat compare-and-sets that mint (won or not known).
    pub takes: u8,
    pub crashes: u8,
    pub commits: u8,
    pub moves: u8,
    pub not_known: u8,
    pub db_silences: u8,
    pub ctl_silences: u8,
    pub ctl_failovers: u8,
    pub backups: u8,
    pub restores: u8,
    pub timelines: u8,
    pub shape_writes: u8,
    /// Lease lapses (an honest Lease only).
    pub lapses: u8,
}

/// M2 3.1: compared generation first, then epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token {
    pub generation: u8,
    pub epoch: u8,
}

impl Token {
    /// Its place in a `u128` set of tokens: 32 epochs a generation, four
    /// generations (a run reaches three: two restores).
    fn index(self) -> u32 {
        debug_assert!(
            self.generation < 4 && self.epoch < 32,
            "{self:?} outside the token set"
        );
        self.generation as u32 * 32 + self.epoch as u32
    }

    fn bit(self) -> u128 {
        1u128 << self.index()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Seat {
    pub holder: Option<u8>,
    /// The counts its holder was started with (4.3 step 5).
    pub counts: u8,
    pub epoch: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Row {
    Open,
    /// The move's target group and database (4.2 step 1).
    Moving {
        group: u8,
        db: u8,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Assignment {
    pub group: u8,
    pub db: u8,
    pub epoch: u8,
    pub row: Row,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Shape {
    pub number: u8,
    pub current: u8,
    pub target: Option<u8>,
}

/// The record's rows (2.2).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Record {
    pub generation: u8,
    pub sequence: u8,
    pub shape: Shape,
    pub seats: [Seat; GROUPS],
    pub items: [Assignment; ITEMS],
}

impl Record {
    /// 2.3: the item's token, in one statement.
    pub fn token(&self, item: usize) -> Token {
        let a = self.items[item];
        Token {
            generation: self.generation,
            epoch: a.epoch.max(self.seats[a.group as usize].epoch),
        }
    }

    /// Where the record names the item's open head: its database, or the
    /// source's while it moves.
    fn place(&self, item: usize) -> usize {
        self.items[item].db as usize
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum State {
    #[default]
    Absent,
    Open,
    LetGo,
}

/// A store database's head for one item (3.3): its state, the highest
/// token admitted, the chain of commits (a bit per commit) and who last
/// wrote or raised it under that token.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Head {
    pub state: State,
    pub token: Token,
    pub chain: u8,
    pub writer: Option<u8>,
    /// The group its writer raised or opened it for (A5 compares it).
    pub group: Option<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Db {
    pub heads: [Head; ITEMS],
    pub silent: bool,
}

/// What a member holds for one item: the record's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Held {
    pub token: Token,
    pub db: u8,
    pub group: u8,
    pub served: bool,
    /// The checker's: the generation change it was answered after (I9).
    pub era: u8,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Member {
    pub counts: u8,
    /// The seats it believes it holds (a bit per group).
    pub seats: u8,
    /// Each seat row as it last read it.
    pub read: [Option<Seat>; GROUPS],
    /// A seat compare-and-set answered not known.
    pub pending: Option<u8>,
    pub held: [Option<Held>; ITEMS],
    /// The chain it folded each item to.
    pub fold: [Option<u8>; ITEMS],
    /// Databases on a new timeline, not yet re-taken (4.6).
    pub retake: u8,
    /// CachedMax only: each assignment's (group, epoch) as last read.
    pub cache: [Option<(u8, u8)>; ITEMS],
}

/// The checker's own record of the history.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Ghost {
    pub acked: [u8; ITEMS],
    pub next_commit: u8,
    /// Every token the record has answered for each item.
    pub issued: [u128; ITEMS],
    /// (item, token, member) for every token a member was answered.
    pub answers: Vec<(u8, Token, u8)>,
    pub highest_generation: u8,
    /// I9: the generation a restore must have written.
    pub required_generation: u8,
    /// I9: restores and 6.4 raises so far; a token answered before the
    /// last is from an older generation by provenance.
    pub era: u8,
    /// Whether that generation came from a 6.4 raise (A1).
    pub raised_on_64: bool,
    /// A record commit was lost: a control-database tail, or a restore (A7).
    pub lost: bool,
    /// The shape number last seen, by generation (I5).
    pub shape_seen: (u8, u8),
    /// Items reconcile found mismatched, named (4.7 step 5).
    pub named: u8,
    /// A restore happened (the witness that reconcile can name an item).
    pub restored: bool,
    /// I10: the generation at which each item's row last passed reconcile.
    pub reconciled: [u8; ITEMS],
    /// I5d: seat takes that fence a live holder, the Lease grants (an
    /// honest Lease only) and the moves started.
    pub takeovers: u8,
    pub grants: u8,
    pub moved: u8,
    pub violations: u16,
}

pub const V_I1: u16 = 1 << 0;
pub const V_I2: u16 = 1 << 1;
pub const V_I3: u16 = 1 << 2;
/// I5a: the shape number went down within a generation.
pub const V_I5: u16 = 1 << 3;
pub const V_I9: u16 = 1 << 4;
pub const V_I10: u16 = 1 << 5;
pub const V_E2: u16 = 1 << 6;
pub const V_STALE_TAKE: u16 = 1 << 7;
/// I5c: a head took a token no `change` row gave its item.
pub const V_RAISE: u16 = 1 << 8;

/// A backup (4.7 step 1): the record and each store database, each taken
/// by its own step, so the restored databases need not agree (4.7 step 5:
/// "the record and the heads can disagree after a restore").
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Backup {
    pub record: Option<Record>,
    pub dbs: [Option<Db>; DBS],
}

impl Backup {
    fn whole(&self) -> bool {
        self.record.is_some() && self.dbs.iter().all(Option::is_some)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct World {
    /// The control database's primary.
    pub record: Record,
    /// Its synchronous standby, where it is behind the primary: what a
    /// change answered not known leaves (2.3).
    pub standby: Option<Record>,
    pub ctl_silent: bool,
    /// On a new timeline, its generation not yet raised (6.4).
    pub new_timeline: bool,
    /// The highest generation issued, kept outside the databases (A16).
    pub floor: u8,
    /// Items not yet reconciled at this generation (a bit per item).
    pub unreconciled: u8,
    pub backup: Option<Box<Backup>>,
    /// Each group's Lease holder, with an honest Lease (A4).
    pub lease: [Option<u8>; GROUPS],
    pub dbs: [Db; DBS],
    pub members: [Member; MEMBERS],
    pub left: Budget,
    pub ghost: Ghost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    Won,
    NotKnown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    ReadSeat(u8, u8),
    TakeSeat(u8, u8, Outcome),
    ReadBack(u8),
    Learn(u8),
    Refresh(u8),
    Serve(u8, u8),
    Commit(u8, u8),
    /// A move's intent; to the other database, or within the same one
    /// (4.2: "and perhaps database").
    Intent(u8, u8, Outcome, bool),
    LetGo(u8, u8),
    Copy(u8),
    Switch(u8, u8, Outcome),
    Abort(u8, u8, Outcome),
    Crash(u8, u8),
    DbSilent(u8),
    DbBack(u8),
    CtlSilent,
    CtlBack,
    CtlFailover,
    RaiseGeneration(Outcome),
    WriteFloor,
    Reconcile(u8),
    /// One part of a backup: the record (`None`) or a store database.
    TakeBackup(Option<u8>),
    Restore,
    NewTimeline(u8, u8),
    SetTarget(u8),
    HandOver,
    /// A group's Lease lapses (an honest Lease).
    Lapse(u8),
    /// A group's free Lease granted to a member (an honest Lease).
    Grant(u8, u8),
}

pub struct Ownership {
    pub design: Design,
    pub scope: Scope,
    /// The amendments on ([`Amend::bit`]); none is M2 as written.
    pub amends: u16,
}

impl World {
    /// The record answers: reachable, its timeline's raise written (A1's
    /// no-mint clause), and its generation held outside (10.3).
    fn answering(&self) -> bool {
        !self.ctl_silent && !self.new_timeline && self.floor >= self.record.generation
    }

    fn mint(&mut self, cap: u8) -> Option<u8> {
        if self.record.sequence >= cap {
            return None;
        }
        self.record.sequence += 1;
        Some(self.record.sequence)
    }

    /// A change to the record: won replicates everything before it; not
    /// known leaves the standby where it was (2.3).
    fn committed(&mut self, before: Record, outcome: Outcome) {
        // A1's no-mint clause: no compare-and-set won on a control
        // timeline before its raise.
        if self.new_timeline {
            self.ghost.violations |= V_I9;
        }
        match outcome {
            Outcome::Won => self.standby = None,
            Outcome::NotKnown => {
                if self.standby.is_none() {
                    self.standby = Some(before);
                }
            }
        }
        self.issue();
    }

    /// The ghost: every token the record now answers, for each item.
    fn issue(&mut self) {
        for item in 0..ITEMS {
            self.ghost.issued[item] |= self.record.token(item).bit();
        }
        let g = &mut self.ghost;
        g.highest_generation = g.highest_generation.max(self.record.generation);
        let shape = (self.record.generation, self.record.shape.number);
        if shape.0 == g.shape_seen.0 && shape.1 < g.shape_seen.1 {
            g.violations |= V_I5;
        }
        g.shape_seen = shape;
    }

    /// I3's ghost: `member` answered `token` for `item`.
    fn answer(&mut self, item: usize, token: Token, member: u8) {
        // A1's no-mint clause: no token answered before the raise.
        if self.new_timeline {
            self.ghost.violations |= V_I9;
        }
        let a = &mut self.ghost.answers;
        if a.iter()
            .any(|&(i, t, m)| i as usize == item && t == token && m != member)
        {
            self.ghost.violations |= V_I3;
        }
        if !a
            .iter()
            .any(|&(i, t, m)| i as usize == item && t == token && m == member)
        {
            a.push((item as u8, token, member));
            a.sort();
        }
    }

    /// A head of `item` takes `token` by a raise or an admit (not a stamp).
    fn head_takes(&mut self, item: usize, token: Token) {
        if self.ghost.issued[item] & token.bit() == 0 {
            self.ghost.violations |= V_RAISE;
        }
    }

    /// An open head of `item` somewhere the record does not name it.
    fn stray_open(&self, item: usize) -> bool {
        let place = self.record.place(item);
        (0..DBS).any(|db| db != place && self.dbs[db].heads[item].state == State::Open)
    }

    /// The seat the record names `member` as holding for `item`'s group.
    fn record_holder(&self, member: u8, item: usize) -> bool {
        let group = self.record.items[item].group as usize;
        self.record.seats[group].holder == Some(member)
    }
}

impl Ownership {
    fn initial(&self) -> World {
        let shape_world = self.scope.shape_world;
        let count = if shape_world { 1 } else { 2 };
        let mut record = Record {
            generation: 1,
            sequence: 0,
            shape: Shape {
                number: 1,
                current: count,
                target: None,
            },
            seats: [Seat::default(); GROUPS],
            items: [Assignment {
                group: 0,
                db: 0,
                epoch: 0,
                row: Row::Open,
            }; ITEMS],
        };
        let mut members: [Member; MEMBERS] = Default::default();
        for m in &mut members {
            m.counts = count;
        }
        // Group g's seat held by member g (one group: member 0, the other a
        // standby).
        for (g, member) in members.iter_mut().enumerate().take(count as usize) {
            record.sequence += 1;
            record.seats[g] = Seat {
                holder: Some(g as u8),
                counts: count,
                epoch: record.sequence,
            };
            member.seats |= 1 << g;
        }
        for item in 0..ITEMS {
            record.sequence += 1;
            let group = if shape_world { 0 } else { item as u8 };
            record.items[item] = Assignment {
                group,
                db: item as u8,
                epoch: record.sequence,
                row: Row::Open,
            };
        }
        let mut dbs: [Db; DBS] = Default::default();
        for (item, db) in dbs.iter_mut().enumerate().take(ITEMS) {
            let token = record.token(item);
            let group = record.items[item].group;
            let holder = record.seats[group as usize].holder.unwrap();
            db.heads[item] = Head {
                state: State::Open,
                token,
                chain: 0,
                writer: Some(holder),
                group: Some(group),
            };
            let m = &mut members[holder as usize];
            m.held[item] = Some(Held {
                token,
                db: item as u8,
                group,
                served: true,
                era: 0,
            });
            m.fold[item] = Some(0);
        }
        for m in &mut members {
            for item in 0..ITEMS {
                let a = record.items[item];
                m.cache[item] = Some((a.group, a.epoch));
            }
        }
        let mut world = World {
            record,
            standby: None,
            ctl_silent: false,
            new_timeline: false,
            floor: 1,
            unreconciled: 0,
            backup: None,
            lease: [None; GROUPS],
            dbs,
            members,
            left: self.scope.budget,
            ghost: Ghost {
                required_generation: 1,
                shape_seen: (1, 1),
                reconciled: [1; ITEMS],
                ..Ghost::default()
            },
        };
        if self.scope.honest_lease {
            world.lease = world.record.seats.map(|s| s.holder);
        }
        world.issue();
        for item in 0..ITEMS {
            let group = world.record.items[item].group as usize;
            let holder = world.record.seats[group].holder.unwrap();
            world.answer(item, world.record.token(item), holder);
        }
        world
    }

    /// The feed read (2.3): the member's map of what it holds, as the
    /// record answers now. Under `CachedMax`, from parts cached apart.
    fn learn(&self, w: &mut World, m: u8) {
        let mi = m as usize;
        for g in 0..GROUPS {
            if w.members[mi].seats & (1 << g) != 0 && w.record.seats[g].holder != Some(m) {
                w.members[mi].seats &= !(1 << g);
            }
        }
        for item in 0..ITEMS {
            let a = w.record.items[item];
            let (mut group, token) = if self.design == Design::CachedMax {
                let (group, epoch) = w.members[mi].cache[item].unwrap();
                let seat = w.record.seats[group as usize].epoch;
                let token = Token {
                    generation: w.record.generation,
                    epoch: epoch.max(seat),
                };
                (group, token)
            } else {
                (a.group, w.record.token(item))
            };
            let mut mine = w.members[mi].seats & (1 << group) != 0;
            let mut db = a.db;
            let mut token = token;
            if self.design == Design::PointerFirst {
                if let Row::Moving {
                    group: to,
                    db: to_db,
                } = a.row
                {
                    if w.members[mi].seats & (1 << to) != 0 {
                        // Today: the target opens under its group's epoch.
                        mine = true;
                        group = to;
                        db = to_db;
                        token = Token {
                            generation: w.record.generation,
                            epoch: w.record.seats[to as usize].epoch,
                        };
                    }
                }
            }
            let held = w.members[mi].held[item];
            if !mine {
                if held.is_some() {
                    w.members[mi].held[item] = None;
                }
                continue;
            }
            match held {
                Some(h) if h.token == token && h.db == db && h.era == w.ghost.era => {}
                _ => {
                    w.members[mi].held[item] = Some(Held {
                        token,
                        db,
                        group,
                        served: false,
                        era: w.ghost.era,
                    });
                    w.answer(item, token, m);
                }
            }
        }
    }

    /// Steps down: refused by a higher token for its own seat (3.4).
    fn step_down(w: &mut World, m: usize) {
        w.members[m].seats = 0;
        w.members[m].held = [None; ITEMS];
    }

    fn act(&self, w: &mut World, action: Action) -> bool {
        let cap = self.scope.epochs;
        let design = self.design;
        match action {
            Action::ReadSeat(m, g) => {
                if !w.answering() || w.members[m as usize].pending.is_some() {
                    return false;
                }
                w.members[m as usize].read[g as usize] = Some(w.record.seats[g as usize]);
            }
            Action::TakeSeat(m, g, outcome) => {
                let (mi, gi) = (m as usize, g as usize);
                let Some(read) = w.members[mi].read[gi] else {
                    return false;
                };
                if !w.answering() {
                    return false;
                }
                if outcome == Outcome::NotKnown {
                    if w.left.not_known == 0 {
                        return false;
                    }
                    w.left.not_known -= 1;
                }
                w.members[mi].read[gi] = None;
                let counts = w.members[mi].counts;
                let fits = self.fits(w, m, g);
                let shape = w.record.shape;
                let stale = counts != shape.current && Some(counts) != shape.target;
                if w.record.seats[gi] != read || (design != Design::Newer && !fits) {
                    // Refused: it reads again and decides again (2.3).
                    return true;
                }
                if design == Design::Newer && g >= counts {
                    return true;
                }
                // An honest Lease: the seat is taken only under a grant.
                if self.scope.honest_lease && w.lease[gi] != Some(m) {
                    return false;
                }
                if w.left.takes == 0 {
                    return false;
                }
                w.left.takes -= 1;
                let before = w.record.clone();
                let Some(epoch) = w.mint(cap) else {
                    return false;
                };
                // A2's clause: no member at stale counts takes anything.
                if stale {
                    w.ghost.violations |= V_STALE_TAKE;
                }
                if w.record.seats[gi].holder.is_some_and(|h| h != m) {
                    w.ghost.takeovers += 1;
                }
                w.record.seats[gi] = Seat {
                    holder: Some(m),
                    counts,
                    epoch,
                };
                w.committed(before, outcome);
                match outcome {
                    Outcome::NotKnown => w.members[mi].pending = Some(g),
                    Outcome::Won => self.seated(w, m, g),
                }
            }
            Action::ReadBack(m) => {
                let mi = m as usize;
                let Some(g) = w.members[mi].pending else {
                    return false;
                };
                if !w.answering() {
                    return false;
                }
                w.members[mi].pending = None;
                self.clean(w);
                if w.record.seats[g as usize].holder == Some(m) {
                    self.seated(w, m, g);
                }
            }
            Action::Learn(m) => {
                if !w.answering() || w.members[m as usize].pending.is_some() {
                    return false;
                }
                self.clean(w);
                self.learn(w, m);
            }
            Action::Refresh(m) => {
                if design != Design::CachedMax || !w.answering() {
                    return false;
                }
                for item in 0..ITEMS {
                    let a = w.record.items[item];
                    w.members[m as usize].cache[item] = Some((a.group, a.epoch));
                }
            }
            Action::Serve(m, db) => return self.serve(w, m, db),
            Action::Commit(m, item) => return self.commit(w, m, item),
            Action::Intent(m, item, outcome, cross) => {
                let ii = item as usize;
                if !self.mover(w, m) || w.left.moves == 0 {
                    return false;
                }
                if w.record.items.iter().any(|a| a.row != Row::Open)
                    || w.unreconciled & (1 << item) != 0
                    || !self.spend_outcome(w, outcome)
                {
                    return false;
                }
                // 4.3 steps 6 and 8: a raise's moves start after the
                // hand-over; a lowering's move items out of the groups that
                // go before it.
                let shape = w.record.shape;
                let to = 1 - w.record.items[ii].group;
                if to >= shape.current || shape.target.is_some_and(|t| to >= t) {
                    return false;
                }
                w.left.moves -= 1;
                w.ghost.moved += 1;
                let before = w.record.clone();
                let a = &mut w.record.items[ii];
                a.row = Row::Moving {
                    group: 1 - a.group,
                    db: if cross { 1 - a.db } else { a.db },
                };
                w.committed(before, outcome);
            }
            Action::LetGo(m, item) => {
                let (mi, ii) = (m as usize, item as usize);
                let Some(h) = w.members[mi].held[ii] else {
                    return false;
                };
                if !h.served || !w.answering() || w.dbs[h.db as usize].silent {
                    return false;
                }
                let Row::Moving { .. } = w.record.items[ii].row else {
                    return false;
                };
                if h.db != w.record.items[ii].db {
                    return false;
                }
                let head = &mut w.dbs[h.db as usize].heads[ii];
                if head.state != State::Open || h.token < head.token {
                    return false;
                }
                head.state = State::LetGo;
                w.members[mi].held[ii] = None;
                w.members[mi].fold[ii] = None;
            }
            Action::Copy(item) => {
                // 4.2 step 3 and open line 10.6: the target copies through N
                // and makes its head, let go (admitting nothing) until it
                // opens at step 5; an abort leaves it so; a restore stamps it.
                let ii = item as usize;
                let a = w.record.items[ii];
                let Row::Moving { db, .. } = a.row else {
                    return false;
                };
                let source = w.dbs[a.db as usize].heads[ii];
                if source.state != State::LetGo
                    || w.dbs[a.db as usize].silent
                    || w.dbs[db as usize].silent
                {
                    return false;
                }
                // A head first made after a restore takes the generation the
                // copy runs under, epoch 0, as 3a's stamp would have (a
                // reading: M2 names no token for it).
                let floor = Token {
                    generation: w.record.generation,
                    epoch: 0,
                };
                let target = &mut w.dbs[db as usize].heads[ii];
                // Within one database the source's row is the target's.
                if target.state == State::Open || db == a.db {
                    return false;
                }
                *target = Head {
                    state: State::LetGo,
                    token: target.token.max(floor),
                    chain: source.chain,
                    writer: None,
                    group: None,
                };
            }
            Action::Switch(m, item, outcome) => {
                let ii = item as usize;
                if !self.mover(w, m) {
                    return false;
                }
                let a = w.record.items[ii];
                let Row::Moving { group, db } = a.row else {
                    return false;
                };
                let source = w.dbs[a.db as usize].heads[ii];
                let target = w.dbs[db as usize].heads[ii];
                let ready = match design {
                    Design::TargetFirst => true,
                    Design::PointerFirst => target.state == State::Open,
                    // Let go, and copied through N (steps 2 and 3).
                    _ => {
                        source.state == State::LetGo
                            && target.state == State::LetGo
                            && target.chain == source.chain
                    }
                };
                if !ready || w.dbs[0].silent || w.dbs[1].silent {
                    return false;
                }
                if !self.spend_outcome(w, outcome) {
                    return false;
                }
                let before = w.record.clone();
                let Some(epoch) = w.mint(cap) else {
                    return false;
                };
                w.record.items[ii] = Assignment {
                    group,
                    db,
                    epoch,
                    row: Row::Open,
                };
                w.committed(before, outcome);
            }
            Action::Abort(m, item, outcome) => {
                let ii = item as usize;
                if !self.mover(w, m) {
                    return false;
                }
                let Row::Moving { .. } = w.record.items[ii].row else {
                    return false;
                };
                if !self.spend_outcome(w, outcome) {
                    return false;
                }
                let before = w.record.clone();
                w.record.items[ii].row = Row::Open;
                w.committed(before, outcome);
            }
            Action::Crash(m, counts) => {
                if w.left.crashes == 0 {
                    return false;
                }
                w.left.crashes -= 1;
                let mut fresh = Member {
                    counts,
                    ..Member::default()
                };
                for item in 0..ITEMS {
                    let a = w.record.items[item];
                    fresh.cache[item] = Some((a.group, a.epoch));
                }
                w.members[m as usize] = fresh;
                // Its Lease lapses with it.
                for holder in &mut w.lease {
                    if *holder == Some(m) {
                        *holder = None;
                    }
                }
            }
            Action::DbSilent(db) => {
                if w.left.db_silences == 0 || w.dbs[db as usize].silent {
                    return false;
                }
                w.left.db_silences -= 1;
                w.dbs[db as usize].silent = true;
            }
            Action::DbBack(db) => {
                if !w.dbs[db as usize].silent {
                    return false;
                }
                w.dbs[db as usize].silent = false;
            }
            Action::CtlSilent => {
                if w.left.ctl_silences == 0 || w.ctl_silent {
                    return false;
                }
                w.left.ctl_silences -= 1;
                w.ctl_silent = true;
            }
            Action::CtlBack => {
                if !w.ctl_silent {
                    return false;
                }
                w.ctl_silent = false;
            }
            Action::CtlFailover => return self.ctl_failover(w),
            Action::RaiseGeneration(outcome) => return self.raise(w, outcome),
            Action::WriteFloor => return self.write_floor(w),
            Action::Reconcile(item) => return self.reconcile(w, item),
            Action::TakeBackup(part) => return self.take_backup(w, part),
            Action::Restore => return self.restore(w),
            Action::NewTimeline(m, db) => {
                let mi = m as usize;
                if w.left.timelines == 0 || w.dbs[db as usize].silent {
                    return false;
                }
                let items: Vec<usize> = (0..ITEMS)
                    .filter(|&i| w.members[mi].held[i].is_some_and(|h| h.served && h.db == db))
                    .collect();
                if items.is_empty() {
                    return false;
                }
                w.left.timelines -= 1;
                if design == Design::StoreMints {
                    // Today: one past the greatest epoch it can see.
                    let top = w.dbs[db as usize]
                        .heads
                        .iter()
                        .map(|h| h.token.epoch)
                        .max()
                        .unwrap();
                    let token = Token {
                        generation: w.record.generation,
                        epoch: top + 1,
                    };
                    for item in items {
                        let h = w.members[mi].held[item].as_mut().unwrap();
                        h.token = token;
                        w.answer(item, token, m);
                        let head = &mut w.dbs[db as usize].heads[item];
                        head.token = head.token.max(token);
                        head.writer = Some(m);
                        w.head_takes(item, token);
                    }
                } else {
                    // 4.6: drops its held state; re-takes through the record.
                    for item in items {
                        w.members[mi].held[item].as_mut().unwrap().served = false;
                        w.members[mi].fold[item] = None;
                    }
                    w.members[mi].retake |= 1 << db;
                }
            }
            Action::SetTarget(count) => {
                if w.left.shape_writes == 0 || !w.answering() {
                    return false;
                }
                let shape = w.record.shape;
                if shape.target == Some(count) || (shape.target.is_none() && count == shape.current)
                {
                    return false;
                }
                // A3: a lowering refused while a going group holds items.
                let held = |a: &Assignment| {
                    a.group >= count || matches!(a.row, Row::Moving { group, .. } if group >= count)
                };
                if self.amended(Amend::LoweringRefusedWhileHeld)
                    && count < shape.current
                    && w.record.items.iter().any(held)
                {
                    return false;
                }
                w.left.shape_writes -= 1;
                let before = w.record.clone();
                // A cancel is the old counts as a new, higher-numbered target.
                w.record.shape.number += 1;
                w.record.shape.target = Some(count);

                w.committed(before, Outcome::Won);
            }
            Action::Lapse(g) => {
                let gi = g as usize;
                if !self.scope.honest_lease || w.left.lapses == 0 || w.lease[gi].is_none() {
                    return false;
                }
                w.left.lapses -= 1;
                w.lease[gi] = None;
            }
            Action::Grant(m, g) => {
                let gi = g as usize;
                if !self.scope.honest_lease || w.lease[gi].is_some() {
                    return false;
                }
                w.lease[gi] = Some(m);
                w.ghost.grants += 1;
            }
            Action::HandOver => {
                let shape = w.record.shape;
                let Some(target) = shape.target else {
                    return false;
                };
                if !w.answering() {
                    return false;
                }
                let held = (0..target as usize).all(|g| {
                    let s = w.record.seats[g];
                    s.holder.is_some() && s.counts == target
                });
                // Every item out of the groups that go; a move between kept
                // groups does not hold the hand-over (finding 11).
                let emptied = w.record.items.iter().all(|a| {
                    a.group < target
                        && !matches!(a.row, Row::Moving { group, .. } if group >= target)
                });
                if !held || !emptied {
                    return false;
                }
                let before = w.record.clone();
                w.record.shape.current = target;
                w.record.shape.target = None;
                w.committed(before, Outcome::Won);
            }
        }
        true
    }

    fn spend_outcome(&self, w: &mut World, outcome: Outcome) -> bool {
        if outcome == Outcome::NotKnown {
            if w.left.not_known == 0 {
                return false;
            }
            w.left.not_known -= 1;
        }
        true
    }

    /// Under the clean-commit rule (10.3), a read the member takes a token
    /// from commits clean on the standby: everything before it replicated.
    fn clean(&self, w: &mut World) {
        if self.design == Design::CleanCommitOnly {
            w.standby = None;
        }
    }

    /// I2's second clause, as written: no member presents a token above
    /// the record's for the item (A6: but between a control-database
    /// timeline change and its raise).
    fn presents(&self, w: &mut World, item: usize, token: Token) {
        let window = w.new_timeline && self.amended(Amend::I1I2BeforeRaise);
        if !window && token > w.record.token(item) {
            w.ghost.violations |= V_I2;
        }
    }

    pub fn amended(&self, a: Amend) -> bool {
        self.amends & a.bit() != 0
    }

    /// 4.3 step 5: may member `m` take seat `g`? At the current counts, a
    /// seat of the current shape; at the target's, any seat of the target
    /// shape. Amended (A8): only its own group's seat, holding no other.
    pub(super) fn fits(&self, w: &World, m: u8, g: u8) -> bool {
        let shape = w.record.shape;
        let x = &w.members[m as usize];
        let counts = x.counts;
        let fits = (counts == shape.current && g < shape.current)
            || (shape.target == Some(counts) && g < counts);
        fits && (!self.amended(Amend::OwnGroupOnly)
            || (g == m % counts && x.seats & !(1 << g) == 0))
    }

    /// The mover: a member that believes it holds group 0's seat (4.2).
    fn mover(&self, w: &World, m: u8) -> bool {
        w.answering() && w.members[m as usize].seats & 1 != 0
    }

    /// A seat won: its answer in the same transaction (4.1 step 1).
    fn seated(&self, w: &mut World, m: u8, g: u8) {
        let mi = m as usize;
        w.members[mi].seats |= 1 << g;
        w.members[mi].retake = 0;
        // A re-take mints afresh: every item it holds is raised again.
        for item in 0..ITEMS {
            if let Some(h) = w.members[mi].held[item].as_mut() {
                if h.group == g {
                    h.served = false;
                }
            }
        }
        self.learn(w, m);
        if self.design == Design::HeldApart && w.members[mi].counts == 1 {
            // Today's `held_apart`: one group takes over every item.
            let token = Token {
                generation: w.record.generation,
                epoch: w.record.seats[g as usize].epoch,
            };
            for item in 0..ITEMS {
                let db = w.record.items[item].db;
                w.members[mi].held[item] = Some(Held {
                    token,
                    db,
                    group: g,
                    served: false,
                    era: w.ghost.era,
                });
                w.answer(item, token, m);
            }
        }
    }

    /// 4.1 step 2: one transaction on `db` raises and reads every head of
    /// the items the member holds there, or opens one after a switch or an
    /// abort (4.2 step 5).
    fn serve(&self, w: &mut World, m: u8, db: u8) -> bool {
        let (mi, di) = (m as usize, db as usize);
        let design = self.design;
        if w.dbs[di].silent || w.members[mi].retake & (1 << db) != 0 {
            return false;
        }
        let mut changed = false;
        for item in 0..ITEMS {
            let Some(h) = w.members[mi].held[item] else {
                continue;
            };
            if h.served || h.db != db {
                continue;
            }
            if design != Design::NoReconcile && w.unreconciled & (1 << item) != 0 {
                continue;
            }
            let head = w.dbs[di].heads[item];
            if head.state == State::Open {
                if head.token > h.token {
                    // Fenced: not the owner any more.
                    w.members[mi].held[item] = None;
                    changed = true;
                    continue;
                }
                if design != Design::Lazy && head.token < h.token {
                    self.presents(w, item, h.token);
                    let head = &mut w.dbs[di].heads[item];
                    head.token = h.token;
                    head.writer = Some(m);
                    head.group = Some(h.group);
                    w.head_takes(item, h.token);
                }
            } else {
                // Open from the newest copy let go (or, C3, still open).
                let source = (0..DBS)
                    .filter(|&d| {
                        let s = w.dbs[d].heads[item].state;
                        d != di
                            && (s == State::LetGo
                                || (design == Design::TargetFirst && s == State::Open))
                    })
                    .chain((head.state == State::LetGo).then_some(di))
                    .max_by_key(|&d| w.dbs[d].heads[item].token);
                let Some(source) = source else {
                    continue;
                };
                if head.token > h.token {
                    continue;
                }
                if w.dbs[source].silent {
                    continue;
                }
                let row = w.record.items[item];
                let switched = row.row == Row::Open && row.db == db;
                let pointer = design == Design::PointerFirst
                    && matches!(row.row, Row::Moving { db: to, .. } if to == db);
                if !(switched || pointer) {
                    continue;
                }
                let chain = w.dbs[source].heads[item].chain;
                w.dbs[di].heads[item] = Head {
                    state: State::Open,
                    token: h.token,
                    chain,
                    writer: Some(m),
                    group: Some(h.group),
                };
                w.head_takes(item, h.token);
            }
            if h.token.generation > w.ghost.reconciled[item] {
                w.ghost.violations |= V_I10;
            }
            let chain = w.dbs[di].heads[item].chain;
            let keep = design == Design::NoHeldCheck && w.members[mi].fold[item].is_some();
            if !keep {
                w.members[mi].fold[item] = Some(chain);
            }
            w.members[mi].held[item].as_mut().unwrap().served = true;
            changed = true;
        }
        changed
    }

    /// 3.3: a commit under the held token, in the head's own transaction.
    fn commit(&self, w: &mut World, m: u8, item: u8) -> bool {
        let (mi, ii) = (m as usize, item as usize);
        let Some(h) = w.members[mi].held[ii] else {
            return false;
        };
        if !h.served || w.dbs[h.db as usize].silent || w.ghost.next_commit >= w.left.commits {
            return false;
        }
        let di = h.db as usize;
        let head = w.dbs[di].heads[ii];
        if head.state != State::Open {
            // Let go: not the owner.
            w.members[mi].held[ii] = None;
            return true;
        }
        if h.token < head.token {
            Self::step_down(w, mi);
            return true;
        }
        // Admitted. The checker's view of it first.
        if h.token == head.token && head.writer.is_some_and(|wr| wr != m) {
            w.ghost.violations |= V_I1;
        }
        self.presents(w, ii, h.token);
        // Reading (1), amended: after a 6.4 raise, only at a head raised
        // under g′ (the plain compare refuses there).
        let raised = head.token.generation >= w.ghost.required_generation;
        let excused = self.amended(Amend::I9AtRaisedHeads) && w.ghost.raised_on_64 && !raised;
        // I9 by provenance (finding 10): a token answered before the last
        // restore or raise, so a new owner's first commit is never red.
        if h.era < w.ghost.era && !excused {
            w.ghost.violations |= V_I9;
        }
        if h.token > head.token {
            w.head_takes(ii, h.token);
        }
        // The held-state check, both directions (3.3).
        if self.design != Design::NoHeldCheck {
            w.members[mi].fold[ii] = Some(head.chain);
        }
        // E2: the decision reads every item it serves; checked where the
        // record names it the owner of both, under the token it holds.
        let owns = |w: &World, j: usize| {
            w.members[mi].held[j].is_some_and(|h| h.served && h.token == w.record.token(j))
                && w.record_holder(m, j)
        };
        let group = w.record.items[ii].group;
        let all = !self.amended(Amend::OwnGroupOnly);
        let read = |w: &World, j: usize| all || w.record.items[j].group == group;
        if owns(w, ii) {
            for j in 0..ITEMS {
                if read(w, j) && owns(w, j) {
                    let fold = w.members[mi].fold[j].unwrap_or(0);
                    if w.ghost.acked[j] & !fold != 0 {
                        w.ghost.violations |= V_E2;
                    }
                }
            }
        }
        let bit = 1u8 << w.ghost.next_commit;
        w.ghost.next_commit += 1;
        let head = &mut w.dbs[di].heads[ii];
        head.token = h.token;
        head.writer = Some(m);
        head.group = Some(h.group);
        head.chain |= bit;
        let fold = w.members[mi].fold[ii].get_or_insert(0);
        *fold |= bit;
        w.ghost.acked[ii] |= bit;
        true
    }
}

impl Model for Ownership {
    type State = World;
    type Action = Action;

    fn init_states(&self) -> Vec<World> {
        vec![self.initial()]
    }

    fn actions(&self, _w: &World, actions: &mut Vec<Action>) {
        let outcomes = [Outcome::Won, Outcome::NotKnown];
        for m in 0..MEMBERS as u8 {
            for g in 0..GROUPS as u8 {
                actions.push(Action::ReadSeat(m, g));
                for o in outcomes {
                    actions.push(Action::TakeSeat(m, g, o));
                }
            }
            actions.push(Action::ReadBack(m));
            actions.push(Action::Learn(m));
            if self.design == Design::CachedMax {
                actions.push(Action::Refresh(m));
            }
            for db in 0..DBS as u8 {
                actions.push(Action::Serve(m, db));
                actions.push(Action::NewTimeline(m, db));
            }
            for item in 0..ITEMS as u8 {
                actions.push(Action::Commit(m, item));
                actions.push(Action::LetGo(m, item));
                if m == 0 {
                    actions.push(Action::Copy(item));
                }
                for o in outcomes {
                    actions.push(Action::Intent(m, item, o, !self.scope.within_db));
                    actions.push(Action::Switch(m, item, o));
                    actions.push(Action::Abort(m, item, o));
                }
            }
            for counts in 1..=2 {
                actions.push(Action::Crash(m, counts));
            }
            if self.scope.honest_lease {
                for g in 0..GROUPS as u8 {
                    actions.push(Action::Grant(m, g));
                }
            }
        }
        for db in 0..DBS as u8 {
            actions.push(Action::DbSilent(db));
            actions.push(Action::DbBack(db));
        }
        actions.extend([
            Action::CtlSilent,
            Action::CtlBack,
            Action::CtlFailover,
            Action::RaiseGeneration(Outcome::Won),
            Action::RaiseGeneration(Outcome::NotKnown),
            Action::WriteFloor,
            Action::TakeBackup(None),
            Action::TakeBackup(Some(0)),
            Action::TakeBackup(Some(1)),
            Action::Restore,
            Action::HandOver,
        ]);
        for item in 0..ITEMS as u8 {
            actions.push(Action::Reconcile(item));
        }
        for count in 1..=2 {
            actions.push(Action::SetTarget(count));
        }
        if self.scope.honest_lease {
            for g in 0..GROUPS as u8 {
                actions.push(Action::Lapse(g));
            }
        }
    }

    fn next_state(&self, w: &World, action: Action) -> Option<World> {
        let mut next = w.clone();
        (self.act(&mut next, action) && next != *w).then_some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        fn bit(w: &World, v: u16) -> bool {
            w.ghost.violations & v == 0
        }
        vec![
            // At each head, a token's run is one holder's.
            Property::always("I1 one writer a token", |_, w| bit(w, V_I1)),
            // The record's token for an item at or above every token any of
            // its heads has admitted.
            Property::always("I1 record above heads", |model: &Self, w: &World| {
                (w.new_timeline && model.amended(Amend::I1I2BeforeRaise))
                    || (0..ITEMS).all(|i| {
                        let t = w.record.token(i);
                        (0..DBS).all(|d| w.dbs[d].heads[i].token <= t)
                    })
            }),
            Property::always("I2 no stale write", |_, w| bit(w, V_I2)),
            Property::always("I3 no token twice", |_, w| bit(w, V_I3)),
            Property::always("I5a shape number", |_, w| bit(w, V_I5)),
            // As written: "no member at counts that are neither current nor
            // target owns anything", the seat holder of every item's group.
            // A2: no member at stale counts takes anything.
            Property::always("I5b stale counts", |model: &Self, w: &World| {
                let shape = w.record.shape;
                if model.amended(Amend::StaleCountsTakeNothing) {
                    return bit(w, V_STALE_TAKE);
                }
                w.record.items.iter().all(|a| {
                    let s = w.record.seats[a.group as usize];
                    s.holder.is_none()
                        || s.counts == shape.current
                        || Some(s.counts) == shape.target
                })
            }),
            Property::always("I5c raises are change rows", |_, w| bit(w, V_RAISE)),
            // As written: at most one takeover per group plus one per moved
            // item, in any order of Lease takes. A4: every takeover follows
            // a Lease grant to its taker, none twice under one grant (with a
            // lying Lease each take is its own grant).
            Property::always("I5d takeover bound", |model: &Self, w: &World| {
                let g = &w.ghost;
                if model.amended(Amend::TakeoversPerGrant) {
                    return !model.scope.honest_lease || g.takeovers <= g.grants;
                }
                let shape = w.record.shape;
                let groups = shape.current.max(shape.target.unwrap_or(0));
                g.takeovers <= groups + g.moved
            }),
            // F7's witness: a restore can leave the record and the heads
            // disagreeing, and reconcile names the item.
            Property::sometimes(
                "witness: reconcile names after a restore",
                |_, w: &World| w.ghost.restored && w.ghost.named != 0,
            ),
            Property::always("I7 nothing acknowledged lost", |_, w: &World| {
                (0..ITEMS).all(|i| {
                    let a = w.record.items[i];
                    let head = w.dbs[a.db as usize].heads[i];
                    a.row != Row::Open
                        || head.state != State::Open
                        || w.ghost.acked[i] & !head.chain == 0
                })
            }),
            Property::always("I8 every move ends", |model: &Self, w: &World| {
                // Two open heads: never, but (A7) where a record commit was
                // lost and the item is held unserved at this generation, not
                // yet passed by reconcile or named (a restore from parts taken
                // apart can leave two).
                let held = |i: usize| {
                    model.amended(Amend::HeldNamedWhereLost)
                        && w.ghost.lost
                        && (w.unreconciled | w.ghost.named) & (1 << i) != 0
                        && w.members.iter().all(|x| {
                            x.held[i].is_none_or(|h| {
                                !h.served || h.token.generation < w.record.generation
                            })
                        })
                };
                let two = (0..ITEMS)
                    .any(|i| !held(i) && (0..DBS).all(|d| w.dbs[d].heads[i].state == State::Open));
                !two && (model.ended(w) || model.ended(&model.settle(w)))
            }),
            Property::always("I9 the generation", |_, w| bit(w, V_I9)),
            Property::always("I10 reconcile", |_, w| bit(w, V_I10)),
            Property::always("E2 no stale fold", |_, w| bit(w, V_E2)),
        ]
    }

    fn within_boundary(&self, w: &World) -> bool {
        w.record.sequence <= self.scope.epochs
    }
}
