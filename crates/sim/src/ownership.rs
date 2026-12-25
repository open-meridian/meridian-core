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
//! time. The mover is a member that believes it holds group 0's seat; the
//! move's compare-and-sets are won only if the record names it holder.
//! A member's act decides from the folds of every item of its seat it holds
//! (a group-wide act, E5; one not served, from what it kept) or of its own
//! item only ([`Reads`]), and commits on one of them.
//!
//! Actions: a seat's read and its compare-and-set (won, refused, not
//! known), the read back after not known, the feed read, the raise and read
//! per database, a commit, the move's intent, let-go, switch, open and
//! abort (each compare-and-set won or not known), a crash and restart at
//! any counts, a store or control database silent and back, the control
//! database's failover with its tail lost, the generation raise of 6.4,
//! reconcile, a backup and a restore, a store database on a new timeline
//! (losing its newest commit, and that commit's acknowledgement),
//! a shape target written and handed over. Each scope bounds them
//! ([`Scope`]); within the bounds every interleaving is checked.
//!
//! Checked on every state (7.1; each property names its invariant):
//! - I1: at each head, runs of tokens strictly increasing (from the head's
//!   own last commit, apart from the compare that admits; a token's run is
//!   one holder's); the record's token for an item at or above every token
//!   its heads hold (A6: but before a control timeline's raise);
//! - I2: no member presents a token (at a raise or a commit) above the
//!   record's for the item, as written (A6: but before a control
//!   timeline's raise);
//! - I3: no two members answered the same token, for any item or seat
//!   (one holder per seat row and one group per assignment are the
//!   record's types: I1's first clause holds by construction);
//! - I5: the shape number never goes down within a generation; no item's
//!   seat holder at counts neither current nor target; no head of an item
//!   ever takes a token the record did not answer for it (raises = change
//!   rows);
//! - I7: every acknowledged commit is in the chain of the head the record
//!   names, once that head is open;
//! - I8: never two open heads for an item; and from every state, the
//!   protocol run on with no new fault (`settle`: silences over, seats no
//!   member holds re-taken, the move let go and switched or else aborted)
//!   ends, in each of three step orders (`settle::Order`: switch first,
//!   abort first, the other member first), with one open head per item,
//!   where the record names it, or the
//!   item held unserved by reconcile, named. stateright's `eventually` is
//!   not used: its own docs give false negatives where paths join;
//! - I9: after a restore or a 6.4 raise, no commit admitted under a
//!   generation below the one it must write (the checker keeps that number
//!   itself);
//! - I10: at a new generation, no item held served under it before its row
//!   has passed reconcile at it (the checker keeps each item's last pass,
//!   and reads the members' holdings on every state, apart from the guard
//!   in `serve`);
//! - E2 (reworded 2026-12-19): no member decides from a fold, among the
//!   items its act reads, missing an acknowledged commit (any member, not
//!   only one the record names).
//! - 3.3 and 4.6, each section's own rule (7.1 names neither; review
//!   finding 8): no decision from a fold holding a commit its head lost
//!   (the held-state check's second direction), and no commit on a store
//!   database's new timeline under a token minted before it.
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
//! - E2 is red on a cross-database act (2026-12-19; `failover, one
//!   group`, no control-database failover): within one group, a member
//!   decides at one database from its seat's item in another, where the
//!   other member has raised and committed (the deposed side), or before it
//!   has raised there itself (the new owner's). The raise is per database
//!   (4.1 step 2), so the hot layer is exclusive per database only.
//! - E2 is red on a moved-in item (2026-12-19; `move`, also with one
//!   database): a member learns it holds an item moved into its group and
//!   decides a group-wide act before opening its head (4.2 step 5). The
//!   refusal is per needed item not served, not per database.
//! - N1, ruled 2026-12-18 (3.3, "a head first made"): a head is made at
//!   (g, 0) from the maker's token, and a store makes one only at or above
//!   its rows' greatest generation. Its two variants (7.2) are planted. A
//!   member a restore's stop missed does not ask the record, so reconcile's
//!   hold does not stop it; the stamp and N1 do. Open line 10.14 (a database
//!   that held no head at the backup), reached by the model, is closed by
//!   each database's generation row (batch 1219b, item 2), which a restore
//!   stamps and N1 reads; without it (`NoDatabaseGeneration`) red on I9.
//! - AbsentHeadNamed, ruled the same day (4.7 step 5, by row state): with
//!   N1 the model has no red for it; it stands on "never guessed".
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
//! - A member acts from what it last learned (review 2, F4 and F7): it
//!   opens a head from its learned answer, never the live record; it obeys
//!   reconcile's hold as answered at its feed read; a let-go item stays held
//!   unserved, so an act needing it is refused, until the switch is learned;
//!   fenced at a raise, it steps down only if the record names another
//!   holder for its seat. Reconcile reads each database by its own step, and
//!   an item it names stays named until the next generation (F3). With
//!   these, finding 4's straggler is red on I7 and I8 without the undo's
//!   fence (review2.rs).
//! - The fence both ways (decisions log 2026-12-19, "CONSENSUS: M2 batch
//!   1219b", item 1): a move finished or undone under a generation above
//!   the copy's opens only after the item's head in the other database is
//!   checked and fenced there; the undo's side alone (`UndoFenceOnly`) is
//!   red on I8 by a lost abort's straggler.
//! - Not checked: a switch decided on an earlier read of the heads. The
//!   model's `Switch` reads the live heads in its own step (an
//!   idealisation); the seat compare closes it, by reasoning (batch 1219b,
//!   item 1: a deposed mover winning a re-intended move's switch).
//! - I4 (reads) and E1, E3, E4, I6 are the seeded worlds' (7.3), session 2.

use stateright::Model;

mod amend;
mod control;
mod model;
mod settle;
mod store;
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
    /// 7.2 (2026-12-19): an act reads an item it needs and does not serve
    /// from memory, e.g. another database's, unconfirmed (rule 5's grain
    /// taken per seat, not per item): a new owner raised at one database
    /// decides from what it kept of another's (red on E2).
    OtherDatabaseFromMemory,
    /// N1's first variant: a copy makes its target's head at (0, 0), the
    /// copier's generation compared as N1 says (red on I9).
    MadeAtZero,
    /// Open line 10.14 as it stood: no database generation row, so a
    /// database that held no head at the backup has nothing for N1 to
    /// compare; a member the restore's stop missed makes a head there under
    /// its old token and commits (red on I9).
    NoDatabaseGeneration,
    /// N1's second: the maker's generation unchecked at the store, with a
    /// stale maker (red on I9).
    MakerUnchecked,
    /// Today's pointer-first switch: the target opens under its group's
    /// seat epoch once the source lets go, the record switched after (red on
    /// I1).
    PointerFirst,
    /// review-moves C3: the switch before the source lets go, the target
    /// opened from the source's open head (red on I8).
    TargetFirst,
    /// A lost `moving` commit served without reconcile (red on I8, I10).
    NoReconcile,
    /// 57b65e56's fence (review 2, F4 as first ruled): only an undo's
    /// reopen fences the other database's copy, an open copy named but not
    /// fenced; a move finished after a lost abort opens its target beside
    /// the source a straggler reopened (red on I8).
    UndoFenceOnly,
    /// 2fc5a934's open (decisions log 2026-12-19, "CONSENSUS: M2 s2a's two
    /// wide reds", (A)): a head opened from the newest let-go head of either
    /// database, by token; a head fenced to (g', 0), or made at g' under N1,
    /// holds older data under a newer token (red on I7). Red by search only
    /// while a member could let go on the live row: once the let-go follows
    /// its own reading of `moving`, `lost move` at its wide budget (281
    /// million unique states) reaches no red, so it is no plant of 7.2.
    OpenByToken,
    /// 2fc5a934's let-go (decisions log 2026-12-19, "CONSENSUS: M2 s2a's
    /// two wide reds", (B)): a member lets an item go on the live record's
    /// `moving`, an intent it may never have read, and the mover is not
    /// told its own; deposed before the intent, a member lets go the head
    /// the new holder believes open (red on I8).
    LetGoFromLiveRow,
    /// Open line 10.3's first variant: the 6.4 raise from the record's row
    /// alone, the floor kept outside not read (red on I3).
    RaiseFromRow,
    /// Open line 10.3's second variant: no 6.4 raise; a token is used only
    /// from a transaction whose own COMMIT returned clean on the standby,
    /// the read back after not known included (I3's result recorded).
    CleanCommitOnly,
}

/// Which of a scope's paths a run walks: all, or those of one part, split by
/// an act a path makes once, so that every path is in a part and the parts
/// reach together what the whole reaches (tests/parts.rs). Read from the
/// action and the budget left, so the parts' states are the whole's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Whole,
    /// The move, where there is one, takes this item (a scope with one move
    /// at most: a part an item).
    Moves(u8),
    /// The first seat take, where there is one, is this member's; any
    /// member's after it (a part a member).
    FirstTake(u8),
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
    /// Both items start in database 0, else item i in database i.
    pub shared_db: bool,
    pub budget: Budget,
    /// The sequence's ceiling for the run.
    pub epochs: u8,
    pub part: Part,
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
    /// The token of the last commit admitted here (I1's runs, checked
    /// apart from the compare that admits).
    pub last: Option<Token>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Db {
    pub heads: [Head; ITEMS],
    pub silent: bool,
    /// The database's generation row (decisions log 2026-12-19, "CONSENSUS:
    /// M2 batch 1219b", item 2; open line 10.14): 0 from the store's
    /// migration, part of the database's backup, written only by a
    /// restore's stamp (4.7 step 3a); a 6.4 raise leaves it. N1's making
    /// statement reads it as a third term beside the heads.
    pub generation: u8,
}

/// What a member holds for one item: the record's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Held {
    pub token: Token,
    pub db: u8,
    pub group: u8,
    pub served: bool,
    /// Reconcile held the item (not yet passed, or named) when the member
    /// last read its answer (review 2, F4): the hold is the record's answer,
    /// read at the feed read, not at the store.
    pub hold: bool,
    /// The row was `moving` when the member last read it (review 2, F4 and
    /// F7): a let-go head is reopened only once it has learned the row open
    /// again (an abort), never from the live record.
    pub moving: bool,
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
    /// 4.6: an item whose database it saw on a new timeline, with the token
    /// it held then; served only under a token above it (re-taken).
    pub retake: [Option<Token>; ITEMS],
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
    /// (token, member) for every token a member was answered, for an item
    /// or a seat (I3 across them all).
    pub answers: Vec<(Token, u8)>,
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
    /// A restore happened (the witness that reconcile can name an item).
    pub restored: bool,
    /// I10: the generation at which each item's row last passed reconcile.
    pub reconciled: [u8; ITEMS],
    /// I5d: seat takes that fence a live holder, the Lease grants (an
    /// honest Lease only) and the moves started.
    pub takeovers: u8,
    pub grants: u8,
    pub moved: u8,
    /// 4.6: each store database's last timeline change, as the record's
    /// generation and sequence then.
    pub timeline: [Option<Token>; DBS],
    pub violations: u16,
    /// The fence both ways found the other database's head let go
    /// ([`FENCED_LET_GO`]) or open ([`FENCED_OPEN`]): the witnesses.
    pub fenced: u8,
    /// A source reopened from its own let-go head while another database's
    /// let-go copy carried a higher token (the witness of (A)).
    pub reopened_below_a_copy: bool,
    /// Per member and item (bit `m * ITEMS + item`): it read the row
    /// `moving` since it last learned the item afresh.
    pub read_moving: u8,
    /// A member that learned the item afresh after an abort, never having
    /// read the row `moving`, reopened the let-go source (the CTO's witness
    /// for (B): such a member must still reopen).
    pub late_seat_reopened: bool,
}

pub const FENCED_LET_GO: u8 = 1 << 0;
pub const FENCED_OPEN: u8 = 1 << 1;

pub const V_I1: u16 = 1 << 0;
pub const V_I2: u16 = 1 << 1;
pub const V_I3: u16 = 1 << 2;
/// I5a: the shape number went down within a generation.
pub const V_I5: u16 = 1 << 3;
pub const V_I9: u16 = 1 << 4;
pub const V_E2: u16 = 1 << 6;
pub const V_STALE_TAKE: u16 = 1 << 7;
/// I5c: a head took a token no `change` row gave its item.
pub const V_RAISE: u16 = 1 << 8;
/// 3.3's second direction: a decision from a fold ahead of its head.
pub const V_AHEAD: u16 = 1 << 9;
/// 4.6: a commit on a new timeline under a token minted before it.
pub const V_RETAKE: u16 = 1 << 10;
/// 3.3 and 4.7 step 5: a head made at a database while another database
/// holds a head for the item (decisions log 2026-12-19, "CONSENSUS: (A)'s
/// absent head is made at its own database under N1").
pub const V_MADE_BESIDE: u16 = 1 << 11;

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
    /// Items reconcile found mismatched at this generation, named (4.7 step
    /// 5): sticky until the next generation (review 2, F3).
    pub named: u8,
    /// Reconcile's reads so far at this generation: each item's head in
    /// each database, as read by its own step (review 2, F4), and the row
    /// they were read against (a row changed since starts them again).
    pub seen: [[Option<Head>; DBS]; ITEMS],
    pub seen_row: [Option<Assignment>; ITEMS],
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
    Commit(u8, u8, Reads),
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
    /// 4.7 step 5, one database's heads read for an item (review 2, F4):
    /// each database by its own step; the last read decides.
    Reconcile(u8, u8),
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

/// What an act decides from: every item of its seat the member holds (a
/// group-wide act, E5), or its own item only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reads {
    Group,
    Item,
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

    /// I3's ghost: `member` answered `token`, for an item or a seat. I3 is
    /// "no two different holders are ever answered the same token": across
    /// items and seats, so a seat whose group holds no item is compared too
    /// (review finding 12).
    fn answer(&mut self, token: Token, member: u8) {
        // A1's no-mint clause: no token answered before the raise.
        if self.new_timeline {
            self.ghost.violations |= V_I9;
        }
        let a = &mut self.ghost.answers;
        if a.iter().any(|&(t, m)| t == token && m != member) {
            self.ghost.violations |= V_I3;
        }
        if !a.contains(&(token, member)) {
            a.push((token, member));
            a.sort();
        }
    }

    /// A head of `item` takes `token` by a raise or an admit (not a stamp).
    fn head_takes(&mut self, item: usize, token: Token) {
        if self.ghost.issued[item] & token.bit() == 0 {
            self.ghost.violations |= V_RAISE;
        }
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
        let place = |item: usize| if self.scope.shared_db { 0 } else { item as u8 };
        for item in 0..ITEMS {
            record.sequence += 1;
            let group = if shape_world { 0 } else { item as u8 };
            record.items[item] = Assignment {
                group,
                db: place(item),
                epoch: record.sequence,
                row: Row::Open,
            };
        }
        let mut dbs: [Db; DBS] = Default::default();
        for item in 0..ITEMS {
            let db = &mut dbs[place(item) as usize];
            let token = record.token(item);
            let group = record.items[item].group;
            let holder = record.seats[group as usize].holder.unwrap();
            db.heads[item] = Head {
                state: State::Open,
                token,
                chain: 0,
                writer: Some(holder),
                group: Some(group),
                last: None,
            };
            let m = &mut members[holder as usize];
            m.held[item] = Some(Held {
                token,
                db: place(item),
                group,
                served: true,
                hold: false,
                moving: false,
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
            named: 0,
            seen: Default::default(),
            seen_row: [None; ITEMS],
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
        for g in 0..count as usize {
            let seat = world.record.seats[g];
            let token = Token {
                generation: 1,
                epoch: seat.epoch,
            };
            world.answer(token, seat.holder.unwrap());
        }
        for item in 0..ITEMS {
            let group = world.record.items[item].group as usize;
            let holder = world.record.seats[group].holder.unwrap();
            world.answer(world.record.token(item), holder);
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
            let mut moving = a.row != Row::Open;
            let hold = (w.unreconciled | w.named) & (1 << item) != 0;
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
                        moving = false;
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
                Some(h) if h.token == token && h.db == db && h.era == w.ghost.era => {
                    // The row's state as read now: an intent, or an abort;
                    // reconcile's hold, or its pass.
                    let h = w.members[mi].held[item].as_mut().unwrap();
                    h.moving = moving;
                    h.hold = hold;
                    if moving {
                        w.ghost.read_moving |= 1 << (mi * ITEMS + item);
                    }
                }
                _ => {
                    let bit = 1 << (mi * ITEMS + item);
                    if moving {
                        w.ghost.read_moving |= bit;
                    } else {
                        w.ghost.read_moving &= !bit;
                    }
                    w.members[mi].held[item] = Some(Held {
                        token,
                        db,
                        group,
                        served: false,
                        hold,
                        moving,
                        era: w.ghost.era,
                    });
                    w.answer(token, m);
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
                let first = w.left.takes == self.scope.budget.takes;
                if first && matches!(self.scope.part, Part::FirstTake(only) if only != m) {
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
            Action::Commit(m, item, reads) => return self.commit(w, m, item, reads),
            Action::Intent(m, item, outcome, cross) => {
                let ii = item as usize;
                if !self.mover(w, m) || w.left.moves == 0 {
                    return false;
                }
                if matches!(self.scope.part, Part::Moves(only) if only != item) {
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
                let won = matches!(outcome, Outcome::Won);
                w.committed(before, outcome);
                // (B): the mover that wins its own compare-and-set learns
                // the intent in that step; `NotKnown` learns by read-back.
                // Safety does not rest on it: a let-go needs a learned
                // `moving` either way.
                if won && design != Design::LetGoFromLiveRow {
                    let mi = m as usize;
                    if let Some(h) = w.members[mi].held[ii].as_mut() {
                        if h.db == w.record.items[ii].db && h.era == w.ghost.era {
                            h.moving = true;
                            w.ghost.read_moving |= 1 << (mi * ITEMS + ii);
                        }
                    }
                }
            }
            Action::LetGo(m, item) => {
                let (mi, ii) = (m as usize, item as usize);
                let Some(h) = w.members[mi].held[ii] else {
                    return false;
                };
                if !h.served || !w.answering() || w.dbs[h.db as usize].silent {
                    return false;
                }
                // 4.2 step 2 (review 2, F7; decisions log 2026-12-19,
                // "CONSENSUS: M2 s2a's two wide reds", (B)): the let-go
                // follows the member's own reading of `moving`, at the
                // database it learned, never the live record.
                if design == Design::LetGoFromLiveRow {
                    let Row::Moving { .. } = w.record.items[ii].row else {
                        return false;
                    };
                    if h.db != w.record.items[ii].db {
                        return false;
                    }
                } else if !h.moving {
                    return false;
                }
                let head = &mut w.dbs[h.db as usize].heads[ii];
                if head.state != State::Open || h.token < head.token {
                    return false;
                }
                head.state = State::LetGo;
                // Review 2, F7: held unserved until the switch is learned (an
                // act needing it is refused), its fold dropped.
                let h = w.members[mi].held[ii].as_mut().unwrap();
                h.served = false;
                h.moving = true;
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
                // N1 (3.3, "a head first made"): made at (g, 0), g the
                // generation the record answers the copy under; a store makes
                // a head only at or above every generation its rows hold.
                let made = Token {
                    generation: if design == Design::MadeAtZero {
                        0
                    } else {
                        w.record.generation
                    },
                    epoch: 0,
                };
                let target = w.dbs[db as usize].heads[ii];
                // Within one database the source's row is the target's.
                if target.state == State::Open || db == a.db {
                    return false;
                }
                if target.state == State::Absent && !self.makes(w, db as usize, w.record.generation)
                {
                    return false;
                }
                let floor = made;
                let target = &mut w.dbs[db as usize].heads[ii];
                *target = Head {
                    state: State::LetGo,
                    token: target.token.max(floor),
                    chain: source.chain,
                    writer: None,
                    group: None,
                    last: source.last,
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
            Action::Reconcile(item, db) => return self.reconcile(w, item, db),
            Action::TakeBackup(part) => return self.take_backup(w, part),
            Action::Restore => return self.restore(w),
            Action::NewTimeline(m, db) => return self.new_timeline(w, m, db),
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

    /// N1's store side (3.3): a head row is made in `db` only under a
    /// generation at or above the greatest its rows hold, compared in the
    /// making statement; lower is "fenced". The rows are its heads and its
    /// generation row (batch 1219b, item 2): a database that held no head at
    /// a restore's backup still compares (open line 10.14, settled).
    /// `NoDatabaseGeneration` reads the heads alone.
    pub(super) fn makes(&self, w: &World, db: usize, generation: u8) -> bool {
        let heads = w.dbs[db]
            .heads
            .iter()
            .filter(|h| h.state != State::Absent)
            .map(|h| h.token.generation);
        let row = (self.design != Design::NoDatabaseGeneration).then_some(w.dbs[db].generation);
        let top = heads.chain(row).max();
        self.design == Design::MakerUnchecked || top.is_none_or(|g| generation >= g)
    }

    /// The mover (4.2): a member that believes it holds group 0's seat
    /// acts as the mover, and the move's compare-and-sets (intent, switch,
    /// abort) are won only by the record's current holder of that seat,
    /// compared in the same statement under a lock on the seat row (decisions
    /// log 2026-12-19, "CONSENSUS: M2 batch 1219b", item 1). A raise clears
    /// every holder, so a mover seated before it is refused until it re-takes
    /// the seat.
    fn mover(&self, w: &World, m: u8) -> bool {
        w.answering() && w.members[m as usize].seats & 1 != 0 && w.record.seats[0].holder == Some(m)
    }

    /// A seat won: its answer in the same transaction (4.1 step 1).
    fn seated(&self, w: &mut World, m: u8, g: u8) {
        let mi = m as usize;
        w.members[mi].seats |= 1 << g;
        let seat = Token {
            generation: w.record.generation,
            epoch: w.record.seats[g as usize].epoch,
        };
        w.answer(seat, m);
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
                    hold: (w.unreconciled | w.named) & (1 << item) != 0,
                    moving: false,
                    era: w.ghost.era,
                });
                w.answer(token, m);
            }
        }
    }
}
