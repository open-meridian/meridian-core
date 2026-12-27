//! Scenario 5 by the record: a move with requests in flight (T8).
//!
//! Read from meridian-design, `spec/ownership-is-one-record.md` (M2) 4.2 and
//! M5's 5.3 to 5.5 and section 8. The item is group 1's, in database 1, and
//! moves to group 0's database 0. `w1` writes for the source; `w0` writes
//! for the target and runs the mover: intent (`moving`), warm, let go at N
//! where the head's token is the row's, copy of the entries and their keys,
//! compare, switch (the one moment the owner changes), and the target's
//! writer opens only a whole copy at exactly the record's N. A move that
//! can't go on is undone in the record, then the source reopened; a
//! restarted mover finishes or undoes from the record, and a sweep reopens
//! a source an undo left let go.
//!
//! A request is one keyed act. Between let-go and switch the source holds
//! it. After the switch the source answers "not the owner", naming the
//! target and its token, and the asker sends once more, to the target, which
//! holds it until its head opens. A routed token above the member's own has
//! it read the record's row once: a row naming it at that token or above is
//! learnt, and any other is what its refusal names. A hold ends
//! `UNAVAILABLE` after `moves.holdSeconds` at that member, or at the
//! request's deadline if sooner. No answer by the deadline is "not known":
//! the act is sent again under its key.
//!
//! Checks, on every history:
//! - `served-by-owner` (R1): only the record's owner commits or answers from
//!   its rows;
//! - `named-owner`: "not the owner" comes from a member the record does not
//!   name, names the owner under a token the record held for it, and nothing
//!   was recorded by the request it refuses;
//! - `unanswered` (R4): nothing a live member was given passes its deadline
//!   without an answer from it;
//! - `unavailable`: only at the end of a hold, and nothing recorded by it;
//! - `recorded-twice` (R3), `rows-acknowledged` (T8): at the end the owner's
//!   rows are the acts acknowledged, each once. T8's 1,000 seeds run with
//!   the unit tests;
//! - `past-the-close`: the source has no row past the N its move closed at;
//! - `settled`: one open head at the end, the record's, under its token.
//!
//! Left out: a lake write whose item changes database. Its place does not
//! move with the item, so its re-send goes on another chain and only
//! decision 8's sameness at the destination stops a double (v32.5, plan item
//! A5); every act here carries a key. Also a synchronous commit lost by a
//! failover (I7), a silent database, the control database's failures
//! ([`crate::record`]), a frozen member (`routing`), and reads.
//! Also left out: a commit in progress when a deadline passes, a let-go
//! starts or a re-send arrives, since look, commit and answer are one instant
//! here (the head's row lock holds it, and the stores' Postgres tests check
//! it); an account's move between partitions (M2 4.5), whose tokens do not
//! compare across items (the cluster runs check it); and a second member in a
//! group, refusing for a seat taken from it, which `routing` has, without
//! keys or moves.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use crate::record::{Record, Token};
use crate::world::{self, now, Db, Draw, Outcome, Tally};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Design {
    Record,
    /// The asker sends a "not known" act again under a new key (R3).
    NewKey,
    /// The store ignores a key a move copied (R3).
    CopiedKeysIgnored,
    /// The source drops what it held at the switch, unanswered (R4).
    HeldDropped,
    /// The source names the target under the token's next epoch.
    NamesNextEpoch,
    /// The store commits an act, then says `UNAVAILABLE`.
    RecordedUnavailable,
    /// The source commits under its own let-go head, until the switch.
    CommitsLetGo,
    /// The let-go leaves the source's seat open, and its writer doesn't
    /// look at the head.
    SeatLeftOpen,
}

const SOURCE: usize = 1;
const TARGET: usize = 0;
const MEMBERS: [&str; 2] = ["w0", "w1"];
const ACTS: u64 = 150;
/// `moves.holdSeconds`, at each member that holds.
const HOLD: Duration = Duration::from_secs(1);
/// What a member leaves of a deadline for its answer's way back.
const ANSWER_BACK: Duration = Duration::from_millis(20);
const DEADLINES: [u64; 3] = [500, 2_000, 10_000];

/// The item's row as a member reads it (M2 2.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Row {
    group: usize,
    token: Token,
    moving: bool,
    /// The sequence its last move closed at.
    close: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Head {
    token: Token,
    seq: u64,
    open: bool,
    /// A copy compared through `seq`; a source's own rows always are.
    whole: bool,
}

/// One database's part of the item: its head, its entries by sequence, each
/// with its act and key, and the keys it finds them by.
#[derive(Clone, Default)]
struct Store {
    head: Option<Head>,
    entries: BTreeMap<u64, (u64, u64)>,
    keys: BTreeMap<u64, u64>,
}

impl Store {
    fn put(&mut self, seq: u64, act: u64, key: u64) {
        self.entries.insert(seq, (act, key));
        self.keys.insert(key, seq);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Step {
    Intent,
    Warmed,
    LetGo,
    Copied,
    Switched,
    Done,
}

const STEPS: [Step; 6] = [
    Step::Intent,
    Step::Warmed,
    Step::LetGo,
    Step::Copied,
    Step::Switched,
    Step::Done,
];
const VICTIMS: [&str; 4] = ["w0", "w1", "db0", "db1"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Said {
    Recorded(u64),
    NotOwner(usize, Token),
    Unavailable,
}

#[derive(Debug, Hash)]
enum Ev {
    Step(Step),
    Committed(usize, u64, u64),
    Said(usize, u64, Said),
    Acked(u64, u64),
    Lost(&'static str, usize),
    Path(&'static str),
}

/// One request at one member: a re-route is another, to the same deadline.
struct Request {
    act: u64,
    key: u64,
    token: Token,
    deadline: Duration,
    /// The member's incarnation it was delivered to.
    given_to: u32,
    held: Cell<Option<Duration>>,
    recorded: Cell<bool>,
    /// The member answered, whether or not the answer arrived.
    answered: Cell<bool>,
    answer: Cell<Option<Said>>,
}

/// What a writer has in memory, gone with it.
#[derive(Default)]
struct Member {
    up: bool,
    incarnation: u32,
    /// Its reader of the record's changes runs this far behind.
    lag: Duration,
    /// A row read from the record itself, ahead of the changes.
    learnt: Option<Row>,
    /// The token its head is open under, as it holds it.
    open: Option<Token>,
    /// An open under way: when it commits, and what started it.
    opening: Option<(Duration, &'static str)>,
    inbox: Vec<Rc<Request>>,
}

struct World {
    design: Design,
    draw: Draw,
    record: Record,
    moving: bool,
    close: Option<u64>,
    /// Every state of the row, and when: what a lagging view reads.
    rows: Vec<(Duration, Row)>,
    db: [Db<Store>; 2],
    members: [Member; 2],
    step: Option<Step>,
    /// The mover's steps, ten times as long one time in four: a long copy.
    pace: u64,
    acked: BTreeMap<u64, u64>,
    keys: u64,
    broken: Vec<String>,
    counts: BTreeMap<&'static str, u64>,
    events: Vec<Ev>,
}

type Shared = Rc<RefCell<World>>;

impl World {
    fn path(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
        self.events.push(Ev::Path(what));
    }

    fn at(&mut self, step: Step) {
        self.step = self.step.max(Some(step));
        self.events.push(Ev::Step(step));
    }

    /// The row as the record holds it.
    fn row(&self) -> Row {
        Row {
            group: self.record.assignments[0].group,
            token: self.record.token(0),
            moving: self.moving,
            close: self.close,
        }
    }

    /// The record changed: its feed carries the row.
    fn changed(&mut self) {
        let row = self.row();
        self.rows.push((now(), row));
    }

    /// The row as the feed showed it `lag` ago.
    fn behind(&self, lag: Duration) -> Row {
        let seen = now().saturating_sub(lag);
        let known = self.rows.iter().rev().find(|(at, _)| *at <= seen);
        known.unwrap_or(&self.rows[0]).1
    }

    /// Whether the record ever named `group` under `token`.
    fn held(&self, group: usize, token: Token) -> bool {
        let named = |row: &Row| (row.group, row.token) == (group, token);
        self.rows.iter().any(|(_, row)| named(row))
    }

    /// A member's view: the feed's row, or the one it learnt while the feed
    /// is behind it.
    fn view(&self, group: usize) -> Row {
        let member = &self.members[group];
        let fed = self.behind(member.lag);
        match member.learnt {
            Some(row) if row.token > fed.token => row,
            _ => fed,
        }
    }

    fn head(&self, database: usize) -> Option<Head> {
        self.db[database].read().head
    }

    fn set_head(&mut self, database: usize, head: Head) {
        self.db[database].commit(true, move |s| s.head = Some(head));
    }

    /// A writer started: its seat taken, and its items read from the record
    /// in that transaction (M2 4.1).
    fn start(&mut self, group: usize) {
        let read = self.record.seats[group];
        self.record
            .take_seat(group, MEMBERS[group], read)
            .expect("nobody else takes a seat here");
        self.changed();
        let incarnation = self.members[group].incarnation + 1;
        self.members[group] = Member {
            up: true,
            incarnation,
            lag: self.draw.ms(20, 200),
            learnt: Some(self.row()),
            ..Member::default()
        };
    }

    /// The writer opens what its view says is its own: an open head raised
    /// to the row's token, or a move's whole copy at exactly the record's N.
    /// Any other let-go head is left to the mover. The transaction commits
    /// some milliseconds after it is begun, on what is then so.
    fn open(&mut self, group: usize, on: &'static str) {
        let row = self.view(group);
        let Some(head) = self.head(group) else { return };
        let copied = group == TARGET && !head.open && head.whole && row.close == Some(head.seq);
        if row.group != group
            || self.members[group].open == Some(row.token)
            || head.token > row.token
            || !(head.open || copied && !row.moving)
        {
            self.members[group].opening = None;
            return;
        }
        let Some((ready, on)) = self.members[group].opening else {
            let ready = now() + self.draw.ms(2, 30);
            self.members[group].opening = Some((ready, on));
            return;
        };
        if now() < ready {
            return;
        }
        let token = row.token;
        self.set_head(
            group,
            Head {
                token,
                open: true,
                ..head
            },
        );
        self.members[group].opening = None;
        self.members[group].open = Some(token);
        if copied {
            self.path(on);
        }
    }

    /// One look at one request: answered, or kept (false).
    fn look(&mut self, group: usize, request: &Rc<Request>) -> bool {
        // 5.3, as ruled 2026-12-26: a routed token above the member's own
        // reads the record's row once, and only a row naming it at that
        // token or above is learnt (`known` in both stores' owning.rs).
        if request.token > self.view(group).token {
            let row = self.row();
            if row.group != group || row.token < request.token {
                self.say(group, request, Said::NotOwner(row.group, row.token));
                return true;
            }
            self.members[group].learnt = Some(row);
            self.path("a routed token learnt from the record");
            self.open(group, "opened on a request");
        }
        let head = self.head(group);
        let held = self.members[group].open;
        let past_let_go = match self.design {
            Design::CommitsLetGo => group == self.row().group,
            Design::SeatLeftOpen => true,
            _ => false,
        };
        let open = |h: Head| h.open || group == SOURCE && past_let_go;
        if held.is_some() && head.is_some_and(|h| open(h) && Some(h.token) == held) {
            self.serve(group, request);
            return true;
        }
        // Let go, or raised past it: the writer holds it no longer.
        self.members[group].open = None;
        let row = self.view(group);
        if row.group != group {
            if request.held.get().is_none() {
                self.path("late at the source");
            } else if self.design == Design::HeldDropped {
                return true;
            } else {
                self.path("held at the source to the switch");
            }
            let mut token = row.token;
            token.epoch += u64::from(self.design == Design::NamesNextEpoch);
            self.say(group, request, Said::NotOwner(row.group, token));
            return true;
        }
        let since = request.held.get().unwrap_or(now());
        if request.held.replace(Some(since)).is_none() {
            self.path(if group == SOURCE {
                "held at the source"
            } else {
                "held at the target"
            });
        }
        if now() >= since + HOLD || now() + ANSWER_BACK >= request.deadline {
            self.path(if now() >= since + HOLD {
                "a hold ended"
            } else {
                "a deadline ended a hold"
            });
            self.say(group, request, Said::Unavailable);
            return true;
        }
        false
    }

    /// The act in the item's database: found by its key, or recorded.
    fn serve(&mut self, group: usize, request: &Rc<Request>) {
        if group == SOURCE && request.held.get().is_some() {
            self.path("held at the source, served after an undo");
        }
        let store = self.db[group].read();
        let head = store.head.expect("an open head");
        let copied = |seq: u64| group == TARGET && self.close.is_some_and(|n| seq <= n);
        let found = store.keys.get(&request.key).copied();
        let found = found.filter(|seq| self.design != Design::CopiedKeysIgnored || !copied(*seq));
        let seq = match found {
            Some(seq) => {
                self.path(if copied(seq) {
                    "found by a key the move copied"
                } else {
                    "found by its key"
                });
                seq
            }
            None => {
                let (seq, act, key) = (head.seq + 1, request.act, request.key);
                self.db[group].commit(true, move |s| {
                    s.head = Some(Head { seq, ..head });
                    s.put(seq, act, key);
                });
                request.recorded.set(true);
                self.events.push(Ev::Committed(group, seq, act));
                if self.design == Design::RecordedUnavailable {
                    return self.say(group, request, Said::Unavailable);
                }
                seq
            }
        };
        self.say(group, request, Said::Recorded(seq));
    }

    /// The member's answer, checked against the record, and lost on its way
    /// one time in 16.
    fn say(&mut self, group: usize, request: &Rc<Request>, said: Said) {
        let row = self.row();
        let act = request.act;
        let broken = match said {
            Said::Recorded(_) if row.group != group => Some(format!(
                "served-by-owner: act {act} answered by {}, the record names group {}",
                MEMBERS[group], row.group
            )),
            // Judged as it is given: the re-send would find the row.
            Said::NotOwner(named, token)
                if request.recorded.get()
                    || row.group == group
                    || named != row.group
                    || !self.held(named, token) =>
            {
                Some(format!(
                    "named-owner: {} named group {named} {token} for act {act}, recorded {}, \
                     the record {row:?}",
                    MEMBERS[group],
                    request.recorded.get()
                ))
            }
            Said::Unavailable if request.recorded.get() => {
                Some(format!("unavailable: act {act}, recorded by it"))
            }
            Said::Unavailable
                if request.held.get().is_none_or(|since| now() < since + HOLD)
                    && now() + ANSWER_BACK < request.deadline =>
            {
                Some(format!("unavailable: act {act} at {:?}", now()))
            }
            _ => None,
        };
        self.broken.extend(broken);
        self.events.push(Ev::Said(group, act, said));
        request.answered.set(true);
        if self.draw.chance(1, 16) {
            self.path("an answer lost");
        } else {
            request.answer.set(Some(said));
        }
    }

    // The mover's steps, each one transaction in one database.

    /// The source's rows through its head copied beside the target's own.
    fn copy(&mut self, last: bool) {
        let source = self.db[SOURCE].read();
        let head = source.head.expect("the source's head");
        let has = self.db[TARGET].read().entries.keys().next_back().copied();
        let after = has.map_or(1, |seq| seq + 1);
        let rows: Vec<_> = source
            .entries
            .range(after..)
            .map(|(s, r)| (*s, *r))
            .collect();
        let copied = Head {
            open: false,
            whole: last,
            ..head
        };
        self.db[TARGET].commit(last, move |s| {
            for (seq, (act, key)) in &rows {
                s.put(*seq, *act, *key);
            }
            s.head = Some(copied);
        });
    }

    /// The source let go, only where its head's token is the row's.
    fn let_go(&mut self, row: Row) -> bool {
        match self.head(SOURCE) {
            Some(head) if head.open && head.token == row.token => {
                self.set_head(
                    SOURCE,
                    Head {
                        open: false,
                        ..head
                    },
                );
                true
            }
            _ => false,
        }
    }

    /// The compare before the switch: the source let go under the row's
    /// token, and the copy equal through its N. Answers N, or why not. No
    /// history here has a copy that differs: warmed rows a failover loses go
    /// with the head they were committed with, and the last copy takes them
    /// again.
    fn compared(&self, row: Row) -> Result<u64, &'static str> {
        let (source, target) = (self.db[SOURCE].read(), self.db[TARGET].read());
        match (source.head, target.head) {
            (Some(from), _) if from.open || from.token != row.token => {
                Err("undone: the source's token changed")
            }
            (Some(from), Some(to))
                if to.whole && to.seq == from.seq && source.entries == target.entries =>
            {
                Ok(from.seq)
            }
            _ => Err("undone: the copy differs"),
        }
    }

    /// `moving` to `open` under the target, with a new epoch and N.
    fn switch(&mut self, n: u64) {
        let read = self.record.assignments[0];
        self.record
            .move_item(0, TARGET, read)
            .expect("nobody else moves the item");
        (self.moving, self.close) = (false, Some(n));
        self.changed();
        self.path("switched");
    }

    /// A source let go that the record names, reopened under its token.
    fn reopen(&mut self, by: &'static str) {
        let row = self.row();
        let Some(head) = self.head(SOURCE) else {
            return;
        };
        if row.group == SOURCE && !row.moving && !head.open {
            let token = row.token;
            self.set_head(
                SOURCE,
                Head {
                    token,
                    open: true,
                    ..head
                },
            );
            self.path(by);
        }
    }
}

async fn pause(world: &Shared, lo: u64, hi: u64) {
    let long = world.borrow_mut().draw.ms(lo, hi);
    tokio::time::sleep(long).await;
}

/// One of the mover's steps, as long as it takes.
async fn work(world: &Shared) {
    let pace = world.borrow().pace;
    pause(world, 5 * pace, 40 * pace).await;
}

/// A move undone in the record first, then in the source's database.
async fn undo(world: &Shared, why: &'static str) {
    {
        let mut w = world.borrow_mut();
        w.moving = false;
        w.changed();
        w.path(why);
    }
    work(world).await;
    world.borrow_mut().reopen("reopened by the mover");
    world.borrow_mut().at(Step::Done);
}

async fn moves(world: &Shared) {
    let abort = world.borrow_mut().draw.below(16);
    let read = {
        let mut w = world.borrow_mut();
        w.moving = true;
        w.changed();
        w.at(Step::Intent);
        w.row()
    };
    work(world).await;
    world.borrow_mut().copy(false);
    world.borrow_mut().at(Step::Warmed);
    work(world).await;
    if abort == 0 {
        return undo(world, "aborted before the let-go").await;
    }
    let row = world.borrow().row();
    pause(world, 1, 5).await;
    if row.token != read.token || !world.borrow_mut().let_go(row) {
        return undo(world, "undone: the source's token changed").await;
    }
    world.borrow_mut().at(Step::LetGo);
    work(world).await;
    world.borrow_mut().copy(true);
    world.borrow_mut().at(Step::Copied);
    work(world).await;
    if abort == 1 {
        return undo(world, "aborted after the let-go").await;
    }
    finish(world).await;
}

/// The compare, then the switch, or the move undone.
async fn finish(world: &Shared) {
    let row = world.borrow().row();
    let compared = world.borrow().compared(row);
    pause(world, 1, 5).await;
    let n = match compared {
        Ok(n) => n,
        Err(why) => return undo(world, why).await,
    };
    world.borrow_mut().switch(n);
    world.borrow_mut().at(Step::Switched);
    work(world).await;
    world.borrow_mut().at(Step::Done);
}

/// A restarted mover, from the record: a source let go under the row's
/// token is copied again and the move finished, any other undone.
async fn resume(world: &Shared) {
    let row = world.borrow().row();
    if !row.moving {
        return world.borrow_mut().at(Step::Done);
    }
    let head = world.borrow().head(SOURCE);
    if head.is_none_or(|h| h.open || h.token != row.token) {
        return undo(world, "undone after the mover's restart").await;
    }
    world
        .borrow_mut()
        .path("taken up after the mover's restart");
    world.borrow_mut().copy(true);
    work(world).await;
    finish(world).await;
}

/// A member: its seat taken, then every millisecond what it may open and
/// every request it was given. `w0` moves, and sweeps every second.
async fn member(world: Shared, group: usize) -> turmoil::Result {
    world.borrow_mut().start(group);
    if group == TARGET {
        let moving = world.clone();
        tokio::task::spawn_local(async move {
            if moving.borrow().step.is_some() {
                resume(&moving).await;
            } else {
                tokio::time::sleep(Duration::from_millis(500)).await;
                moves(&moving).await;
            }
        });
    }
    let mut swept = now();
    loop {
        {
            let mut w = world.borrow_mut();
            w.open(group, "opened on the feed");
            let given = std::mem::take(&mut w.members[group].inbox);
            let mut kept = Vec::new();
            for request in given {
                if !w.look(group, &request) {
                    kept.push(request);
                }
            }
            w.members[group].inbox = kept;
            if group == TARGET && now() >= swept + Duration::from_secs(1) {
                swept = now();
                w.reopen("reopened by the sweep");
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// How one request ended for its asker.
enum Ended {
    Recorded(u64),
    /// Refused with nothing recorded, or never sent.
    Again,
    NotKnown,
}

/// One request: sent by the asker's view, and once more where a member
/// answers that another owns the item.
async fn ask(world: &Shared, lag: Duration, act: u64, key: u64) -> Ended {
    let (mut row, deadline) = {
        let mut w = world.borrow_mut();
        let within = DEADLINES[w.draw.below(3) as usize];
        (w.behind(lag), now() + Duration::from_millis(within))
    };
    let mut rerouted = false;
    loop {
        pause(world, 1, 3).await;
        if now() + ANSWER_BACK >= deadline {
            return Ended::Again;
        }
        let group = row.group;
        if !world.borrow().members[group].up {
            // "No responders": held by the asker, inside the deadline.
            pause(world, 40, 60).await;
            continue;
        }
        let request = Rc::new(Request {
            act,
            key,
            token: row.token,
            deadline,
            given_to: world.borrow().members[group].incarnation,
            held: Cell::default(),
            recorded: Cell::default(),
            answered: Cell::default(),
            answer: Cell::default(),
        });
        world.borrow_mut().members[group]
            .inbox
            .push(request.clone());
        while request.answer.get().is_none() && now() < deadline {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        match request.answer.get() {
            Some(Said::Recorded(seq)) => return Ended::Recorded(seq),
            Some(Said::NotOwner(named, token)) if !rerouted => {
                rerouted = true;
                world.borrow_mut().path("re-routed");
                (row.group, row.token) = (named, token);
            }
            Some(_) => return Ended::Again,
            None => {
                let mut w = world.borrow_mut();
                let member = &w.members[group];
                let live = member.up && member.incarnation == request.given_to;
                if live && !request.answered.get() {
                    w.broken.push(format!(
                        "unanswered: act {act}, given to {} and past its deadline {deadline:?}",
                        MEMBERS[group]
                    ));
                }
                return Ended::NotKnown;
            }
        }
    }
}

/// An act, asked until it is acknowledged: under one key, whatever the ends.
async fn act(world: Shared, act: u64, lag: Duration) {
    let mut key = act;
    let given_up = now() + Duration::from_secs(60);
    while now() < given_up {
        match ask(&world, lag, act, key).await {
            Ended::Recorded(seq) => {
                let mut w = world.borrow_mut();
                w.acked.insert(act, seq);
                w.events.push(Ev::Acked(act, seq));
                return;
            }
            Ended::Again => pause(&world, 100, 1_000).await,
            Ended::NotKnown => {
                let mut w = world.borrow_mut();
                w.path("not known, sent again");
                if w.design == Design::NewKey {
                    w.keys += 1;
                    key = w.keys;
                }
            }
        }
    }
}

/// The victim lost at its step: a member's memory and tasks, or a database
/// failed over to its standby.
async fn fault(world: Shared, faults: world::Faults, victim: usize, step: Step, into: Duration) {
    while world.borrow().step < Some(step) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::sleep(into).await;
    let name = VICTIMS[victim];
    if victim >= 2 {
        let mut w = world.borrow_mut();
        let lost = w.db[victim - 2].fail_over(Duration::from_millis(20));
        return w.events.push(Ev::Lost(name, lost));
    }
    {
        let mut w = world.borrow_mut();
        w.members[victim].up = false;
        w.members[victim].inbox.clear();
        w.events.push(Ev::Lost(name, 0));
    }
    faults.crash(name);
    pause(&world, 200, 2_000).await;
    faults.bounce(name);
}

fn run(design: Design, seed: u64) -> Outcome {
    let mut draw = Draw::new(seed);
    let victim = (seed % 4) as usize;
    let at_step = STEPS[((seed / 4) % 6) as usize];
    let into = draw.ms(0, 30);
    let record = Record::new(&[None, None], &[SOURCE], &[]);
    let first = Head {
        token: record.token(0),
        seq: 0,
        open: true,
        whole: true,
    };
    let mut start = World {
        design,
        draw: Draw::new(seed.wrapping_add(1)),
        record,
        moving: false,
        close: None,
        rows: Vec::new(),
        db: [
            Db::new(Store::default()),
            Db::new(Store {
                head: Some(first),
                ..Store::default()
            }),
        ],
        members: Default::default(),
        step: None,
        pace: if draw.chance(1, 4) { 10 } else { 1 },
        acked: BTreeMap::new(),
        keys: ACTS,
        broken: Vec::new(),
        counts: BTreeMap::new(),
        events: Vec::new(),
    };
    start.rows.push((Duration::ZERO, start.row()));
    let world: Shared = Rc::new(RefCell::new(start));
    let mut sim = world::sim(seed, 90);
    for (group, name) in MEMBERS.into_iter().enumerate() {
        let world = world.clone();
        sim.host(name, move || member(world.clone(), group));
    }
    let faults = world::Faults::default();
    let (asking, breaking) = (world.clone(), faults.clone());
    sim.client("askers", async move {
        let broken =
            tokio::task::spawn_local(fault(asking.clone(), breaking, victim, at_step, into));
        // Two members' readers of the record, each act through one of them.
        let lags = [0, 1].map(|_| asking.borrow_mut().draw.ms(20, 200));
        let mut tasks = Vec::new();
        for id in 0..ACTS {
            pause(&asking, 5, 25).await;
            let lag = lags[(id % 2) as usize];
            tasks.push(tokio::task::spawn_local(act(asking.clone(), id, lag)));
        }
        tasks.push(broken);
        for task in tasks {
            task.await?;
        }
        // The mover's restart and the sweep's second, before it is judged.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        Ok(())
    });
    faults.run(&mut sim).expect("the model runs");
    let world = world.borrow();
    judge(&world)
}

fn judge(w: &World) -> Outcome {
    let mut outcome = Outcome {
        broken: w.broken.clone(),
        ..Outcome::default()
    };
    let row = w.row();
    let owner = w.db[row.group].read();
    let mut acts = BTreeSet::new();
    for (seq, (act, _)) in &owner.entries {
        if !acts.insert(*act) {
            outcome
                .broken
                .push(format!("recorded-twice: act {act}, again at {seq}"));
        }
    }
    let kept = |(act, seq): (&u64, &u64)| owner.entries.get(seq).is_some_and(|e| e.0 == *act);
    let last = w.db[SOURCE].read().entries.keys().next_back().copied();
    if w.close.is_some_and(|n| last > Some(n)) {
        outcome.broken.push(format!(
            "past-the-close: the source's rows run to {last:?}, its close {:?}",
            w.close
        ));
    }
    if owner.entries.len() != w.acked.len()
        || w.acked.len() as u64 != ACTS
        || !w.acked.iter().all(kept)
    {
        outcome.broken.push(format!(
            "rows-acknowledged: {} rows of the owner's, {} acknowledged of {ACTS}",
            owner.entries.len(),
            w.acked.len()
        ));
    }
    let open = [w.head(0), w.head(1)].map(|h| h.filter(|h| h.open).map(|h| h.token));
    if row.moving || open[row.group] != Some(row.token) || open[1 - row.group].is_some() {
        outcome.broken.push(format!(
            "settled: the record {row:?}, the heads {:?} and {:?}",
            w.head(0),
            w.head(1)
        ));
    }
    outcome.counts = w.counts.clone();
    outcome.count("rows recorded", owner.entries.len() as u64);
    outcome.count("rows acknowledged", w.acked.len() as u64);
    outcome.digest = Outcome::digest_of(&w.events);
    outcome
}

/// What the fast tier must have taken, each at least once.
const PATHS: &[&str] = &[
    "a routed token learnt from the record",
    "opened on the feed",
    "opened on a request",
    "held at the source",
    "held at the source to the switch",
    "held at the source, served after an undo",
    "late at the source",
    "held at the target",
    "a hold ended",
    "a deadline ended a hold",
    "re-routed",
    "an answer lost",
    "not known, sent again",
    "found by its key",
    "found by a key the move copied",
    "switched",
    "aborted before the let-go",
    "aborted after the let-go",
    "undone after the mover's restart",
    "taken up after the mover's restart",
    "reopened by the mover",
];

#[test]
fn fast_tier() {
    let tally = Tally::of(world::fast(), |seed| run(Design::Record, seed));
    let said = tally.say("moves by the record");
    eprintln!("{said}");
    assert!(tally.red.is_empty(), "{said}");
    for path in PATHS {
        assert!(tally.counts.contains_key(path), "{path}: 0\n{said}");
    }
}

/// Two paths the fast tier's seeds miss, each at the first seed that takes
/// it: `w1` back and its seat taken again before the let-go or the compare
/// (9 of the first 1,000), and the mover lost between an undo and its
/// reopen (2 of them). A change to the steps' order or times that loses one
/// turns this red.
#[test]
fn rare_paths() {
    for (path, seed) in [
        ("undone: the source's token changed", 101),
        ("reopened by the sweep", 361),
    ] {
        let outcome = run(Design::Record, seed);
        assert!(outcome.broken.is_empty(), "{:?}", outcome.broken);
        assert!(outcome.counts.contains_key(path), "{path} at seed {seed}");
    }
}

/// Each planted variant, red on the checks named for it and no other. A row
/// the source commits past its close is lost to the target, so
/// `rows-acknowledged` is red beside `past-the-close`, and a source that
/// goes on past the switch is `served-by-owner`'s too: before it the record
/// names the source, and that check alone passes. `settled` has no variant.
#[test]
fn planted_variants() {
    let twice = ["recorded-twice", "rows-acknowledged"];
    let lost = ["past-the-close", "rows-acknowledged"];
    let mut wrong = Vec::new();
    for (design, seeds, kinds) in [
        (Design::NewKey, world::fast(), &twice[..]),
        (Design::CopiedKeysIgnored, world::fast(), &twice),
        (Design::HeldDropped, world::fast(), &["unanswered"]),
        (Design::NamesNextEpoch, world::fast(), &["named-owner"]),
        (Design::RecordedUnavailable, world::fast(), &["unavailable"]),
        // Only a commit between the compare and the switch gets by: 4 of
        // these 50 seeds, 13 of the first 400. Before the compare it undoes
        // the move.
        (Design::CommitsLetGo, 50..100, &lost),
        (
            Design::SeatLeftOpen,
            world::fast(),
            &["past-the-close", "rows-acknowledged", "served-by-owner"],
        ),
    ] {
        let tally = Tally::of(seeds, |seed| run(design, seed));
        let said = tally.say(&format!("moves {design:?}"));
        eprintln!("{said}");
        let broke: Vec<_> = tally.first.keys().map(String::as_str).collect();
        if broke != kinds {
            wrong.push(format!("{design:?}: {broke:?}, not {kinds:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// T8's 1,000 seeds, in four parts that run beside each other: whatever the
/// move and its crash did, the rows recorded equal the rows acknowledged,
/// none twice.
fn rows_equal_acknowledgements(part: u64) {
    let seeds = part * 250..(part + 1) * 250;
    let tally = Tally::of(seeds, |seed| run(Design::Record, seed));
    let said = tally.say(&format!("moves T8, part {part}"));
    eprintln!("{said}");
    assert!(tally.red.is_empty(), "{said}");
    for rows in ["rows recorded", "rows acknowledged"] {
        assert_eq!(tally.counts[rows], 250 * ACTS, "{rows}\n{said}");
    }
}

#[test]
fn t8_rows_equal_acknowledgements_0() {
    rows_equal_acknowledgements(0);
}

#[test]
fn t8_rows_equal_acknowledgements_1() {
    rows_equal_acknowledgements(1);
}

#[test]
fn t8_rows_equal_acknowledgements_2() {
    rows_equal_acknowledgements(2);
}

#[test]
fn t8_rows_equal_acknowledgements_3() {
    rows_equal_acknowledgements(3);
}

#[test]
fn the_same_seed_is_the_same_run() {
    for seed in [8, 11] {
        let [one, two] = [0, 1].map(|_| run(Design::Record, seed).digest);
        assert_eq!(one, two, "seed {seed}");
    }
}

#[test]
#[ignore = "the sweep: SIM_SEEDS=<n> cargo test -p meridian-sim -- --ignored"]
fn sweep() {
    let tally = Tally::of(world::sweep(), |seed| run(Design::Record, seed));
    let said = tally.say("moves by the record");
    eprintln!("{said}");
    assert!(tally.red.is_empty(), "{said}");
}
