//! "Not the owner" (M5 5.1 to 5.5 and 8, on M2 3.3, 3.4, 4.1 and 5): a
//! request reaches the item's owner, and a member that does not own it
//! answers so.
//!
//! Read from meridian-design main at f8ac642a (design#97),
//! `spec/identity-and-routing.md` (M5): 3.4 (a store takes the sender from
//! the subject's sender segment; the envelope and the reply subject must
//! agree), 5.1 (an asker's map, listed and followed on the tail, corrected
//! from a refusal's facts only upward by token), 5.3 (the member's check
//! before any work, and the facts a refusal carries; a routed token above
//! the member's own reads the record's row once, as ruled 2026-12-26: a row
//! naming the member is learnt, and served by), 5.4 (one re-route; a
//! lower named token changes nothing and the map is read unless the
//! answer's map position is below the asker's; "no responders" held at the
//! asker and re-asked until the deadline; no answer is "not known"), 5.5
//! (the failover table, its row for the takeover window included; a frozen
//! member still subscribed) and 8 (R1 as amended on 2026-12-08, R2, R4,
//! R6). And `spec/ownership-is-one-record.md` (M2): 3.3 (the head's
//! compare; the held-state check), 3.4 (a writer refused by a higher token
//! for its own seat steps down), 4.1 (the seat's compare-and-set, then the
//! raise and read in a separate transaction; E2) and 5 (rule 1, the
//! watermark carries its token; rule 2, a read compares the head with the
//! routed token; rule 5 as replaced on 2026-12-08, a held copy).
//!
//! The world: writer groups 0 (`a0`, standby `b0`) and 1 (`a1`), three
//! items in one store database; two askers whose maps lag, with a tail
//! that loses changes; one hostile asker that sets its envelope's sender
//! and reply subject as it likes, publishing only under its own sender
//! segment (the broker's rule, taken as given). Members keep held copies
//! (M2 5 rule 5) and views of the record that lag. Each seed draws a move
//! of item 1 to group 1 and a fault of `a0`: frozen and still subscribed
//! (A12), or cut off from the control database, its Lease lying (M2 7.4),
//! for a span or to the end. Either way `b0` takes the seat, and its raise
//! commits up to 300 ms after its compare-and-set, so the deposed writer,
//! live, answers under its old token in the window between (M5 5.5's row).
//!
//! Checked on every history:
//! - R1 `non-owner-answered`: an answer that touched the head comes from a
//!   member holding the token the head had admitted, judged at the head in
//!   its order of admission (a write at its commit, a read in its
//!   snapshot), and the record named that member for that token; an answer
//!   from a held copy is a follower's: a read, on a token the record named
//!   for the item;
//! - R1 `behind-read-after`: no answer is behind the read's `read_after`;
//! - R1 `passed-on`: no member publishes a request (the broker's record of
//!   who published);
//! - I2 `token-not-answered`: a member presents only a token the record
//!   answered to it;
//! - `held-past-bound` (rule 5's bound; DL 2026-12-11, P-7 (b)): no
//!   held-copy answer one lease duration or more after the item's raise. A
//!   member answers from memory only while its store confirmed its seat's
//!   token inside that time, by a commit or a read of the seat's head; past
//!   it, one head read confirms, or drops the seat's copies;
//! - `held-after-drop`: no held-copy answer after any of rule 5's four drop
//!   signals reached the member (a refused commit on its seat, the Lease
//!   showing another holder, the feed showing the seat taken, a request
//!   routed above its token);
//! - `fold-missing-commit` (E2, as M5 8's R4 needs it): every answer under
//!   a token includes every commit admitted under an older one, the old
//!   writer's window commits among them;
//! - `facts-above-record`: no refusal names a token above the record's;
//! - `map-downward`, `map-above-record` (M5 5.1): an asker's entry never
//!   falls, and never passes the record;
//! - R2 `forged-sender`: every row's sender is the credential that
//!   published its request;
//! - R6 `rerouted-twice`, at the broker: at most one publish of a request
//!   after an ownership refusal was relayed for it, none after its
//!   deadline; R4 `ended-late`: every request ends by its deadline;
//! - `settled-unanswered` (M5 5.3 "never ... unanswered"; R4): a request for
//!   an item whose owner is subscribed alone, not frozen, unchanged with
//!   its head for 250 ms, sent with a current map and with no answer lost,
//!   ends answered.
//!
//! Paths counted and asserted above 0 in the fast tier: row 6 (a routed
//! token above the member's) and the record's row it then learns, "no
//! responders", a woken member acting on a
//! stale view, the deposed writer's window commits, each of the four drop
//! signals, the lower-token row of 5.4, map gaps and lagging map reads, the
//! hostile asker's refusals, the head read past the bound and the drop it
//! gives, and a deposed writer's answers from memory inside the bound by its
//! cut-off route. A deposed writer that none of rule 5's signals has reached
//! answers latest reads from memory, stamped with its old token, to callers
//! whose `read_after` is not ahead of it, until a signal tells it or the
//! bound ends (M2 6.3). Those answers are counted by route (cut off, woken,
//! other: a cut-off just ended, before its next feed read), and red at the
//! bound. The woken route is empty: a freeze drawn outlasts the bound, which
//! counts through it (one directed seed, which none of the 32 takes).
//!
//! Planted variants, each red on its own check:
//! - `UncheckedOwn` (M5 8's first: skips the member's check, presents only
//!   a token it holds, answers the store's refusal): R1, by reads routed
//!   with the current token reaching the deposed writer;
//! - `BorrowedToken` (the variant shipped before: presents the token its
//!   view gives the item's owner): I2;
//! - `NoRoutedCompare` (row 6 removed): R1;
//! - `LearnsRouted` (takes the routed token as its own, the record's row
//!   not read): I2;
//! - `Forward` (`f2`'s `Today`: a member with no token passes the request
//!   to the group its view names) and `SenderEpoch` (the same, with the
//!   owner refusing a stale sender's epoch): R1 `passed-on`;
//! - `EnvelopeSender` and `ReplySender` (a store that reads the sender from
//!   the envelope, or the reply subject): R2;
//! - `AlwaysRefuse`: `settled-unanswered`;
//! - `DownwardMap` (takes a refusal's owner whatever its token):
//!   `map-downward`; `InflatedFacts` (names a token above its view's):
//!   `facts-above-record`;
//! - `TwoReroutes` (the re-route published twice): R6 at the broker;
//! - `HeldAhead` (a held copy answers a read whose `read_after` is ahead of
//!   it): `behind-read-after`; `KeepsHeldCopy` (keeps its seat and copy
//!   after a refused commit), `KeepsCopyOnLease` (the same after the Lease
//!   shows another holder) and `KeepsCopyRoutedAbove` (keeps its copy after
//!   a request routed above its token): `held-after-drop`, each by its own
//!   signal. The fourth signal, the feed showing the seat taken, has no
//!   variant: the feed replaces the member's view, so its view no longer
//!   gives it the seat's token and no held copy can answer; that signal's
//!   cut-off is implied by the view, and cannot fail in this model;
//! - `StaleFold` (the new owner's copy is the one its compare-and-set saw,
//!   with no read at the raise and no held-state check):
//!   `fold-missing-commit`;
//! - `PastBound` (a held copy answers from memory whatever the bound says):
//!   `held-past-bound`, by the woken and the cut-off route.
//!
//! Left out, each with its home:
//! - E1 to E5 in full, the lazy raise and more than one database: the
//!   `ownership` model, v32.1 (M2 7). Here one database, and "the new owner
//!   subscribes only after its raise" (5.5's "cannot happen" row) is
//!   assumed, not checked.
//! - A move's stepped let-go, switch and open, 5.3's let-go and hold rows,
//!   5.5's move table, and M5 8's three variants placed there: `moves`,
//!   v32.3. Here the switch raises the head at once, the source's held
//!   copies go at the switch, and the head answers the let-go token "not
//!   the owner", naming the target.
//! - R3 and R5 (`noreplay`), R7 (`noreplay`, `timeline`); the broker's
//!   restart; a split lake write and its assembled answer; the grant step
//!   (every asker may ask for every item); shapes and accounts (no shape
//!   number in the facts, no stale-shape row); readers, so 5.4's
//!   equal-token row is unreachable (a token names its group).
//! - A frozen member answers, on waking, what it held; those answers reach
//!   their askers only if the deadline has not passed (M5 5.5 A12 as
//!   amended by the decision of 2026-12-08, the design text to follow). "No
//!   responders" is re-asked at a fixed interval, not also on a map change.
//! - A confirmation's reply delayed past a raise: a store access here is one
//!   instant, so the window's start at the statement's send is the product's
//!   own tests' (`meridian_changes::held`). One store database, so one bound
//!   per seat.
//!
//! The parts: this file holds the world, the broker, the store and a
//! member's handling of a request; `checks` every check; `hosts` the hosts,
//! the world a seed draws and one run; `tests` the tests.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use crate::record::{Assignment, Record, Store, Token};
use crate::world::{self, now, Draw, Outcome, Tally};

mod checks;
mod hosts;
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Design {
    /// M5 as written: the member's check, then the work.
    Record,
    /// Planted: no check; presents only a token it holds.
    UncheckedOwn,
    /// Planted: no check; presents the owner's token from its view.
    BorrowedToken,
    /// Planted: 5.3's row 6 removed.
    NoRoutedCompare,
    /// Planted: a member with no token passes the request on.
    Forward,
    /// Planted: passes it on with its seat epoch; a stale one is refused.
    SenderEpoch,
    /// Planted: the store takes the sender from the envelope.
    EnvelopeSender,
    /// Planted: the store takes the sender from the reply subject.
    ReplySender,
    /// Planted: every member answers "not the owner".
    AlwaysRefuse,
    /// Planted: the asker takes a refusal's owner whatever its token.
    DownwardMap,
    /// Planted: a refusal names a token above the member's view.
    InflatedFacts,
    /// Planted: the re-route published twice.
    TwoReroutes,
    /// Planted: a held copy answers a read ahead of it.
    HeldAhead,
    /// Planted: a refused commit leaves the seat and its held copies.
    KeepsHeldCopy,
    /// Planted: the Lease showing another holder leaves them too.
    KeepsCopyOnLease,
    /// Planted: a request routed above its token gives the member that
    /// token, the record's row not read.
    LearnsRouted,
    /// Planted: a request routed above its token leaves its held copy.
    KeepsCopyRoutedAbove,
    /// Planted: the new owner folds from its compare-and-set, not its raise.
    StaleFold,
    /// Planted: a held copy answers from memory whatever the bound says.
    PastBound,
}

const DESIGNS: [Design; 18] = [
    Design::Record,
    Design::UncheckedOwn,
    Design::BorrowedToken,
    Design::NoRoutedCompare,
    Design::Forward,
    Design::SenderEpoch,
    Design::EnvelopeSender,
    Design::ReplySender,
    Design::AlwaysRefuse,
    Design::DownwardMap,
    Design::InflatedFacts,
    Design::TwoReroutes,
    Design::HeldAhead,
    Design::KeepsHeldCopy,
    Design::KeepsCopyOnLease,
    Design::KeepsCopyRoutedAbove,
    Design::StaleFold,
    Design::PastBound,
];

const MEMBERS: [&str; 3] = ["a0", "b0", "a1"];
const ASKERS: [&str; 2] = ["s1", "s2"];
const HOSTILE: &str = "h";
const ITEMS: [usize; 3] = [0, 0, 1];
const DEADLINE: Duration = Duration::from_millis(1_500);
const REASK: Duration = Duration::from_millis(50);
const SETTLED: Duration = Duration::from_millis(250);
const RUN: Duration = Duration::from_secs(4);
/// The held copy's bound, one lease duration (M2 5 rule 5): the longest a
/// drawn Lease takes to lapse.
const BOUND: Duration = Duration::from_millis(250);

/// A watermark: the token, then the head's sequence (M2 5 rule 1).
type Mark = (Token, u64);

/// What a refusal carries (M5 5.3): the token held, the owner where known,
/// and the map position the member answered from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Facts {
    held: Option<Token>,
    owner: Option<(usize, Token)>,
    position: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Said {
    Served(Mark),
    NotTheOwner(Facts),
    /// `UNAVAILABLE`, "fenced:": its commit refused by a higher token.
    Fenced(Facts),
    NoResponders,
    /// `PERMISSION_DENIED` at the sender step (M5 3.4).
    Denied,
}

#[derive(Clone, Copy, Debug)]
struct Ask {
    asker: &'static str,
    id: u64,
    attempt: u32,
    item: usize,
    write: bool,
    routed: Token,
    read_after: Option<Mark>,
    deadline: Duration,
    /// As the publisher set them.
    envelope: &'static str,
    reply: &'static str,
    /// The credential that published: set by the broker.
    by: &'static str,
    /// `SenderEpoch`'s pass-on: the sender's group and seat epoch.
    epoch: Option<(usize, u64)>,
}

type Key = (&'static str, u64, u32);

impl Ask {
    fn key(&self) -> Key {
        (self.asker, self.id, self.attempt)
    }
}

#[derive(Debug, Hash)]
enum Ev {
    Took,
    Raised,
    Moved(Token),
    SteppedDown(&'static str),
    Published(&'static str, u64, u32, &'static str, usize),
    Answered(&'static str, u64, u32, usize, &'static str, Said),
    Ended(&'static str, u64, &'static str),
}

enum Flight {
    Request(Ask, usize),
    Answer(Ask, Said),
    /// One change on the record's tail: its position and entries.
    Tail(&'static str, u64, Vec<(usize, usize, Token)>),
    /// A commit's change event, heard by an asker's session.
    Heard(&'static str, usize, Mark),
}

/// The broker's record of one request: each publish and each answer it
/// relayed.
enum Logged {
    Published {
        by_asker: bool,
        attempt: u32,
        late: bool,
    },
    Relayed {
        attempt: u32,
        ownership: bool,
    },
}

/// A store access, as the store saw it.
#[derive(Clone, Copy)]
struct Access {
    write: bool,
    /// The token the member presented (a write) or held (a read).
    own: Option<Token>,
    head: Token,
    admitted: bool,
}

/// A row the store admitted.
struct Row {
    item: usize,
    by: &'static str,
    sender: &'static str,
}

enum Refused {
    Higher,
    /// The head let go at a move: the target's group and token.
    LetGo(usize, Token),
}

struct Member {
    /// The seat it believes it holds: it is subscribed to that group.
    group: Option<usize>,
    /// Its copy of the record, and the feed position it is as of.
    view: Record,
    position: u64,
    /// Held copies (M2 5 rule 5), per item.
    held: BTreeMap<usize, Mark>,
    /// When the store last confirmed its seat's token: a commit admitted, or
    /// the seat's head read. It counts through a freeze.
    confirmed: Duration,
    frozen: (Duration, Duration),
    /// Cut off from the control database: its feed, and its Lease.
    cut: (Duration, Duration),
    lease_cut: (Duration, Duration),
    thawing: bool,
    /// Woken from a freeze, its Lease and its feed not read since.
    unread: bool,
    poll_every: Duration,
    next_poll: Duration,
    refresh_every: Duration,
    next_refresh: Duration,
    lease_every: Duration,
    next_lease: Duration,
    inbox: Vec<Ask>,
}

impl Member {
    fn within(span: (Duration, Duration), at: Duration) -> bool {
        at >= span.0 && at < span.1
    }

    /// The token it holds for `item`, by its view.
    fn holds(&self, name: &str, item: usize) -> Option<Token> {
        let group = self.group?;
        (self.view.assignments[item].group == group && self.view.seats[group].holder == Some(name))
            .then(|| self.view.token(item))
    }
}

struct Map {
    entries: Vec<(usize, Token)>,
    position: u64,
}

struct World {
    design: Design,
    draw: Draw,
    record: Record,
    position: u64,
    history: Vec<(Duration, u64, Record)>,
    /// The record's answers: (item, token, holder).
    named: BTreeSet<(usize, Token, &'static str)>,
    /// When each item's token or head last changed.
    changed: Vec<Duration>,
    store: Store,
    seqs: Vec<u64>,
    /// Per item, per token, the highest sequence admitted under it.
    admitted: Vec<BTreeMap<Token, u64>>,
    let_go: BTreeMap<usize, (Token, usize, Token)>,
    /// Each item's raises: the token, and when it was admitted.
    raises: BTreeMap<usize, Vec<(Token, Duration)>>,
    /// Each seat's head in the store: the epoch last raised there.
    seat_heads: [u64; 2],
    rows: Vec<Row>,
    accesses: BTreeMap<(Key, &'static str), Access>,
    members: BTreeMap<&'static str, Member>,
    maps: BTreeMap<&'static str, Map>,
    prev_maps: BTreeMap<&'static str, Vec<(usize, Token)>>,
    /// Each session's watermark per item.
    marks: BTreeMap<(&'static str, usize), Mark>,
    /// What `b0`'s compare-and-set saw of each head: `StaleFold`'s copy.
    cas_marks: BTreeMap<usize, u64>,
    answers: BTreeMap<Key, Said>,
    flight: Vec<(Duration, Flight)>,
    log: BTreeMap<(&'static str, u64), Vec<Logged>>,
    lost: BTreeSet<(&'static str, u64)>,
    /// Since when, and by which signal, a drop signal cut each member's
    /// held copy of an item.
    dropped: BTreeMap<(&'static str, usize), (Duration, &'static str)>,
    /// Requests sent to a settled owner: (owner, group, first publish).
    settled: BTreeMap<(&'static str, u64), (&'static str, usize, Duration)>,
    broken: Vec<String>,
    events: Vec<(Duration, Ev)>,
    counts: BTreeMap<&'static str, u64>,
    next_id: u64,
    /// The askers subscribed to the store's change events.
    hears: Vec<&'static str>,
    /// A quiet seed: one write in sixteen, the tail 300 to 1,000 ms late,
    /// the list read every 300 to 3,000 ms from a feed up to 1,000 ms
    /// behind.
    quiet: bool,
}

type Shared = Rc<RefCell<World>>;

impl World {
    fn member(&mut self, name: &'static str) -> &mut Member {
        self.members.get_mut(name).expect("a member of the model")
    }

    fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    fn event(&mut self, ev: Ev) {
        self.events.push((now(), ev));
    }

    fn subscribers(&self, group: usize) -> Vec<&'static str> {
        self.members
            .iter()
            .filter(|(_, m)| m.group == Some(group))
            .map(|(n, _)| *n)
            .collect()
    }

    fn entries(record: &Record) -> Vec<(usize, Token)> {
        (0..ITEMS.len())
            .map(|i| (record.assignments[i].group, record.token(i)))
            .collect()
    }

    /// A change of the record: a feed position, its answers kept, and the
    /// tail published (each asker loses one change in eight: a gap).
    fn changed(&mut self, items: &[usize]) {
        self.position += 1;
        let at = now();
        self.history.push((at, self.position, self.record.clone()));
        let mut entries = Vec::new();
        for &item in items {
            self.changed[item] = at;
            entries.push((
                item,
                self.record.assignments[item].group,
                self.record.token(item),
            ));
        }
        for item in 0..ITEMS.len() {
            if let Some(owner) = self.record.owner(item) {
                self.named.insert((item, self.record.token(item), owner));
            }
        }
        for asker in ASKERS {
            if self.draw.chance(1, 8) {
                continue;
            }
            let lag = if self.quiet {
                self.draw.ms(300, 1_000)
            } else {
                self.draw.ms(1, 30)
            };
            let tail = Flight::Tail(asker, self.position, entries.clone());
            self.flight.push((now() + lag, tail));
        }
    }

    /// An asker's list read, answered by a member whose feed may lag (up
    /// to 100 ms, or 1,000 on a quiet seed); applied only upward by token.
    fn read_map(&mut self, asker: &'static str) {
        let lag = self.draw.ms(0, if self.quiet { 1_000 } else { 100 });
        let at = now().saturating_sub(lag);
        let (position, list) = self
            .history
            .iter()
            .rev()
            .find(|(when, _, _)| *when <= at)
            .map(|(_, p, r)| (*p, Self::entries(r)))
            .expect("the record's first state");
        if position < self.position {
            self.count("lagging map reads");
        }
        let map = self.maps.get_mut(asker).expect("an asker");
        for (entry, new) in map.entries.iter_mut().zip(list) {
            if new.1 > entry.1 {
                *entry = new;
            }
        }
        map.position = map.position.max(position);
    }

    /// One change from the tail: the next position applied, a gap read
    /// again from the list (never inferred).
    fn tail(&mut self, asker: &'static str, position: u64, entries: Vec<(usize, usize, Token)>) {
        let had = self.maps[asker].position;
        if position <= had {
            return;
        }
        if position > had + 1 {
            self.count("map gaps");
            return self.read_map(asker);
        }
        let map = self.maps.get_mut(asker).expect("an asker");
        for (item, group, token) in entries {
            if token > map.entries[item].1 {
                map.entries[item] = (group, token);
            }
        }
        map.position = position;
    }

    /// A request published by `from`, which the broker binds as its sender.
    fn publish(&mut self, from: &'static str, mut ask: Ask, group: usize) {
        ask.by = from;
        if MEMBERS.contains(&from) {
            self.broken.push(format!(
                "passed-on: {from} published {}'s request {} (item {}) to group {group}",
                ask.asker, ask.id, ask.item
            ));
        }
        let logged = Logged::Published {
            by_asker: from == ask.asker,
            attempt: ask.attempt,
            late: now() > ask.deadline,
        };
        self.log
            .entry((ask.asker, ask.id))
            .or_default()
            .push(logged);
        self.event(Ev::Published(ask.asker, ask.id, ask.attempt, from, group));
        let at = now() + self.draw.ms(1, 20);
        self.flight.push((at, Flight::Request(ask, group)));
    }

    /// A member's answer; the broker loses one in twenty.
    fn answer(&mut self, from: &'static str, ask: Ask, said: Said) {
        self.event(Ev::Answered(
            ask.asker,
            ask.id,
            ask.attempt,
            ask.item,
            from,
            said,
        ));
        if self.draw.chance(1, 20) {
            self.lost.insert((ask.asker, ask.id));
            return;
        }
        let at = now() + self.draw.ms(1, 20);
        self.flight.push((at, Flight::Answer(ask, said)));
    }

    fn relay(&mut self, ask: Ask, said: Said) {
        let ownership = matches!(said, Said::NotTheOwner(_) | Said::Fenced(_));
        if let Some(log) = self.log.get_mut(&(ask.asker, ask.id)) {
            log.push(Logged::Relayed {
                attempt: ask.attempt,
                ownership,
            });
        }
        self.answers.insert((ask.reply, ask.id, ask.attempt), said);
    }

    /// The broker: a request to one subscribed member of its group, else
    /// "no responders"; answers relayed; the tail.
    fn deliver(&mut self) {
        self.check_maps();
        let at = now();
        let (due, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.flight)
            .into_iter()
            .partition(|f| f.0 <= at);
        self.flight = kept;
        for (_, flight) in due {
            match flight {
                Flight::Request(ask, group) => {
                    let serving = self.subscribers(group);
                    if serving.is_empty() {
                        self.count("no responders");
                        let back = Flight::Answer(ask, Said::NoResponders);
                        self.flight.push((now() + Duration::from_millis(1), back));
                    } else {
                        let i = self.draw.below(serving.len() as u64) as usize;
                        self.member(serving[i]).inbox.push(ask);
                    }
                }
                Flight::Answer(ask, said) => self.relay(ask, said),
                Flight::Tail(asker, position, entries) => self.tail(asker, position, entries),
                Flight::Heard(asker, item, mark) => {
                    let seen = self.marks.entry((asker, item)).or_insert(mark);
                    *seen = (*seen).max(mark);
                }
            }
        }
    }

    /// Whether the planted variant keeps its held copies (and its seat)
    /// when `signal` reaches it.
    fn keeps(&self, signal: &str) -> bool {
        match self.design {
            Design::KeepsHeldCopy => signal == "dropped on a refused commit",
            Design::KeepsCopyOnLease => signal == "dropped on the Lease",
            Design::KeepsCopyRoutedAbove => signal == "dropped on a routed token above",
            _ => false,
        }
    }

    /// A drop signal reached `name` for `items`: their held copies are cut
    /// off from then (M2 5 rule 5).
    fn drop_held(&mut self, name: &'static str, items: &[usize], signal: &'static str) {
        let mut had = false;
        for &item in items {
            self.dropped.insert((name, item), (now(), signal));
            had |= self.members[name].held.contains_key(&item);
        }
        if had {
            self.count(signal);
        }
        if self.keeps(signal) {
            return;
        }
        for item in items {
            self.member(name).held.remove(item);
        }
    }

    /// Off its seat: unsubscribed, the seat's held copies dropped (M2 3.4;
    /// A13's drain: what is in its inbox is answered by the tokens it now
    /// holds).
    fn step_down(&mut self, name: &'static str, signal: &'static str) {
        let Some(group) = self.members[name].group else {
            return;
        };
        let view = &self.members[name].view;
        let items: Vec<usize> = (0..ITEMS.len())
            .filter(|i| view.assignments[*i].group == group)
            .collect();
        self.drop_held(name, &items, signal);
        if self.keeps(signal) {
            return;
        }
        self.member(name).group = None;
        self.event(Ev::SteppedDown(name));
    }

    /// The member's feed: its view as the record is now, unless it is cut
    /// off. A seat shown taken is a step-down.
    fn refresh(&mut self, name: &'static str) {
        if Member::within(self.members[name].cut, now()) {
            return;
        }
        let (view, position) = (self.record.clone(), self.position);
        let member = self.member(name);
        member.unread = false;
        member.view = view;
        member.position = position;
        if let Some(group) = member.group {
            if member.view.seats[group].holder != Some(name) {
                self.step_down(name, "dropped on the feed");
            }
        }
    }

    /// The Lease's renewal: silent while cut off (it lies); else showing
    /// another holder is a step-down.
    fn renew(&mut self, name: &'static str) {
        if Member::within(self.members[name].lease_cut, now()) {
            return;
        }
        self.member(name).unread = false;
        if let Some(group) = self.members[name].group {
            if self.record.seats[group].holder != Some(name) {
                self.step_down(name, "dropped on the Lease");
            }
        }
    }

    /// A commit in the store under `token`, with the sender the handler
    /// ran with as the row's provenance (M2 3.3).
    fn commit(
        &mut self,
        name: &'static str,
        ask: Ask,
        token: Token,
        sender: &'static str,
    ) -> Result<Mark, Refused> {
        let item = ask.item;
        let result = match self.let_go.get(&item) {
            Some((gone, group, target)) if *gone == token => Err(Refused::LetGo(*group, *target)),
            _ => match self.store.commit(item, token) {
                Ok(()) => {
                    self.seqs[item] += 1;
                    let seq = self.seqs[item];
                    let top = self.admitted[item].entry(token).or_default();
                    *top = (*top).max(seq);
                    self.rows.push(Row {
                        item,
                        by: ask.by,
                        sender,
                    });
                    if token < self.record.token(item) {
                        self.count("window commits");
                    }
                    self.heard(item, (token, seq));
                    Ok((token, seq))
                }
                Err(_) => Err(Refused::Higher),
            },
        };
        let access = Access {
            write: true,
            own: Some(token),
            head: self.store.heads[&item],
            admitted: result.is_ok(),
        };
        self.accesses.insert((ask.key(), name), access);
        result
    }

    /// A read in one snapshot (M2 5 rules 2 to 4): served only if the head
    /// carries the routed token.
    fn read(&mut self, name: &'static str, ask: Ask, own: Option<Token>) -> Result<Mark, Refused> {
        let item = ask.item;
        let head = self.store.heads[&item];
        let result = match self.let_go.get(&item) {
            Some((gone, group, target)) if *gone == ask.routed => {
                Err(Refused::LetGo(*group, *target))
            }
            _ if head == ask.routed => Ok((head, self.seqs[item])),
            _ => Err(Refused::Higher),
        };
        let access = Access {
            write: false,
            own,
            head,
            admitted: result.is_ok(),
        };
        self.accesses.insert((ask.key(), name), access);
        result
    }

    /// A change event of the store, to the askers subscribed to them: a
    /// session that has heard it reads after it (the spec:487-496).
    fn heard(&mut self, item: usize, mark: Mark) {
        for asker in self.hears.clone() {
            let at = now() + self.draw.ms(1, 30);
            self.flight.push((at, Flight::Heard(asker, item, mark)));
        }
    }

    /// After an admitted commit, the member's held copy: the held-state
    /// check folds what the head admitted (M2 3.3).
    fn fold(&mut self, name: &'static str, item: usize, mark: Mark) {
        let stale = self.design == Design::StaleFold;
        let member = self.member(name);
        member.confirmed = now();
        match member.held.get_mut(&item) {
            Some(copy) if stale => *copy = (mark.0, copy.1 + 1),
            _ => {
                member.held.insert(item, mark);
            }
        }
        self.dropped.remove(&(name, item));
    }

    /// The held copy's bound (M2 5 rule 5), the last step before an answer
    /// from memory: the store confirmed the seat's token less than [`BOUND`]
    /// ago, or one read of the seat's head does now. A higher head drops the
    /// seat's copies, and the read goes to the record.
    fn confirms(&mut self, name: &'static str) -> bool {
        let member = &self.members[name];
        if self.design == Design::PastBound || now() - member.confirmed < BOUND {
            return true;
        }
        let Some(group) = member.group else {
            return false;
        };
        let (woken, epoch) = (member.unread, member.view.seats[group].epoch);
        self.count("head read past the bound");
        if self.seat_heads[group] == epoch {
            self.member(name).confirmed = now();
            return true;
        }
        if woken {
            self.count("dropped on the seat's head, woken");
        }
        let items: Vec<usize> = self.members[name].held.keys().copied().collect();
        self.drop_held(name, &items, "dropped on the seat's head");
        false
    }

    /// The let-go's answer names the target: the member's view of the item.
    fn let_go_seen(&mut self, name: &'static str, item: usize, group: usize, target: Token) {
        let member = self.member(name);
        member.held.remove(&item);
        member.view.assignments[item] = Assignment {
            group,
            epoch: target.epoch,
        };
    }

    /// What a refusal of `name`'s says of `item`, by its view.
    fn facts(&self, name: &'static str, item: usize) -> Facts {
        let member = &self.members[name];
        let view = &member.view;
        let mut token = view.token(item);
        if self.design == Design::InflatedFacts {
            token.epoch += 1;
        }
        Facts {
            held: member.holds(name, item),
            owner: view
                .owner(item)
                .map(|_| (view.assignments[item].group, token)),
            position: member.position,
        }
    }

    /// A routed token above the member's own: the record's row read once. A
    /// row naming this member at that token or above is learnt; under any
    /// other, or one not read (cut off), it does not own the item.
    fn learn(&mut self, name: &'static str, ask: &Ask) -> Option<Token> {
        if self.design == Design::LearnsRouted {
            return Some(ask.routed);
        }
        self.refresh(name);
        let token = self.members[name].holds(name, ask.item)?;
        if token < ask.routed {
            return None;
        }
        self.count("learnt from the record");
        Some(token)
    }

    /// The member's handling of one request: an answer, or none if it
    /// passed it on.
    fn serve(&mut self, name: &'static str, ask: Ask) -> Option<Said> {
        let design = self.design;
        let item = ask.item;
        let relayed = MEMBERS.contains(&ask.by);
        // The sender step (M5 3.4). A member's own publish is a component's.
        let sender = match design {
            Design::EnvelopeSender => ask.envelope,
            Design::ReplySender => ask.reply,
            _ if relayed => ask.envelope,
            _ => {
                if ask.envelope != ask.by || ask.reply != ask.by {
                    self.count("sender refused");
                    return Some(Said::Denied);
                }
                ask.by
            }
        };
        let mut facts = self.facts(name, item);
        let mut held = facts.held;
        let view = &self.members[name].view;
        let (view_token, seat_epochs) =
            (view.token(item), [view.seats[0].epoch, view.seats[1].epoch]);
        let unnamed = Facts {
            owner: None,
            ..facts
        };
        if design == Design::AlwaysRefuse {
            return Some(Said::NotTheOwner(unnamed));
        }
        if let (Design::SenderEpoch, Some((group, epoch))) = (design, ask.epoch) {
            if self.record.seats[group].epoch != epoch {
                self.count("stale sender epoch refused");
                return Some(Said::NotTheOwner(unnamed));
            }
        }
        // The member's check (M5 5.3), before any work.
        if !matches!(design, Design::UncheckedOwn | Design::BorrowedToken) {
            if held.is_none() {
                if matches!(design, Design::Forward | Design::SenderEpoch) && !relayed {
                    if let Some((group, _)) = facts.owner {
                        let mine = usize::from(name == "a1");
                        let mut on = ask;
                        on.epoch = Some((mine, seat_epochs[mine]));
                        self.publish(name, on, group);
                        return None;
                    }
                }
            }
            if ask.routed > held.unwrap_or(view_token) && design != Design::NoRoutedCompare {
                self.count("a routed token above its own");
                let had = held.is_some();
                if had {
                    self.drop_held(name, &[item], "dropped on a routed token above");
                }
                held = self.learn(name, &ask);
                if had && held.is_none() {
                    return Some(Said::NotTheOwner(unnamed));
                }
                facts = self.facts(name, item);
            }
            if held.is_none() {
                return Some(Said::NotTheOwner(facts));
            }
        }
        if ask.write {
            let token = match design {
                Design::UncheckedOwn => held.unwrap_or_default(),
                Design::BorrowedToken => held.unwrap_or(view_token),
                _ => held.expect("checked: it holds the item"),
            };
            return Some(match self.commit(name, ask, token, sender) {
                Ok(mark) => {
                    self.fold(name, item, mark);
                    Said::Served(mark)
                }
                Err(Refused::LetGo(group, target)) => {
                    self.let_go_seen(name, item, group, target);
                    Said::NotTheOwner(Facts {
                        owner: Some((group, target)),
                        ..facts
                    })
                }
                Err(Refused::Higher) => {
                    self.step_down(name, "dropped on a refused commit");
                    self.refresh(name);
                    let member = &self.members[name];
                    let view = &member.view;
                    Said::Fenced(Facts {
                        held,
                        owner: view
                            .owner(item)
                            .filter(|owner| *owner != name)
                            .map(|_| (view.assignments[item].group, view.token(item))),
                        position: member.position,
                    })
                }
            });
        }
        // A held copy (M2 5 rule 5): only at the routed token, and only for
        // a read not ahead of it.
        if let Some(copy) = self.members[name].held.get(&item).copied() {
            let behind = ask.read_after.is_some_and(|after| after > copy);
            if held == Some(ask.routed)
                && copy.0 == ask.routed
                && (!behind || design == Design::HeldAhead)
                && self.confirms(name)
            {
                self.count("held answers");
                return Some(Said::Served(copy));
            }
        }
        Some(match self.read(name, ask, held) {
            Ok(mark) => Said::Served(mark),
            Err(Refused::LetGo(group, target)) => {
                self.let_go_seen(name, item, group, target);
                Said::NotTheOwner(Facts {
                    owner: Some((group, target)),
                    ..facts
                })
            }
            Err(Refused::Higher) => Said::NotTheOwner(unnamed),
        })
    }
}
