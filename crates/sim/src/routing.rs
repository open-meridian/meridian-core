//! "Not the owner" (M5 5.1 to 5.5 and 8, on M2 3.3, 3.4, 4.1 and 5): a
//! request reaches the item's owner, and a member that does not own it
//! answers so.
//!
//! Read from meridian-design main at f8ac642a (design#97),
//! `spec/identity-and-routing.md` (M5): 3.4 (a store takes the sender from
//! the subject's sender segment; the envelope and the reply subject must
//! agree), 5.1 (an asker's map, listed and followed on the tail, corrected
//! from a refusal's facts only upward by token), 5.3 (the member's check
//! before any work, and the facts a refusal carries), 5.4 (one re-route; a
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
//! token above the member's), "no responders", a woken member acting on a
//! stale view, the deposed writer's window commits, each of the four drop
//! signals, the lower-token row of 5.4, map gaps and lagging map reads, the
//! hostile asker's refusals, and the known gap's answers: a deposed writer,
//! cut off and not yet written to, answering from its held copy after the
//! raise to a session not ahead of it (M2 6.3). Those are counted, not red.
//!
//! Planted variants, each red on its own check:
//! - `UncheckedOwn` (M5 8's first: skips the member's check, presents only
//!   a token it holds, answers the store's refusal): R1, by reads routed
//!   with the current token reaching the deposed writer;
//! - `BorrowedToken` (the variant shipped before: presents the token its
//!   view gives the item's owner): I2;
//! - `NoRoutedCompare` (row 6 removed): R1;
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
//!   `fold-missing-commit`.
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
//!   their askers only if the deadline has not passed (5.5). "No
//!   responders" is re-asked at a fixed interval, not also on a map change.
//! - The held copy's bound by the store's head (DL 2026-12-08, C): open for
//!   v32; here the known gap stays open, and is counted.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use crate::record::{Assignment, Record, Store, Token};
use crate::world::{self, now, Draw, Outcome, Tally};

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
    /// Planted: a request routed above its token leaves its held copy.
    KeepsCopyRoutedAbove,
    /// Planted: the new owner folds from its compare-and-set, not its raise.
    StaleFold,
}

const DESIGNS: [Design; 17] = [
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
];

const MEMBERS: [&str; 3] = ["a0", "b0", "a1"];
const ASKERS: [&str; 2] = ["s1", "s2"];
const HOSTILE: &str = "h";
const ITEMS: [usize; 3] = [0, 0, 1];
const DEADLINE: Duration = Duration::from_millis(1_500);
const REASK: Duration = Duration::from_millis(50);
const SETTLED: Duration = Duration::from_millis(250);
const RUN: Duration = Duration::from_secs(4);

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
    frozen: (Duration, Duration),
    /// Cut off from the control database: its feed, and its Lease.
    cut: (Duration, Duration),
    lease_cut: (Duration, Duration),
    thawing: bool,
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

    /// M5 5.1, checked on every tick: each entry only upward, never above
    /// the record.
    fn check_maps(&mut self) {
        for asker in ASKERS {
            let map = self.maps[asker].entries.clone();
            if let Some(prev) = self.prev_maps.get(asker) {
                for (item, (was, is)) in prev.iter().zip(&map).enumerate() {
                    if is.1 < was.1 {
                        self.broken.push(format!(
                            "map-downward: {asker}'s entry for item {item} fell from {} to {}",
                            was.1, is.1
                        ));
                    }
                }
            }
            for (item, is) in map.iter().enumerate() {
                if is.1 > self.record.token(item) {
                    self.broken.push(format!(
                        "map-above-record: {asker}'s entry for item {item} at {}, the record's {}",
                        is.1,
                        self.record.token(item)
                    ));
                }
            }
            self.prev_maps.insert(asker, map);
        }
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
        let held = &mut self.member(name).held;
        match held.get_mut(&item) {
            Some(copy) if stale => *copy = (mark.0, copy.1 + 1),
            _ => {
                held.insert(item, mark);
            }
        }
        self.dropped.remove(&(name, item));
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
        let member = &self.members[name];
        let held = member.holds(name, item);
        let view = &member.view;
        let (view_token, seat_epochs) =
            (view.token(item), [view.seats[0].epoch, view.seats[1].epoch]);
        let mut facts = Facts {
            held,
            owner: view
                .owner(item)
                .map(|_| (view.assignments[item].group, view_token)),
            position: member.position,
        };
        if design == Design::InflatedFacts {
            facts.owner = facts.owner.map(|(g, t)| {
                let epoch = t.epoch + 1;
                (g, Token { epoch, ..t })
            });
        }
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
            let Some(own) = held else {
                if matches!(design, Design::Forward | Design::SenderEpoch) && !relayed {
                    if let Some((group, _)) = facts.owner {
                        let mine = usize::from(name == "a1");
                        let mut on = ask;
                        on.epoch = Some((mine, seat_epochs[mine]));
                        self.publish(name, on, group);
                        return None;
                    }
                }
                return Some(Said::NotTheOwner(facts));
            };
            if ask.routed > own && design != Design::NoRoutedCompare {
                self.count("a routed token above its own");
                self.drop_held(name, &[item], "dropped on a routed token above");
                self.refresh(name);
                return Some(Said::NotTheOwner(unnamed));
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

    /// The checks on a member's answer, from the store's own record of the
    /// access, the record's answers and the request.
    fn judge(&mut self, name: &'static str, ask: Ask, said: Said) {
        let item = ask.item;
        match said {
            Said::Served(mark) => {
                let access = self.accesses.get(&(ask.key(), name)).copied();
                let mut wrong = None;
                if let Some(access) = access {
                    // R1 (amendment 1): the token the head had admitted.
                    let held = access.own == Some(access.head)
                        && self.named.contains(&(item, access.head, name));
                    if !access.admitted || !held {
                        // The record's own owner at the head's token, its
                        // view behind the switch, is the instant move's
                        // artefact; any other member is deposed.
                        let owner = self.record.owner(item) == Some(name)
                            && self.record.token(item) == access.head;
                        let deposed = if owner {
                            ""
                        } else {
                            ", not the record's owner there"
                        };
                        wrong = Some(format!(
                            "holding {:?}, the head at {}{deposed}",
                            access.own, access.head
                        ));
                    }
                    let presented = access.own.unwrap_or_default();
                    if access.write && !self.named.contains(&(item, presented, name)) {
                        self.broken.push(format!(
                            "token-not-answered: {name} presented {presented} for item {item}, never the record's answer to it"
                        ));
                    }
                } else {
                    // A held copy: judged as a follower's (amendment D).
                    if ask.write || !self.named.iter().any(|n| n.0 == item && n.1 == mark.0) {
                        wrong = Some(format!("from memory at {}", mark.0));
                    }
                    if self.store.heads[&item] > mark.0 {
                        self.count("known gap: held answers after the raise");
                    }
                    if let Some((since, signal)) = self.dropped.get(&(name, item)) {
                        self.broken.push(format!(
                            "held-after-drop: {name} answered {}'s read {} of item {item} from its held copy at {}, cut off at {since:?}, {signal}",
                            ask.asker, ask.id, mark.0
                        ));
                    }
                }
                if let Some(how) = wrong {
                    self.broken.push(format!(
                        "non-owner-answered: {name} served {}'s {} {} of item {item} routed {} {how}, the record naming {:?} at {}",
                        ask.asker,
                        if ask.write { "write" } else { "read" },
                        ask.id,
                        ask.routed,
                        self.record.owner(item),
                        self.record.token(item),
                    ));
                }
                if let Some(after) = ask.read_after.filter(|after| *after > mark) {
                    self.broken.push(format!(
                        "behind-read-after: {name} answered {}'s read {} of item {item} at {mark:?}, its read_after {after:?}",
                        ask.asker, ask.id
                    ));
                }
                let older = self.admitted[item]
                    .range(..mark.0)
                    .map(|(_, seq)| *seq)
                    .max()
                    .unwrap_or(0);
                if older > mark.1 {
                    self.broken.push(format!(
                        "fold-missing-commit: {name} answered item {item} at {mark:?}, missing sequence {older} admitted under an older token"
                    ));
                }
            }
            Said::NotTheOwner(facts) | Said::Fenced(facts) => {
                let record = self.record.token(item);
                let named = facts.owner.map(|o| o.1).into_iter().chain(facts.held);
                if let Some(token) = named.filter(|t| *t > record).max() {
                    self.broken.push(format!(
                        "facts-above-record: {name} named {token} for item {item}, the record's {record}"
                    ));
                }
            }
            Said::NoResponders | Said::Denied => {}
        }
    }

    /// The settled-owner check, as the request is first published.
    fn settle(&mut self, asker: &'static str, id: u64, item: usize) {
        let (group, token) = (self.record.assignments[item].group, self.record.token(item));
        let Some(owner) = self.record.owner(item) else {
            return;
        };
        if self.changed[item] + SETTLED <= now()
            && self.maps[asker].entries[item] == (group, token)
            && self.store.heads[&item] == token
            && self.subscribers(group) == [owner]
        {
            self.settled.insert((asker, id), (owner, group, now()));
        }
    }

    fn ended(
        &mut self,
        asker: &'static str,
        id: u64,
        item: usize,
        deadline: Duration,
        end: &'static str,
    ) {
        self.event(Ev::Ended(asker, id, end));
        self.count(end);
        if now() > deadline + Duration::from_millis(1) {
            self.broken.push(format!(
                "ended-late: {asker}'s request {id} ended {end} at {:?}, past its deadline",
                now()
            ));
        }
        if let Some((owner, group, at)) = self.settled.remove(&(asker, id)) {
            let frozen = self.members[owner].frozen;
            let still = self.changed[item] + SETTLED <= at
                && self.subscribers(group) == [owner]
                && !(frozen.0 < now() && frozen.1 > at)
                && !self.lost.contains(&(asker, id));
            if still {
                self.count("settled requests");
                if end != "answered" {
                    self.broken.push(format!(
                        "settled-unanswered: {asker}'s request {id} for item {item}, owned by {owner} since before {at:?}, ended {end}"
                    ));
                }
            }
        }
    }
}

async fn member(world: Shared, name: &'static str) -> turmoil::Result {
    loop {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut w = world.borrow_mut();
        let at = now();
        if Member::within(w.members[name].frozen, at) {
            w.member(name).thawing = true;
            continue;
        }
        // On waking, its inbox, its Lease and its feed come in an order the
        // seed draws: the inbox first acts on its old view.
        let woke = std::mem::take(&mut w.member(name).thawing);
        if woke {
            match w.draw.below(3) {
                0 => {}
                1 => w.renew(name),
                _ => w.refresh(name),
            }
        }
        if woke || at >= w.members[name].next_poll {
            let member = w.member(name);
            member.next_poll = at + member.poll_every;
            for ask in std::mem::take(&mut member.inbox) {
                let item = ask.item;
                if woke && w.members[name].view.token(item) != w.record.token(item) {
                    w.count("woken on a stale view");
                }
                if let Some(said) = w.serve(name, ask) {
                    w.judge(name, ask, said);
                    w.answer(name, ask, said);
                }
            }
        }
        if at >= w.members[name].next_lease {
            w.renew(name);
            let member = w.member(name);
            member.next_lease = at + member.lease_every;
        }
        if at >= w.members[name].next_refresh {
            w.refresh(name);
            let member = w.member(name);
            member.next_refresh = at + member.refresh_every;
        }
    }
}

/// One request, to its end: an answer, a final refusal ("unavailable"
/// after a second ownership refusal, or at the deadline while held), or
/// not known.
async fn request(world: Shared, asker: &'static str, item: usize, write: bool) {
    let deadline = now() + DEADLINE;
    let id = {
        let mut w = world.borrow_mut();
        w.next_id += 1;
        w.next_id
    };
    let mut rerouted = 0;
    let mut attempt = 0;
    let mut to: Option<(usize, Token)> = None;
    let end = loop {
        attempt += 1;
        {
            let mut w = world.borrow_mut();
            let (group, routed) = to.take().unwrap_or(w.maps[asker].entries[item]);
            let ask = Ask {
                asker,
                id,
                attempt,
                item,
                write,
                routed,
                read_after: if write {
                    None
                } else {
                    w.marks.get(&(asker, item)).copied()
                },
                deadline,
                envelope: asker,
                reply: asker,
                by: asker,
                epoch: None,
            };
            if attempt == 1 {
                w.settle(asker, id, item);
            }
            w.publish(asker, ask, group);
            if w.design == Design::TwoReroutes && rerouted == 1 {
                w.publish(asker, ask, group);
            }
        }
        let said = loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let answer = world.borrow_mut().answers.remove(&(asker, id, attempt));
            if answer.is_some() {
                break answer;
            }
            if now() >= deadline {
                break None;
            }
        };
        match said {
            None => break "not known",
            Some(Said::Served(mark)) => {
                let mut w = world.borrow_mut();
                let seen = w.marks.entry((asker, item)).or_insert(mark);
                *seen = (*seen).max(mark);
                break "answered";
            }
            Some(Said::Denied) => break "refused",
            Some(Said::NoResponders) => {
                // Held at the asker, never past the deadline: not a
                // re-route (M5 5.4).
                tokio::time::sleep(REASK.min(deadline.saturating_sub(now()))).await;
                if now() >= deadline {
                    break "unavailable";
                }
            }
            Some(Said::NotTheOwner(facts) | Said::Fenced(facts)) => {
                if rerouted == 1 {
                    break "unavailable";
                }
                rerouted += 1;
                let mut w = world.borrow_mut();
                let downward = w.design == Design::DownwardMap;
                let (entry, position) = (w.maps[asker].entries[item], w.maps[asker].position);
                match facts.owner {
                    Some((group, token)) if token >= entry.1 || downward => {
                        if token > entry.1 || downward {
                            w.maps.get_mut(asker).expect("an asker").entries[item] = (group, token);
                        }
                        to = Some((group, token));
                    }
                    Some(_) => {
                        w.count("a lower token named");
                        if facts.position >= position {
                            w.read_map(asker);
                        }
                    }
                    None => w.read_map(asker),
                }
            }
        }
    };
    world.borrow_mut().ended(asker, id, item, deadline, end);
}

async fn asker(world: Shared, name: &'static str) -> turmoil::Result {
    let mut tasks = Vec::new();
    let mut next_map = Duration::ZERO;
    while now() < RUN {
        let (gap, item, write, every) = {
            let mut w = world.borrow_mut();
            let (writes, list) = if w.quiet { (16, 3_000) } else { (2, 1_000) };
            let d = &mut w.draw;
            (
                d.ms(5, 30),
                d.below(ITEMS.len() as u64) as usize,
                d.chance(1, writes),
                d.ms(300, list),
            )
        };
        if now() >= next_map {
            world.borrow_mut().read_map(name);
            next_map = now() + every;
        }
        tasks.push(tokio::task::spawn_local(request(
            world.clone(),
            name,
            item,
            write,
        )));
        tokio::time::sleep(gap).await;
    }
    for task in tasks {
        task.await?;
    }
    Ok(())
}

/// The hostile asker: writes routed by the record, its envelope's sender
/// or reply subject (or both) set to `s1`'s.
async fn hostile(world: Shared) -> turmoil::Result {
    while now() < RUN {
        let gap = {
            let mut w = world.borrow_mut();
            w.next_id += 1;
            let id = w.next_id;
            let item = w.draw.below(ITEMS.len() as u64) as usize;
            let forged = w.draw.below(3);
            let ask = Ask {
                asker: HOSTILE,
                id,
                attempt: 1,
                item,
                write: true,
                routed: w.record.token(item),
                read_after: None,
                deadline: now() + DEADLINE,
                envelope: if forged == 1 { HOSTILE } else { "s1" },
                reply: if forged == 0 { HOSTILE } else { "s1" },
                by: HOSTILE,
                epoch: None,
            };
            let group = w.record.assignments[item].group;
            w.publish(HOSTILE, ask, group);
            w.draw.ms(20, 80)
        };
        tokio::time::sleep(gap).await;
    }
    Ok(())
}

/// The seed's faults, drawn up front.
struct Faults {
    move_at: Duration,
    take_at: Duration,
    raise_at: Duration,
}

fn world(design: Design, seed: u64) -> (Shared, Faults) {
    let mut draw = Draw::new(seed);
    let record = Record::new(&[Some("a0"), Some("a1")], &ITEMS, &[]);
    let (move_at, fault_at, lapse, lag) = (
        draw.ms(300, 2_000),
        draw.ms(300, 2_000),
        draw.ms(50, 250),
        draw.ms(0, 300),
    );
    let never = Duration::MAX;
    let quiet = draw.chance(1, 3);
    let hears = ASKERS.into_iter().filter(|_| draw.chance(1, 2)).collect();
    let (frozen, cut, lease_cut) = match draw.below(3) {
        // Frozen, still subscribed; its seat taken while it sleeps.
        0 => {
            let frozen = (fault_at, fault_at + draw.ms(300, 1_500));
            (frozen, (never, never), (never, never))
        }
        // Cut off from the control database, then back: its feed and its
        // Lease each heal at their own time, the Lease after the take.
        1 => (
            (never, never),
            (fault_at, fault_at + draw.ms(0, 850)),
            (fault_at, fault_at + lapse + draw.ms(0, 600)),
        ),
        // Cut off to the end: the idle, cut-off writer of the known gap.
        _ => ((never, never), (fault_at, never), (fault_at, never)),
    };
    let faults = Faults {
        move_at,
        take_at: fault_at + lapse,
        raise_at: fault_at + lapse + lag,
    };
    let mut members = BTreeMap::new();
    for name in MEMBERS {
        let group = match name {
            "a0" => Some(0),
            "a1" => Some(1),
            _ => None,
        };
        let held = (0..ITEMS.len())
            .filter(|i| group == Some(ITEMS[*i]))
            .map(|i| (i, (record.token(i), 0)))
            .collect();
        let (frozen, cut, lease_cut) = if name == "a0" {
            (frozen, cut, lease_cut)
        } else {
            ((never, never), (never, never), (never, never))
        };
        members.insert(
            name,
            Member {
                group,
                view: record.clone(),
                position: 0,
                held,
                frozen,
                cut,
                lease_cut,
                thawing: false,
                poll_every: draw.ms(1, 5),
                next_poll: Duration::ZERO,
                refresh_every: draw.ms(20, 200),
                next_refresh: draw.ms(0, 200),
                lease_every: draw.ms(100, 300),
                next_lease: draw.ms(0, 300),
                inbox: Vec::new(),
            },
        );
    }
    let mut store = Store::default();
    for item in 0..ITEMS.len() {
        store.heads.insert(item, record.token(item));
    }
    let maps = ASKERS
        .into_iter()
        .map(|a| {
            let map = Map {
                entries: World::entries(&record),
                position: 0,
            };
            (a, map)
        })
        .collect();
    let named = (0..ITEMS.len())
        .filter_map(|i| record.owner(i).map(|o| (i, record.token(i), o)))
        .collect();
    let world = World {
        design,
        draw,
        history: vec![(Duration::ZERO, 0, record.clone())],
        record,
        position: 0,
        named,
        changed: vec![Duration::ZERO; ITEMS.len()],
        store,
        seqs: vec![0; ITEMS.len()],
        admitted: vec![BTreeMap::new(); ITEMS.len()],
        let_go: BTreeMap::new(),
        rows: Vec::new(),
        accesses: BTreeMap::new(),
        members,
        maps,
        prev_maps: BTreeMap::new(),
        marks: BTreeMap::new(),
        cas_marks: BTreeMap::new(),
        answers: BTreeMap::new(),
        flight: Vec::new(),
        log: BTreeMap::new(),
        lost: BTreeSet::new(),
        dropped: BTreeMap::new(),
        settled: BTreeMap::new(),
        broken: Vec::new(),
        events: Vec::new(),
        counts: BTreeMap::new(),
        next_id: 0,
        hears,
        quiet,
    };
    (Rc::new(RefCell::new(world)), faults)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Move,
    Take,
    Raise,
}

/// Item 1 moved to group 1; group 0's seat taken by `b0`, its raise a
/// separate transaction later (M2 4.1 steps 1 and 2).
async fn schedule(world: Shared, faults: Faults) -> turmoil::Result {
    let mut steps = [
        (faults.move_at, Step::Move),
        (faults.take_at, Step::Take),
        (faults.raise_at, Step::Raise),
    ];
    steps.sort();
    for (at, step) in steps {
        tokio::time::sleep(at.saturating_sub(now())).await;
        let mut w = world.borrow_mut();
        match step {
            Step::Move => {
                let (gone, read) = (w.record.token(1), w.record.assignments[1]);
                if let Ok(token) = w.record.move_item(1, 1, read) {
                    // The switch: the head raised at once, let go under the
                    // old token; every held copy of it gone (`moves` has the
                    // steps).
                    w.store.heads.insert(1, token);
                    w.let_go.insert(1, (gone, 1, token));
                    for name in MEMBERS {
                        w.member(name).held.remove(&1);
                    }
                    w.changed(&[1]);
                    w.event(Ev::Moved(token));
                }
            }
            Step::Take => {
                let read = w.record.seats[0];
                if w.record.take_seat(0, "b0", read).is_ok() {
                    // The compare-and-set answers the group's items and
                    // tokens: b0's view. It subscribes after its raise.
                    let items: Vec<usize> = w.record.held_by("b0").into_keys().collect();
                    for item in &items {
                        let seq = w.seqs[*item];
                        w.cas_marks.insert(*item, seq);
                    }
                    let (view, position) = (w.record.clone(), w.position + 1);
                    let b0 = w.member("b0");
                    b0.view = view;
                    b0.position = position;
                    w.changed(&items);
                    w.event(Ev::Took);
                }
            }
            Step::Raise => {
                // One transaction: each head raised to the item's token and
                // read, with the tail past what it holds.
                let held = w.members["b0"].view.held_by("b0");
                for (item, token) in held {
                    if w.store.commit(item, token).is_err() {
                        continue;
                    }
                    w.changed[item] = now();
                    let seq = match w.design {
                        Design::StaleFold => w.cas_marks.get(&item).copied().unwrap_or(0),
                        _ => w.seqs[item],
                    };
                    w.member("b0").held.insert(item, (token, seq));
                    // Its takeover row: "token T starts here" (M2 2.4).
                    let at = (token, w.seqs[item]);
                    w.heard(item, at);
                }
                w.member("b0").group = Some(0);
                w.event(Ev::Raised);
            }
        }
    }
    Ok(())
}

fn run(design: Design, seed: u64) -> Outcome {
    let (world, faults) = world(design, seed);
    let mut sim = world::sim(seed, 10);
    let broker = world.clone();
    sim.host("nats", move || {
        let world = broker.clone();
        async move {
            loop {
                world.borrow_mut().deliver();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });
    for name in MEMBERS {
        let world = world.clone();
        sim.host(name, move || member(world.clone(), name));
    }
    sim.client("schedule", schedule(world.clone(), faults));
    for name in ASKERS {
        sim.client(name, asker(world.clone(), name));
    }
    sim.client(HOSTILE, hostile(world.clone()));
    sim.run().expect("the model runs");
    let w = world.borrow();
    let mut outcome = Outcome {
        broken: w.broken.clone(),
        ..Outcome::default()
    };
    // R2: every row's sender is the credential that published it.
    for row in w.rows.iter().filter(|r| !MEMBERS.contains(&r.by)) {
        if row.sender != row.by {
            outcome.broken.push(format!(
                "forged-sender: a row of item {} recorded as {}'s, published by {}",
                row.item, row.sender, row.by
            ));
        }
    }
    // R6, from the broker's record: one publish after an ownership
    // refusal, none after the deadline.
    for ((asker, id), log) in &w.log {
        let mut refused = BTreeSet::new();
        let mut rerouted = 0;
        for logged in log {
            match logged {
                Logged::Relayed {
                    attempt,
                    ownership: true,
                } => {
                    refused.insert(*attempt);
                }
                Logged::Published {
                    by_asker: true,
                    attempt,
                    late,
                } => {
                    if refused.contains(&(attempt - 1)) {
                        rerouted += 1;
                    }
                    if *late {
                        outcome.broken.push(format!(
                            "rerouted-twice: {asker}'s request {id} published past its deadline"
                        ));
                    }
                }
                _ => {}
            }
        }
        if rerouted > 1 {
            outcome.broken.push(format!(
                "rerouted-twice: {asker}'s request {id} published {rerouted} times after an ownership refusal"
            ));
        }
    }
    for (what, n) in &w.counts {
        outcome.count(what, *n);
    }
    for (_, ev) in &w.events {
        if let Ev::Answered(.., Said::NotTheOwner(_)) = ev {
            outcome.count("not the owner", 1);
        }
        if let Ev::Answered(.., Said::Fenced(_)) = ev {
            outcome.count("fenced", 1);
        }
    }
    outcome.digest = Outcome::digest_of(&w.events);
    outcome
}

/// M5 as written: every path these name is taken in the fast tier.
const PATHS: [&str; 18] = [
    "answered",
    "held answers",
    "known gap: held answers after the raise",
    "settled requests",
    "not the owner",
    "fenced",
    "a routed token above its own",
    "no responders",
    "woken on a stale view",
    "window commits",
    "dropped on a refused commit",
    "dropped on the Lease",
    "dropped on the feed",
    "dropped on a routed token above",
    "a lower token named",
    "map gaps",
    "lagging map reads",
    "sender refused",
];

#[test]
fn fast_tier() {
    let record = Tally::of(world::fast(), |seed| run(Design::Record, seed));
    eprintln!("{}", record.say("routing Record"));
    assert!(record.red.is_empty(), "{}", record.say("routing Record"));
    for path in PATHS {
        let n = record.counts.get(path).copied().unwrap_or(0);
        assert!(n > 0, "{path}: 0\n{}", record.say("routing Record"));
    }
}

/// A planted variant, seed by seed until it breaks `kind` (and `count`,
/// where its reason needs one, is above 0); that seed run again gives the
/// same history.
fn planted(design: Design, kind: &str, count: Option<&str>) {
    planted_by(design, kind, "", count);
}

/// As `planted`, the break bound to its reason: its words include `by`.
fn planted_by(design: Design, kind: &str, by: &str, count: Option<&str>) {
    let mut seen = 0;
    let mut found = None;
    for seed in world::fast() {
        let outcome = run(design, seed);
        seen += count
            .and_then(|c| outcome.counts.get(c).copied())
            .unwrap_or(0);
        if found.is_none() {
            let prefix = format!("{kind}:");
            found = outcome
                .broken
                .iter()
                .find(|b| b.starts_with(&prefix) && b.contains(by))
                .map(|b| (seed, b.clone(), outcome.digest));
        }
        if found.is_some() && (count.is_none() || seen > 0) {
            break;
        }
    }
    let (seed, first, digest) = found.unwrap_or_else(|| panic!("{design:?}: {kind} never broke"));
    assert!(count.is_none() || seen > 0, "{design:?}: {count:?} is 0");
    assert_eq!(run(design, seed).digest, digest, "{design:?}, seed {seed}");
    eprintln!("routing {design:?}: red at seed {seed}: {first}");
}

/// Bound to a deposed member: the target serving before its view has the
/// move (the instant move's artefact) is not the planted defect.
#[test]
fn unchecked_own() {
    planted_by(
        Design::UncheckedOwn,
        "non-owner-answered",
        "not the record's owner there",
        None,
    );
}

#[test]
fn borrowed_token() {
    planted(Design::BorrowedToken, "token-not-answered", None);
}

#[test]
fn no_routed_compare() {
    planted(Design::NoRoutedCompare, "non-owner-answered", None);
}

#[test]
fn forward() {
    planted(Design::Forward, "passed-on", None);
}

#[test]
fn sender_epoch() {
    planted(
        Design::SenderEpoch,
        "passed-on",
        Some("stale sender epoch refused"),
    );
}

#[test]
fn envelope_sender() {
    planted(Design::EnvelopeSender, "forged-sender", None);
}

#[test]
fn reply_sender() {
    planted(Design::ReplySender, "forged-sender", None);
}

#[test]
fn always_refuse() {
    planted(Design::AlwaysRefuse, "settled-unanswered", None);
}

#[test]
fn downward_map() {
    planted(Design::DownwardMap, "map-downward", None);
}

#[test]
fn inflated_facts() {
    planted(Design::InflatedFacts, "facts-above-record", None);
}

#[test]
fn two_reroutes() {
    planted(Design::TwoReroutes, "rerouted-twice", None);
}

#[test]
fn held_ahead() {
    planted(Design::HeldAhead, "behind-read-after", None);
}

#[test]
fn keeps_held_copy() {
    planted_by(
        Design::KeepsHeldCopy,
        "held-after-drop",
        "dropped on a refused commit",
        None,
    );
}

#[test]
fn keeps_copy_on_lease() {
    planted_by(
        Design::KeepsCopyOnLease,
        "held-after-drop",
        "dropped on the Lease",
        None,
    );
}

#[test]
fn keeps_copy_routed_above() {
    planted_by(
        Design::KeepsCopyRoutedAbove,
        "held-after-drop",
        "dropped on a routed token above",
        None,
    );
}

#[test]
fn stale_fold() {
    planted(Design::StaleFold, "fold-missing-commit", None);
}

#[test]
fn the_same_seed_is_the_same_run() {
    for seed in world::fast().step_by(4) {
        let (one, two) = (run(Design::Record, seed), run(Design::Record, seed));
        assert_eq!(one.digest, two.digest, "seed {seed}");
    }
}

#[test]
#[ignore = "the sweep: SIM_SEEDS=<n> cargo test -p meridian-sim -- --ignored"]
fn sweep() {
    for design in DESIGNS {
        let tally = Tally::of(world::sweep(), |seed| run(design, seed));
        eprintln!("{}", tally.say(&format!("routing {design:?}")));
    }
}
