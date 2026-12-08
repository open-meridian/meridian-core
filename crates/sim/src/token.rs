//! The ownership token (M2; contract 31 row 3: generation and epoch): a
//! stale holder's write is refused once a newer generation or epoch exists.
//!
//! Read from meridian-design main at f8ac642a (design#97),
//! `spec/ownership-is-one-record.md` (M2): 2.3 (an item's token is the
//! record's answer, computed in one statement; a member never combines
//! parts it cached at different times), 3.1, 3.3
//! (the store's compare; "higher raises" is sound only because a member
//! presents no token above the record's), 4.7 steps 2-4 (a restore raises
//! the generation above every one ever issued, by the floor kept outside
//! the databases (A16), and stamps every head), and 7.1-7.2 (the
//! invariants and planted variants checked here).
//!
//! The world: three members, two writer groups, three items in one store
//! database. Each seed draws a move of item 1 from group 0 to group 1, a
//! writer's freeze with its seat taken by the standby, and (half the seeds)
//! a restore of the record to a copy taken before the move, with a member
//! frozen across it. Half of those seeds then restore again to the same
//! copy, taken before the first restore (I3's "a restore to before an
//! earlier restore"), again with a member frozen across it. Members commit
//! every item they hold every 10 ms and refresh their view from the record
//! at their own pace.
//!
//! Checked on every history (M2 7.1):
//! - I1 `head-above-record`: after every change of the record and every
//!   round of commits, no head holds a token above the record's token for
//!   its item;
//! - I2 `above-record`: no member presents a token above the record's;
//! - I2 `stale-admitted`: once a head has admitted a token, it admits no
//!   lower one, so a stale holder's write is refused;
//! - I3 `token-twice`: no two holders are answered the same token;
//! - I9 `old-generation`: after a restore, no commit is admitted under a
//!   token of a generation below the one the restore must write (4.7 step
//!   2: one above every generation the record has held). The checker keeps
//!   that generation itself; under M2 as written it is the record's.
//!
//! Planted variants, each red:
//! - `CachedMax` (M2 7.2): the token computed by the member from a seat
//!   epoch and an assignment it cached at different times (I2, I1);
//! - `NoGeneration` (7.2, "no generation at all"): a restore with no
//!   generation raise and so no stamp (I9, I3);
//! - `FloorIgnored` (7.2, "a generation taken from the restored database
//!   alone"): the floor kept outside the databases is not read, so the
//!   second restore issues the first restore's generation again (I3);
//! - `EpochOnlyStore`: a store that compares the epoch alone, not the
//!   generation first (3.1, 3.3) (I2 `stale-admitted`);
//! - `GenNoStamp`: a restore that raises the generation and stamps no
//!   head (4.7 step 3a): a stale holder is admitted after it (I9).
//!
//! What this model does not check:
//! - I3 is checked on the restore path only. The record here answers every
//!   compare-and-set in the round that read the row, so no take is refused
//!   or not known (2.3). Those two outcomes, a store that mints its own
//!   epoch, and a cancelled COMMIT followed by a control-database failover
//!   (6.4) are the exhaustive model's (7.3).
//! - 4.1's failover has no step of its own here: a new owner's first
//!   commit raises its head by 3.3's compare, with no raise transaction and
//!   no read, and a frozen writer always wakes after it. The raise and read
//!   and E1-E5 belong to the exhaustive `ownership` model (7.3; roadmap
//!   v32.1).
//!
//! Left out: the move's steps (let-go, hold, switch: `moves` models them;
//! here the switch raises the head at once), the control database's
//! failover, more than one store database, shard rows (`noreplay`),
//! routing (`routing`).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use crate::record::{Assignment, Record, Store, Token};
use crate::world::{self, now, Draw, Outcome, Tally};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Design {
    /// M2 as written: the token is the record's answer.
    Record,
    /// Planted: `max` of separately cached seat and assignment parts.
    CachedMax,
    /// Planted: a restore that raises no generation and stamps nothing.
    NoGeneration,
    /// Planted: a restore's generation taken from the restored record
    /// alone, the floor kept outside the databases (A16) not read.
    FloorIgnored,
    /// Planted: a store that compares the epoch alone.
    EpochOnlyStore,
    /// Planted: a restore that raises the generation and stamps no head.
    GenNoStamp,
}

const DESIGNS: [Design; 6] = [
    Design::Record,
    Design::CachedMax,
    Design::NoGeneration,
    Design::FloorIgnored,
    Design::EpochOnlyStore,
    Design::GenNoStamp,
];

const MEMBERS: [&str; 3] = ["a", "b", "c"];
/// Items 0 and 1 start in group 0, item 2 in group 1.
const ITEMS: [usize; 3] = [0, 0, 1];
const TICK: Duration = Duration::from_millis(10);

/// The history, each event at its virtual time.
#[derive(Debug, Hash)]
enum Ev {
    Took(Duration, &'static str, usize, u64),
    Moved(Duration, usize, Token),
    Restored(Duration, u32),
    Commit(Duration, &'static str, usize, Token, bool),
}

struct Member {
    /// The seat it believes it holds.
    group: Option<usize>,
    /// The record's answer: its items and their tokens.
    held: BTreeMap<usize, Token>,
    /// When it last read the record's answer.
    answered_at: Duration,
    /// `CachedMax`'s parts: the seat's epoch and generation as read at the
    /// take or the last refresh, and the assignments as read on their own
    /// schedule.
    seat: (u32, u64),
    assignments: Vec<Assignment>,
    frozen_until: Duration,
    refresh_every: Duration,
    next_refresh: Duration,
    assignments_every: Duration,
    next_assignments: Duration,
}

struct World {
    design: Design,
    draw: Draw,
    record: Record,
    store: Store,
    members: BTreeMap<&'static str, Member>,
    /// The highest generation ever issued, kept outside the databases (A16).
    floor: u32,
    copy: Option<Record>,
    restored_at: Option<Duration>,
    /// The checker's, apart from the design's floor: the highest generation
    /// the record has held, and the generation the latest restore had to
    /// write (I9).
    seen: u32,
    due: u32,
    /// Every token the record answered, by item: to whom.
    issued: BTreeMap<(usize, Token), &'static str>,
    broken: Vec<String>,
    events: Vec<Ev>,
    refused: u64,
    /// Commits by a member whose view predates the latest restore.
    stale_refused: u64,
    stale_admitted: u64,
}

type Shared = Rc<RefCell<World>>;

impl World {
    fn member(&mut self, name: &'static str) -> &mut Member {
        self.members.get_mut(name).expect("a member of the model")
    }

    /// The record's answer to `name`, noted for I3.
    fn answer(&mut self, name: &'static str) -> BTreeMap<usize, Token> {
        let held = self.record.held_by(name);
        for (item, token) in &held {
            let holder = *self.issued.entry((*item, *token)).or_insert(name);
            if holder != name {
                self.broken.push(format!(
                    "token-twice: item {item}'s token {token} answered to {holder} and to {name}"
                ));
            }
        }
        held
    }

    /// The member's view brought up to date from the record.
    fn refresh(&mut self, name: &'static str) {
        let group = self.members[name].group;
        let still = group.filter(|g| self.record.seats[*g].holder == Some(name));
        let held = if still.is_some() {
            self.answer(name)
        } else {
            BTreeMap::new()
        };
        let seat = still.map_or((0, 0), |g| {
            (self.record.generation, self.record.seats[g].epoch)
        });
        let member = self.member(name);
        member.group = still;
        member.held = held;
        member.answered_at = now();
        member.seat = seat;
    }

    /// The tokens `name` presents, by the design.
    fn tokens(&self, name: &'static str) -> BTreeMap<usize, Token> {
        let member = &self.members[name];
        match self.design {
            Design::CachedMax => {
                let Some(group) = member.group else {
                    return BTreeMap::new();
                };
                let (generation, seat) = member.seat;
                member
                    .assignments
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| a.group == group)
                    .map(|(item, a)| {
                        (
                            item,
                            Token {
                                generation,
                                epoch: a.epoch.max(seat),
                            },
                        )
                    })
                    .collect()
            }
            _ => member.held.clone(),
        }
    }

    /// A commit on `item` under `token`, by the design's store.
    fn commit(&mut self, item: usize, token: Token) -> bool {
        if self.design != Design::EpochOnlyStore {
            return self.store.commit(item, token).is_ok();
        }
        let head = self.store.heads.entry(item).or_default();
        if token.epoch < head.epoch {
            return false;
        }
        *head = token;
        true
    }

    /// One round of commits: each item under the token presented. There is
    /// no raise step: a new owner's first commit on an item raises its head
    /// by the store's compare.
    fn write(&mut self, name: &'static str) {
        let stale = self
            .restored_at
            .is_some_and(|at| self.members[name].answered_at < at);
        for (item, token) in self.tokens(name) {
            let current = self.record.token(item);
            if token > current {
                self.broken.push(format!(
                    "above-record: {name} presented {token} for item {item}, the record's token being {current}"
                ));
            }
            let head = self.store.heads.get(&item).copied().unwrap_or_default();
            let admitted = self.commit(item, token);
            self.events
                .push(Ev::Commit(now(), name, item, token, admitted));
            if !admitted {
                // A writer refused by a higher token steps down for it.
                self.refused += 1;
                self.stale_refused += u64::from(stale);
                self.member(name).held.remove(&item);
                continue;
            }
            self.stale_admitted += u64::from(stale);
            if token < head {
                self.broken.push(format!(
                    "stale-admitted: item {item}'s head admitted {token} from {name} after {head}"
                ));
            }
            if token.generation < self.due {
                self.broken.push(format!(
                    "old-generation: item {item} admitted {token} from {name} after the restore at {:?} to generation {}",
                    self.restored_at.unwrap_or_default(),
                    self.due
                ));
            }
        }
        self.heads_within_record("a round of commits");
    }

    /// I1 as a state: no head above the record's token for its item.
    fn heads_within_record(&mut self, after: &str) {
        for (item, head) in &self.store.heads {
            let current = self.record.token(*item);
            if *head > current {
                self.broken.push(format!(
                    "head-above-record: item {item}'s head holds {head} after {after}, the record's token being {current}"
                ));
            }
        }
    }

    /// A seat's compare-and-set by `name`, and its view from the answer.
    fn take(&mut self, group: usize, name: &'static str) -> bool {
        let read = self.record.seats[group];
        match self.record.take_seat(group, name, read) {
            Ok(epoch) => {
                self.events.push(Ev::Took(now(), name, group, epoch));
                self.heads_within_record("a take");
                self.member(name).group = Some(group);
                self.refresh(name);
                true
            }
            Err(()) => false,
        }
    }

    /// M2 4.7 steps 2-3a: the record restored to the copy, by the design.
    fn restore(&mut self) {
        let copy = self.copy.clone().expect("a copy taken");
        self.due = self.seen + 1;
        let generation = self.design != Design::NoGeneration;
        let floor = if self.design == Design::FloorIgnored {
            0
        } else {
            self.floor
        };
        self.record.restore(&copy, floor, generation);
        self.floor = self.floor.max(self.record.generation);
        self.seen = self.seen.max(self.record.generation);
        if generation && self.design != Design::GenNoStamp {
            let g = self.record.generation;
            self.store.stamp(g);
        }
        self.restored_at = Some(now());
        let g = self.record.generation;
        self.events.push(Ev::Restored(now(), g));
        self.heads_within_record("a restore");
    }
}

/// A member: frozen or not; on waking, the round it was in finishes first;
/// then its refreshes, its takes of a free seat, and its commits.
async fn member(world: Shared, name: &'static str) -> turmoil::Result {
    let mut was_frozen = false;
    loop {
        tokio::time::sleep(TICK).await;
        let mut w = world.borrow_mut();
        if now() < w.members[name].frozen_until {
            was_frozen = true;
            continue;
        }
        if was_frozen {
            was_frozen = false;
            w.write(name);
        }
        if now() >= w.members[name].next_assignments {
            let assignments = w.record.assignments.clone();
            let member = w.member(name);
            member.assignments = assignments;
            member.next_assignments = now() + member.assignments_every;
        }
        if now() >= w.members[name].next_refresh {
            w.refresh(name);
            let member = w.member(name);
            member.next_refresh = now() + member.refresh_every;
        }
        if w.members[name].group.is_none() {
            let free = (0..w.record.seats.len()).find(|g| w.record.seats[*g].holder.is_none());
            if let Some(group) = free {
                w.take(group, name);
            }
        }
        w.write(name);
    }
}

fn world(design: Design, seed: u64) -> Shared {
    let mut draw = Draw::new(seed);
    let record = Record::new(&[Some("a"), Some("b")], &ITEMS, &[]);
    let mut members = BTreeMap::new();
    for name in MEMBERS {
        let refresh_every = draw.ms(20, 200);
        let assignments_every = draw.ms(300, 900);
        members.insert(
            name,
            Member {
                group: None,
                held: BTreeMap::new(),
                answered_at: Duration::ZERO,
                seat: (0, 0),
                assignments: record.assignments.clone(),
                frozen_until: Duration::ZERO,
                refresh_every,
                next_refresh: draw.ms(0, 200),
                assignments_every,
                next_assignments: assignments_every,
            },
        );
    }
    let mut w = World {
        design,
        draw,
        floor: record.generation,
        seen: record.generation,
        due: 0,
        record,
        store: Store::default(),
        members,
        copy: None,
        restored_at: None,
        issued: BTreeMap::new(),
        broken: Vec::new(),
        events: Vec::new(),
        refused: 0,
        stale_refused: 0,
        stale_admitted: 0,
    };
    for (group, name) in ["a", "b"].into_iter().enumerate() {
        w.member(name).group = Some(group);
        w.refresh(name);
    }
    for item in 0..ITEMS.len() {
        let token = w.record.token(item);
        w.store.heads.insert(item, token);
    }
    Rc::new(RefCell::new(w))
}

async fn until(at: Duration) {
    tokio::time::sleep(at.saturating_sub(now())).await;
}

/// A restore at `at`, the holder of a seat frozen from just before it until
/// `frozen` after it.
async fn restore(world: &Shared, at: Duration, frozen: Duration) {
    until(at.saturating_sub(Duration::from_millis(20))).await;
    {
        let mut w = world.borrow_mut();
        let holder = w.record.seats[0].holder.or(w.record.seats[1].holder);
        if let Some(holder) = holder {
            w.member(holder).frozen_until = at + frozen;
        }
    }
    until(at).await;
    world.borrow_mut().restore();
}

/// The seed's faults: a copy of the record, a move, a freeze with its seat
/// taken, and perhaps a restore, and perhaps a second to the same copy.
async fn schedule(world: Shared) -> turmoil::Result {
    let (copy_at, move_at, fail_after, group, freeze, lapse, restore_at, again) = {
        let mut w = world.borrow_mut();
        let d = &mut w.draw;
        let copy_at = d.ms(50, 150);
        let move_at = d.ms(200, 800);
        let fail_after = d.ms(0, 600);
        let group = usize::from(d.chance(1, 4));
        let freeze = d.ms(300, 1_500);
        let lapse = d.ms(50, 250);
        let restore = d.chance(1, 2).then(|| (d.ms(2_500, 3_500), d.ms(100, 800)));
        // Drawn after the rest, so each seed's earlier faults are as before.
        let again = restore.is_some() && d.chance(1, 2);
        let again = again.then(|| (d.ms(300, 600), d.ms(100, 800)));
        (
            copy_at, move_at, fail_after, group, freeze, lapse, restore, again,
        )
    };
    until(copy_at).await;
    {
        let mut w = world.borrow_mut();
        w.copy = Some(w.record.clone());
    }
    until(move_at).await;
    {
        let mut w = world.borrow_mut();
        let read = w.record.assignments[1];
        if let Ok(token) = w.record.move_item(1, 1, read) {
            // The switch: the head let go and raised to the target's token.
            w.store.heads.insert(1, token);
            w.events.push(Ev::Moved(now(), 1, token));
        }
        w.heads_within_record("the move");
    }
    until(move_at + fail_after).await;
    let victim = world.borrow().record.seats[group].holder;
    if let Some(victim) = victim {
        world.borrow_mut().member(victim).frozen_until = now() + freeze;
        until(move_at + fail_after + lapse).await;
        let mut w = world.borrow_mut();
        let standby = MEMBERS
            .into_iter()
            .find(|m| w.members[m].group.is_none() && now() >= w.members[m].frozen_until);
        if let Some(standby) = standby {
            w.take(group, standby);
        }
    }
    if let Some((at, frozen)) = restore_at {
        restore(&world, at, frozen).await;
        if let Some((after, frozen)) = again {
            restore(&world, at + after, frozen).await;
        }
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

fn run(design: Design, seed: u64) -> Outcome {
    let world = world(design, seed);
    let mut sim = world::sim(seed, 6);
    for name in MEMBERS {
        let world = world.clone();
        sim.host(name, move || member(world.clone(), name));
    }
    sim.client("schedule", schedule(world.clone()));
    sim.run().expect("the model runs");
    let w = world.borrow();
    let mut outcome = Outcome {
        broken: w.broken.clone(),
        ..Outcome::default()
    };
    let restores = w
        .events
        .iter()
        .filter(|e| matches!(e, Ev::Restored(..)))
        .count() as u64;
    outcome.count("stale writes refused", w.refused);
    outcome.count("restores", restores);
    outcome.count("second restores", u64::from(restores > 1));
    outcome.count("stale views refused after a restore", w.stale_refused);
    outcome.count("stale views admitted after a restore", w.stale_admitted);
    let admitted = w
        .events
        .iter()
        .filter(|e| matches!(e, Ev::Commit(.., true)))
        .count();
    outcome.count("commits admitted", admitted as u64);
    outcome.digest = Outcome::digest_of(&w.events);
    outcome
}

/// Whether `kind` broke, with the tally's words if it did not.
fn red(tally: &Tally, kind: &str, name: &str) {
    assert!(tally.broke(kind), "{kind} never broke\n{}", tally.say(name));
}

/// A count summed over the seeds, with the tally's words if it is 0.
fn some(tally: &Tally, count: &str, name: &str) {
    let n = tally.counts.get(count).copied().unwrap_or(0);
    assert!(n > 0, "{count}: 0\n{}", tally.say(name));
}

#[test]
fn fast_tier() {
    let tallies: Vec<(Design, Tally)> = DESIGNS
        .into_iter()
        .map(|design| (design, Tally::of(world::fast(), |seed| run(design, seed))))
        .collect();
    for (design, tally) in &tallies {
        eprintln!("{}", tally.say(&format!("token {design:?}")));
    }
    for (design, tally) in &tallies {
        let name = format!("token {design:?}");
        let name = name.as_str();
        match design {
            Design::Record => {
                assert!(tally.red.is_empty(), "{}", tally.say(name));
                some(tally, "stale writes refused", name);
                some(tally, "second restores", name);
                some(tally, "stale views refused after a restore", name);
            }
            Design::CachedMax => {
                red(tally, "above-record", name);
                red(tally, "head-above-record", name);
            }
            Design::NoGeneration => {
                red(tally, "old-generation", name);
                red(tally, "token-twice", name);
                // A stale holder admitted, not only a re-minted token.
                some(tally, "stale views admitted after a restore", name);
            }
            Design::FloorIgnored => red(tally, "token-twice", name),
            Design::EpochOnlyStore => red(tally, "stale-admitted", name),
            Design::GenNoStamp => {
                red(tally, "old-generation", name);
                some(tally, "stale views admitted after a restore", name);
            }
        }
    }
}

#[test]
fn the_same_seed_is_the_same_run() {
    for design in DESIGNS {
        for seed in world::fast().step_by(4) {
            assert_eq!(
                run(design, seed).digest,
                run(design, seed).digest,
                "{design:?}, seed {seed}"
            );
        }
    }
}

#[test]
#[ignore = "the sweep: SIM_SEEDS=<n> cargo test -p meridian-sim -- --ignored"]
fn sweep() {
    for design in DESIGNS {
        let tally = Tally::of(world::sweep(), |seed| run(design, seed));
        eprintln!("{}", tally.say(&format!("token {design:?}")));
    }
}
