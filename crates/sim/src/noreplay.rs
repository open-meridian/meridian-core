//! No replay: the publisher incarnation and its sequence (M5 section 6, on
//! M2 4.4 and M4 3.2).
//!
//! Read from meridian-design `contract-31`, `spec/identity-and-routing.md`:
//! 6 (the incarnation of an instance's shard is the token of its `shard`
//! row, minted by the take from the one sequence, never a number the
//! sidecar makes; the take raises the shard row before it is answered; the
//! lake's writer compares the shard token, lower refused `SHARD_FENCED`,
//! then the publisher's place for (instance, shard, token): repeat, next or
//! out of sequence; a new token starts a new chain at 1), 5.4 (the sidecar
//! re-sends the same sequence on the same chain after "not known"; one
//! re-route on an ownership refusal), 5.3 (a wrong member answers "not the
//! owner") and 8 (R1, R3, R4, R5, R7 and the planted variants).
//!
//! The world: one instance `x` whose sidecar pod `p1` freezes and whose
//! second pod `p2` takes the shard meanwhile (a rollout); two lake writers,
//! `w0` and `w1`, one per writer group, in one database; the instance's
//! range moved from group 0 to group 1 at a drawn time, so the pods' maps
//! go stale. The broker delays some writes past later ones and loses some
//! answers. Each pod sends its chain one write at a time.
//!
//! Checked on every history:
//! - R3 `doubled`: no write is recorded twice;
//! - R4 `answered-not-recorded`: a write answered recorded is recorded;
//! - R5 `order`: each pod's writes are recorded in sequence order, from 1,
//!   with no gap;
//! - R7 `older-after-newer`: no write of the older incarnation is recorded
//!   after one of the newer;
//! - R1 `passed-on`: no member passes a request on.
//!
//! Planted variants, each red: `NoToken`, a sidecar that stamps no token
//! (today's one-pod instance, `crates/bus/src/router.rs:315-318`): no shard
//! check and one place per instance (R7, R4); `SenderEpoch`, #129's Q8 (b)
//! as M5 8 restates it: a member that is not the owner passes the write on
//! with its own seat epoch, and the owner refuses a stale one (R1).
//!
//! Left out: a writer's failover (the `token` model), a move to another
//! database (the place does not move; decision 8's sameness, v32.5), the
//! deadline's arithmetic (a fixed wait), a split write across owners.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use crate::record::{admit, Record, Store, Token};
use crate::world::{self, now, Draw, Outcome, Tally};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Design {
    /// M5 as written: the record's shard token, its own chain, no hand-on.
    Record,
    /// Planted: no token stamped, so no shard check and one place.
    NoToken,
    /// Planted: a non-owner passes the write on with its sender epoch.
    SenderEpoch,
}

const INSTANCE: &str = "x";
const PODS: [&str; 2] = ["p1", "p2"];
const WRITERS: [&str; 2] = ["w0", "w1"];
const CHAIN: u64 = 30;
const WAIT: Duration = Duration::from_millis(300);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Said {
    Recorded,
    AlreadyRecorded,
    /// "not the owner", naming the owner's group and its token.
    NotTheOwner(usize, Token),
    ShardFenced,
    OutOfSequence,
    AskAgain,
}

#[derive(Clone, Copy, Debug)]
struct Write {
    pod: &'static str,
    attempt: u64,
    item: usize,
    /// The writer group it was addressed to, from the pod's map.
    group: usize,
    shard: Option<Token>,
    seq: u64,
}

#[derive(Clone, Copy, Debug)]
enum Msg {
    Write(Write),
    /// `SenderEpoch`: a write passed on, with the sender's group and epoch.
    Handed(Write, usize, u64),
    Answer(&'static str, u64, Said),
}

#[derive(Debug, Hash)]
enum Ev {
    Took(&'static str, Token),
    Moved(Token),
    Recorded(&'static str, u64, Token),
    Answered(&'static str, u64, Said),
    Passed(&'static str, &'static str, u64),
}

struct Pod {
    /// Its incarnation: the shard token its take was answered.
    shard: Option<Token>,
    started: bool,
    frozen_until: Duration,
    /// Its map of item 0: the group and token it last knew.
    map: (usize, Token),
    inbox: Vec<(u64, Said)>,
    /// Writes answered recorded or already recorded, by sequence.
    done: Vec<u64>,
}

struct World {
    design: Design,
    draw: Draw,
    record: Record,
    store: Store,
    /// The publisher's places: (instance, token) -> the last sequence.
    places: BTreeMap<(&'static str, Token), u64>,
    /// What was recorded, in order: (pod, sequence).
    rows: Vec<(&'static str, u64)>,
    pods: BTreeMap<&'static str, Pod>,
    flight: Vec<(Duration, Msg)>,
    events: Vec<Ev>,
    attempts: u64,
}

type Shared = Rc<RefCell<World>>;

impl World {
    fn send(&mut self, msg: Msg) {
        let late = matches!(msg, Msg::Write(_)) && self.draw.chance(1, 8);
        let lost = matches!(msg, Msg::Answer(..)) && self.draw.chance(1, 10);
        if lost {
            return;
        }
        let after = if late {
            self.draw.ms(100, 600)
        } else {
            self.draw.ms(1, 40)
        };
        self.flight.push((now() + after, msg));
    }

    fn pod(&mut self, name: &'static str) -> &mut Pod {
        self.pods.get_mut(name).expect("a pod of the model")
    }

    /// The writer `member`'s handling of a write: "not the owner" or the
    /// hand-on, else the shard check and the place.
    fn serve(&mut self, member: &'static str, write: Write) {
        let owner = self.record.owner(write.item);
        if owner != Some(member) {
            let group = self.record.assignments[write.item].group;
            if self.design == Design::SenderEpoch {
                let mine = WRITERS.iter().position(|w| *w == member).expect("a writer");
                let epoch = self.record.seats[mine].epoch;
                self.events.push(Ev::Passed(member, write.pod, write.seq));
                self.flight
                    .push((now() + self.draw.ms(1, 40), Msg::Handed(write, mine, epoch)));
            } else {
                let token = self.record.token(write.item);
                self.answer(write, Said::NotTheOwner(group, token));
            }
            return;
        }
        let said = self.record_write(write);
        self.answer(write, said);
    }

    fn record_write(&mut self, write: Write) -> Said {
        let chain = match (self.design, write.shard) {
            (Design::NoToken, _) | (_, None) => Token::default(),
            (_, Some(token)) => {
                let row = self.store.shards.entry(INSTANCE).or_default();
                if admit(row, token).is_err() {
                    return Said::ShardFenced;
                }
                token
            }
        };
        let place = self.places.entry((INSTANCE, chain)).or_insert(0);
        if write.seq <= *place {
            Said::AlreadyRecorded
        } else if write.seq == *place + 1 {
            *place = write.seq;
            self.rows.push((write.pod, write.seq));
            self.events.push(Ev::Recorded(write.pod, write.seq, chain));
            Said::Recorded
        } else {
            Said::OutOfSequence
        }
    }

    fn answer(&mut self, write: Write, said: Said) {
        self.send(Msg::Answer(write.pod, write.attempt, said));
    }

    /// The broker: each message whose time came delivered.
    fn deliver(&mut self) {
        let at = now();
        let (due, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.flight)
            .into_iter()
            .partition(|(when, _)| *when <= at);
        self.flight = kept;
        for (_, msg) in due {
            match msg {
                Msg::Write(write) => self.serve(WRITERS[write.group], write),
                Msg::Handed(write, from, epoch) => {
                    if self.record.seats[from].epoch != epoch {
                        self.answer(write, Said::AskAgain);
                    } else {
                        let said = self.record_write(write);
                        self.answer(write, said);
                    }
                }
                Msg::Answer(pod, attempt, said) => self.pod(pod).inbox.push((attempt, said)),
            }
        }
    }
}

/// A pod's sidecar: its take, then its chain, one write at a time.
async fn pod(world: Shared, name: &'static str) -> turmoil::Result {
    let tick = Duration::from_millis(1);
    while !world.borrow().pods[name].started {
        tokio::time::sleep(tick).await;
    }
    {
        let mut w = world.borrow_mut();
        let token = (w.design != Design::NoToken).then(|| {
            let token = w.record.take_shard(INSTANCE, name);
            // Raised before the take is answered (M5 6.7).
            let row = w.store.shards.entry(INSTANCE).or_default();
            let _ = admit(row, token);
            token
        });
        if let Some(token) = token {
            w.events.push(Ev::Took(name, token));
        }
        let map = (w.record.assignments[0].group, w.record.token(0));
        let pod = w.pod(name);
        pod.shard = token;
        pod.map = map;
    }
    let mut seq = 1;
    let mut rerouted = 0;
    while seq <= CHAIN {
        let attempt = {
            let mut w = world.borrow_mut();
            w.attempts += 1;
            let attempt = w.attempts;
            let (shard, group) = (w.pods[name].shard, w.pods[name].map.0);
            w.send(Msg::Write(Write {
                pod: name,
                attempt,
                item: 0,
                group,
                shard,
                seq,
            }));
            attempt
        };
        let until = now() + WAIT;
        let said = loop {
            tokio::time::sleep(tick).await;
            let mut w = world.borrow_mut();
            if now() < w.pods[name].frozen_until {
                continue;
            }
            let inbox = std::mem::take(&mut w.pod(name).inbox);
            if let Some((_, said)) = inbox.into_iter().find(|(a, _)| *a == attempt) {
                break Some(said);
            }
            if now() >= until {
                break None;
            }
        };
        // What the answer asks of the pod; any wait is taken after the
        // world is let go.
        let pause = {
            let mut w = world.borrow_mut();
            if let Some(said) = said {
                w.events.push(Ev::Answered(name, seq, said));
            }
            match said {
                Some(Said::Recorded | Said::AlreadyRecorded) => {
                    w.pod(name).done.push(seq);
                    seq += 1;
                    rerouted = 0;
                    None
                }
                Some(Said::NotTheOwner(group, token)) => {
                    // Corrected upward by token; re-sent once to the named
                    // owner; a second refusal goes back to the plugin, which
                    // asks again after its retry-after with a fresh map.
                    let pod = w.pod(name);
                    if token > pod.map.1 {
                        pod.map = (group, token);
                    }
                    rerouted += 1;
                    (rerouted > 1).then_some(Duration::from_secs(1))
                }
                Some(Said::AskAgain) => Some(Duration::from_millis(100)),
                // Not known: the same sequence again, on the same chain.
                None => None,
                Some(Said::ShardFenced | Said::OutOfSequence) => return Ok(()),
            }
        };
        if let Some(pause) = pause {
            tokio::time::sleep(pause).await;
            if rerouted > 1 {
                let mut w = world.borrow_mut();
                let map = (w.record.assignments[0].group, w.record.token(0));
                w.pod(name).map = map;
                rerouted = 0;
            }
        }
    }
    Ok(())
}

fn world(design: Design, seed: u64) -> Shared {
    let record = Record::new(&[Some("w0"), Some("w1")], &[0], &[INSTANCE]);
    let map = (0, record.token(0));
    let pods = PODS
        .into_iter()
        .map(|name| {
            let pod = Pod {
                shard: None,
                started: name == "p1",
                frozen_until: Duration::ZERO,
                map,
                inbox: Vec::new(),
                done: Vec::new(),
            };
            (name, pod)
        })
        .collect();
    Rc::new(RefCell::new(World {
        design,
        draw: Draw::new(seed),
        record,
        store: Store::default(),
        places: BTreeMap::new(),
        rows: Vec::new(),
        pods,
        flight: Vec::new(),
        events: Vec::new(),
        attempts: 0,
    }))
}

/// The seed's faults: `p1` frozen and `p2` started; the range moved.
async fn schedule(world: Shared) -> turmoil::Result {
    let (freeze_at, freeze, start_after, move_at) = {
        let mut w = world.borrow_mut();
        let d = &mut w.draw;
        (
            d.ms(100, 1_000),
            d.ms(300, 1_500),
            d.ms(50, 250),
            d.ms(300, 1_500),
        )
    };
    let until = |at: Duration| tokio::time::sleep(at.saturating_sub(now()));
    let mut moved = false;
    for (at, what) in [(freeze_at, 0), (freeze_at + start_after, 1), (move_at, 2)]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
    {
        until(at).await;
        let mut w = world.borrow_mut();
        match what {
            0 => w.pod("p1").frozen_until = now() + freeze,
            1 => w.pod("p2").started = true,
            _ if !moved => {
                moved = true;
                let read = w.record.assignments[0];
                if let Ok(token) = w.record.move_item(0, 1, read) {
                    w.events.push(Ev::Moved(token));
                }
            }
            _ => {}
        }
    }
    tokio::time::sleep(Duration::from_secs(12)).await;
    Ok(())
}

fn run(design: Design, seed: u64) -> Outcome {
    let world = world(design, seed);
    let mut sim = world::sim(seed, 20);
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
    for name in PODS {
        let world = world.clone();
        sim.host(name, move || pod(world.clone(), name));
    }
    sim.client("schedule", schedule(world.clone()));
    sim.run().expect("the model runs");
    let outcome = judge(&world.borrow());
    outcome
}

fn judge(w: &World) -> Outcome {
    let mut outcome = Outcome::default();
    let mut seen = BTreeMap::new();
    let mut next: BTreeMap<&str, u64> = BTreeMap::new();
    let mut newer_recorded = false;
    for (pod, seq) in &w.rows {
        if seen.insert((*pod, *seq), ()).is_some() {
            outcome
                .broken
                .push(format!("doubled: {pod}'s write {seq} recorded twice"));
        }
        let expected = next.entry(pod).or_insert(1);
        if *seq != *expected {
            outcome.broken.push(format!(
                "order: {pod}'s write {seq} recorded where {expected} was next"
            ));
        }
        *expected = seq + 1;
        match *pod {
            "p2" => newer_recorded = true,
            _ if newer_recorded => outcome.broken.push(format!(
                "older-after-newer: {pod}'s write {seq} recorded after p2's"
            )),
            _ => {}
        }
    }
    for (name, pod) in &w.pods {
        for seq in &pod.done {
            if !seen.contains_key(&(*name, *seq)) {
                outcome.broken.push(format!(
                    "answered-not-recorded: {name}'s write {seq} answered recorded, not recorded"
                ));
            }
        }
        outcome.count("writes answered recorded", pod.done.len() as u64);
    }
    for ev in &w.events {
        match ev {
            Ev::Passed(member, pod, seq) => outcome
                .broken
                .push(format!("passed-on: {member} passed {pod}'s write {seq} on")),
            Ev::Answered(_, _, Said::ShardFenced) => outcome.count("older incarnation fenced", 1),
            Ev::Answered(_, _, Said::NotTheOwner(..)) => outcome.count("not the owner", 1),
            Ev::Answered(_, _, Said::AlreadyRecorded) => outcome.count("already recorded", 1),
            Ev::Answered(_, _, Said::OutOfSequence) => outcome.count("out of sequence", 1),
            _ => {}
        }
    }
    outcome.digest = Outcome::digest_of(&w.events);
    outcome
}

#[test]
fn fast_tier() {
    let record = Tally::of(world::fast(), |seed| run(Design::Record, seed));
    let none = Tally::of(world::fast(), |seed| run(Design::NoToken, seed));
    let sender = Tally::of(world::fast(), |seed| run(Design::SenderEpoch, seed));
    eprintln!(
        "{}\n{}\n{}",
        record.say("noreplay record"),
        none.say("noreplay no-token"),
        sender.say("noreplay sender-epoch")
    );
    assert!(record.red.is_empty(), "{}", record.say("noreplay record"));
    for kind in [
        "older incarnation fenced",
        "already recorded",
        "not the owner",
    ] {
        assert!(
            record.counts.get(kind).copied().unwrap_or(0) > 0,
            "{kind}: {}",
            record.say("noreplay record")
        );
    }
    assert!(
        none.broke("older-after-newer"),
        "{}",
        none.say("noreplay no-token")
    );
    assert!(
        none.broke("answered-not-recorded"),
        "{}",
        none.say("noreplay no-token")
    );
    assert!(
        sender.broke("passed-on"),
        "{}",
        sender.say("noreplay sender-epoch")
    );
}

#[test]
fn the_same_seed_is_the_same_run() {
    for design in [Design::Record, Design::NoToken, Design::SenderEpoch] {
        assert_eq!(run(design, 7).digest, run(design, 7).digest, "{design:?}");
    }
}

#[test]
#[ignore = "the sweep: SIM_SEEDS=<n> cargo test -p meridian-sim -- --ignored"]
fn sweep() {
    for design in [Design::Record, Design::NoToken, Design::SenderEpoch] {
        let tally = Tally::of(world::sweep(), |seed| run(design, seed));
        eprintln!("{}", tally.say(&format!("noreplay {design:?}")));
    }
}
