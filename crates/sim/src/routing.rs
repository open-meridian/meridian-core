//! "Not the owner" (M5 5.3 and 5.4, on M2 3.4 and section 5): a request
//! reaches the item's owner, and a member that does not own it answers so.
//!
//! Read from meridian-design `contract-31`, `spec/identity-and-routing.md`:
//! 5.1 (an asker's map, corrected from a refusal's facts only upward by
//! token), 5.3 (the member's check before any work: no token for the item,
//! or a routed token above its own, is "not the owner", naming the owner
//! where known), 5.4 (one re-route; "no responders" held at the asker and
//! re-asked until the deadline; no answer is "not known"), 5.5 (a frozen
//! member still subscribed answers nothing) and 8 (R1, R6); and from
//! `spec/ownership-is-one-record.md` 5 (a read re-checks the routed token in
//! its answer's snapshot) and 4.1 (the new owner raises before it serves).
//!
//! The world: writer groups 0 (`a0`, standby `b0`) and 1 (`a1`), three
//! items in one store database; two askers whose maps lag; members whose
//! own views of the record lag. Each seed draws a move of item 1 to group 1
//! and a freeze of `a0` with its seat taken by `b0`. The askers read and
//! write the items at random.
//!
//! Checked on every history:
//! - R1 `non-owner-answered`: every answer that serves (a read answered,
//!   a write recorded) comes from a member holding the item's current
//!   token, the record's, when it answered;
//! - R6 `rerouted-twice`: no request is re-sent for ownership more than
//!   once, and none outlives its deadline.
//!
//! Planted variant, red: `Unchecked`, a member that serves without checking
//! what it holds (M5 8's first; R1).
//!
//! Left out: the sender and grant steps (3.4) and the hostile asker (R2),
//! shapes and accounts, a move's let-go and hold (here the switch raises
//! the head at once; `moves` models the steps), the broker's restart,
//! split lake writes.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use crate::record::{Record, Store, Token};
use crate::world::{self, now, Draw, Outcome, Tally};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Design {
    /// M5 as written: the member's check, then the work.
    Record,
    /// Planted: the member serves whatever reaches it.
    Unchecked,
}

const MEMBERS: [&str; 3] = ["a0", "b0", "a1"];
const ASKERS: [&str; 2] = ["s1", "s2"];
const ITEMS: [usize; 3] = [0, 0, 1];
const DEADLINE: Duration = Duration::from_millis(1_500);
const REASK: Duration = Duration::from_millis(50);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Said {
    Served,
    /// "not the owner" or "fenced", naming the owner's group and token
    /// where the member knows it.
    NotTheOwner(Option<(usize, Token)>),
    NoResponders,
}

#[derive(Clone, Copy, Debug)]
struct Ask {
    asker: &'static str,
    id: u64,
    item: usize,
    write: bool,
    routed: Token,
}

#[derive(Debug, Hash)]
enum Ev {
    Took(&'static str, usize),
    Moved(Token),
    Answered(&'static str, u64, &'static str, Said),
    Ended(&'static str, u64, &'static str),
}

struct Member {
    /// The seat it believes it holds: it is subscribed to that group.
    group: Option<usize>,
    /// Its copy of the record, as of its last refresh.
    view: Record,
    frozen_until: Duration,
    refresh_every: Duration,
    next_refresh: Duration,
    inbox: Vec<Ask>,
}

struct World {
    design: Design,
    draw: Draw,
    record: Record,
    store: Store,
    members: BTreeMap<&'static str, Member>,
    /// Each asker's map: item -> (group, token).
    maps: BTreeMap<&'static str, Vec<(usize, Token)>>,
    answers: BTreeMap<(&'static str, u64), Said>,
    flight: Vec<(Duration, Ask, Option<usize>, Option<Said>)>,
    broken: Vec<String>,
    events: Vec<Ev>,
    next_id: u64,
}

type Shared = Rc<RefCell<World>>;

impl World {
    fn member(&mut self, name: &'static str) -> &mut Member {
        self.members.get_mut(name).expect("a member of the model")
    }

    fn map_of(record: &Record) -> Vec<(usize, Token)> {
        (0..ITEMS.len())
            .map(|i| (record.assignments[i].group, record.token(i)))
            .collect()
    }

    /// A publish to group `group`'s subject, or an answer back.
    fn send(&mut self, ask: Ask, group: Option<usize>, said: Option<Said>) {
        if said.is_some() && self.draw.chance(1, 20) {
            return;
        }
        let at = now() + self.draw.ms(1, 20);
        self.flight.push((at, ask, group, said));
    }

    fn refresh(&mut self, name: &'static str) {
        let view = self.record.clone();
        let member = self.member(name);
        // A seat it no longer holds: unsubscribed (M5 5.5, A13).
        member.group = member.group.filter(|g| view.seats[*g].holder == Some(name));
        member.view = view;
    }

    /// The member's answer to one request.
    fn serve(&mut self, name: &'static str, ask: Ask) -> Said {
        let member = &self.members[name];
        let view = &member.view;
        let mine = member
            .group
            .filter(|g| view.assignments[ask.item].group == *g);
        let held = mine.map(|_| view.token(ask.item));
        let named = view
            .owner(ask.item)
            .map(|_| (view.assignments[ask.item].group, view.token(ask.item)));
        if self.design == Design::Record {
            match held {
                None => return Said::NotTheOwner(named),
                Some(token) if ask.routed > token => {
                    self.refresh(name);
                    return Said::NotTheOwner(None);
                }
                Some(_) => {}
            }
        }
        // The work: a write commits under the token held; a read re-checks
        // it in its snapshot (M2 5). Unchecked presents what it believes
        // the item's token is.
        let token = held.unwrap_or_else(|| view.token(ask.item));
        let admitted = if ask.write {
            self.store.commit(ask.item, token).is_ok()
        } else {
            self.store.heads.get(&ask.item).copied().unwrap_or_default() <= token
        };
        if !admitted && self.design == Design::Record {
            // Fenced after the check: it refreshes and names what it learnt.
            self.refresh(name);
            let view = &self.members[name].view;
            let named = (view.assignments[ask.item].group, view.token(ask.item));
            return Said::NotTheOwner(Some(named));
        }
        let current = self.record.token(ask.item);
        if self.record.owner(ask.item) != Some(name) || token < current {
            self.broken.push(format!(
                "non-owner-answered: {name} served {}'s {} {} of item {} under {token}, the record naming {:?} at {current}",
                ask.asker,
                if ask.write { "write" } else { "read" },
                ask.id,
                ask.item,
                self.record.owner(ask.item),
            ));
        }
        Said::Served
    }

    /// The broker: requests to a subscribed member of the group, else "no
    /// responders"; answers to their askers.
    fn deliver(&mut self) {
        let at = now();
        let (due, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.flight)
            .into_iter()
            .partition(|f| f.0 <= at);
        self.flight = kept;
        for (_, ask, group, said) in due {
            match (group, said) {
                (_, Some(said)) => {
                    self.answers.insert((ask.asker, ask.id), said);
                }
                (Some(group), None) => {
                    let serving: Vec<&'static str> = self
                        .members
                        .iter()
                        .filter(|(_, m)| m.group == Some(group))
                        .map(|(n, _)| *n)
                        .collect();
                    if serving.is_empty() {
                        self.send(ask, None, Some(Said::NoResponders));
                    } else {
                        let i = self.draw.below(serving.len() as u64) as usize;
                        self.member(serving[i]).inbox.push(ask);
                    }
                }
                (None, None) => {}
            }
        }
    }
}

async fn member(world: Shared, name: &'static str) -> turmoil::Result {
    loop {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut w = world.borrow_mut();
        if now() < w.members[name].frozen_until {
            continue;
        }
        if now() >= w.members[name].next_refresh {
            w.refresh(name);
            let member = w.member(name);
            member.next_refresh = now() + member.refresh_every;
        }
        for ask in std::mem::take(&mut w.member(name).inbox) {
            let said = w.serve(name, ask);
            w.events.push(Ev::Answered(ask.asker, ask.id, name, said));
            w.send(ask, None, Some(said));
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
    let end = loop {
        {
            let mut w = world.borrow_mut();
            let (group, routed) = w.maps[asker][item];
            let ask = Ask {
                asker,
                id,
                item,
                write,
                routed,
            };
            w.answers.remove(&(asker, id));
            w.send(ask, Some(group), None);
        }
        let said = loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if let Some(said) = world.borrow_mut().answers.remove(&(asker, id)) {
                break Some(said);
            }
            if now() >= deadline {
                break None;
            }
        };
        match said {
            None => break "not known",
            Some(Said::Served) => break "answered",
            Some(Said::NoResponders) => {
                // Held at the asker, never past the deadline: not a
                // re-route (M5 5.4).
                tokio::time::sleep(REASK.min(deadline.saturating_sub(now()))).await;
                if now() >= deadline {
                    break "unavailable";
                }
            }
            Some(Said::NotTheOwner(named)) => {
                if rerouted == 1 {
                    break "unavailable";
                }
                rerouted += 1;
                let mut w = world.borrow_mut();
                let fresh = World::map_of(&w.record);
                let map = w.maps.get_mut(asker).expect("an asker");
                match named {
                    Some((group, token)) if token > map[item].1 => map[item] = (group, token),
                    Some(_) => {}
                    // Naming no owner: the asker reads the map.
                    None => *map = fresh,
                }
            }
        }
    };
    let mut w = world.borrow_mut();
    if rerouted > 1 || now() > deadline + Duration::from_millis(1) {
        w.broken.push(format!(
            "rerouted-twice: {asker}'s request {id} re-routed {rerouted} times, ended {end} at {:?}",
            now()
        ));
    }
    w.events.push(Ev::Ended(asker, id, end));
}

async fn asker(world: Shared, name: &'static str) -> turmoil::Result {
    let mut tasks = Vec::new();
    let mut next_map = Duration::ZERO;
    while now() < Duration::from_secs(4) {
        let (gap, item, write, every) = {
            let mut w = world.borrow_mut();
            let d = &mut w.draw;
            (
                d.ms(5, 30),
                d.below(ITEMS.len() as u64) as usize,
                d.chance(1, 2),
                d.ms(300, 1_000),
            )
        };
        if now() >= next_map {
            let mut w = world.borrow_mut();
            let fresh = World::map_of(&w.record);
            // The map read from the feed: each entry only ever upward.
            let map = w.maps.get_mut(name).expect("an asker");
            for (entry, new) in map.iter_mut().zip(fresh) {
                if new.1 > entry.1 {
                    *entry = new;
                }
            }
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

fn world(design: Design, seed: u64) -> Shared {
    let mut draw = Draw::new(seed);
    let record = Record::new(&[Some("a0"), Some("a1")], &ITEMS, &[]);
    let mut members = BTreeMap::new();
    for name in MEMBERS {
        let group = match name {
            "a0" => Some(0),
            "a1" => Some(1),
            _ => None,
        };
        members.insert(
            name,
            Member {
                group,
                view: record.clone(),
                frozen_until: Duration::ZERO,
                refresh_every: draw.ms(20, 200),
                next_refresh: draw.ms(0, 200),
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
        .map(|a| (a, World::map_of(&record)))
        .collect();
    Rc::new(RefCell::new(World {
        design,
        draw,
        record,
        store,
        members,
        maps,
        answers: BTreeMap::new(),
        flight: Vec::new(),
        broken: Vec::new(),
        events: Vec::new(),
        next_id: 0,
    }))
}

/// The seed's faults: item 1 moved to group 1; `a0` frozen, still
/// subscribed, and its seat taken by `b0`.
async fn schedule(world: Shared) -> turmoil::Result {
    let (move_at, freeze_at, freeze, lapse) = {
        let mut w = world.borrow_mut();
        let d = &mut w.draw;
        (
            d.ms(300, 2_000),
            d.ms(300, 2_000),
            d.ms(300, 1_500),
            d.ms(50, 250),
        )
    };
    let until = |at: Duration| tokio::time::sleep(at.saturating_sub(now()));
    let mut steps = [(move_at, 0), (freeze_at, 1), (freeze_at + lapse, 2)];
    steps.sort();
    for (at, step) in steps {
        until(at).await;
        let mut w = world.borrow_mut();
        match step {
            0 => {
                let read = w.record.assignments[1];
                if let Ok(token) = w.record.move_item(1, 1, read) {
                    // The switch: the head let go and raised at once.
                    w.store.heads.insert(1, token);
                    w.events.push(Ev::Moved(token));
                }
            }
            1 => w.member("a0").frozen_until = now() + freeze,
            _ => {
                let read = w.record.seats[0];
                if w.record.take_seat(0, "b0", read).is_ok() {
                    // The eager raise, then the subscription (M2 4.1).
                    let held = w.record.held_by("b0");
                    for (item, token) in held {
                        let _ = w.store.commit(item, token);
                    }
                    w.member("b0").group = Some(0);
                    w.refresh("b0");
                    w.events.push(Ev::Took("b0", 0));
                }
            }
        }
    }
    Ok(())
}

fn run(design: Design, seed: u64) -> Outcome {
    let world = world(design, seed);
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
    sim.client("schedule", schedule(world.clone()));
    for name in ASKERS {
        sim.client(name, asker(world.clone(), name));
    }
    sim.run().expect("the model runs");
    let w = world.borrow();
    let mut outcome = Outcome {
        broken: w.broken.clone(),
        ..Outcome::default()
    };
    for ev in &w.events {
        match ev {
            Ev::Answered(_, _, _, Said::NotTheOwner(_)) => outcome.count("not the owner", 1),
            Ev::Ended(_, _, end) => outcome.count(end, 1),
            _ => {}
        }
    }
    outcome.digest = Outcome::digest_of(&w.events);
    outcome
}

#[test]
fn fast_tier() {
    let record = Tally::of(world::fast(), |seed| run(Design::Record, seed));
    let unchecked = Tally::of(world::fast(), |seed| run(Design::Unchecked, seed));
    eprintln!(
        "{}\n{}",
        record.say("routing record"),
        unchecked.say("routing unchecked")
    );
    assert!(record.red.is_empty(), "{}", record.say("routing record"));
    assert!(
        record.counts.get("not the owner").copied().unwrap_or(0) > 0,
        "{}",
        record.say("routing record")
    );
    assert!(
        unchecked.broke("non-owner-answered"),
        "{}",
        unchecked.say("routing unchecked")
    );
}

#[test]
fn the_same_seed_is_the_same_run() {
    for design in [Design::Record, Design::Unchecked] {
        assert_eq!(run(design, 7).digest, run(design, 7).digest, "{design:?}");
    }
}

#[test]
#[ignore = "the sweep: SIM_SEEDS=<n> cargo test -p meridian-sim -- --ignored"]
fn sweep() {
    for design in [Design::Record, Design::Unchecked] {
        let tally = Tally::of(world::sweep(), |seed| run(design, seed));
        eprintln!("{}", tally.say(&format!("routing {design:?}")));
    }
}
