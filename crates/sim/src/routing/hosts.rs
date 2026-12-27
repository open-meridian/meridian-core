//! The routing model's hosts: the members, the askers, the hostile asker
//! and the schedule; the world a seed draws, and one run.

use super::*;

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
            w.member(name).unread = true;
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
                confirmed: Duration::ZERO,
                frozen,
                cut,
                lease_cut,
                thawing: false,
                unread: false,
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
    let seats = record.seats.clone();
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
        raises: BTreeMap::new(),
        seat_heads: [seats[0].epoch, seats[1].epoch],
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
                    w.raises.entry(1).or_default().push((token, now()));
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
                    w.raises.entry(item).or_default().push((token, now()));
                    let seq = match w.design {
                        Design::StaleFold => w.cas_marks.get(&item).copied().unwrap_or(0),
                        _ => w.seqs[item],
                    };
                    w.member("b0").held.insert(item, (token, seq));
                    // Its takeover row: "token T starts here" (M2 2.4).
                    let at = (token, w.seqs[item]);
                    w.heard(item, at);
                }
                w.seat_heads[0] = w.members["b0"].view.seats[0].epoch;
                w.member("b0").confirmed = now();
                w.member("b0").group = Some(0);
                w.event(Ev::Raised);
            }
        }
    }
    Ok(())
}

pub(super) fn run(design: Design, seed: u64) -> Outcome {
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
    w.after_run(&mut outcome);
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
