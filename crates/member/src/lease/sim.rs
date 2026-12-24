//! The lease under a simulated network (step 3b part 3; ruling 1105:
//! turmoil): three members of a component electing a writer through an API
//! server that is a host of its own on a network turmoil runs, in virtual
//! time, with links cut and healed and messages held and let go on a
//! schedule each seed draws differently.
//!
//! Held to the lease's one property, which the epoch backs in the store:
//! at no moment do two members both believe they may write. A member may
//! write from the moment a look answers [`Standing::Held`] until its renew
//! deadline after the renew that answered it, as the member's own loop
//! holds it (step-down before the lease ends); the windows of any two
//! members never overlap, whatever the network did.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::*;

const PORT: u16 = 7000;
const MEMBERS: [&str; 3] = ["lake-a", "lake-b", "lake-c"];

fn to_json(record: &Record) -> Value {
    json!({
        "holder": record.holder,
        "duration_seconds": record.duration_seconds,
        "acquire_time": record.acquire_time,
        "renew_time": record.renew_time,
        "transitions": record.transitions,
        "resource_version": record.resource_version,
        "uid": record.uid,
    })
}

fn from_json(value: &Value) -> Record {
    Record {
        holder: value["holder"].as_str().unwrap_or_default().into(),
        duration_seconds: value["duration_seconds"].as_u64().unwrap_or(0),
        acquire_time: value["acquire_time"].as_str().unwrap_or_default().into(),
        renew_time: value["renew_time"].as_str().unwrap_or_default().into(),
        transitions: value["transitions"].as_u64().unwrap_or(0),
        resource_version: value["resource_version"]
            .as_str()
            .unwrap_or_default()
            .into(),
        uid: value["uid"].as_str().unwrap_or_default().into(),
        metadata: Value::Null,
    }
}

/// The API server's one Lease, every write conditional on the version read,
/// as Kubernetes keeps it.
fn answer(held: &RefCell<Option<Record>>, asked: &Value) -> Value {
    let mut held = held.borrow_mut();
    match asked["verb"].as_str() {
        Some("get") => json!({ "record": held.as_ref().map(to_json) }),
        Some("create") => {
            if held.is_some() {
                return json!({ "conflict": true });
            }
            let mut record = from_json(&asked["record"]);
            record.resource_version = "1".into();
            *held = Some(record);
            json!({ "version": "1" })
        }
        Some("update") => {
            let record = from_json(&asked["record"]);
            match held.as_ref() {
                Some(current) if current.resource_version == record.resource_version => {
                    let next =
                        (current.resource_version.parse::<u64>().unwrap_or(0) + 1).to_string();
                    let mut record = record;
                    record.resource_version = next.clone();
                    *held = Some(record);
                    json!({ "version": next })
                }
                _ => json!({ "conflict": true }),
            }
        }
        _ => json!({ "error": "no such verb" }),
    }
}

/// The API server reached over turmoil's network, one request a connection,
/// each bounded as [`KubeLeases`] bounds its own by the renew interval.
struct Net {
    within: Duration,
}

impl Net {
    async fn ask(&self, asked: Value) -> Result<Value, String> {
        let exchange = async {
            let stream = turmoil::net::TcpStream::connect(("api", PORT))
                .await
                .map_err(|failed| failed.to_string())?;
            let (read, mut write) = tokio::io::split(stream);
            let mut line = asked.to_string();
            line.push('\n');
            write
                .write_all(line.as_bytes())
                .await
                .map_err(|failed| failed.to_string())?;
            let mut said = String::new();
            BufReader::new(read)
                .read_line(&mut said)
                .await
                .map_err(|failed| failed.to_string())?;
            serde_json::from_str::<Value>(&said).map_err(|failed| failed.to_string())
        };
        tokio::time::timeout(self.within, exchange)
            .await
            .map_err(|_| "the API server did not answer within the renew interval".to_string())?
    }

    fn wrote(said: Value) -> Result<Wrote, String> {
        if said["conflict"].as_bool() == Some(true) {
            return Ok(Wrote::Conflict);
        }
        said["version"]
            .as_str()
            .map(|version| Wrote::Done(version.into()))
            .ok_or_else(|| format!("the API server said {said}"))
    }
}

impl Leases for Net {
    async fn get(&self, _name: &str) -> Result<Option<Record>, String> {
        let said = self.ask(json!({ "verb": "get" })).await?;
        Ok(said["record"]
            .as_object()
            .map(|_| from_json(&said["record"])))
    }

    async fn create(&self, _name: &str, record: &Record) -> Result<Wrote, String> {
        Self::wrote(
            self.ask(json!({ "verb": "create", "record": to_json(record) }))
                .await?,
        )
    }

    async fn update(&self, _name: &str, record: &Record) -> Result<Wrote, String> {
        Self::wrote(
            self.ask(json!({ "verb": "update", "record": to_json(record) }))
                .await?,
        )
    }
}

/// A member's window to write: from when it learned it held the lease to
/// its renew deadline after the renew that told it, in virtual time.
#[derive(Debug, Clone)]
struct Window {
    member: &'static str,
    from: Duration,
    until: Duration,
}

/// A small, seeded generator for the fault schedule: the same seed, the
/// same run.
struct Draw(u64);

impl Draw {
    fn next(&mut self) -> u64 {
        // SplitMix64.
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Virtual time since the simulation began, the same on every host.
fn elapsed() -> Duration {
    turmoil::sim_elapsed().unwrap_or_default()
}

/// One run: the members electing for `seconds` of virtual time while the
/// schedule drawn from `seed` cuts, holds and heals their links to the API
/// server. Every window each member held, and how many times the lease
/// changed hands.
/// The API server, a host of its own, keeping the one Lease in `kept`.
fn serve(sim: &mut turmoil::Sim<'_>, kept: Rc<RefCell<Option<Record>>>) {
    sim.host("api", move || {
        let held = Rc::clone(&kept);
        async move {
            let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
            loop {
                let (stream, _) = listener.accept().await?;
                let held = Rc::clone(&held);
                tokio::task::spawn_local(async move {
                    let (read, mut write) = tokio::io::split(stream);
                    let mut asked = String::new();
                    if BufReader::new(read).read_line(&mut asked).await.is_err() {
                        return;
                    }
                    let Ok(asked) = serde_json::from_str::<Value>(&asked) else {
                        return;
                    };
                    let mut said = answer(&held, &asked).to_string();
                    said.push('\n');
                    let _ = write.write_all(said.as_bytes()).await;
                });
            }
        }
    });
}

fn election(seed: u64, seconds: u64) -> (Vec<Window>, usize) {
    let windows: Rc<RefCell<Vec<Window>>> = Rc::default();
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(seconds + 30))
        .tick_duration(Duration::from_millis(10))
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(40))
        .rng_seed(seed)
        .build();
    let lease: Rc<RefCell<Option<Record>>> = Rc::default();
    serve(&mut sim, Rc::clone(&lease));
    for member in MEMBERS {
        let windows = Rc::clone(&windows);
        sim.host(member, move || {
            let windows = Rc::clone(&windows);
            async move {
                let settings = Settings {
                    name: "release-lake".into(),
                    holder: member.into(),
                    renew: Duration::from_secs(2),
                    duration: Duration::from_secs(6),
                };
                let deadline = settings.renew_deadline();
                let mut elector = Elector::new(
                    Net {
                        within: settings.renew,
                    },
                    settings,
                );
                loop {
                    let asked_at = elapsed();
                    let now = tokio::time::Instant::now().into_std();
                    let wall = asked_at.as_nanos() as i64;
                    if let Ok(Standing::Held) = elector.look(now, wall).await {
                        windows.borrow_mut().push(Window {
                            member,
                            from: elapsed(),
                            until: asked_at + deadline,
                        });
                    }
                    tokio::time::sleep(elector.settings().look_every()).await;
                }
            }
        });
    }
    // The schedule: every simulated second, perhaps a member's link to the
    // API server cut (a partition), held (messages delayed until let go), or
    // healed; never more than one member cut at a time, so a writer can
    // always be elected and the property is tested, not starved.
    sim.client("schedule", async move {
        let mut draw = Draw(seed);
        let mut cut: Option<&'static str> = None;
        let mut held: Option<&'static str> = None;
        while elapsed() < Duration::from_secs(seconds) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            match draw.below(10) {
                0 | 1 if cut.is_none() => {
                    let member = MEMBERS[draw.below(3) as usize];
                    turmoil::partition(member, "api");
                    cut = Some(member);
                }
                2 if held.is_none() => {
                    let member = MEMBERS[draw.below(3) as usize];
                    turmoil::hold(member, "api");
                    held = Some(member);
                }
                3..=5 => {
                    if let Some(member) = cut.take() {
                        turmoil::repair(member, "api");
                    }
                }
                6 => {
                    if let Some(member) = held.take() {
                        turmoil::release(member, "api");
                    }
                }
                _ => {}
            }
        }
        Ok(())
    });
    sim.run().expect("the simulation runs");
    let changes = lease
        .borrow()
        .as_ref()
        .map_or(0, |r| r.transitions as usize);
    let windows = windows.borrow().clone();
    (windows, changes)
}

/// Each pair of windows held by different members, overlapping.
fn overlaps(windows: &[Window]) -> Vec<(Window, Window)> {
    let mut found = Vec::new();
    for (i, a) in windows.iter().enumerate() {
        for b in &windows[i + 1..] {
            if a.member != b.member && a.from < b.until && b.from < a.until {
                found.push((a.clone(), b.clone()));
            }
        }
    }
    found
}

#[test]
fn under_cut_held_and_healed_links_no_two_members_may_write_at_once() {
    let mut handed = 0;
    for seed in 0..24 {
        let (windows, changes) = election(seed, 240);
        assert!(
            !windows.is_empty(),
            "seed {seed}: no member ever held the lease"
        );
        let both = overlaps(&windows);
        assert!(
            both.is_empty(),
            "seed {seed}: two members could write at once: {:?}",
            &both[..both.len().min(3)]
        );
        handed += changes;
    }
    // The schedule did move the lease about: the property was tested across
    // takeovers, not over one quiet holder.
    assert!(handed > 24, "the lease changed hands only {handed} times");
}

#[test]
fn a_run_is_the_same_run_for_the_same_seed() {
    let (a, ca) = election(7, 60);
    let (b, cb) = election(7, 60);
    assert_eq!(ca, cb);
    let at = |w: &[Window]| {
        w.iter()
            .map(|w| (w.member, w.from, w.until))
            .collect::<Vec<_>>()
    };
    assert_eq!(at(&a), at(&b));
}

// ── A broker that refuses (M2 4.1.2; DL 2026-12-23, "A leased component's
// roll across a grammar change", and its third round) ────────────────────
//
// A model of the rule, not the member's code: the real `Elector` over the
// same simulated API server, and beside it a broker of three servers, each
// of which takes or refuses a member's change log traffic. A member is on
// one server at a time, so what it is refused is its own, and its
// connection's: made again, it is on another server, which may take it.
//
// - **The gate.** A standby takes the Lease only on a connection whose
//   server takes its ask; refused, it watches, and once a lease duration
//   makes its connection again.
// - **The release, by this cause.** A writer refused on its connection for
//   one lease duration makes its connection again; refused there too it
//   releases its Lease and comes back as a standby; taken, it goes on.
//
// What the model leaves out, each a way the member's code differs from it
// (the review of ebbdb1e5..c2c7e322, F9):
// - the second an ask takes, and a connection on which nothing has been
//   asked yet: a member here knows at once what its server does, where the
//   code waits up to 6 s for the connection made and then for the
//   subscription to settle on it;
// - one yes or no for two grants: a server here takes or refuses both the
//   ask's publish and the change log's subscription. In the code an ask
//   taken and a subscription refused would repeat: take, step down, take;
// - every failure but a refusal: no broker down, no connection lost, no
//   API call failed at the release, no link cut in this election. A broker
//   down for every member with the writer gone is shown by no model;
// - a member's name: it keeps one after a release. In the code the process
//   that comes back has another, so a Lease whose release failed names a
//   process that has ended until it lapses, and the store has no writer
//   for up to one lease duration longer (standing.rs);
// - where a connection made again lands: here always on another server.
//   The real client may land where it left, so a writer one server of
//   three refuses can step down though two would take it.

/// What a run of the model saw.
#[derive(Debug, Default, Clone, PartialEq)]
struct Refusing {
    /// Each take of the Lease: who, when, and whether its server refused it.
    takes: Vec<(&'static str, Duration, bool)>,
    /// Each release by this cause: who and when.
    releases: Vec<(&'static str, Duration)>,
    /// Who held the Lease at the end, and whether its server refused it.
    last: Option<(String, bool)>,
}

/// Three members under a broker whose servers refuse as `refuses` says at
/// each second (`refuses(second)[server]`), for `seconds`, with the gate or
/// the planted variant without it.
fn refused_election(
    seed: u64,
    seconds: u64,
    gate: bool,
    refuses: fn(u64) -> [bool; 3],
) -> Refusing {
    refused_election_of(MEMBERS.len(), seed, seconds, gate, refuses)
}

/// [`refused_election`] with the first `members` of the three only.
fn refused_election_of(
    members: usize,
    seed: u64,
    seconds: u64,
    gate: bool,
    refuses: fn(u64) -> [bool; 3],
) -> Refusing {
    let saw: Rc<RefCell<Refusing>> = Rc::default();
    let on: Rc<RefCell<[usize; 3]>> = Rc::new(RefCell::new([0; 3]));
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(seconds + 30))
        .tick_duration(Duration::from_millis(10))
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(40))
        .rng_seed(seed)
        .build();
    let lease: Rc<RefCell<Option<Record>>> = Rc::default();
    serve(&mut sim, Rc::clone(&lease));
    for (index, member) in MEMBERS.into_iter().take(members).enumerate() {
        let (saw, on) = (Rc::clone(&saw), Rc::clone(&on));
        sim.host(member, move || {
            let (saw, on) = (Rc::clone(&saw), Rc::clone(&on));
            async move {
                let settings = || Settings {
                    name: "release-lake".into(),
                    holder: member.into(),
                    renew: Duration::from_secs(2),
                    duration: Duration::from_secs(6),
                };
                let elector = |settings: Settings| {
                    Elector::new(
                        Net {
                            within: settings.renew,
                        },
                        settings,
                    )
                };
                let duration = settings().duration;
                let mut draw = Draw(seed.wrapping_mul(31).wrapping_add(index as u64));
                on.borrow_mut()[index] = draw.below(3) as usize;
                let mut member_elector = elector(settings());
                let (mut writing, mut since) = (false, None::<Duration>);
                loop {
                    tokio::time::sleep(member_elector.settings().look_every()).await;
                    let at = elapsed();
                    let now = tokio::time::Instant::now().into_std();
                    let refused = |on: &Rc<RefCell<[usize; 3]>>| {
                        refuses(elapsed().as_secs())[on.borrow()[index]]
                    };
                    // Refused on one connection for a lease duration: the
                    // connection made again, on another server.
                    let mut again = false;
                    if refused(&on) {
                        let from = *since.get_or_insert(at);
                        if at - from >= duration {
                            let next = (on.borrow()[index] + 1 + draw.below(2) as usize) % 3;
                            on.borrow_mut()[index] = next;
                            (since, again) = (None, true);
                        }
                    } else {
                        since = None;
                    }
                    if writing && again && refused(&on) {
                        // Refused there too: the release, by this cause.
                        member_elector.release(at.as_nanos() as i64).await;
                        saw.borrow_mut().releases.push((member, at));
                        member_elector = elector(settings());
                        writing = false;
                        continue;
                    }
                    if !writing && gate && refused(&on) {
                        let _ = member_elector.watch(now).await;
                        continue;
                    }
                    let held = matches!(
                        member_elector.look(now, at.as_nanos() as i64).await,
                        Ok(Standing::Held)
                    );
                    if held && !writing {
                        saw.borrow_mut().takes.push((member, at, refused(&on)));
                    }
                    writing = held;
                }
            }
        });
    }
    sim.client("clock", async move {
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        Ok(())
    });
    sim.run().expect("the simulation runs");
    let mut saw = saw.borrow().clone();
    saw.last = lease
        .borrow()
        .as_ref()
        .filter(|record| !record.holder.is_empty())
        .map(|record| {
            let index = MEMBERS.iter().position(|m| *m == record.holder);
            let refused = index.is_none_or(|i| refuses(seconds)[on.borrow()[i]]);
            (record.holder.clone(), refused)
        });
    saw
}

fn every_server(_: u64) -> [bool; 3] {
    [true; 3]
}

fn all_but_the_last(_: u64) -> [bool; 3] {
    [true, true, false]
}

/// A broker rolled back under its members: its first server refuses from
/// 30 s, its second from 60 s, its third never.
fn rolled_one_at_a_time(second: u64) -> [bool; 3] {
    [second >= 30, second >= 60, false]
}

#[test]
fn a_broker_that_refuses_every_member_moves_no_seat() {
    for seed in 0..12 {
        let saw = refused_election(seed, 120, true, every_server);
        assert_eq!(
            saw,
            Refusing::default(),
            "seed {seed}: every member refused, and the Lease was taken or released"
        );
    }
}

#[test]
fn the_first_member_a_server_takes_holds_the_lease_and_the_takes_are_bounded() {
    for seed in 0..12 {
        // Two servers refuse for good: a member on one of them makes its
        // connection again each lease duration until the third takes it.
        let saw = refused_election(seed, 120, true, all_but_the_last);
        assert_eq!(
            (saw.takes.len(), saw.releases.len()),
            (1, 0),
            "seed {seed}: one take, on the server that takes, and no release: {saw:?}"
        );
        assert!(
            !saw.takes[0].2 && saw.takes[0].1 < Duration::from_secs(60),
            "seed {seed}: taken while refused, or not within the bound: {saw:?}"
        );
        // A broker rolled under them: a writer refused on one connection and
        // taken on the next moves no seat; refused on both it releases, once
        // for each server that turned, and the seat ends on a server that
        // takes its holder.
        let saw = refused_election(seed, 180, true, rolled_one_at_a_time);
        assert!(
            saw.releases.len() <= 2 && saw.takes.len() == saw.releases.len() + 1,
            "seed {seed}: a release for each server that turned at most, and a take after each: \
             {saw:?}"
        );
        assert!(
            saw.takes.iter().all(|(_, _, refused)| !refused),
            "seed {seed}: a member took the Lease on a server that refused it: {saw:?}"
        );
        assert!(
            matches!(&saw.last, Some((_, false))),
            "seed {seed}: at the end no member holds the Lease on a server that takes it: {saw:?}"
        );
    }
}

/// A rollback across the grammar, whole: every server of the broker turns
/// to refusing, one at a time, at 30 s, 60 s and 90 s.
fn every_server_rolled_one_at_a_time(second: u64) -> [bool; 3] {
    [second >= 30, second >= 60, second >= 90]
}

/// Whether one rollback can step the same writer down twice (the second
/// pass's first risk), and how often at most. It can: a writer that
/// released comes back a standby, and on a server not rolled yet its ask
/// is taken, so where no other member takes the free Lease first it takes
/// its own again, and is refused again when that server rolls. Each
/// release needs a server that turned since the member's take -- a take
/// is only ever on a server that takes it, and a member leaves a server
/// only refused there -- so one member releases at most once for each
/// server of the broker, and all of them together no oftener: three here.
/// With every server rolled the Lease ends free, and no take was ever on
/// a server that refused its taker.
///
/// Shown on a writer alone, the worst case: the kept writer with no
/// member of the release rolled back to standing by yet, back as a
/// standby at its next look. Of 96 seeds 21 release it twice and none
/// oftener: a member here always moves to another server, so its first
/// release waits for the second server to turn. A real client may land at
/// the server it left, which is how the third could come; the bound is
/// three. With three members of its release beside each other the bound
/// is the same, and it is for all of them together.
#[test]
fn one_rollback_steps_a_member_down_at_most_once_for_each_server_of_the_broker() {
    let (mut most, mut twice) = (0, Vec::new());
    for (members, seeds) in [(1, 0..96), (3, 0..48)] {
        for seed in seeds {
            let saw =
                refused_election_of(members, seed, 180, true, every_server_rolled_one_at_a_time);
            assert!(
                saw.releases.len() <= 3,
                "{members} member(s), seed {seed}: more releases than servers that turned: {saw:?}"
            );
            assert!(
                saw.takes.iter().all(|(_, _, refused)| !refused),
                "{members} member(s), seed {seed}: a take on a server that refused it: {saw:?}"
            );
            assert_eq!(
                saw.last, None,
                "{members} member(s), seed {seed}: every server refuses, and the Lease is held: \
                 {saw:?}"
            );
            for member in MEMBERS {
                let released = saw.releases.iter().filter(|r| r.0 == member).count();
                let took = saw.takes.iter().filter(|t| t.0 == member).count();
                assert!(
                    released <= took,
                    "{members} member(s), seed {seed}: {member} released {released} times on \
                     {took} takes: {saw:?}"
                );
                if members == 1 {
                    most = most.max(released);
                    if released >= 2 {
                        twice.push((seed, released));
                    }
                }
            }
        }
    }
    println!(
        "a writer alone: the most it released in one rollback: {most}; twice or more in {} of 96 \
         seeds: {twice:?}",
        twice.len()
    );
    assert!(
        most >= 2,
        "no seed showed a writer alone released twice in one rollback: the second step-down \
         was not shown"
    );
}

/// The planted variant: the release without its gate. The member that
/// released takes its own Lease back and releases again, for as long as
/// the broker refuses it, a `change` row each time.
#[test]
fn without_the_gate_a_broker_that_refuses_every_member_moves_the_seat_again_and_again() {
    let saw = refused_election(3, 120, false, every_server);
    assert!(
        saw.takes.len() >= 5 && saw.releases.len() >= 4,
        "the variant with no gate was not caught: {saw:?}"
    );
    assert!(saw.takes.iter().all(|(_, _, refused)| *refused));
}
