//! No replay: the publisher incarnation and its sequence (M5 section 6, on
//! M2 3.3 and 4.4 and M4 3.2).
//!
//! Read from meridian-design main at 5c807432 (design#96),
//! `spec/identity-and-routing.md` (M5): 6 (the incarnation of an instance's
//! shard is the token of its `shard` row, minted by the take, never a
//! number the sidecar makes; the take raises the shard row before it is
//! answered; the writer holds the row `FOR SHARE` to the end of the write's
//! transaction and compares the shard token, lower refused `SHARD_FENCED`,
//! then the publisher's place: repeat, next or out of sequence; a new token
//! starts a new chain at 1), 5.4 (the sidecar re-sends the same sequence on
//! the same chain after "not known"; one re-route on an ownership refusal;
//! a refusal that answers a re-send refuses that attempt only, and the act
//! stays "not known" to the plugin), 5.5 and 8 (R1, R3, R4, R5, R7 and the
//! planted variants). And `spec/the-lakes-write-path.md` (M4): 3.2 (a write
//! names its sequence `n` and the one it follows, `a`; "out of sequence"
//! names the place, and the sidecar re-sends from there) and 3.4 (a bounded
//! number of unacknowledged writes per publisher chain).
//!
//! The world: one instance `x` whose sidecar pod `p1` freezes at a drawn
//! time and whose second pod `p2` starts at another and takes the shard (a
//! rollout, the old pod frozen or still writing). Two thirds of the seeds
//! draw a restart in place of one pod, which takes again (`p1`'s only if it
//! is still running: 584 of the first 1,000 seeds restart); on a quarter
//! `p1` is a sidecar of the last version, which takes nothing and stamps
//! no incarnation. Two lake writers, `w0` and `w1`, one per writer group, in
//! one database; group 0's seat is taken again from time to time; the
//! instance's range moves from group 0 to group 1 at a drawn time, so the
//! pods' maps go stale. The broker delays some writes past later ones and
//! loses some answers. The plugin hands its sidecar an act every 10 to 50
//! ms, and a pod keeps up to `WINDOW` writes of its chain unanswered. A
//! write's transaction reads its shard row, then commits 1 to 20 ms later
//! (a COMMIT can wait for a standby), so a take can fall between the two.
//!
//! Checked on every history, keyed by incarnation (a pod's life, from its
//! take), never by pod name:
//! - R3 `doubled`: no act is recorded twice. Within one incarnation, by
//!   the place: acts are not sent again on a later incarnation's chain;
//! - R4 `answered-not-recorded`: an act answered recorded is recorded;
//! - R4 `refused-but-recorded`: no act whose final answer to the plugin is
//!   a refusal is recorded (M5 5.4);
//! - R5 `order`: each incarnation's writes are recorded in sequence order,
//!   from 1, with no gap;
//! - R7 `older-after-take`: no write of an older incarnation is recorded
//!   after a newer one's take was answered (T15);
//! - R1 `passed-on`: every write is recorded by the member it was
//!   addressed to, the owner when its transaction read;
//! - `newest-stalled`: the newest incarnation records its whole chain.
//!
//! Planted variants, each red:
//! - `NoToken`, a sidecar that stamps no token (today's one-pod instance,
//!   `crates/bus/src/router.rs:315-318`): no shard check and one place per
//!   instance (R7, R4);
//! - `SenderEpoch`, #129's Q8 (b) as M5 8 restates it: a member that is not
//!   the owner passes the write on with its own seat epoch, and the owner
//!   refuses a stale one (R1; the seat changes make that refusal run);
//! - `NewSeqOnNotKnown`, M5 8's R3 variant: "not known" re-sent with a new
//!   sequence (R3);
//! - `LazyRaise`: the take raises no shard row; the newer incarnation's
//!   first write does (R7);
//! - `UnheldShardRead`: the write reads its shard row without holding it
//!   (M2 3.3), so a take's raise commits between its read and its commit
//!   (R7);
//! - `PlaceByGroup`: the place kept per writer group, not per database, so
//!   after the move the chain meets an empty place (`newest-stalled`);
//! - `NoGapCheck`: the place records any `n` above it, whatever `a` (R5);
//! - `IdempotentTake`: a take by the pod the row already names answers the
//!   token it holds, so a restarted sidecar's sequence 1 is a repeat (M2
//!   4.4 point 1) (R4);
//! - `TokenlessAdmitted`: the writer admits a write with no incarnation on
//!   a chain of its own, as `shard_fence.rs` does for an instance that never
//!   took (R7). M5 as written refuses it (M2 3.3 and 4.4: every instance
//!   takes its shard at every start).
//!
//! Left out, each with its home:
//! - R3 across incarnations: a write committed and never acknowledged, sent
//!   again by the plugin on a new incarnation's chain, is settled by decision
//!   8's sameness (M4 3.2, "A sidecar's restart"; roadmap v32 item 5). Until
//!   then it leaves a second version (item 180), a known gap; the sameness
//!   model is M4's own (M4 9, invariant 2).
//! - M5 8's other planted variants: a re-send with a new key, a store that
//!   ignores keys copied by a move and a source that drops held writes at
//!   the switch go to `moves` at v32.3, a known gap until then; the store
//!   that reads the sender from the envelope (R2) goes to `routing`.
//! - More than one database: "raised in every database" is one raise here,
//!   and a move to another database (the place does not move) is `moves`'.
//! - Ownership is read from the record when the transaction reads (the
//!   head's compare and the member's own check are `routing`'s), and the
//!   take mints with no compare-and-set (M2 4.4 point 3).
//! - The deadline: a fixed wait for an answer, R4's "by its deadline"
//!   unchecked, and no sequence refused past its deadline and skipped (M4
//!   3.2's A15); a writer's failover (the `token` model).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use crate::record::{admit, Record, Store, Token};
use crate::world::{self, now, Draw, Faults, Outcome, Tally};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Design {
    /// M5 as written: the record's shard token, its own chain, no hand-on.
    Record,
    /// Planted: no token stamped, so no shard check and one place.
    NoToken,
    /// Planted: a non-owner passes the write on with its sender epoch.
    SenderEpoch,
    /// Planted (M5 8, R3): "not known" re-sent with a new sequence.
    NewSeqOnNotKnown,
    /// Planted (T15, M5 6.7): the take raises no shard row.
    LazyRaise,
    /// Planted (M2 3.3): the shard row read without the hold.
    UnheldShardRead,
    /// Planted (M4 3.2): the place kept per writer group.
    PlaceByGroup,
    /// Planted (M4 3.2): the place admits any sequence above it.
    NoGapCheck,
    /// Planted (M2 4.4 point 1): a take by the holder answers its token.
    IdempotentTake,
    /// Planted (M2 3.3, 4.4): a write with no incarnation admitted.
    TokenlessAdmitted,
}

const DESIGNS: [Design; 10] = [
    Design::Record,
    Design::NoToken,
    Design::SenderEpoch,
    Design::NewSeqOnNotKnown,
    Design::LazyRaise,
    Design::UnheldShardRead,
    Design::PlaceByGroup,
    Design::NoGapCheck,
    Design::IdempotentTake,
    Design::TokenlessAdmitted,
];

const INSTANCE: &str = "x";
const PODS: [&str; 2] = ["p1", "p2"];
const WRITERS: [&str; 2] = ["w0", "w1"];
/// The acts each incarnation sends.
const CHAIN: u64 = 30;
/// M4 3.4's bound on unacknowledged writes per chain (its figure is not
/// set; any small one serves here).
const WINDOW: usize = 3;
const WAIT: Duration = Duration::from_millis(300);
const TICK: Duration = Duration::from_millis(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Said {
    Recorded,
    AlreadyRecorded,
    /// "not the owner", naming the owner's group and its token.
    NotTheOwner(usize, Token),
    ShardFenced,
    /// "out of sequence", naming the place.
    OutOfSequence(u64),
    AskAgain,
}

#[derive(Clone, Copy, Debug)]
struct Write {
    /// The incarnation that sent it (the model's own key, whatever the
    /// design stamped).
    life: usize,
    attempt: u64,
    /// The act it carries, apart from its sequence.
    act: u64,
    item: usize,
    /// The writer group it was addressed to, from the pod's map.
    group: usize,
    shard: Option<Token>,
    /// Its sequence `n`, and the sequence it follows, `a`.
    seq: u64,
    after: u64,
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
    /// A life's take answered: its token, and whether the raise waited for
    /// a write holding the row.
    Took(usize, Option<Token>, bool),
    Moved(Token),
    Seat(u64),
    Crashed(&'static str),
    Recorded {
        life: usize,
        act: u64,
        seq: u64,
        chain: Token,
        addressed: &'static str,
        by: &'static str,
    },
    Answered(usize, u64, Said),
    Passed(&'static str, usize, u64),
}

/// One run of a pod's sidecar: an incarnation.
struct Life {
    pod: &'static str,
    /// Its count among its pod's lives, from 1.
    nth: usize,
    took: bool,
    /// The shard token its take was answered; none if it stamps none.
    token: Option<Token>,
    sent: BTreeSet<u64>,
    /// Acts answered recorded or already recorded.
    done: Vec<u64>,
    /// Acts whose final answer to the plugin was a refusal.
    refused: Vec<u64>,
}

struct Pod {
    started: bool,
    running: bool,
    /// False for a sidecar of the last version: no take, no token.
    stamps: bool,
    frozen_until: Duration,
    /// Its map of item 0: the group and token it last knew.
    map: (usize, Token),
    inbox: Vec<(u64, Said)>,
}

/// A write read and not yet committed.
struct Commit {
    at: Duration,
    write: Write,
    chain: Token,
    by: &'static str,
    /// Whether it holds the shard row.
    held: bool,
}

struct World {
    design: Design,
    draw: Draw,
    record: Record,
    store: Store,
    /// The publisher's places: (instance, group, token) -> the last
    /// sequence. The group is 0 but in `PlaceByGroup`.
    places: BTreeMap<(&'static str, usize, Token), u64>,
    lives: Vec<Life>,
    pods: BTreeMap<&'static str, Pod>,
    flight: Vec<(Duration, Msg)>,
    committing: Vec<Commit>,
    /// Writes holding the shard row `FOR SHARE` to their transaction's end.
    holds: u32,
    /// Takes minted and not yet answered: the life, its token, and whether
    /// its raise has waited.
    takes: Vec<(usize, Token, bool)>,
    events: Vec<(Duration, Ev)>,
    attempts: u64,
    acts: u64,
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

    fn event(&mut self, ev: Ev) {
        self.events.push((now(), ev));
    }

    fn pod(&mut self, name: &'static str) -> &mut Pod {
        self.pods.get_mut(name).expect("a pod of the model")
    }

    /// A pod's start: a new life, and its take. The take mints at the
    /// record at once (M2 4.4) and is answered by the lake once its raise
    /// is done.
    fn start(&mut self, name: &'static str) -> usize {
        let life = self.lives.len();
        let nth = self.lives.iter().filter(|l| l.pod == name).count() + 1;
        self.lives.push(Life {
            pod: name,
            nth,
            took: false,
            token: None,
            sent: BTreeSet::new(),
            done: Vec::new(),
            refused: Vec::new(),
        });
        let stamps = self.pods[name].stamps && self.design != Design::NoToken;
        let pod = self.pod(name);
        pod.running = true;
        pod.inbox.clear();
        if !stamps {
            self.lives[life].took = true;
            self.event(Ev::Took(life, None, false));
            return life;
        }
        let row = self.record.shards[INSTANCE];
        let token = if self.design == Design::IdempotentTake && row.holder == Some(name) {
            Token {
                generation: self.record.generation,
                epoch: row.epoch,
            }
        } else {
            self.record.take_shard(INSTANCE, name)
        };
        if self.design == Design::LazyRaise {
            self.took(life, token, false);
        } else {
            self.takes.push((life, token, false));
        }
        life
    }

    fn took(&mut self, life: usize, token: Token, waited: bool) {
        self.lives[life].took = true;
        self.lives[life].token = Some(token);
        self.event(Ev::Took(life, Some(token), waited));
    }

    /// The writer `member`'s handling of a write: "not the owner" or the
    /// hand-on, else its transaction.
    fn serve(&mut self, member: &'static str, write: Write) {
        if self.record.owner(write.item) != Some(member) {
            let group = self.record.assignments[write.item].group;
            if self.design == Design::SenderEpoch {
                let mine = WRITERS.iter().position(|w| *w == member).expect("a writer");
                let epoch = self.record.seats[mine].epoch;
                self.event(Ev::Passed(member, write.life, write.act));
                let at = now() + self.draw.ms(1, 40);
                self.flight.push((at, Msg::Handed(write, mine, epoch)));
            } else {
                let token = self.record.token(write.item);
                self.answer(write, Said::NotTheOwner(group, token));
            }
            return;
        }
        self.read(member, write, Msg::Write(write));
    }

    /// The write's transaction, its first half: the shard row read and,
    /// as M2 3.3 has it, held `FOR SHARE` to the transaction's end. A read
    /// waits behind a raise that is waiting for the row: assumed, not
    /// verified, that Postgres queues a new `FOR SHARE` behind a waiting
    /// `UPDATE` (if not, writes could starve the take until M2 4.4 point 5
    /// fails it closed: liveness only, R7 holds either way).
    fn read(&mut self, by: &'static str, write: Write, msg: Msg) {
        let (chain, held) = match (self.design, write.shard) {
            (Design::NoToken | Design::TokenlessAdmitted, None) => (Token::default(), false),
            // Every instance takes its shard at every start (M2 4.4).
            (_, None) => return self.answer(write, Said::ShardFenced),
            (_, Some(token)) => {
                if !self.takes.is_empty() {
                    self.flight.push((now() + TICK, msg));
                    return;
                }
                let row = self.store.shards.entry(INSTANCE).or_default();
                if admit(row, token).is_err() {
                    return self.answer(write, Said::ShardFenced);
                }
                let held = self.design != Design::UnheldShardRead;
                if held {
                    self.holds += 1;
                }
                (token, held)
            }
        };
        let at = now() + self.draw.ms(1, 20);
        self.committing.push(Commit {
            at,
            write,
            chain,
            by,
            held,
        });
    }

    /// The second half: the place, the row, the commit; the hold let go.
    fn commit(&mut self, c: Commit) {
        if c.held {
            self.holds -= 1;
        }
        let write = c.write;
        let group = match self.design {
            Design::PlaceByGroup => WRITERS.iter().position(|w| *w == c.by).expect("a writer"),
            _ => 0,
        };
        let key = (INSTANCE, group, c.chain);
        let place = self.places.get(&key).copied().unwrap_or(0);
        let said = if write.seq <= place {
            Said::AlreadyRecorded
        } else if write.after == place || self.design == Design::NoGapCheck {
            self.places.insert(key, write.seq);
            self.event(Ev::Recorded {
                life: write.life,
                act: write.act,
                seq: write.seq,
                chain: c.chain,
                addressed: WRITERS[write.group],
                by: c.by,
            });
            Said::Recorded
        } else {
            Said::OutOfSequence(place)
        };
        self.answer(write, said);
    }

    fn answer(&mut self, write: Write, said: Said) {
        let pod = self.lives[write.life].pod;
        self.send(Msg::Answer(pod, write.attempt, said));
    }

    /// The lake and the broker, each tick: commits due, then the takes'
    /// raises once no write holds the row, then each message due.
    fn deliver(&mut self) {
        let at = now();
        let (due, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.committing)
            .into_iter()
            .partition(|c| c.at <= at);
        self.committing = kept;
        for c in due {
            self.commit(c);
        }
        if self.holds > 0 {
            for take in &mut self.takes {
                take.2 = true;
            }
        } else {
            for (life, token, waited) in std::mem::take(&mut self.takes) {
                // Raised before the take is answered (M5 6.7).
                let row = self.store.shards.entry(INSTANCE).or_default();
                let _ = admit(row, token);
                self.took(life, token, waited);
            }
        }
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
                        let owner = self.record.owner(write.item).expect("an owner");
                        self.read(owner, write, msg);
                    }
                }
                Msg::Answer(pod, attempt, said) => self.pod(pod).inbox.push((attempt, said)),
            }
        }
    }
}

/// One write of a pod's window.
struct Entry {
    act: u64,
    seq: u64,
    attempt: u64,
    /// When its current attempt was sent, while it waits for the answer.
    sent_at: Option<Duration>,
    /// When it is sent again, once its attempt is answered or given up.
    resend_at: Duration,
    /// An earlier attempt's outcome is not known (M5 5.4).
    unknown: bool,
    rerouted: u32,
    /// The map read again from the record before it is sent.
    refresh: bool,
}

/// A pod's sidecar: its take, then its chain, `WINDOW` writes at a time.
/// It keeps nothing across a restart.
async fn pod(world: Shared, name: &'static str) -> turmoil::Result {
    while !world.borrow().pods[name].started {
        tokio::time::sleep(TICK).await;
    }
    let life = world.borrow_mut().start(name);
    while !world.borrow().lives[life].took {
        tokio::time::sleep(TICK).await;
    }
    {
        let mut w = world.borrow_mut();
        let map = (w.record.assignments[0].group, w.record.token(0));
        w.pod(name).map = map;
    }
    let mut window: Vec<Entry> = Vec::new();
    let mut next_seq = 1;
    let mut begun = 0;
    // When the plugin hands the sidecar its next act.
    let mut next_act = now();
    loop {
        tokio::time::sleep(TICK).await;
        let mut w = world.borrow_mut();
        // A frozen pod neither reads its answers nor sends.
        if now() < w.pods[name].frozen_until {
            continue;
        }
        let inbox = std::mem::take(&mut w.pod(name).inbox);
        for (attempt, said) in inbox {
            let Some(i) = window
                .iter()
                .position(|e| e.attempt == attempt && e.sent_at.is_some())
            else {
                continue;
            };
            w.event(Ev::Answered(life, window[i].act, said));
            window[i].sent_at = None;
            match said {
                Said::Recorded | Said::AlreadyRecorded => {
                    let act = window.remove(i).act;
                    w.lives[life].done.push(act);
                }
                Said::NotTheOwner(group, token) => {
                    // Corrected upward by token; re-sent once to the named
                    // owner; a second refusal goes back to the plugin, which
                    // asks again after its retry-after with a fresh map.
                    let pod = w.pod(name);
                    if token > pod.map.1 {
                        pod.map = (group, token);
                    }
                    let e = &mut window[i];
                    e.rerouted += 1;
                    e.resend_at = now();
                    if e.rerouted > 1 {
                        e.rerouted = 0;
                        e.refresh = true;
                        e.resend_at = now() + Duration::from_secs(1);
                    }
                }
                Said::AskAgain => window[i].resend_at = now() + Duration::from_millis(100),
                // Re-sent from the place, in order (M4 3.2); an attempt it
                // supersedes unanswered has an outcome not known.
                Said::OutOfSequence(place) => {
                    let upto = window[i].seq;
                    for e in window.iter_mut().filter(|e| e.seq > place && e.seq <= upto) {
                        if e.sent_at.take().is_some() {
                            e.unknown = true;
                        }
                        e.resend_at = now();
                    }
                }
                // Stand down (M2 3.4). A write whose attempts were all
                // answered, the last a refusal, is refused to the plugin;
                // one sent and unanswered, or with an earlier attempt not
                // known, is "not known" (M5 5.4); one never sent may be
                // refused.
                Said::ShardFenced => {
                    for e in &window {
                        if e.sent_at.is_none() && !e.unknown {
                            w.lives[life].refused.push(e.act);
                        }
                    }
                    w.pod(name).running = false;
                    return Ok(());
                }
            }
        }
        // No answer in time: not known, and the same sequence again on the
        // same chain; the planted variant gives the act a new one.
        for e in &mut window {
            if e.sent_at.is_some_and(|at| now() >= at + WAIT) {
                e.sent_at = None;
                e.unknown = true;
                e.resend_at = now();
                if w.design == Design::NewSeqOnNotKnown {
                    e.seq = next_seq;
                    next_seq += 1;
                }
            }
        }
        window.sort_by_key(|e| e.seq);
        while window.len() < WINDOW && begun < CHAIN && now() >= next_act {
            next_act = now() + w.draw.ms(10, 50);
            w.acts += 1;
            begun += 1;
            window.push(Entry {
                act: w.acts,
                seq: next_seq,
                attempt: 0,
                sent_at: None,
                resend_at: now(),
                unknown: false,
                rerouted: 0,
                refresh: false,
            });
            next_seq += 1;
        }
        for e in &mut window {
            if e.sent_at.is_some() || e.resend_at > now() {
                continue;
            }
            if std::mem::take(&mut e.refresh) {
                let map = (w.record.assignments[0].group, w.record.token(0));
                w.pod(name).map = map;
            }
            w.attempts += 1;
            e.attempt = w.attempts;
            e.sent_at = Some(now());
            w.lives[life].sent.insert(e.act);
            let write = Write {
                life,
                attempt: e.attempt,
                act: e.act,
                item: 0,
                group: w.pods[name].map.0,
                shard: w.lives[life].token,
                seq: e.seq,
                after: e.seq - 1,
            };
            w.send(Msg::Write(write));
        }
        if window.is_empty() && begun == CHAIN {
            w.pod(name).running = false;
            return Ok(());
        }
    }
}

fn world(design: Design, seed: u64) -> Shared {
    let mut draw = Draw::new(seed);
    // A rollout from the last version: p1 takes nothing, stamps nothing.
    let mixed = draw.chance(1, 4);
    let record = Record::new(&[Some("w0"), Some("w1")], &[0], &[INSTANCE]);
    let map = (0, record.token(0));
    let pods = PODS
        .into_iter()
        .map(|name| {
            let pod = Pod {
                started: name == "p1",
                running: false,
                stamps: !(mixed && name == "p1"),
                frozen_until: Duration::ZERO,
                map,
                inbox: Vec::new(),
            };
            (name, pod)
        })
        .collect();
    Rc::new(RefCell::new(World {
        design,
        draw,
        record,
        store: Store::default(),
        places: BTreeMap::new(),
        lives: Vec::new(),
        pods,
        flight: Vec::new(),
        committing: Vec::new(),
        holds: 0,
        takes: Vec::new(),
        events: Vec::new(),
        attempts: 0,
        acts: 0,
    }))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Freeze,
    Start,
    Move,
    Seat,
    Crash(&'static str),
    Bounce(&'static str),
}

/// The seed's faults: `p1` frozen; `p2` started; the range moved; group
/// 0's seat taken again; on two thirds of the seeds a pod restart drawn.
async fn schedule(world: Shared, faults: Faults) -> turmoil::Result {
    let (plan, freeze) = {
        let mut w = world.borrow_mut();
        let d = &mut w.draw;
        let freeze_at = d.ms(100, 1_000);
        let freeze = d.ms(300, 1_500);
        // The new pod starts whether or not the old one is frozen.
        let start_at = d.ms(100, 1_500);
        let mut plan = vec![
            (freeze_at, Step::Freeze),
            (start_at, Step::Start),
            (d.ms(300, 1_500), Step::Move),
        ];
        let mut seat = d.ms(100, 400);
        while seat < Duration::from_secs(3) {
            plan.push((seat, Step::Seat));
            seat += d.ms(150, 500);
        }
        let restart = match d.below(3) {
            1 => Some(("p1", d.ms(50, 600))),
            2 => Some(("p2", start_at + d.ms(20, 600))),
            _ => None,
        };
        if let Some((pod, at)) = restart {
            plan.push((at, Step::Crash(pod)));
            plan.push((at + d.ms(1, 40), Step::Bounce(pod)));
        }
        plan.sort();
        (plan, freeze)
    };
    let mut crashed = BTreeSet::new();
    for (at, step) in plan {
        tokio::time::sleep(at.saturating_sub(now())).await;
        let mut w = world.borrow_mut();
        match step {
            Step::Freeze => w.pod("p1").frozen_until = now() + freeze,
            Step::Start => w.pod("p2").started = true,
            Step::Move => {
                let read = w.record.assignments[0];
                if let Ok(token) = w.record.move_item(0, 1, read) {
                    w.event(Ev::Moved(token));
                }
            }
            Step::Seat => {
                let read = w.record.seats[0];
                if let Ok(epoch) = w.record.take_seat(0, "w0", read) {
                    w.event(Ev::Seat(epoch));
                }
            }
            // A pod lost with its memory, then started again: a new take.
            Step::Crash(pod) => {
                if w.pods[pod].running {
                    w.pod(pod).running = false;
                    w.event(Ev::Crashed(pod));
                    faults.crash(pod);
                    crashed.insert(pod);
                }
            }
            Step::Bounce(pod) => {
                if crashed.contains(pod) {
                    faults.bounce(pod);
                }
            }
        }
    }
    tokio::time::sleep(Duration::from_secs(6)).await;
    Ok(())
}

fn run(design: Design, seed: u64) -> Outcome {
    let world = world(design, seed);
    let mut sim = world::sim(seed, 20);
    let lake = world.clone();
    sim.host("lake", move || {
        let world = lake.clone();
        async move {
            loop {
                world.borrow_mut().deliver();
                tokio::time::sleep(TICK).await;
            }
        }
    });
    for name in PODS {
        let world = world.clone();
        sim.host(name, move || pod(world.clone(), name));
    }
    let faults = Faults::default();
    sim.client("schedule", schedule(world.clone(), faults.clone()));
    faults.run(&mut sim).expect("the model runs");
    let outcome = judge(&world.borrow());
    outcome
}

fn judge(w: &World) -> Outcome {
    let mut outcome = Outcome::default();
    let named = |life: usize| format!("{}#{}", w.lives[life].pod, w.lives[life].nth);
    // Each act recorded, and by which life.
    let mut recorded: BTreeMap<u64, usize> = BTreeMap::new();
    let mut next: BTreeMap<usize, u64> = BTreeMap::new();
    // The lives in the order their takes were answered.
    let mut taken: Vec<usize> = Vec::new();
    for (_, ev) in &w.events {
        match ev {
            Ev::Took(life, token, waited) => {
                // A sidecar with no incarnation is a newer one only where
                // the writer admits its writes.
                let admitted = matches!(w.design, Design::NoToken | Design::TokenlessAdmitted);
                if token.is_some() || admitted {
                    taken.push(*life);
                }
                if *waited {
                    outcome.count("raises that waited for a write", 1);
                }
            }
            Ev::Recorded {
                life,
                act,
                seq,
                addressed,
                by,
                ..
            } => {
                let who = named(*life);
                if recorded.insert(*act, *life).is_some() {
                    outcome
                        .broken
                        .push(format!("doubled: {who}'s act {act} recorded twice"));
                }
                let expected = next.entry(*life).or_insert(1);
                if *seq != *expected {
                    outcome.broken.push(format!(
                        "order: {who}'s write {seq} recorded where {expected} was next"
                    ));
                }
                *expected = seq + 1;
                if by != addressed {
                    outcome.broken.push(format!(
                        "passed-on: {by} recorded {who}'s act {act}, addressed to {addressed}"
                    ));
                }
                let mine = taken.iter().position(|l| l == life);
                if let Some(newer) = mine.and_then(|i| taken.get(i + 1)) {
                    outcome.broken.push(format!(
                        "older-after-take: {who}'s write {seq} recorded after {}'s take",
                        named(*newer)
                    ));
                }
            }
            Ev::Answered(life, _, said) => match said {
                Said::ShardFenced if w.lives[*life].token.is_none() => {
                    outcome.count("writes with no incarnation refused", 1)
                }
                Said::ShardFenced => outcome.count("older incarnation fenced", 1),
                Said::NotTheOwner(..) => outcome.count("not the owner", 1),
                Said::AlreadyRecorded => outcome.count("already recorded", 1),
                Said::OutOfSequence(_) => outcome.count("out of sequence", 1),
                Said::AskAgain => outcome.count("stale sender epoch refused", 1),
                Said::Recorded => {}
            },
            Ev::Crashed(_) => outcome.count("restarts in place", 1),
            _ => {}
        }
    }
    for (i, life) in w.lives.iter().enumerate() {
        for act in &life.done {
            if !recorded.contains_key(act) {
                outcome.broken.push(format!(
                    "answered-not-recorded: {}'s act {act} answered recorded, not recorded",
                    named(i)
                ));
            }
        }
        for act in &life.refused {
            if recorded.contains_key(act) {
                outcome.broken.push(format!(
                    "refused-but-recorded: {}'s act {act} recorded, its final answer a refusal",
                    named(i)
                ));
            }
        }
        let unknown = life
            .sent
            .iter()
            .filter(|act| !life.done.contains(act) && !life.refused.contains(act))
            .count();
        outcome.count("writes answered recorded", life.done.len() as u64);
        outcome.count("not known to the plugin", unknown as u64);
    }
    if let Some(newest) = taken.last() {
        let done = w.lives[*newest].done.len() as u64;
        if done < CHAIN {
            outcome.broken.push(format!(
                "newest-stalled: {} recorded {done} of its {CHAIN} writes",
                named(*newest)
            ));
        }
    }
    outcome.digest = Outcome::digest_of(&w.events);
    outcome
}

/// The planted variant went red on `kind`, with the tally's words if not.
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
        eprintln!("{}", tally.say(&format!("noreplay {design:?}")));
    }
    for (design, tally) in &tallies {
        let name = format!("noreplay {design:?}");
        let name = name.as_str();
        match design {
            Design::Record => {
                assert!(tally.red.is_empty(), "{}", tally.say(name));
                for count in [
                    "older incarnation fenced",
                    "already recorded",
                    "not the owner",
                    "out of sequence",
                    "not known to the plugin",
                    "restarts in place",
                    "raises that waited for a write",
                    "writes with no incarnation refused",
                ] {
                    some(tally, count, name);
                }
            }
            Design::NoToken => {
                red(tally, "older-after-take", name);
                red(tally, "answered-not-recorded", name);
            }
            Design::SenderEpoch => {
                red(tally, "passed-on", name);
                some(tally, "stale sender epoch refused", name);
            }
            Design::NewSeqOnNotKnown => red(tally, "doubled", name),
            Design::LazyRaise | Design::UnheldShardRead | Design::TokenlessAdmitted => {
                red(tally, "older-after-take", name)
            }
            Design::PlaceByGroup => red(tally, "newest-stalled", name),
            Design::NoGapCheck => red(tally, "order", name),
            Design::IdempotentTake => red(tally, "answered-not-recorded", name),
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
        eprintln!("{}", tally.say(&format!("noreplay {design:?}")));
    }
}
