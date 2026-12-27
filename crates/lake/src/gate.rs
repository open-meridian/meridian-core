//! The locks this member's own statements in flight may take in one
//! server's lock table, and the wait for room among them.
//!
//! Postgres's lock table is the whole server's, and a statement that names
//! no month takes 14 locks for each month of the ranges it reads
//! ([`crate::leaves`]). So a member counts what its own transactions in
//! flight may take there, and begins no other until there is room: before
//! it is begun, and before a session is taken for it, so nothing waits here
//! holding a head's lock, a snapshot or a session. Nothing is shared
//! between members: each has its share of the server's budget, by its
//! connections. Its stores on several databases of one server share the one
//! gate ([`LockTables`]).
//!
//! The budget is half of what the server's table holds past the 64 a
//! connection that every other statement is left: `(setting - 64) x
//! (connections + 22) / 2`, 22 the server's own processes. At a setting of
//! 64 that is nothing to share out, so nothing is held back and a full
//! table is answered as the server says it ("overloaded"), as before.
//!
//! Writes go in the order asked, and so do reads, a write ahead of the reads
//! that wait. A read that has waited a third of its own wait keeps the order
//! it asked in: a write asked after it no longer passes it, one asked before
//! it still goes first. So a read is passed for a third of its wait at most,
//! and a write waits only for reads asked before it, each of which enters or
//! gives up by its own time.
//!
//! A transaction that needs more than the whole share goes when nothing else
//! of the member is in flight and what every session of its server holds
//! leaves it room within the budget, as the server is asked: members do not
//! see each other's gates. It keeps its turn as it asks and waits, holding
//! nothing: a write asked meanwhile goes ahead of a read as above. A read
//! the server has no room for counts its third again, and so do the reads
//! behind it, or they would hold the writes back for nothing.
//! A write it has no room for, and retention or the scrub, lets those that
//! fit the share go for one look's interval, then holds its turn again until
//! its next look. Retention lets none go from one [`WAIT`] before its wait's
//! last interval, nor a write ahead of it by its order, nor one asked after
//! it that a transaction asked before it gives way to, so what came in has
//! that long to end; what is asked meanwhile waits no longer than its own
//! wait.
//!
//! Retention, refused by the budget at each look, goes at the end of its
//! wait all the same, alone, where it and the server's other sessions stay
//! within twice the budget, which is what the table holds past the 64 a
//! connection: refused each round, rows would stay past their licence's
//! retention. It still is where a transaction of the member runs longer than
//! a [`WAIT`] into that end: the round is said at ERROR, and the next, an
//! hour later, asks again. The scrub, which no licence asks for, never does: its run ends
//! there, and a later one goes on from the digests it filled in.
//!
//! One dataset's read past the whole budget is refused before anything of it
//! is sent (`room.rs`): no wait makes it room. So is a write sent directly,
//! to be asked again: its caller cannot make one row's narrower, and it is
//! recorded once the server's setting is raised.
//!
//! KNOWN GAP: any other that needs more than the whole budget goes alone
//! without that look, and is said once: a write taken from the write-ahead
//! stream, which was published already and refused would stop every write
//! behind it, the counts of every month, retention, a member's own read (its change
//! log, a calendar's re-check), and an assessment's look at its row. Any other read of several datasets, a
//! page's rows and a listing too, is made in runs, each held to the share
//! by itself (`postgres/reads.rs`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use meridian_budget::WAIT;
use meridian_clock::Deadline;

/// The locks a statement takes on a month's table it reads: the table's and
/// its indexes'.
pub(crate) const A_MONTH_READ: u64 = 14;
/// On one it writes: with its TOAST table's and that one's index.
pub(crate) const A_MONTH_WRITTEN: u64 = 16;
/// `max_locks_per_transaction` as Postgres ships it: what each connection's
/// other statements are left.
const LEFT_A_CONNECTION: u64 = 64;
/// How a server's setting is raised, for whoever is told that it is too low.
pub(crate) const RAISED_BY: &str = "database.brought.maxLocksPerTransaction where the chart \
     brings the database, or the ha profile, which gives it 512";
/// The least the chart gives its own database (`databaseMaxLocks`).
const THE_CHARTS_LEAST: u64 = 256;
/// The server's own processes that may hold locks, beside its connections.
const SERVERS_OWN: u64 = 22;
/// The months of 60 years of history in a range that was split, with its
/// parent's: a budget short of one read of it is said at the start.
const DEEP_MONTHS: u64 = 60 * 12 * 2;
/// How long a wait goes between looks at what is left of its time.
const LOOKS_EVERY: Duration = Duration::from_millis(100);

/// What a server's lock table lets every member's wide statements take.
fn budget_of(setting: u64, connections: u64) -> u64 {
    setting.saturating_sub(LEFT_A_CONNECTION) * (connections + SERVERS_OWN) / 2
}

/// How a server whose budget is `budget` is said as it is first read: not at
/// all where one read of a deep history fits; else a warning, but only stated
/// where its setting is one the chart gives, which asks nothing of anyone.
fn said_at(setting: u64, budget: u64) -> Option<tracing::Level> {
    if budget >= DEEP_MONTHS * A_MONTH_READ {
        return None;
    }
    if setting >= THE_CHARTS_LEAST {
        return Some(tracing::Level::INFO);
    }
    Some(tracing::Level::WARN)
}

/// What a transaction asks for: a write goes ahead of the reads waiting, but
/// of one that has waited a third of its time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Asks {
    Read,
    /// Retention's: a read's turn, which it has in its wait's last interval
    /// whatever was asked since, and goes in within twice the budget.
    Upkeep,
    /// The scrub's: a read's turn, within the budget alone.
    Scrub,
    Write,
    /// The write-ahead stream's: a write no refusal can take back, so never
    /// refused for the whole budget.
    Taken,
}

/// One member's count of its statements' locks on one server.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    counts: Mutex<Counts>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct Counts {
    /// The server's setting and connections, as last read.
    server: Option<(u64, u64)>,
    /// Its budget, given by a test in the server's place.
    given: Option<u64>,
    /// The connections its stores may hold there, and every member of the
    /// lake's may to the same databases.
    connections: u64,
    of_the_lake: u64,
    /// What the transactions in flight may take.
    in_flight: u64,
    /// Whether one past the whole budget was said, and a write refused for
    /// it since the server's figures were read to be others.
    said: bool,
    said_refused: bool,
    next: u64,
    writes: VecDeque<Writing>,
    reads: VecDeque<Waiting>,
}

/// A write that waits.
#[derive(Debug)]
struct Writing {
    ticket: u64,
    locks: u64,
    /// Where its server had no room for it: what the server's other sessions
    /// held, and until when it lets those that fit the share go.
    refused: Option<(u64, Deadline)>,
}

impl Writing {
    fn gives_way(&self) -> bool {
        self.refused
            .is_some_and(|(_, until)| !until.left().is_zero())
    }
}

/// A read that waits: once `third`, a third of its whole wait, is over, no
/// write with a later ticket passes it.
#[derive(Debug)]
struct Waiting {
    ticket: u64,
    locks: u64,
    third: Duration,
    over: Deadline,
    /// Upkeep's: from when nothing goes ahead of it, one [`WAIT`] before the
    /// last interval of its wait begins.
    holds: Option<Deadline>,
    /// Upkeep's or the scrub's, where its server had no room for it: until
    /// when it lets those that fit the share go, for retention never once
    /// it holds.
    gives_way: Option<Deadline>,
}

impl Waiting {
    fn keeps_its_order(&self) -> bool {
        self.over.left().is_zero() || self.holds_now()
    }

    fn holds_now(&self) -> bool {
        self.holds.is_some_and(|holds| holds.left().is_zero())
    }

    fn gives_way(&self) -> bool {
        self.gives_way.is_some_and(|until| !until.left().is_zero())
    }
}

impl Counts {
    /// The server's budget and the member's share of it: none where there
    /// is nothing to share out.
    fn limits(&self) -> Option<(u64, u64)> {
        let read = self.server.map(|(setting, of)| budget_of(setting, of));
        let budget = self.given.or(read).filter(|budget| *budget > 0)?;
        let share = (budget * self.connections).checked_div(self.of_the_lake)?;
        Some((budget, share))
    }

    /// `locks`, more than `budget`, go alone: said once.
    fn says_too_wide(&mut self, locks: u64, budget: u64) {
        if !std::mem::replace(&mut self.said, true) {
            tracing::warn!(
                locks,
                budget,
                "a statement may take more locks than the database's lock table has room for \
                 beside its other sessions: it is sent alone, and it or another session's may \
                 be refused as overloaded. Raise max_locks_per_transaction \
                 ({RAISED_BY})"
            );
        }
    }

    /// In its queue, for a wait until `end`: its ticket.
    fn waits(&mut self, asks: Asks, locks: u64, end: Deadline) -> u64 {
        let ticket = self.next;
        self.next += 1;
        match asks {
            Asks::Read | Asks::Upkeep | Asks::Scrub => {
                let third = end.left() / 3;
                let over = Deadline::after(third);
                let holds = Deadline::after(end.left().saturating_sub(LOOKS_EVERY + WAIT));
                let holds = (asks == Asks::Upkeep).then_some(holds);
                self.reads.push_back(Waiting {
                    ticket,
                    locks,
                    third,
                    over,
                    holds,
                    gives_way: None,
                });
            }
            Asks::Write | Asks::Taken => self.writes.push_back(Writing {
                ticket,
                locks,
                refused: None,
            }),
        }
        ticket
    }

    /// Whose turn it is: the first write's, but where a read asked before it
    /// keeps its order. While that write gives way, or upkeep whose turn it
    /// is, its server having no room for it, the first's of those that fit
    /// the member's `share`, none asked after upkeep that holds.
    fn next(&self, share: u64) -> Option<u64> {
        let next = self.first_of(u64::MAX, u64::MAX);
        let write = self.writes.front().filter(|write| write.gives_way());
        let upkeep = self.reads.front().filter(|read| read.gives_way());
        let refused = [write.map(|its| its.ticket), upkeep.map(|its| its.ticket)];
        match refused.contains(&next) {
            true => {
                let holds = self.reads.iter().find(|read| read.holds_now());
                self.first_of(share, holds.map_or(u64::MAX, |its| its.ticket))
            }
            false => next,
        }
    }

    /// The first of those asked up to the ticket `until`, its own with them,
    /// for no more than `widest`.
    fn first_of(&self, widest: u64, until: u64) -> Option<u64> {
        let among = |ticket, locks| ticket <= until && locks <= widest;
        let write = (self.writes.iter()).find(|its| among(its.ticket, its.locks));
        let write = write.map(|write| write.ticket);
        let mut reads = self.reads.iter().filter(|its| among(its.ticket, its.locks));
        let read = reads.clone().next().map(|read| read.ticket);
        let writes_turn = write.is_some_and(|write| {
            let mut before_it = reads.by_ref().take_while(|read| read.ticket < write);
            !before_it.any(Waiting::keeps_its_order)
        });
        if writes_turn {
            write
        } else {
            read
        }
    }

    /// The server's others hold `held`, which leaves the first write no
    /// room: those that fit the share go until its next look, so a server
    /// that stays full holds none of them back for longer than one look's
    /// interval and what is in flight, nor the write.
    fn write_gives_way(&mut self, ticket: u64, held: u64) {
        let its = self.writes.iter_mut().find(|write| write.ticket == ticket);
        if let Some(write) = its {
            write.refused = Some((held, Deadline::after(LOOKS_EVERY)));
        }
    }

    /// What the server's others held, where the first write found no room.
    fn held_at_the_front(&self) -> Option<u64> {
        let (held, _) = self.writes.front()?.refused?;
        Some(held)
    }

    /// The first read's server has no room for it: it and those behind it
    /// that kept their order count their thirds again.
    fn reads_give_way(&mut self) {
        for read in self.reads.iter_mut().filter(|read| read.keeps_its_order()) {
            read.over = Deadline::after(read.third);
        }
    }

    /// The first read is upkeep or the scrub, its server with no room: as
    /// [`Self::write_gives_way`], retention up to one [`WAIT`] before its
    /// wait's last interval.
    fn upkeep_gives_way(&mut self) {
        if let Some(first) = self.reads.front_mut() {
            let still = first.holds.map_or(LOOKS_EVERY, |holds| holds.left());
            first.gives_way = Some(Deadline::after(still.min(LOOKS_EVERY)));
        }
    }
}

/// Why there was no room for a transaction by its time.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NoRoom<E> {
    /// What the member's others in flight may take, of its share.
    Share(u64, u64),
    /// What the server's other sessions hold, of its budget.
    Server(u64, u64),
    /// The server was not asked what they hold.
    Unasked(E),
    /// A write sent directly that may take more than the whole budget, which
    /// no wait makes room for.
    Never(u64),
}

/// A transaction's turn in its queue, left as this is dropped, whichever way
/// its wait ended.
struct Turn<'a> {
    gate: &'a Gate,
    ticket: u64,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut counts = self.gate.counts();
        counts.writes.retain(|waits| waits.ticket != self.ticket);
        counts.reads.retain(|waits| waits.ticket != self.ticket);
        // The next may have room too, or be first now.
        self.gate.changed.notify_all();
    }
}

impl Gate {
    fn counts(&self) -> MutexGuard<'_, Counts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A store of `connections` joins, one of `of_the_lake` its database is
    /// held to in all.
    fn joins(&self, (connections, of_the_lake): (u64, u64)) {
        let mut counts = self.counts();
        counts.connections += connections;
        counts.of_the_lake += of_the_lake;
    }

    fn leaves(&self, (connections, of_the_lake): (u64, u64)) {
        let mut counts = self.counts();
        counts.connections -= connections;
        counts.of_the_lake -= of_the_lake;
    }

    /// `budget` in place of the server's.
    pub(crate) fn given(&self, budget: u64) {
        self.counts().given = Some(budget);
    }

    /// The server's figures, as a connection just opened to it reads them.
    /// A budget too small for one read of a deep history is said once.
    pub(crate) fn server(&self, setting: u64, connections: u64) {
        let was = {
            let mut counts = self.counts();
            let was = counts.server.replace((setting, connections));
            counts.said_refused &= was == Some((setting, connections));
            was
        };
        let budget = budget_of(setting, connections);
        if was == Some((setting, connections)) {
            return;
        }
        match said_at(setting, budget) {
            Some(tracing::Level::INFO) => tracing::info!(
                max_locks_per_transaction = setting,
                max_connections = connections,
                budget,
                a_deep_read = DEEP_MONTHS * A_MONTH_READ,
                "the database's lock table holds {budget} locks for wide reads and writes \
                 beside its other sessions; one read of 60 years of history in a range that \
                 was split takes more. A higher max_locks_per_transaction holds more \
                 ({RAISED_BY})"
            ),
            Some(_) => tracing::warn!(
                max_locks_per_transaction = setting,
                max_connections = connections,
                budget,
                a_deep_read = DEEP_MONTHS * A_MONTH_READ,
                "the database's lock table has no room for one read of 60 years of history \
                 in a range that was split, beside its other sessions: such a read may be \
                 refused as overloaded, and other sessions' statements with it. Raise \
                 max_locks_per_transaction to 512 \
                 ({RAISED_BY})"
            ),
            None => {}
        }
    }

    /// A write that may take `locks`, more than `budget`, was refused: said
    /// once, however often it is asked again.
    pub(crate) fn says_refused(&self, locks: u64, budget: u64) {
        if !std::mem::replace(&mut self.counts().said_refused, true) {
            tracing::warn!(
                locks,
                budget,
                "a write needs more locks than the database's lock table has room for beside \
                 its other sessions, and is refused as overloaded each time it is sent until \
                 there is room for it. Raise max_locks_per_transaction \
                 ({RAISED_BY})"
            );
        }
    }

    /// What its server's lock table lets every member's wide statements
    /// take, where anything is held back.
    pub(crate) fn budget(&self) -> Option<u64> {
        self.counts().limits().map(|(budget, _)| budget)
    }

    /// The member's share, where it holds anything back.
    pub(crate) fn share(&self) -> Option<u64> {
        self.counts().limits().map(|(_, share)| share)
    }

    /// What is in flight, and how many wait.
    pub(crate) fn in_flight(&self) -> (u64, usize) {
        let counts = self.counts();
        let waiting = counts.writes.len() + counts.reads.len();
        (counts.in_flight, waiting)
    }

    /// Room for a transaction that may take `locks`, waited for until `end`.
    /// `held` asks the server what its other sessions hold, for one that
    /// passes the member's share.
    pub(crate) fn enter<E>(
        self: &Arc<Self>,
        asks: Asks,
        locks: u64,
        end: Deadline,
        held: impl Fn() -> Result<u64, E>,
    ) -> Result<Place, NoRoom<E>> {
        let turn = {
            let mut counts = self.counts();
            if counts.limits().is_none() {
                return Ok(Place::uncounted());
            }
            if locks == 0 {
                // Nothing to wait for, and at the gate for what it finds once
                // it is begun ([`Place::grows_to`]).
                return Ok(Place {
                    gate: Some(Arc::clone(self)),
                    asks,
                    locks,
                    wide: Arc::default(),
                    window: u64::MAX,
                });
            }
            let ticket = counts.waits(asks, locks, end);
            Turn { gate: self, ticket }
        };
        // Dropped before the turn is, which counts again as it is left.
        let mut counts = self.counts();
        let mut others = None;
        // Retention's next look, once refused: whatever wakes it, one an
        // interval, and one as its wait's last interval begins.
        let mut looks_at: Option<Deadline> = None;
        loop {
            // Read at each look: a server restarted meanwhile has others.
            let (budget, share) = counts.limits().unwrap_or((u64::MAX, u64::MAX));
            let its_turn = |counts: &Counts| {
                counts.next(share) == Some(turn.ticket)
                    && (counts.in_flight == 0 || counts.in_flight + locks <= share)
            };
            let mut came = its_turn(&counts);
            if asks == Asks::Write && locks > budget {
                return Err(NoRoom::Never(budget));
            } else if came && locks > budget {
                // INTERIM(v33): A published write is never refused for the lock budget; the refusal belongs at publication, once a write names its months.
                //
                // KNOWN GAP: no test runs the stream's loop with such a
                // write (it needs a broker). By reading, one the server
                // itself refuses ("out of shared memory") is tried again as
                // the same transaction from the position the lake holds, so
                // nothing of it is lost, and what is said once here names
                // the setting to raise.
                counts.says_too_wide(locks, budget);
            } else if locks > share && looks_at.is_some_and(|at| !at.left().is_zero()) {
                came = false;
            } else if came
                && locks > share
                && (others.is_none() || asks == Asks::Upkeep || !end.left().is_zero())
            {
                // INTERIM(v33): A read past its member's share of the lock budget goes alone and holds the member's writes back for its run, a direct one refused as held where its time ends first; a write past the share goes alone too, and a read whose wait ends before the writes asked before it have run is refused as held; ended once a write names its months.
                //
                // The counts let go as it asks: a write that comes goes ahead
                // of it, but of a read that keeps its order.
                // Its wait spent before it was next gets one look all the
                // same: the wait bounds waiting, not the work before it.
                drop(counts);
                let spent = end.left().is_zero();
                let last = asks == Asks::Upkeep && end.left() <= LOOKS_EVERY;
                let hold = match held() {
                    Err(_) if spent => {
                        return Err(match others {
                            Some(others) => NoRoom::Server(others, budget),
                            None => NoRoom::Share(self.counts().in_flight, share),
                        });
                    }
                    held => held.map_err(NoRoom::Unasked)?,
                };
                others = Some(hold);
                counts = self.counts();
                // INTERIM(v33): Retention refused at each look goes at the end of its wait within twice the lock budget, all the table holds past 64 a connection, and its look and its locks are two steps: two members' retention that look at the same moment can both go, and the server's out-of-shared-memory error can then land on any session's statement on that server, not only on one of the two; nothing is recorded wrongly. Ended once retention looks again as it holds its dataset's lock.
                let room = hold + locks <= if last { 2 * budget } else { budget };
                came = its_turn(&counts) && room;
                if !room {
                    if asks == Asks::Upkeep {
                        let to_its_last = end.left().saturating_sub(LOOKS_EVERY);
                        looks_at = Some(Deadline::after(to_its_last.min(LOOKS_EVERY)));
                    }
                    match asks {
                        Asks::Read => counts.reads_give_way(),
                        Asks::Upkeep | Asks::Scrub => {
                            counts.reads_give_way();
                            counts.upkeep_gives_way();
                        }
                        Asks::Write | Asks::Taken => counts.write_gives_way(turn.ticket, hold),
                    }
                    self.changed.notify_all();
                }
            } else if locks > share {
                came = false;
            }
            if came {
                counts.in_flight += locks;
                return Ok(Place {
                    gate: Some(Arc::clone(self)),
                    asks,
                    locks,
                    wide: Arc::new(AtomicBool::new(locks > share)),
                    window: u64::MAX,
                });
            }
            let left = end.left();
            if left.is_zero() {
                // Nothing in flight: what held it is the server's others, by
                // its own look or that of the write it waited behind.
                let others = others.or_else(|| counts.held_at_the_front());
                return Err(match others.filter(|_| counts.in_flight == 0) {
                    Some(others) => NoRoom::Server(others, budget),
                    None => NoRoom::Share(counts.in_flight, share),
                });
            }
            // Upkeep is awake as its last interval begins: none has gone
            // ahead of it for a [`WAIT`] by then, whose leaving would wake it.
            let to_its_last = left.saturating_sub(LOOKS_EVERY);
            let wait = match asks == Asks::Upkeep && !to_its_last.is_zero() {
                true => to_its_last.min(LOOKS_EVERY),
                false => left.min(LOOKS_EVERY),
            };
            counts = self
                .changed
                .wait_timeout(counts, wait)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

/// The look [`Gate::enter`] takes at the server, for a transaction whose
/// caller stops waiting at `own`: none once that is past, `spent` said.
pub(crate) fn in_its_own_time<E>(
    own: Deadline,
    spent: E,
    look: impl FnOnce() -> Result<u64, E>,
) -> Result<u64, E> {
    match own.left().is_zero() {
        true => Err(spent),
        false => look(),
    }
}

/// The lock tables a member's stores take their locks in, one [`Gate`] for
/// each server they are on, known by its system identifier: a member that
/// keeps several databases on one server counts them together.
///
/// A read replica answers its primary's identifier and has a lock table of
/// its own: the stores opened to read replicas are given one of these, and
/// the written ones another. Two replicas of one primary share a gate, which
/// holds back more than it must.
#[derive(Debug, Clone, Default)]
pub struct LockTables(Arc<Mutex<HashMap<String, Arc<Gate>>>>);

impl LockTables {
    fn of(&self, server: &str) -> Arc<Gate> {
        let mut servers = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(servers.entry(server.to_string()).or_default())
    }
}

/// One store's part in the [`Gate`] of the server it is on, known once a
/// connection is opened to it; left as the store is dropped.
#[derive(Debug)]
pub(crate) struct Joined(Mutex<At>);

#[derive(Debug)]
struct At {
    tables: LockTables,
    server: Option<String>,
    gate: Arc<Gate>,
    /// The store's connections, and of how many of the lake's.
    connections: (u64, u64),
}

impl At {
    fn joins(&mut self, gate: Arc<Gate>) {
        self.gate.leaves(self.connections);
        gate.joins(self.connections);
        self.gate = gate;
    }
}

impl Joined {
    /// Of a store that holds `connections` to its server, its member's one
    /// store there and the lake's one member, until told of others
    /// ([`Self::shares`], [`Self::among`]).
    pub(crate) fn new(connections: u32) -> Arc<Self> {
        let connections = u64::from(connections.max(1));
        let connections = (connections, connections);
        let gate = Arc::<Gate>::default();
        gate.joins(connections);
        Arc::new(Self(Mutex::new(At {
            tables: LockTables::default(),
            server: None,
            gate,
            connections,
        })))
    }

    fn at(&self) -> MutexGuard<'_, At> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn gate(&self) -> Arc<Gate> {
        Arc::clone(&self.at().gate)
    }

    /// Whether a connection was ever opened: until then its gate is its own
    /// and holds nothing back.
    pub(crate) fn knows_its_server(&self) -> bool {
        self.at().server.is_some()
    }

    /// The connections every member of the lake may hold to its database.
    pub(crate) fn among(&self, of_the_lake: u32) {
        let mut at = self.at();
        at.gate.leaves(at.connections);
        at.connections.1 = u64::from(of_the_lake).max(at.connections.0);
        at.gate.joins(at.connections);
    }

    /// At `tables`' gate for its server from here on.
    pub(crate) fn shares(&self, tables: &LockTables) {
        let mut at = self.at();
        at.tables = tables.clone();
        if let Some(server) = &at.server {
            let gate = tables.of(server);
            let figures = at.gate.counts().server;
            gate.counts().server = figures;
            at.joins(gate);
        }
    }

    /// The server a connection was just opened to, and its figures.
    pub(crate) fn server(&self, server: &str, setting: u64, connections: u64) {
        let mut at = self.at();
        if at.server.as_deref() != Some(server) {
            let gate = at.tables.of(server);
            at.server = Some(server.to_string());
            at.joins(gate);
        }
        at.gate.server(setting, connections);
    }
}

impl Drop for Joined {
    fn drop(&mut self) {
        let at = self.at();
        at.gate.leaves(at.connections);
    }
}

/// A transaction's place among its member's: given back as it is dropped,
/// whichever way the transaction ended.
#[derive(Debug)]
pub(crate) struct Place {
    gate: Option<Arc<Gate>>,
    asks: Asks,
    locks: u64,
    /// Whether it passed the member's share.
    wide: Arc<AtomicBool>,
    /// The most months of a range its transaction reads: its window's.
    window: u64,
}

impl Place {
    /// Of a transaction not counted.
    pub(crate) fn uncounted() -> Self {
        Self {
            gate: None,
            asks: Asks::Read,
            locks: 0,
            wide: Arc::default(),
            window: u64::MAX,
        }
    }

    /// Of a transaction that reads `window` months of a range at most.
    pub(crate) fn by_window(mut self, window: u64) -> Self {
        self.window = window;
        self
    }

    pub(crate) fn window(&self) -> u64 {
        self.window
    }

    /// Whether its transaction passed the member's share, as known by the
    /// time the session it ran on is given back: that one is not kept.
    pub(crate) fn wide(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.wide)
    }

    pub(crate) fn asks(&self) -> Asks {
        self.asks
    }

    /// Whether its transaction may take `locks` in all: the more of them
    /// taken now where there is room, and never waited for, as it is begun.
    /// Past the member's share, where it is alone and `held` leaves it room
    /// on the server, asked once. One that grew past the whole budget may
    /// not, but the stream's: asked again, it is told so before it begins.
    pub(crate) fn grows_to<E>(
        &mut self,
        locks: u64,
        held: impl FnOnce() -> Result<u64, E>,
    ) -> Result<bool, E> {
        let Some(gate) = self.gate.as_ref().filter(|_| locks > self.locks) else {
            return Ok(true);
        };
        let mut counts = gate.counts();
        let (budget, share) = counts.limits().unwrap_or((u64::MAX, u64::MAX));
        let alone = counts.in_flight == self.locks;
        let in_all = counts.in_flight - self.locks + locks;
        let goes = locks > budget && self.asks == Asks::Taken;
        if (locks > budget && !goes) || (in_all > share && !alone) {
            return Ok(false);
        }
        if goes {
            counts.says_too_wide(locks, budget);
        }
        // Its own from here on, so that none comes beside it as it asks: a
        // transaction refused gives it all back as it ends.
        counts.in_flight = in_all;
        drop(counts);
        self.locks = locks;
        let room = goes || locks <= share || held()? + locks <= budget;
        self.wide.fetch_or(room && locks > share, Ordering::Relaxed);
        Ok(room)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.counts().in_flight -= self.locks;
            gate.changed.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    /// A gate of a share of `share`, one member alone.
    fn gate(share: u64) -> Arc<Gate> {
        let gate = Arc::<Gate>::default();
        gate.joins((8, 8));
        gate.given(share);
        gate
    }

    /// No other session of the server holds a lock.
    fn nobody() -> Result<u64, &'static str> {
        Ok(0)
    }

    fn soon() -> Deadline {
        Deadline::after(Duration::from_millis(20))
    }

    fn long() -> Deadline {
        Deadline::after(Duration::from_secs(20))
    }

    fn waits_for(gate: &Gate, waiting: usize) {
        let end = long();
        while gate.in_flight().1 != waiting {
            assert!(!end.left().is_zero(), "{waiting} never waited");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn the_budget_is_half_of_what_the_table_holds_past_64_a_connection() {
        assert_eq!(budget_of(512, 107), 28_896);
        assert_eq!(budget_of(256, 107), 12_384, "the chart's own, by default");
        assert_eq!(budget_of(512, 303), 72_800, "under ha");
        assert_eq!(budget_of(64, 107), 0);
        assert_eq!(budget_of(10, 107), 0);
    }

    /// A default deployment is told, not warned: it is as the chart made it.
    #[test]
    fn a_lock_table_the_chart_sized_is_stated_and_a_smaller_one_warned_of() {
        use tracing::Level;
        let said = |setting, of| said_at(setting, budget_of(setting, of));
        assert_eq!(said(256, 107), Some(Level::INFO));
        assert_eq!(said(255, 107), Some(Level::WARN));
        assert_eq!(said(64, 107), Some(Level::WARN));
        assert_eq!(said(512, 107), None, "a deep read fits");
        assert_eq!(said(512, 40), Some(Level::INFO), "of few connections");
    }

    #[test]
    fn a_members_share_is_by_its_connections_among_the_lakes() {
        let store = Joined::new(8);
        assert_eq!(store.gate().share(), None, "nothing read yet");
        store.server("one", 512, 107);
        let share = || store.gate().share();
        assert_eq!(share(), Some(28_896), "alone where it is told of none");
        store.among(32);
        assert_eq!(share(), Some(28_896 / 4));
        store.among(4);
        assert_eq!(share(), Some(28_896), "never more than the budget");
        store.server("one", 256, 107);
        store.among(20);
        assert_eq!(share(), Some(4_953), "the chart's own, by default");
        store.server("one", 64, 107);
        assert_eq!(share(), None, "nothing to share out");
    }

    #[test]
    fn stores_on_one_server_share_its_gate_by_their_connections_together() {
        let tables = LockTables::default();
        let of = |server: &str, connections: u32| {
            let store = Joined::new(connections);
            store.among(32);
            store.server(server, 512, 107);
            store.shares(&tables);
            store
        };
        let (first, second, elsewhere) = (of("one", 8), of("one", 4), of("two", 8));
        assert!(Arc::ptr_eq(&first.gate(), &second.gate()));
        assert!(!Arc::ptr_eq(&first.gate(), &elsewhere.gate()));
        assert_eq!(first.gate().share(), Some(28_896 * 12 / 64));
        assert_eq!(elsewhere.gate().share(), Some(28_896 / 4));

        // One whose database was restored on another server goes to its gate.
        second.server("two", 512, 107);
        assert!(Arc::ptr_eq(&second.gate(), &elsewhere.gate()));
        assert_eq!(first.gate().share(), Some(28_896 / 4));
        assert_eq!(elsewhere.gate().share(), Some(28_896 * 12 / 64));
        drop(second);
        assert_eq!(elsewhere.gate().share(), Some(28_896 / 4));
    }

    #[test]
    fn where_there_is_nothing_to_share_nothing_waits() {
        let gate = Arc::<Gate>::default();
        gate.joins((8, 8));
        gate.server(64, 107);
        let held: Vec<Place> = (0..4)
            .map(|_| gate.enter(Asks::Read, 1_000_000, soon(), nobody).unwrap())
            .collect();
        assert_eq!(gate.in_flight(), (0, 0));
        drop(held);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_past_the_share_waits_to_its_own_time_and_then_is_refused() {
        let gate = gate(100);
        let first = gate.enter(Asks::Read, 60, soon(), nobody).unwrap();
        let beside = gate.enter(Asks::Read, 40, soon(), nobody).unwrap();
        assert_eq!(
            gate.enter(Asks::Read, 1, soon(), nobody).unwrap_err(),
            NoRoom::Share(100, 100)
        );
        assert_eq!(gate.in_flight(), (100, 0), "it left the line");
        drop(first);
        let after = gate.enter(Asks::Read, 60, soon(), nobody).unwrap();
        drop((beside, after));
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_wider_than_the_share_goes_alone() {
        let gate = gate(100);
        let small = gate.enter(Asks::Read, 10, soon(), nobody).unwrap();
        assert!(gate.enter(Asks::Read, 500, soon(), nobody).is_err());
        drop(small);
        let wide = gate.enter(Asks::Read, 500, soon(), nobody).unwrap();
        assert!(gate.enter(Asks::Write, 1, soon(), nobody).is_err());
        drop(wide);
        assert!(gate.enter(Asks::Write, 1, soon(), nobody).is_ok());
    }

    /// A gate of a share of 100 in a budget of 400, its server's other
    /// sessions holding what is stored.
    fn beside(held: u64) -> (Arc<Gate>, Arc<AtomicU64>) {
        let gate = Arc::<Gate>::default();
        gate.joins((2, 8));
        gate.given(400);
        (gate, Arc::new(AtomicU64::new(held)))
    }

    #[test]
    fn one_past_the_share_goes_once_its_server_has_room_and_a_write_before_it() {
        let (gate, held) = beside(201);
        let asked = |held: &AtomicU64| Ok::<u64, &str>(held.load(Ordering::Relaxed));
        let refused = gate.enter(Asks::Read, 200, soon(), || asked(&held));
        assert_eq!(refused.unwrap_err(), NoRoom::Server(201, 400));
        assert_eq!(gate.in_flight(), (0, 0), "it left the line");

        let waits = {
            let (gate, held) = (Arc::clone(&gate), Arc::clone(&held));
            std::thread::spawn(move || {
                let place = gate.enter(Asks::Read, 200, long(), || asked(&held));
                assert_eq!(gate.in_flight().0, 200);
                assert!(place.unwrap().wide().load(Ordering::Relaxed));
            })
        };
        waits_for(&gate, 1);
        let write = gate.enter(Asks::Write, 100, soon(), nobody).unwrap();
        held.store(200, Ordering::Relaxed);
        std::thread::sleep(2 * LOOKS_EVERY);
        assert_eq!(gate.in_flight(), (100, 1), "never beside another");
        drop(write);
        waits.join().unwrap();
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_that_comes_as_a_wide_one_asks_goes_ahead_and_a_failed_ask_leaves_the_line() {
        let (gate, _) = beside(0);
        let came = std::cell::RefCell::new(None);
        let wide = gate.enter(Asks::Read, 200, Deadline::after(AGES), || {
            let write = gate.enter(Asks::Write, 10, soon(), nobody).unwrap();
            came.borrow_mut().get_or_insert(write);
            nobody()
        });
        assert_eq!(wide.unwrap_err(), NoRoom::Share(10, 100));
        came.take();
        let failed = gate.enter(Asks::Read, 200, long(), || Err("unread"));
        assert_eq!(failed.unwrap_err(), NoRoom::Unasked("unread"));
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_past_the_budget_asks_nothing() {
        let (gate, _) = beside(0);
        let asks = || -> Result<u64, &str> { panic!("asked") };
        drop(gate.enter(Asks::Read, 401, soon(), asks).unwrap());
        let beside = gate.enter(Asks::Read, 50, soon(), nobody).unwrap();
        let write = gate.enter(Asks::Write, 401, long(), asks);
        assert_eq!(write.unwrap_err(), NoRoom::Never(400), "and waits for none");
        drop(beside);
        let mut place = gate.enter(Asks::Write, 50, soon(), asks).unwrap();
        assert!(!place.grows_to(401, asks).unwrap());
        drop(place);
        let beside = gate.enter(Asks::Read, 50, soon(), nobody).unwrap();
        let taken = gate.enter(Asks::Taken, 401, soon(), asks);
        assert_eq!(taken.unwrap_err(), NoRoom::Share(50, 100), "goes alone");
        drop(beside);
        let mut place = gate.enter(Asks::Taken, 401, soon(), asks).unwrap();
        assert!(place.grows_to(500, asks).unwrap());
        drop(place);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn a_write_refused_for_the_budget_is_said_once_until_the_servers_figures_change() {
        let gate = Arc::<Gate>::default();
        gate.server(512, 107);
        gate.says_refused(30_000, 28_896);
        gate.server(512, 107);
        assert!(
            gate.counts().said_refused,
            "a connection opened changes none"
        );
        gate.server(520, 107);
        assert!(!gate.counts().said_refused);
    }

    #[test]
    fn a_place_that_grows_past_the_share_asks_once_and_never_waits() {
        let (gate, _) = beside(0);
        let mut place = gate.enter(Asks::Read, 50, soon(), nobody).unwrap();
        assert!(place.grows_to(200, || Ok::<_, &str>(200)).unwrap());
        assert!(place.wide().load(Ordering::Relaxed));
        drop(place);
        let mut place = gate.enter(Asks::Read, 50, soon(), nobody).unwrap();
        assert!(!place.grows_to(200, || Ok::<_, &str>(201)).unwrap());
        assert!(!place.wide().load(Ordering::Relaxed), "nothing was read");
        drop(place);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn a_write_goes_ahead_of_the_reads_that_wait_and_they_go_in_turn() {
        let gate = gate(100);
        let held = gate.enter(Asks::Read, 100, soon(), nobody).unwrap();
        let (said, order) = std::sync::mpsc::channel();
        let waits = |name: &'static str, asks: Asks, waiting: usize| {
            let (at, said) = (Arc::clone(&gate), said.clone());
            let thread = std::thread::spawn(move || {
                let _place = at.enter(asks, 100, long(), nobody).unwrap();
                said.send(name).unwrap();
            });
            waits_for(&gate, waiting);
            thread
        };
        let threads = [
            waits("first read", Asks::Read, 1),
            waits("second read", Asks::Read, 2),
            waits("write", Asks::Write, 3),
        ];
        drop(held);
        for thread in threads {
            thread.join().unwrap();
        }
        let order: Vec<&str> = order.try_iter().collect();
        assert_eq!(order, ["write", "first read", "second read"]);
    }

    /// A read's whole wait where a test has it wait past its third, which is
    /// a third of this.
    const AGES: Duration = Duration::from_millis(1_500);

    /// Past the third of a read that waits [`AGES`].
    fn a_third_goes() {
        std::thread::sleep(AGES / 3 + LOOKS_EVERY);
    }

    #[test]
    fn a_read_enters_while_writes_are_asked_for_ever() {
        let gate = gate(100);
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    while !stop.load(Ordering::Relaxed) {
                        let _place = gate.enter(Asks::Write, 100, long(), nobody).unwrap();
                        std::thread::sleep(Duration::from_millis(2));
                    }
                });
            }
            waits_for(&gate, 3);
            let read = gate.enter(Asks::Read, 100, Deadline::after(AGES), nobody);
            stop.store(true, Ordering::Relaxed);
            assert_eq!(read.map(drop), Ok(()));
        });
    }

    #[test]
    fn a_write_enters_before_every_read_asked_after_it_however_long_they_waited() {
        let gate = gate(100);
        let held = gate.enter(Asks::Read, 100, soon(), nobody).unwrap();
        let order = Mutex::new(Vec::new());
        std::thread::scope(|s| {
            for (name, asks) in ["write", "read", "read", "read"].into_iter().zip(1..) {
                let (gate, order) = (&gate, &order);
                s.spawn(move || {
                    let (asks, wait) = match name {
                        "write" => (Asks::Write, 20 * AGES),
                        _ => (Asks::Read, asks * AGES),
                    };
                    let _place = gate.enter(asks, 100, Deadline::after(wait), nobody);
                    order.lock().unwrap().push(name);
                });
                waits_for(gate, asks as usize);
            }
            // The first of the reads has waited its third.
            std::thread::sleep(AGES);
            drop(held);
        });
        assert_eq!(
            order.into_inner().unwrap(),
            ["write", "read", "read", "read"]
        );
    }

    #[test]
    fn a_read_that_waited_its_third_keeps_its_turn_as_its_server_is_asked() {
        let (gate, _) = beside(0);
        let read = gate.enter(Asks::Read, 200, Deadline::after(AGES), || {
            a_third_goes();
            let write = gate.enter(Asks::Write, 10, soon(), nobody);
            assert_eq!(write.map(drop), Err(NoRoom::Share(0, 100)));
            nobody()
        });
        assert_eq!(read.unwrap().locks, 200);
    }

    /// However its member's writes are asked, and no read does.
    #[test]
    fn upkeep_goes_alone_at_the_end_of_its_wait_within_twice_the_budget() {
        for (asks, others, goes) in [
            (Asks::Upkeep, 600, true),
            (Asks::Upkeep, 601, false),
            (Asks::Scrub, 201, false),
            (Asks::Read, 201, false),
        ] {
            let (gate, held) = beside(others);
            let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
            let began = std::time::Instant::now();
            std::thread::scope(|s| {
                let wide = s.spawn(|| {
                    let place = gate.enter(asks, 200, Deadline::after(AGES), asked);
                    assert_eq!(gate.in_flight().0 == 200, goes, "alone");
                    (place.is_ok(), began.elapsed())
                });
                waits_for(&gate, 1);
                while !wide.is_finished() {
                    let end = Deadline::after(4 * LOOKS_EVERY);
                    let write = gate.enter(Asks::Write, 10, end, nobody);
                    // Retention's whole wait here is the [`WAIT`] it holds for.
                    assert!(write.is_ok() || asks == Asks::Upkeep, "{asks:?}");
                }
                let (went, after) = wide.join().unwrap();
                assert_eq!(went, goes, "{asks:?} beside {others}");
                assert!(after >= AGES - LOOKS_EVERY, "at the end: {after:?}");
            });
        }
    }

    /// Its own, and those of the reads behind it, which wait for it: a
    /// server that stays full holds no write back.
    #[test]
    fn a_read_its_server_has_no_room_for_lets_the_writes_go() {
        for (wide, behind) in [(AGES, None), (20 * AGES, Some(AGES))] {
            let (gate, held) = beside(201);
            let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
            std::thread::scope(|s| {
                let wide = s.spawn(|| gate.enter(Asks::Read, 200, Deadline::after(wide), asked));
                waits_for(&gate, 1);
                if let Some(wait) = behind {
                    let gate = &gate;
                    s.spawn(move || gate.enter(Asks::Read, 10, Deadline::after(wait), nobody));
                    waits_for(gate, 2);
                }
                let until = Deadline::after(AGES);
                while !until.left().is_zero() {
                    let end = Deadline::after(3 * LOOKS_EVERY);
                    drop(gate.enter(Asks::Write, 10, end, nobody).unwrap());
                    std::thread::sleep(Duration::from_millis(5));
                }
                held.store(0, Ordering::Relaxed);
                assert_eq!(wide.join().unwrap().is_ok(), behind.is_some());
            });
            assert_eq!(gate.in_flight(), (0, 0));
        }
    }

    /// A direct one, and the stream's asked again as it is refused.
    #[test]
    fn a_write_its_server_has_no_room_for_lets_those_that_fit_the_share_go() {
        for asks in [Asks::Write, Asks::Taken] {
            let (gate, held) = beside(301);
            let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
            std::thread::scope(|s| {
                let wide = s.spawn(|| {
                    for _ in 0..2 {
                        let end = Deadline::after(AGES);
                        assert!(gate.enter(asks, 200, end, asked).is_err());
                    }
                    held.store(0, Ordering::Relaxed);
                    gate.enter(asks, 200, long(), asked).is_ok()
                });
                waits_for(&gate, 1);
                while !wide.is_finished() {
                    for narrow in [Asks::Write, Asks::Read] {
                        let end = Deadline::after(4 * LOOKS_EVERY);
                        drop(gate.enter(narrow, 10, end, nobody).unwrap());
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert!(wide.join().unwrap(), "and they let it go in turn");
            });
            assert_eq!(gate.in_flight(), (0, 0));
        }
    }

    /// Retention or the scrub on a server that stays full: what fits the
    /// share enters within a few looks, reads that keep coming too, and it
    /// has its look between them; retention goes at the end of its wait.
    /// They stop asking where retention stops giving way.
    #[test]
    fn upkeep_its_server_has_no_room_for_lets_those_that_fit_the_share_go() {
        for asks in [Asks::Upkeep, Asks::Scrub] {
            let (gate, held) = beside(301);
            let looks = AtomicU64::new(0);
            let asked = || {
                looks.fetch_add(1, Ordering::Relaxed);
                Ok::<u64, &str>(held.load(Ordering::Relaxed))
            };
            let (gate, asked) = (&gate, &asked);
            let last_let_in = WAIT + 6 * LOOKS_EVERY;
            let end = Deadline::after(AGES + last_let_in);
            std::thread::scope(|s| {
                s.spawn(move || {
                    let place = gate.enter(asks, 200, end, asked);
                    let at_the_end = asks == Asks::Upkeep;
                    assert_eq!(place.is_ok(), at_the_end, "{asks:?}: retention's own turn");
                });
                waits_for(gate, 1);
                for narrow in [Asks::Read, Asks::Read, Asks::Write] {
                    s.spawn(move || {
                        while end.left() > last_let_in {
                            let end = Deadline::after(4 * LOOKS_EVERY);
                            let place = gate.enter(narrow, 10, end, nobody);
                            std::thread::sleep(Duration::from_millis(5));
                            drop(place.unwrap());
                        }
                    });
                }
            });
            // Each a look's interval after the last, or nearly two.
            let looks = looks.load(Ordering::Relaxed);
            assert!(looks > 3, "{asks:?}: {looks} looks");
            assert_eq!(gate.in_flight(), (0, 0));
        }
    }

    /// Narrow reads that keep coming and run ten looks' intervals each, in
    /// real time: those it let in have ended as its last interval begins,
    /// and it goes. The reads it holds back wait no longer than they would.
    #[test]
    fn retention_goes_at_its_waits_end_however_long_the_reads_it_let_in_run() {
        let (gate, held) = beside(301);
        let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
        let (gate, ended, ran) = (&gate, &AtomicBool::new(false), &AtomicU64::new(0));
        std::thread::scope(|s| {
            let retention = s.spawn(move || {
                let end = Deadline::after(2 * WAIT + 5 * LOOKS_EVERY);
                let place = gate.enter(Asks::Upkeep, 200, end, asked);
                ended.store(true, Ordering::Relaxed);
                place.map(|place| place.locks)
            });
            waits_for(gate, 1);
            for after in 0..3 {
                s.spawn(move || {
                    std::thread::sleep(after * 3 * LOOKS_EVERY);
                    while !ended.load(Ordering::Relaxed) {
                        let asked = std::time::Instant::now();
                        if let Ok(place) = gate.enter(Asks::Read, 10, Deadline::after(WAIT), nobody)
                        {
                            ran.fetch_add(1, Ordering::Relaxed);
                            std::thread::sleep(10 * LOOKS_EVERY);
                            drop(place);
                        } else {
                            let waited = asked.elapsed();
                            assert!(waited < WAIT + 2 * LOOKS_EVERY, "{waited:?}");
                        }
                    }
                });
            }
            assert_eq!(retention.join().unwrap(), Ok(200));
        });
        assert!(ran.load(Ordering::Relaxed) > 3, "reads went meanwhile");
        assert_eq!(gate.in_flight(), (0, 0));
    }

    /// A write asked by its order too, not only what it gives way to: one
    /// that came before has a [`WAIT`] to end, not a look's interval.
    #[test]
    fn retention_lets_no_write_go_ahead_from_one_wait_before_its_last_interval() {
        let (gate, held) = beside(301);
        let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
        let holds_from = 9 * LOOKS_EVERY;
        let end = Deadline::after(holds_from + WAIT + LOOKS_EVERY);
        std::thread::scope(|s| {
            let retention = s.spawn(|| gate.enter(Asks::Upkeep, 200, end, asked));
            waits_for(&gate, 1);
            let before = gate.enter(Asks::Write, 10, Deadline::after(4 * LOOKS_EVERY), nobody);
            assert_eq!(before.map(|place| place.locks), Ok(10), "before it holds");
            // Past the third it kept its order for, and the look that ended it.
            std::thread::sleep(holds_from + 2 * LOOKS_EVERY);
            let ahead = gate.enter(Asks::Write, 10, soon(), nobody);
            assert_eq!(ahead.map(drop), Err(NoRoom::Share(0, 100)), "as it holds");
            assert_eq!(retention.join().unwrap().map(|place| place.locks), Ok(200));
        });
        assert_eq!(gate.in_flight(), (0, 0));
    }

    /// Nor one a scrub asked before it gives way to, its server refusing
    /// both: that lets go those asked before retention alone.
    #[test]
    fn retention_that_holds_is_not_passed_by_what_a_scrub_before_it_lets_go() {
        let (gate, held) = beside(301);
        let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
        let holds_from = 9 * LOOKS_EVERY;
        let upkeep = |asks| {
            let end = Deadline::after(holds_from + WAIT + LOOKS_EVERY);
            gate.enter(asks, 200, end, asked).map(|place| place.locks)
        };
        let write = || {
            let end = Deadline::after(4 * LOOKS_EVERY);
            gate.enter(Asks::Write, 10, end, nobody)
                .map(|place| place.locks)
        };
        std::thread::scope(|s| {
            let scrub = s.spawn(|| upkeep(Asks::Scrub));
            waits_for(&gate, 1);
            std::thread::sleep(2 * LOOKS_EVERY);
            let retention = s.spawn(|| upkeep(Asks::Upkeep));
            waits_for(&gate, 2);
            assert_eq!(write(), Ok(10), "before it holds");
            std::thread::sleep(holds_from + LOOKS_EVERY);
            let asked_at = std::time::Instant::now();
            assert_eq!(write(), Err(NoRoom::Share(0, 100)), "as it holds");
            let waited = asked_at.elapsed();
            assert!(waited < 6 * LOOKS_EVERY, "{waited:?}");
            assert_eq!(scrub.join().unwrap(), Err(NoRoom::Server(301, 400)));
            assert_eq!(retention.join().unwrap(), Ok(200));
        });
        assert_eq!(gate.in_flight(), (0, 0));
    }

    /// It goes by that way itself where it fits the share, though its member
    /// was busy until it held and the scrub before it stays refused.
    #[test]
    fn retention_that_holds_goes_itself_where_a_scrub_before_it_gives_way() {
        let (gate, held) = beside(301);
        let asked = || Ok::<u64, &str>(held.load(Ordering::Relaxed));
        let end = |looks: u32| Deadline::after(WAIT + looks * LOOKS_EVERY);
        let busy = gate.enter(Asks::Write, 60, long(), nobody).unwrap();
        std::thread::scope(|s| {
            let scrub = s.spawn(|| gate.enter(Asks::Scrub, 200, end(12), asked).map(|_| ()));
            waits_for(&gate, 1);
            let retention = s.spawn(|| gate.enter(Asks::Upkeep, 50, end(4), asked).map(|_| ()));
            waits_for(&gate, 2);
            std::thread::sleep(5 * LOOKS_EVERY);
            drop(busy);
            assert_eq!(retention.join().unwrap(), Ok(()));
            assert_eq!(scrub.join().unwrap(), Err(NoRoom::Server(301, 400)));
        });
        assert_eq!(gate.in_flight(), (0, 0));
    }

    /// What its member began at no locks wakes it as it ends: it asks its
    /// server once a look's interval all the same, where it lets none go too.
    #[test]
    fn retention_that_lets_none_go_looks_once_an_interval() {
        let (gate, _) = beside(0);
        let (end, looks) = (Deadline::after(WAIT), AtomicU64::new(0));
        let asked = || {
            let last = end.left() <= LOOKS_EVERY;
            looks.fetch_add(u64::from(!last), Ordering::Relaxed);
            Ok::<u64, &str>(601)
        };
        std::thread::scope(|s| {
            let retention = s.spawn(|| gate.enter(Asks::Upkeep, 200, end, asked).is_err());
            waits_for(&gate, 1);
            while !retention.is_finished() {
                drop(gate.enter(Asks::Write, 0, soon(), nobody));
            }
            assert!(retention.join().unwrap());
        });
        let looks = looks.load(Ordering::Relaxed);
        assert!((4..=15).contains(&looks), "{looks} looks");
    }

    /// The look of its wait's last interval that fails is that failure, not
    /// a table the others fill.
    #[test]
    fn upkeep_whose_last_look_fails_says_the_failure() {
        let (gate, _) = beside(0);
        let end = Deadline::after(4 * LOOKS_EVERY);
        let refused = gate.enter(Asks::Upkeep, 200, end, || match end.left() {
            left if left <= LOOKS_EVERY => Err("the database is silent"),
            _ => Ok(301),
        });
        let silent = NoRoom::Unasked("the database is silent");
        assert_eq!(refused.unwrap_err(), silent);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_refused_behind_a_write_its_server_has_no_room_for_says_the_servers_count() {
        let (gate, _) = beside(0);
        let looks = AtomicU64::new(0);
        let wide = gate.enter(Asks::Taken, 200, Deadline::after(4 * LOOKS_EVERY), || {
            if looks.fetch_add(1, Ordering::Relaxed) == 1 {
                let narrow = gate.enter(Asks::Read, 10, soon(), nobody);
                assert_eq!(narrow.map(drop), Err(NoRoom::Server(301, 400)));
            }
            Ok::<_, &str>(301)
        });
        assert_eq!(wide.unwrap_err(), NoRoom::Server(301, 400));
        assert!(looks.load(Ordering::Relaxed) > 1);
    }

    #[test]
    fn a_place_grows_where_there_is_room_and_never_waits() {
        let gate = gate(100);
        let mut place = gate.enter(Asks::Read, 40, soon(), nobody).unwrap();
        assert!(place.grows_to(60, nobody).unwrap());
        assert!(place.grows_to(10, nobody).unwrap(), "less is no more");
        let beside = gate.enter(Asks::Read, 40, soon(), nobody).unwrap();
        assert!(!place.grows_to(61, nobody).unwrap());
        assert_eq!(gate.in_flight(), (100, 0));
        drop(beside);
        assert!(!place.grows_to(500, nobody).unwrap(), "past it all");
        drop(place);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn a_place_asked_for_at_no_locks_never_waits_and_grows_as_any_other() {
        let gate = gate(100);
        let first = gate.enter(Asks::Read, 60, soon(), nobody).unwrap();
        let mut none = gate.enter(Asks::Read, 0, soon(), nobody).unwrap();
        assert!(!none.grows_to(41, nobody).unwrap(), "past the share");
        assert!(none.grows_to(40, nobody).unwrap());
        assert_eq!(gate.in_flight(), (100, 0));
        assert!(gate.enter(Asks::Write, 0, soon(), nobody).is_ok(), "waited");
        drop((first, none));
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_past_the_share_whose_wait_is_spent_gets_one_look_where_it_is_alone() {
        let (gate, others) = beside(0);
        let looks = AtomicU64::new(0);
        let look = || {
            looks.fetch_add(1, Ordering::Relaxed);
            Ok::<_, &str>(others.load(Ordering::Relaxed))
        };
        let spent = || Deadline::after(Duration::ZERO);
        let asked = |own: Deadline| {
            gate.enter(Asks::Write, 200, spent(), || {
                in_its_own_time(own, "its caller's deadline", look)
            })
        };
        let wide = asked(long()).unwrap();
        assert_eq!(looks.load(Ordering::Relaxed), 1);
        // Not alone: refused with no look.
        assert_eq!(asked(long()).unwrap_err(), NoRoom::Share(200, 100));
        assert_eq!(looks.load(Ordering::Relaxed), 1);
        drop(wide);
        // Alone, its server with no room: the one look, and no wait.
        others.store(201, Ordering::Relaxed);
        assert_eq!(asked(long()).unwrap_err(), NoRoom::Server(201, 400));
        assert_eq!(looks.load(Ordering::Relaxed), 2);
        // Its caller's own deadline spent too: nothing begins after it.
        others.store(0, Ordering::Relaxed);
        assert_eq!(asked(spent()).unwrap_err(), NoRoom::Share(0, 100));
        assert_eq!(looks.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_place_is_given_back_by_a_panic() {
        let gate = gate(100);
        let at = Arc::clone(&gate);
        let panicked = std::thread::spawn(move || {
            let _place = at.enter(Asks::Write, 100, soon(), nobody).unwrap();
            panic!("the transaction's");
        });
        assert!(panicked.join().is_err());
        assert_eq!(gate.in_flight(), (0, 0));
    }
}
