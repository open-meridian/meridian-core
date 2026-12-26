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
//! In the order asked, a write ahead of every read that waits. A
//! transaction that needs more than the whole share goes alone.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use meridian_clock::Deadline;

/// The locks a statement takes on a month's table it reads: the table's and
/// its indexes'.
pub(crate) const A_MONTH_READ: u64 = 14;
/// On one it writes: with its TOAST table's and that one's index.
pub(crate) const A_MONTH_WRITTEN: u64 = 16;
/// `max_locks_per_transaction` as Postgres ships it: what each connection's
/// other statements are left.
const LEFT_A_CONNECTION: u64 = 64;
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

/// What a transaction asks for: a write goes ahead of the reads waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Asks {
    Read,
    Write,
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
    next: u64,
    writes: VecDeque<u64>,
    reads: VecDeque<u64>,
}

impl Counts {
    /// The member's share: none where there is nothing to share out.
    fn share(&self) -> Option<u64> {
        let read = self.server.map(|(setting, of)| budget_of(setting, of));
        let budget = self.given.or(read).filter(|budget| *budget > 0)?;
        (budget * self.connections).checked_div(self.of_the_lake)
    }

    fn fits(&self, share: u64, locks: u64) -> bool {
        self.in_flight == 0 || self.in_flight + locks <= share
    }

    fn queue(&mut self, asks: Asks) -> &mut VecDeque<u64> {
        match asks {
            Asks::Read => &mut self.reads,
            Asks::Write => &mut self.writes,
        }
    }

    fn is_next(&self, asks: Asks, ticket: u64) -> bool {
        match asks {
            Asks::Write => self.writes.front() == Some(&ticket),
            Asks::Read => self.writes.is_empty() && self.reads.front() == Some(&ticket),
        }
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
        let was = self.counts().server.replace((setting, connections));
        let budget = budget_of(setting, connections);
        if was != Some((setting, connections)) && budget < DEEP_MONTHS * A_MONTH_READ {
            tracing::warn!(
                max_locks_per_transaction = setting,
                max_connections = connections,
                budget,
                a_deep_read = DEEP_MONTHS * A_MONTH_READ,
                "the database's lock table has no room for one read of 60 years of history \
                 beside its other sessions: such a read may be refused as overloaded, and \
                 other sessions' statements with it. Raise max_locks_per_transaction to 512 \
                 (database.brought.maxLocksPerTransaction where the chart brings the database)"
            );
        }
    }

    /// The member's share, where it holds anything back.
    pub(crate) fn share(&self) -> Option<u64> {
        self.counts().share()
    }

    /// What is in flight, and how many wait.
    pub(crate) fn in_flight(&self) -> (u64, usize) {
        let counts = self.counts();
        let waiting = counts.writes.len() + counts.reads.len();
        (counts.in_flight, waiting)
    }

    /// Room for a transaction that may take `locks`, waited for until `end`:
    /// what was in flight and the share, where none came.
    pub(crate) fn enter(
        self: &Arc<Self>,
        asks: Asks,
        locks: u64,
        end: Deadline,
    ) -> Result<Place, (u64, u64)> {
        let mut counts = self.counts();
        if locks == 0 || counts.share().is_none() {
            return Ok(Place::uncounted());
        }
        let ticket = counts.next;
        counts.next += 1;
        counts.queue(asks).push_back(ticket);
        loop {
            // Read at each look: a server restarted meanwhile has others.
            let share = counts.share().unwrap_or(u64::MAX);
            let came = counts.is_next(asks, ticket) && counts.fits(share, locks);
            let left = end.left();
            if came || left.is_zero() {
                counts.queue(asks).retain(|waits| *waits != ticket);
                let in_flight = counts.in_flight;
                if came {
                    counts.in_flight += locks;
                }
                // The next may have room too, or be first now.
                self.changed.notify_all();
                return match came {
                    true => Ok(Place {
                        gate: Some(Arc::clone(self)),
                        locks,
                        wide: Arc::new(AtomicBool::new(locks > share)),
                    }),
                    false => Err((in_flight, share)),
                };
            }
            counts = self
                .changed
                .wait_timeout(counts, left.min(LOOKS_EVERY))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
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
    locks: u64,
    /// Whether it passed the member's share.
    wide: Arc<AtomicBool>,
}

impl Place {
    /// Of a transaction not counted.
    pub(crate) fn uncounted() -> Self {
        Self {
            gate: None,
            locks: 0,
            wide: Arc::default(),
        }
    }

    /// Whether its transaction passed the member's share, as known by the
    /// time the session it ran on is given back: that one is not kept.
    pub(crate) fn wide(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.wide)
    }

    /// Whether its transaction may take `locks` in all: the more of them
    /// taken now where there is room, and never waited for, as it is begun.
    pub(crate) fn grows_to(&mut self, locks: u64) -> bool {
        let Some(gate) = self.gate.as_ref().filter(|_| locks > self.locks) else {
            return true;
        };
        let more = locks - self.locks;
        let mut counts = gate.counts();
        let share = counts.share().unwrap_or(u64::MAX);
        let room = counts.in_flight == self.locks || counts.in_flight + more <= share;
        if room {
            counts.in_flight += more;
            drop(counts);
            self.locks = locks;
            self.wide.fetch_or(locks > share, Ordering::Relaxed);
        }
        room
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

    /// A gate of a share of `share`, one member alone.
    fn gate(share: u64) -> Arc<Gate> {
        let gate = Arc::<Gate>::default();
        gate.joins((8, 8));
        gate.given(share);
        gate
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
        assert_eq!(budget_of(512, 303), 72_800);
        assert_eq!(budget_of(64, 107), 0);
        assert_eq!(budget_of(10, 107), 0);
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
            .map(|_| gate.enter(Asks::Read, 1_000_000, soon()).unwrap())
            .collect();
        assert_eq!(gate.in_flight(), (0, 0));
        drop(held);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_past_the_share_waits_to_its_own_time_and_then_is_refused() {
        let gate = gate(100);
        let first = gate.enter(Asks::Read, 60, soon()).unwrap();
        let beside = gate.enter(Asks::Read, 40, soon()).unwrap();
        assert_eq!(gate.enter(Asks::Read, 1, soon()).unwrap_err(), (100, 100));
        assert_eq!(gate.in_flight(), (100, 0), "it left the line");
        drop(first);
        let after = gate.enter(Asks::Read, 60, soon()).unwrap();
        drop((beside, after));
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn one_wider_than_the_share_goes_alone() {
        let gate = gate(100);
        let small = gate.enter(Asks::Read, 10, soon()).unwrap();
        assert!(gate.enter(Asks::Read, 500, soon()).is_err());
        drop(small);
        let wide = gate.enter(Asks::Read, 500, soon()).unwrap();
        assert!(gate.enter(Asks::Write, 1, soon()).is_err());
        drop(wide);
        assert!(gate.enter(Asks::Write, 1, soon()).is_ok());
    }

    #[test]
    fn a_write_goes_ahead_of_the_reads_that_wait_and_they_go_in_turn() {
        let gate = gate(100);
        let held = gate.enter(Asks::Read, 100, soon()).unwrap();
        let (said, order) = std::sync::mpsc::channel();
        let waits = |name: &'static str, asks: Asks, waiting: usize| {
            let (at, said) = (Arc::clone(&gate), said.clone());
            let thread = std::thread::spawn(move || {
                let _place = at.enter(asks, 100, long()).unwrap();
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

    #[test]
    fn a_place_grows_where_there_is_room_and_never_waits() {
        let gate = gate(100);
        let mut place = gate.enter(Asks::Read, 40, soon()).unwrap();
        assert!(place.grows_to(60));
        assert!(place.grows_to(10), "less is no more");
        let beside = gate.enter(Asks::Read, 40, soon()).unwrap();
        assert!(!place.grows_to(61));
        assert_eq!(gate.in_flight(), (100, 0));
        drop(beside);
        assert!(place.grows_to(500), "alone");
        drop(place);
        assert_eq!(gate.in_flight(), (0, 0));
    }

    #[test]
    fn a_place_is_given_back_by_a_panic() {
        let gate = gate(100);
        let at = Arc::clone(&gate);
        let panicked = std::thread::spawn(move || {
            let _place = at.enter(Asks::Write, 100, soon()).unwrap();
            panic!("the transaction's");
        });
        assert!(panicked.join().is_err());
        assert_eq!(gate.in_flight(), (0, 0));
    }
}
