//! The held copy's bound (M2 section 5 rule 5, "The bound"; DL 2026-12-11,
//! "CONSENSUS P-7(a)+(b)"): a writer's held copy -- a hot layer's latest
//! rows and listings, a book held at its head, an instrument record --
//! answers from memory only while its store database confirmed the token the
//! member holds for its seat no longer than one lease duration ago.
//!
//! - **What confirms:** a commit of the seat admitted at that database, or a
//!   read of the seat's head there showing the token held. The window is
//!   counted from when the statement was **sent** ([`Bound::sending`], taken
//!   before it goes), so a reply delayed past a raise starts no fresh window
//!   after it.
//! - **On the running reading** ([`Clock::running_ns`]): it goes on counting
//!   while the process is stopped, so a member frozen past the bound answers
//!   nothing from memory on waking. A clock with none confirms nothing.
//! - **No timer.** The check is a comparison at the answer
//!   ([`Bound::answers`]), the last step before it, never a flag a
//!   loop clears. Past the bound, one read of the seat's head at the database
//!   confirms or sends the read to the record -- at most one such read in
//!   flight, waited on no longer than one lease duration, so an idle writer
//!   reads its head about once per lease duration.
//! - **The grain** is the seat and one store database: one `Bound` per
//!   database, held together as the seat's [`Seat`]; a commit confirms the
//!   bound of the database that admitted it, and each held item is gated on
//!   the bound of each database it was read from or committed in
//!   ([`noting`], [`Seat::answers_for`]). An item a move can take alone is
//!   confirmed by its own head beside it ([`items`]).
//!
//! The bound it gives: after a raise, a deposed writer answers from memory
//! for less than one lease duration of its own running time. Not zero; the
//! limit that remains (a paused virtual machine stops every clock the guest
//! has) is M2 6.3's. Readers and followers hold no token to confirm: rules 6
//! and 7, never this.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_clock::Clock;

use crate::token::Token;

pub mod items;

/// The token the member holds for its seat now, and a read of the seat's
/// head at the database compared with the token held, in its statement.
type Held = Box<dyn Fn() -> Token + Send + Sync>;
type Head = Arc<dyn Fn(Token) -> Result<Shown, String> + Send + Sync>;

/// A seat's bound over one store database.
pub struct Bound {
    clock: Arc<dyn Clock>,
    within: Duration,
    within_ns: i64,
    held: Held,
    head: Head,
    /// The token last confirmed there, and the running reading its
    /// confirming statement was sent at.
    confirmed: Mutex<Option<(Token, i64)>>,
    /// The token held when a head read showed a higher one: the seat is
    /// dropped there while the member holds it, or until a commit sent after
    /// that read, at the running reading beside it, is admitted under it.
    dropped: Mutex<Option<(Token, i64)>>,
    /// Set while a head read past the bound is under way, by its own
    /// thread until it returns: one at a time.
    reading: Arc<AtomicBool>,
    head_reads: AtomicU64,
}

/// What a read of a seat's head showed: the whole token, (generation,
/// epoch), compared with the token held inside the statement that read it
/// (the CTO's condition 2; review-b2-part1 F8). A `let-go` head is never
/// `Held`, whatever token it keeps: a take stamps one too (M2 3.3), so a
/// store reads its state, or a head no move lets go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shown {
    /// The token held: it confirms.
    Held,
    /// A higher token: another holds the seat.
    Higher,
    /// Anything else -- a lower token, `let-go`, no head: the record's.
    Other,
}

impl Shown {
    /// The comparison for a store with no statement to make it in: the
    /// memory stores, and tests.
    pub fn of(head: Token, held: Token) -> Shown {
        match head.cmp(&held) {
            std::cmp::Ordering::Equal => Shown::Held,
            std::cmp::Ordering::Greater => Shown::Higher,
            std::cmp::Ordering::Less => Shown::Other,
        }
    }

    /// As a head read's statement answers it: whether the head equals the
    /// token held, and whether it is above it.
    pub fn from_compared(equal: bool, above: bool) -> Shown {
        match (equal, above) {
            (true, _) => Shown::Held,
            (false, true) => Shown::Higher,
            (false, false) => Shown::Other,
        }
    }
}

/// What a held copy answers, by [`Bound::answers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// From memory: within the bound.
    Memory,
    /// From the record.
    Record,
    /// From the record, the seat's held items there dropped first: its
    /// head showed a higher token, so another holds the seat.
    Dropped,
}

fn lock<T>(held: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock().unwrap_or_else(|held| held.into_inner())
}

/// What a statement that may confirm was sent under: the token held and the
/// running reading, both taken before it was sent.
#[derive(Debug, Clone, Copy)]
pub struct Sending {
    token: Token,
    sent: Option<i64>,
}

impl Bound {
    /// The bound of one lease duration, `within`, on `clock`'s running
    /// reading; `held` the member's token for the seat now, `head` one read
    /// of the seat's head at the database, compared there with the token
    /// it is given.
    pub fn new(
        clock: Arc<dyn Clock>,
        within: Duration,
        held: impl Fn() -> Token + Send + Sync + 'static,
        head: impl Fn(Token) -> Result<Shown, String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            clock,
            within,
            within_ns: i64::try_from(within.as_nanos()).unwrap_or(i64::MAX),
            held: Box::new(held),
            head: Arc::new(head),
            confirmed: Mutex::new(None),
            dropped: Mutex::new(None),
            reading: Arc::new(AtomicBool::new(false)),
            head_reads: AtomicU64::new(0),
        }
    }

    /// Another bound on this one's clock and lease duration: an item's
    /// ([`items`]).
    fn alike(
        &self,
        held: impl Fn() -> Token + Send + Sync + 'static,
        head: impl Fn(Token) -> Result<Shown, String> + Send + Sync + 'static,
    ) -> Self {
        Self::new(Arc::clone(&self.clock), self.within, held, head)
    }

    /// Taken before a statement that may confirm is sent.
    pub fn sending(&self) -> Sending {
        Sending {
            token: (self.held)(),
            sent: self.clock.running_ns(),
        }
    }

    /// The statement `sending` named confirmed the seat at the database (a
    /// commit of it admitted there): kept while the member still holds the
    /// token it was sent under, and never lowering a later send's.
    pub fn confirmed(&self, sending: Sending) {
        let Some(sent) = sending.sent else {
            return;
        };
        if sending.token.epoch_absent() || (self.held)() != sending.token {
            return;
        }
        let mut confirmed = lock(&self.confirmed);
        match *confirmed {
            Some((token, at)) if token == sending.token && at >= sent => {}
            _ => *confirmed = Some((sending.token, sent)),
        }
        // A head never written stands above its writer's token until its
        // first commit takes it at its own.
        let mut dropped = lock(&self.dropped);
        if dropped.is_some_and(|(token, read)| token == sending.token && read < sent) {
            *dropped = None;
        }
    }

    /// What a held copy answers now: the last check before the answer.
    /// Within the bound of its last confirmation, from memory; past it, one
    /// read of the seat's head showing the token held confirms it again.
    /// A head showing a higher token drops the seat there: every item it
    /// holds there is dropped, and no head is read again while the member
    /// holds the token it held (the CTO's condition 4; review-b2-part1 F3).
    /// Anything else -- a silent database, another read under way -- sends
    /// the read to the record.
    pub fn answers(&self) -> Answer {
        let held = (self.held)();
        if !held.epoch_absent() && lock(&self.dropped).is_some_and(|(token, _)| token == held) {
            return Answer::Dropped;
        }
        if self.within() {
            return Answer::Memory;
        }
        if self
            .reading
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Answer::Record;
        }
        let sending = self.sending();
        let Some(sent) = sending.sent.filter(|_| !sending.token.epoch_absent()) else {
            self.reading.store(false, Ordering::Release);
            return Answer::Record;
        };
        self.head_reads.fetch_add(1, Ordering::Relaxed);
        match self.head_read(sending.token) {
            Ok(Shown::Held) => {
                self.confirmed(sending);
                if self.within() {
                    Answer::Memory
                } else {
                    Answer::Record
                }
            }
            Ok(Shown::Higher) => {
                *lock(&self.dropped) = Some((sending.token, sent));
                Answer::Dropped
            }
            Ok(Shown::Other) | Err(_) => Answer::Record,
        }
    }

    /// One read of the seat's head, on its own thread, waited on no longer
    /// than one lease duration from its send: a reply later than that
    /// confirms nothing, so past it the read is the record's, never waiting
    /// on a database that does not answer (review-b2-part1 F7). The thread
    /// clears `reading` when the read returns, so none other starts before,
    /// and when it panics too (verify-b2-part1-fixes V3): its guard is let
    /// go as it unwinds, before the reply's sender, so the reader it
    /// answers sees the turn free.
    fn head_read(&self, held: Token) -> Result<Shown, String> {
        /// Clears `reading` when dropped, however the read ends.
        struct Turn(Arc<AtomicBool>);
        impl Drop for Turn {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let (head, reading) = (Arc::clone(&self.head), Arc::clone(&self.reading));
        let (reply, replied) = std::sync::mpsc::channel();
        let read = std::thread::Builder::new()
            .name("held-head-read".into())
            .spawn(move || {
                let reply = reply;
                let turn = Turn(reading);
                let shown = head(held);
                drop(turn);
                let _ = reply.send(shown);
            });
        if let Err(failed) = read {
            self.reading.store(false, Ordering::Release);
            return Err(format!("the head read did not start: {failed}"));
        }
        replied
            .recv_timeout(self.within)
            .map_err(|_| "the head read did not answer within one lease duration".to_string())?
    }

    /// How many head reads it made past the bound.
    pub fn head_reads(&self) -> u64 {
        self.head_reads.load(Ordering::Relaxed)
    }

    fn within(&self) -> bool {
        self.confirmed_token().is_some()
    }

    /// The token held, where it was confirmed within the bound.
    fn confirmed_token(&self) -> Option<Token> {
        let token = (self.held)();
        if token.epoch_absent() {
            return None;
        }
        let now = self.clock.running_ns()?;
        let (at, sent) = (*lock(&self.confirmed))?;
        (at == token && now.saturating_sub(sent) < self.within_ns).then_some(token)
    }
}

/// A seat's bounds, one per store database, database 0 first: the grain is
/// the seat and one store database (M2 section 5 rule 5; review-b2-part1
/// F5). A commit confirms the bound of the database that admitted it, never
/// another's. A held item answers from memory only where its own
/// database's bound answers so, and so does the bound of each database it
/// was read from or committed in ([`Seat::answers_for`];
/// verify-b2-part1-fixes V1): an item of another database answers from
/// memory only under that database's own confirmation, and one with none
/// reads that database's head or goes to the record. A holder that reaches
/// one of them and not another stops answering the unreached one's items
/// from memory one lease duration after its last confirmation there,
/// whatever order a takeover raises them in.
pub struct Seat {
    own: usize,
    bounds: Vec<Bound>,
}

impl Seat {
    /// The bounds of every database, database 0 first; `own` the one its
    /// group writes.
    pub fn new(own: usize, bounds: Vec<Bound>) -> Self {
        assert!(
            own < bounds.len(),
            "a seat's own database is one of its databases"
        );
        Self { own, bounds }
    }

    /// A seat over one database.
    pub fn one(bound: Bound) -> Self {
        Self::new(0, vec![bound])
    }

    /// Over more than one database: what admitted a commit is the
    /// spread's to say, which knows where it sent it.
    pub fn several(&self) -> bool {
        self.bounds.len() > 1
    }

    /// Its own database.
    pub fn own(&self) -> usize {
        self.own
    }

    /// The lease duration its bounds are of.
    pub fn within(&self) -> Duration {
        self.bounds[self.own].within
    }

    /// Taken before a statement that may confirm is sent to `database`.
    pub fn sending(&self, database: usize) -> Option<Sending> {
        self.bounds.get(database).map(Bound::sending)
    }

    /// A commit sent at `sending` was admitted at `database`: its bound's.
    pub fn confirmed(&self, database: usize, sending: Sending) {
        if let Some(bound) = self.bounds.get(database) {
            bound.confirmed(sending);
        }
    }

    /// What held items read from or committed in `databases` answer now,
    /// the last check before the answer: their own database's bound's, then
    /// each of `databases`' (none named: the own database alone, as over
    /// one). A database the seat has no bound for answers nothing from
    /// memory.
    pub fn answers_for(&self, databases: &BTreeSet<usize>) -> Answer {
        let own = self.bounds[self.own].answers();
        if own != Answer::Memory {
            return own;
        }
        for database in databases {
            if *database == self.own {
                continue;
            }
            let there = self
                .bounds
                .get(*database)
                .map_or(Answer::Record, Bound::answers);
            if there != Answer::Memory {
                return there;
            }
        }
        Answer::Memory
    }

    /// Whether the bounds [`Seat::answers_for`] asks hold now, no head read.
    pub fn within_for(&self, databases: &BTreeSet<usize>) -> bool {
        let mut asked = databases.iter().chain([&self.own]);
        asked.all(|database| self.bounds.get(*database).is_some_and(Bound::within))
    }

    /// How many head reads its bounds made past the bound.
    pub fn head_reads(&self) -> u64 {
        self.bounds.iter().map(Bound::head_reads).sum()
    }
}

thread_local! {
    /// The store databases noted by the innermost [`noting`] open on this
    /// thread.
    static NOTED: RefCell<Option<BTreeSet<usize>>> = const { RefCell::new(None) };
}

/// `read`, and the store databases it read from or committed in, as the
/// store over several noted each ([`note`]): what a held item it fills is
/// gated on ([`Seat::answers_for`]). None noted where the store is over
/// one database, which notes nothing. A `noting` inside another adds what
/// it noted to the outer one's.
pub fn noting<T>(read: impl FnOnce() -> T) -> (T, BTreeSet<usize>) {
    /// Puts the outer noting back however `read` ends, a panic too, with
    /// what this one noted added to it.
    struct Outer(Option<BTreeSet<usize>>);
    impl Drop for Outer {
        fn drop(&mut self) {
            let outer = self.0.take();
            NOTED.with(|noted| {
                let mut noted = noted.borrow_mut();
                let inner = noted.take().unwrap_or_default();
                *noted = outer.map(|mut outer| {
                    outer.extend(inner);
                    outer
                });
            });
        }
    }
    let outer = Outer(NOTED.with(|noted| noted.replace(Some(BTreeSet::new()))));
    let answer = read();
    let noted = NOTED.with(|noted| noted.borrow().clone().unwrap_or_default());
    drop(outer);
    (answer, noted)
}

/// The store database `database` answered a read, or admitted a commit,
/// for the [`noting`] open on this thread, if any.
pub fn note(database: usize) {
    NOTED.with(|noted| {
        if let Some(noted) = noted.borrow_mut().as_mut() {
            noted.insert(database);
        }
    });
}

#[cfg(test)]
mod tests;
