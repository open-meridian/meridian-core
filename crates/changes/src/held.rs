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
//!   ([`Bound::answers_from_memory`]), the last step before it, never a flag a
//!   loop clears. Past the bound, one read of the seat's head at the database
//!   confirms or sends the read to the record -- at most one such read in
//!   flight, so an idle writer reads its head about once per lease duration.
//! - **The grain** is the seat and one store database: one `Bound` per
//!   database a writer's held copy holds items of.
//!
//! The bound it gives: after a raise, a deposed writer answers from memory
//! for less than one lease duration of its own running time. Not zero; the
//! limit that remains (a paused virtual machine stops every clock the guest
//! has) is M2 6.3's. Readers and followers hold no token to confirm: rules 6
//! and 7, never this.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_clock::Clock;

use crate::token::Token;

/// The token the member holds for its seat now, and a read of the seat's
/// head at the database.
type Held = Box<dyn Fn() -> Token + Send + Sync>;
type Head = Box<dyn Fn() -> Result<Token, String> + Send + Sync>;

/// A seat's bound over one store database.
pub struct Bound {
    clock: Arc<dyn Clock>,
    within_ns: i64,
    held: Held,
    head: Head,
    /// The token last confirmed there, and the running reading its
    /// confirming statement was sent at.
    confirmed: Mutex<Option<(Token, i64)>>,
    /// Held while a head read past the bound is under way: one at a time.
    reading: Mutex<()>,
    head_reads: AtomicU64,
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
    /// of the seat's head at the database.
    pub fn new(
        clock: Arc<dyn Clock>,
        within: Duration,
        held: impl Fn() -> Token + Send + Sync + 'static,
        head: impl Fn() -> Result<Token, String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            clock,
            within_ns: i64::try_from(within.as_nanos()).unwrap_or(i64::MAX),
            held: Box::new(held),
            head: Box::new(head),
            confirmed: Mutex::new(None),
            reading: Mutex::new(()),
            head_reads: AtomicU64::new(0),
        }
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
        let mut confirmed = self
            .confirmed
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        match *confirmed {
            Some((token, at)) if token == sending.token && at >= sent => {}
            _ => *confirmed = Some((sending.token, sent)),
        }
    }

    /// Whether a held copy may answer from memory now: the last check before
    /// the answer. Within the bound of its last confirmation, yes; past it,
    /// one read of the seat's head showing the token held confirms it again,
    /// and anything else -- a higher head, a silent database, another read
    /// under way -- sends the read to the record.
    pub fn answers_from_memory(&self) -> bool {
        if self.within() {
            return true;
        }
        let Ok(_one) = self.reading.try_lock() else {
            return false;
        };
        let sending = self.sending();
        if sending.token.epoch_absent() || sending.sent.is_none() {
            return false;
        }
        self.head_reads.fetch_add(1, Ordering::Relaxed);
        match (self.head)() {
            Ok(head) if head == sending.token => {
                self.confirmed(sending);
                self.within()
            }
            Ok(_) | Err(_) => false,
        }
    }

    /// How many head reads it made past the bound.
    pub fn head_reads(&self) -> u64 {
        self.head_reads.load(Ordering::Relaxed)
    }

    fn within(&self) -> bool {
        let token = (self.held)();
        if token.epoch_absent() {
            return false;
        }
        let Some(now) = self.clock.running_ns() else {
            return false;
        };
        let confirmed = *self
            .confirmed
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        matches!(confirmed, Some((at, sent)) if at == token && now.saturating_sub(sent) < self.within_ns)
    }
}

#[cfg(test)]
mod tests;
