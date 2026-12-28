//! The bound of a seat's items, one per item and store database (M2 section
//! 5 rule 5; DL 2026-12-27, "CONSENSUS 1227y.1"). The seat's head speaks
//! for every item it holds against a failover only: a move lets one item go
//! alone, on the mover's own connection, and neither the seat's head nor a
//! commit in another item says so. So a held copy of an item that a move
//! can take alone answers from memory, and serves as an act's input, only
//! while that item's own head was confirmed no longer than one lease
//! duration ago too, beside its seat's bound and never instead of it.
//!
//! - **What confirms an item:** a commit of this member admitted in it, or
//!   a read of its head showing the token held and not `let-go` -- the read
//!   that held the copy too, where it looked at the head in its snapshot
//!   ([`note_head`]).
//! - **The token a copy was held under** ([`Under`]) is kept with it: an
//!   item moved away and back is confirmed again under its later token, and
//!   no copy from before that is.
//!
//! The same [`Bound`], clock and window, at a finer grain: no timer, and
//! one head read an item in a lease duration at most, only where one of its
//! copies is asked for.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use super::{lock, Answer, Bound, Seat, Sending, Shown};
use crate::token::Token;

type HeldFor = dyn Fn(&str, usize) -> Token + Send + Sync;
type HeadOf = dyn Fn(&str, usize, Token) -> Result<Shown, String> + Send + Sync;

/// The bounds of a seat's items, beside the seat's own.
pub struct Items {
    seat: Arc<Seat>,
    held: Arc<HeldFor>,
    head: Arc<HeadOf>,
    /// By item and store database: as many as the items asked for.
    bounds: Mutex<BTreeMap<(String, usize), Arc<Bound>>>,
}

/// The tokens a held copy's item was held at as the statement that made the
/// copy was sent, by the store databases it was read from or committed in.
/// None: a copy no bound was asked for, answered under none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Under(BTreeMap<usize, Token>);

impl Under {
    /// Whether every store database it came from is one of `databases`.
    pub fn is_within(&self, databases: &BTreeSet<usize>) -> bool {
        self.0.keys().all(|database| databases.contains(database))
    }
}

/// What a statement was sent under, taken before it was sent, for each item
/// its answer may turn out to be of: one [`Sending`] a store database, since
/// which of them answers is the store's to choose.
#[derive(Debug, Clone)]
pub struct Sent(BTreeMap<String, Vec<Sending>>);

impl Sent {
    fn of(&self, item: &str, database: usize) -> Option<Sending> {
        self.0.get(item)?.get(database).copied()
    }
}

/// What a held copy of an item answers, by [`Items::answers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Says {
    /// From memory: its seat's bound and its item's hold.
    Memory,
    /// From the record, this copy alone.
    Record,
    /// From the record, the item's copies dropped first: its head showed a
    /// higher token.
    DropItem,
    /// From the record, every copy of the seat dropped first
    /// ([`Answer::Dropped`]).
    DropSeat,
}

impl Items {
    /// The items of `seat`, on its clock and lease duration: `held` the
    /// member's token for an item in a store database now, `head` one read
    /// of that item's head there, compared with the token it is given and
    /// never [`Shown::Held`] where the head is `let-go`.
    pub fn new(
        seat: Arc<Seat>,
        held: impl Fn(&str, usize) -> Token + Send + Sync + 'static,
        head: impl Fn(&str, usize, Token) -> Result<Shown, String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            seat,
            held: Arc::new(held),
            head: Arc::new(head),
            bounds: Mutex::default(),
        }
    }

    fn bound(&self, item: &str, database: usize) -> Arc<Bound> {
        let mut bounds = lock(&self.bounds);
        let bound = bounds.entry((item.to_string(), database));
        Arc::clone(bound.or_insert_with(|| {
            let (held, head) = (Arc::clone(&self.held), Arc::clone(&self.head));
            let (of, there) = (item.to_string(), item.to_string());
            Arc::new(self.seat.bounds[self.seat.own].alike(
                move || held(&of, database),
                move |token| head(&there, database, token),
            ))
        }))
    }

    /// The databases a copy noted `from` is held to: its seat's own where
    /// none was noted, as over one.
    fn databases(&self, from: &BTreeSet<usize>) -> Vec<usize> {
        match from.is_empty() {
            true => vec![self.seat.own],
            false => from.iter().copied().collect(),
        }
    }

    /// Taken before a statement on one of `items` is sent.
    pub fn sending<'a>(&self, items: impl IntoIterator<Item = &'a str>) -> Sent {
        let every = 0..self.seat.bounds.len();
        let sending = |item: &str| {
            let there = every.clone().map(|at| self.bound(item, at).sending());
            there.collect()
        };
        let items = items.into_iter();
        Sent(items.map(|of| (of.to_string(), sending(of))).collect())
    }

    /// The statement `sent` names was a commit of this member's, admitted in
    /// `item` at the databases `from`.
    pub fn confirmed(&self, sent: &Sent, item: &str, from: &BTreeSet<usize>) {
        for database in self.databases(from) {
            if let Some(sending) = sent.of(item, database) {
                self.bound(item, database).confirmed(sending);
            }
        }
    }

    /// The statement `sent` names was a read of `item`, answered `from` one
    /// database, whose look at the item's head in its own snapshot found it
    /// open at `head` ([`looking`]); none where it looked at none.
    pub fn read(&self, sent: &Sent, item: &str, from: &BTreeSet<usize>, head: Option<Token>) {
        let [database] = self.databases(from)[..] else {
            return;
        };
        if head.is_some() && head == sent.of(item, database).map(|sending| sending.token) {
            self.confirmed(sent, item, from);
        }
    }

    /// What a copy of `item` that the statement `sent` made, answered `from`
    /// those databases, is held under: no token where `item` was not among
    /// those it was sent for.
    pub fn under(&self, sent: &Sent, item: &str, from: &BTreeSet<usize>) -> Under {
        let token = |database: usize| {
            let sending = sent.of(item, database);
            sending.map_or_else(Token::default, |sending| sending.token)
        };
        let databases = self.databases(from).into_iter();
        Under(databases.map(|at| (at, token(at))).collect())
    }

    /// What a copy of `item` held `under` those tokens answers now, the last
    /// check before the answer: its seat's bound, then its item's, each at
    /// every database it came from; then both windows compared again, no
    /// read between them and the answer.
    pub fn answers(&self, item: &str, under: &Under) -> Says {
        let from: BTreeSet<usize> = under.0.keys().copied().collect();
        match self.seat.answers_for(&from) {
            Answer::Memory => {}
            Answer::Record => return Says::Record,
            Answer::Dropped => return Says::DropSeat,
        }
        if from.is_empty() {
            return Says::Record;
        }
        // Its item's token moved on since: another may have written it.
        if !self.held_under(item, under) {
            return Says::Record;
        }
        for &database in under.0.keys() {
            match self.bound(item, database).answers() {
                Answer::Memory => {}
                Answer::Record => return Says::Record,
                Answer::Dropped => return Says::DropItem,
            }
        }
        match self.stands(item, under) {
            true => Says::Memory,
            false => Says::Record,
        }
    }

    /// Whether the tokens held for `item` are still those of `under`.
    pub fn held_under(&self, item: &str, under: &Under) -> bool {
        let mut held = under.0.iter();
        held.all(|(&database, &token)| {
            !token.epoch_absent() && (self.held)(item, database) == token
        })
    }

    /// Whether every window [`Items::answers`] compares for a copy of `item`
    /// held `under` those tokens holds now, no head read: what an answer
    /// made of several copies compares again of each, last.
    pub fn stands(&self, item: &str, under: &Under) -> bool {
        let mut held = under.0.iter();
        self.seat.within_for(&under.0.keys().copied().collect())
            && held.all(|(&database, &token)| {
                self.bound(item, database).confirmed_token() == Some(token)
            })
    }

    /// How many reads of an item's head were made past its bound.
    pub fn head_reads(&self) -> u64 {
        let bounds = lock(&self.bounds);
        bounds.values().map(|bound| bound.head_reads()).sum()
    }
}

thread_local! {
    /// The heads the innermost [`looking`] open on this thread was told of.
    static LOOKED: RefCell<Option<BTreeMap<String, Token>>> = const { RefCell::new(None) };
}

/// `read`, and each item whose head its last snapshot looked at and found
/// open, with that head's token ([`note_head`]).
pub fn looking<T>(read: impl FnOnce() -> T) -> (T, BTreeMap<String, Token>) {
    /// Puts back what stood before however the read ends.
    struct Outer(Option<BTreeMap<String, Token>>);
    impl Drop for Outer {
        fn drop(&mut self) {
            LOOKED.with(|looked| *looked.borrow_mut() = self.0.take());
        }
    }
    let _outer = Outer(LOOKED.with(|looked| looked.replace(Some(BTreeMap::new()))));
    let answer = read();
    let looked = LOOKED.with(|looked| looked.borrow_mut().take());
    (answer, looked.unwrap_or_default())
}

/// A read's snapshot looked at `item`'s head and found it `open` at that
/// token, or let go, or none there: for the [`looking`] open on this
/// thread, if any. A later snapshot of the same read stands for it.
pub fn note_head(item: &str, open: Option<Token>) {
    LOOKED.with(|looked| {
        if let Some(looked) = looked.borrow_mut().as_mut() {
            match open {
                Some(token) => looked.insert(item.to_string(), token),
                None => looked.remove(item),
            };
        }
    });
}

#[cfg(test)]
mod tests;
