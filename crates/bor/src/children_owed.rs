//! What the bookings of every account owe the accounts they allocate to, and
//! what each of those received: read an account at a time, for the sweep
//! ([`crate::booking_service::sweep_children`]).
//!
//! **An account not read decides nothing** (M2 section 5 rule 8; the review
//! of B2 part 4's book, finding 3). One that can't be read -- its database
//! silent, or its move switched and not opened yet -- is left with a warning
//! and the rest are read. No booking is then said lost, no child withdrawn or
//! made, and no booking held, by what that account may hold: the next pass
//! decides.
//!
//! **A child is withdrawn by a second read of its booking's account**
//! ([`Owed::withdrawals`]). A pass reads the accounts one after another, so
//! a booking made after its account was read, and its child before the
//! child's was, leave the child seen and its booking not.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use meridian_bus::read_after;
use meridian_changes::answering;
use meridian_domain::v1::BookingState;

use crate::book::Book;
use crate::booking::{self, ChildMove};
use crate::booking_service::member_views;
use crate::decide::Context;
use crate::orders::BookingHeld;
use crate::store::Store;

/// A booking awaiting its children in other partitions (step 3d; section
/// 6.3), resumed from the legs that survive.
pub(crate) struct Awaiting {
    pub account: String,
    pub booking_id: String,
    pub version: u32,
    /// The account and the allocation of each child it awaits.
    children: Vec<(String, String)>,
    pub since_ns: i64,
}

/// Whether a booking is live and allocates `allocation_id`.
fn carries(held: &BookingHeld, allocation_id: &str) -> bool {
    let mut allocations = held.booking.allocations.iter();
    held.state != BookingState::Cancelled
        && allocations.any(|allocation| allocation.allocation_id == allocation_id)
}

/// An allocation received and not withdrawn: its account, and the booking and
/// the account it is from.
struct Received {
    account: String,
    booking_id: String,
    allocation_id: String,
    from: String,
}

/// What a pass read. Of each account its keys alone are kept, its book
/// dropped before the next is read (approved 2026-10-15, after the book's pod
/// was OOMKilled).
#[derive(Default)]
pub(crate) struct Owed {
    read: BTreeSet<String>,
    unread: BTreeSet<String>,
    /// When the pass's one hold was spent, by the first account not read.
    spent: Option<Instant>,
    moves: Vec<ChildMove>,
    received: BTreeSet<(String, String, String)>,
    receiving: Vec<Received>,
    /// The allocations each live booking carries.
    carried: BTreeSet<(String, String, String)>,
    /// Bookings whose children could not be worked out, a member not read.
    undecided: BTreeSet<(String, String)>,
    pub awaiting: Vec<Awaiting>,
    /// Each live net, with its members (W11.1, contract v27).
    pub nets: Vec<(String, String, Vec<String>)>,
}

impl Owed {
    /// Every account read, and each that one of them names and the listing
    /// did not: an account not listed is not read, which is never "empty".
    pub fn across(store: &dyn Store) -> Result<Owed, String> {
        // INTERIM(v32): the listing asks every database, so while one is silent no pass is made, not even over the accounts of the others: no child is made and no booking posted or held by the sweep until it answers, which it then does for all; ended by a listing that says which databases did not answer
        let mut asked = store.accounts().map_err(|failed| failed.to_string())?;
        let mut owed = Owed::default();
        while !asked.is_empty() {
            for account in &asked {
                owed.read(store, account);
            }
            asked = owed.named_and_not_asked();
        }
        Ok(owed)
    }

    fn named_and_not_asked(&self) -> Vec<String> {
        let parents = self.receiving.iter().map(|received| &received.from);
        let children = self.moves.iter().map(|moved| &moved.allocation.account_id);
        let awaited = self.awaiting.iter().flat_map(|held| &held.children);
        let named: BTreeSet<&String> = parents
            .chain(children)
            .chain(awaited.map(|(account, _)| account))
            .filter(|account| !self.read.contains(*account) && !self.unread.contains(*account))
            .collect();
        named.into_iter().cloned().collect()
    }

    /// An account's book, or none, warned of. The first not read is waited
    /// for through a move's hold, and none after it: a partition not opened
    /// would else cost a pass that hold for each of its accounts. That ends
    /// the hold alone: the sweep answers no request, and a session to read
    /// the next account is waited for as ever.
    fn book(&mut self, store: &dyn Store, account: &str) -> Option<Book> {
        let until = self.spent.or_else(read_after::deadline);
        let read = || read_after::within_deadline(until, || store.book(account));
        match answering::for_others(read) {
            Ok(book) => Some(book),
            Err(failed) => {
                tracing::warn!(
                    account, %failed,
                    "an account could not be read for the child entries owed: the sweep goes on \
                     without it, and the next decides what rests on it"
                );
                self.spent.get_or_insert_with(meridian_clock::steady_moment);
                None
            }
        }
    }

    /// One account's book read into this, or said unread.
    fn read(&mut self, store: &dyn Store, account: &str) {
        let Some(book) = self.book(store, account) else {
            self.unread.insert(account.to_string());
            return;
        };
        self.read.insert(account.to_string());
        for (id, held) in &book.ledger.bookings {
            let named = (account.to_string(), id.clone());
            if held.state == BookingState::Cancelled {
                continue;
            }
            if !held.posted && !held.pending.is_empty() {
                let children = held.pending.iter();
                self.awaiting.push(Awaiting {
                    account: account.to_string(),
                    booking_id: id.clone(),
                    version: held.version,
                    children: children
                        .map(|(child, allocation_id, _)| (child.clone(), allocation_id.clone()))
                        .collect(),
                    since_ns: held.pending_since_ns,
                });
            }
            for allocation in &held.booking.allocations {
                self.carried.insert((
                    account.to_string(),
                    id.clone(),
                    allocation.allocation_id.clone(),
                ));
            }
            let order = book.ledger.orders.get(&held.booking.order_id);
            let members = order
                .map(|order| booking::joined_members(&order.order))
                .unwrap_or_default();
            let members = match member_views(store, &members) {
                Ok(members) => members,
                Err(failed) => {
                    tracing::warn!(
                        account, booking = id, %failed,
                        "a booking's members could not be read: its child entries wait for the \
                         next sweep"
                    );
                    self.undecided.insert(named);
                    continue;
                }
            };
            let ctx = Context {
                members,
                ..Default::default()
            };
            match booking::child_moves(&book, id, &ctx) {
                Ok(moves) => self.moves.extend(moves),
                Err(failed) => tracing::warn!(
                    account, booking = id, %failed,
                    "a booking's child entries could not be worked out"
                ),
            }
        }
        for (id, held) in &book.ledger.orders {
            if !held.order.net_member_order_ids.is_empty()
                && book.ledger.order_live(id).unwrap_or(false)
            {
                let members = held.order.net_member_order_ids.clone();
                self.nets.push((account.to_string(), id.clone(), members));
            }
        }
        for ((booking_id, allocation_id), received) in &book.ledger.received {
            self.received.insert((
                account.to_string(),
                booking_id.clone(),
                allocation_id.clone(),
            ));
            if !received.withdrawn {
                self.receiving.push(Received {
                    account: account.to_string(),
                    booking_id: booking_id.clone(),
                    allocation_id: allocation_id.clone(),
                    from: received.from_account.clone(),
                });
            }
        }
    }

    /// The children to make: each in an account read, that has not received
    /// it.
    pub fn moves(&mut self) -> Vec<ChildMove> {
        let mut moves = std::mem::take(&mut self.moves);
        moves.retain(|moved| {
            let account = &moved.allocation.account_id;
            self.read.contains(account)
                && !self.received.contains(&(
                    account.clone(),
                    moved.booking_id.clone(),
                    moved.allocation.allocation_id.clone(),
                ))
        });
        moves
    }

    /// The bookings lost, and the children to withdraw: each received from an
    /// account whose booking no longer carries it. A booking not in its
    /// account at all was lost by a restore across databases, each taken to
    /// its time (step 3d; section 6.4): its child is reversed, saying so.
    ///
    /// Said by a read of the booking's account made again here, once an
    /// account and only for one the first read would withdraw from. This read
    /// is after every child was seen received, and a booking is journalled
    /// before its child: `allocation-in`, the one act that receives, is made
    /// by [`crate::booking_service::make_children_lost`] alone, for a booking
    /// or a replace whose act has answered committed, or for one a pass read
    /// in its account's journal. So a child's booking is in this read, and
    /// what is not there or not carried now never comes to be: a replace
    /// mints its allocations' IDs. An account not read again withdraws
    /// nothing, and the next pass decides.
    #[allow(clippy::type_complexity)]
    pub fn withdrawals(
        &mut self,
        store: &dyn Store,
    ) -> (BTreeSet<String>, Vec<(String, String, String)>) {
        let mut doubted: BTreeMap<String, Vec<Received>> = BTreeMap::new();
        for held in std::mem::take(&mut self.receiving) {
            let (from, booking_id) = (held.from.clone(), held.booking_id.clone());
            let carried = (from, booking_id, held.allocation_id.clone());
            if self.read.contains(&held.from) && !self.carried.contains(&carried) {
                doubted.entry(carried.0).or_default().push(held);
            }
        }
        let mut lost = BTreeSet::new();
        let mut withdrawn = Vec::new();
        for (from, children) in doubted {
            let Some(book) = self.book(store, &from) else {
                continue;
            };
            for child in children {
                match book.ledger.bookings.get(&child.booking_id) {
                    Some(held) if carries(held, &child.allocation_id) => continue,
                    Some(_) => {}
                    None => {
                        lost.insert(child.booking_id.clone());
                    }
                }
                withdrawn.push((child.account, child.booking_id, child.allocation_id));
            }
        }
        (lost, withdrawn)
    }

    /// Whether `account`'s child of `booking_id` is journalled: read here, or
    /// `landed` since.
    pub fn journalled(
        &self,
        booking_id: &str,
        account: &str,
        allocation_id: &str,
        landed: &BTreeSet<(String, String)>,
    ) -> bool {
        let (booking_id, allocation_id) = (booking_id.to_string(), allocation_id.to_string());
        landed.contains(&(booking_id.clone(), allocation_id.clone()))
            || self
                .received
                .contains(&(account.to_string(), booking_id, allocation_id))
    }

    /// Whether every child `held` awaited when read is [`Self::journalled`].
    pub fn complete(&self, held: &Awaiting, landed: &BTreeSet<(String, String)>) -> bool {
        let mut children = held.children.iter();
        children.all(|(account, allocation_id)| {
            self.journalled(&held.booking_id, account, allocation_id, landed)
        })
    }

    /// Whether a child `held` awaits is known missing: its account read, as
    /// every other it awaits, and its members. Else the next pass says.
    pub fn known(&self, held: &Awaiting) -> bool {
        let booking = (held.account.clone(), held.booking_id.clone());
        let mut children = held.children.iter();
        !self.undecided.contains(&booking)
            && children.all(|(account, _)| self.read.contains(account))
    }
}
