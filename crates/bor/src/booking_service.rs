//! Where booking, the alert and the escape hatch meet the bus (W11.26 to
//! W11.37, contract v24).
//!
//! Nine commands and facts in, three reads, two events out beside W11's
//! OrderChanged and W9's PositionChanged; and two acts of the book's own: the
//! child entries a booking owes the other accounts it allocates to, made
//! after the booking commits and swept for on start and every quarter hour,
//! each idempotent by its key (decisions/024: no act writes two partitions);
//! and, once at the upgrade, the escape hatch recorded on by default
//! (decisions/031).
//!
//! **What a command reads before its account's lock.** A booking's
//! allocations name other accounts, whose marks (error account, allocation
//! account, W9.13) decide who may be allocated to; a block names member orders
//! in other accounts, whose state, instrument, side and idle quantity decide
//! the block (W11.1). Both are read here, before the lock, as the accept reads
//! where each execution is: no decision reads two partitions under one lock.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use meridian_bus::{Bus, Envelope};
use meridian_domain::v1::{
    AcknowledgeAlertRequest, AlertChangedEvent, AlertReply, BookOrderRequest, BookingChangedEvent,
    BookingReply, CorrectBookingRequest, FactReply, HandOffBookingRequest, ListAlertsReply,
    ListAlertsRequest, ListBookingsReply, ListBookingsRequest, LocalRecordOrdersSetting,
    RaiseAlertRequest, ReadLocalRecordOrdersRequest, RecordSleeveCrossRequest, ReportGiveUpRequest,
    SetAllocationInstructionRequest, SetLocalRecordOrdersRequest, SleeveCrossReply,
};
use meridian_domain::v1::{
    AgentOrdersDemoOnlySetting, ReadAgentOrdersDemoOnlyRequest, SetAgentOrdersDemoOnlyRequest,
};
use meridian_pb::bounds;
use prost::Message;

use crate::book::Book;
use crate::booked_children::{corrected_moves, left_to_the_sweep};
use crate::booking::{self, ChildMove, MemberView};
use crate::decide::{Context, Made};
use crate::prior_reads::order_records;
pub use crate::prior_reads::{agent_orders_demo_only, local_record_orders};
use crate::service::{command_store, context_of, decode, references, scope_of, Clock};
use crate::store::{
    mark_of, page_limit, Acted, AlertsRead, AttributesRead, BookingsRead, Decided, Record, Scope,
    Store, StoreError, CONTROL_ACCOUNT,
};

pub const SET_ALLOCATION_INSTRUCTION: &str = "platform.book.command.set-allocation-instruction";
pub const BOOK_ORDER: &str = "platform.book.command.book-order";
pub const HAND_OFF_BOOKING: &str = "platform.book.command.hand-off-booking";
pub const CORRECT_BOOKING: &str = "platform.book.command.correct-booking";
pub const REPORT_GIVE_UP: &str = "platform.book.command.report-give-up";
pub const RECORD_SLEEVE_CROSS: &str = "platform.book.command.record-sleeve-cross";
pub const RAISE_ALERT: &str = "platform.book.command.raise-alert";
pub const ACKNOWLEDGE_ALERT: &str = "platform.book.command.acknowledge-alert";
pub const SET_LOCAL_RECORD_ORDERS: &str = "platform.book.command.set-local-record-orders";
/// W11.38 (contract v26): the agents' guard set, and read (W11.39).
pub const SET_AGENT_ORDERS_DEMO_ONLY: &str = "platform.book.command.set-agent-orders-demo-only";
pub const READ_AGENT_ORDERS_DEMO_ONLY: &str = "platform.book.query.read-agent-orders-demo-only";

pub const BOOKING_UPDATED: &str = "platform.book.event.booking-changed";
pub const ALERT_CHANGED: &str = "platform.book.event.alert-changed";

pub const LIST_BOOKINGS: &str = "platform.book.query.list-bookings";
pub const LIST_ALERTS: &str = "platform.book.query.list-alerts";
pub const READ_LOCAL_RECORD_ORDERS: &str = "platform.book.query.read-local-record-orders";
/// W9.10 (contract v25; ruling 155): the book's health per account.
pub const READ_BOOK_HEALTH: &str = "platform.book.query.read-book-health";

/// How often the child entries every booking owes are looked for.
pub const SWEEP_EVERY: Duration = Duration::from_secs(15 * 60);

/// [`SWEEP_EVERY`] where `groups`, the book's writer groups, are one: a
/// booking's children are then made as it is. With several, a child in
/// another group's account is made by that group's sweep alone, and the
/// booking posted by its own group's next: each at half the bound past which
/// a booking still awaiting a child is held, its alert raised (CTO batch
/// 1226a, point 1).
pub fn sweep_every(groups: u32) -> Duration {
    if groups > 1 {
        return Duration::from_nanos(booking::PENDING_BOUND_NS.unsigned_abs() / 2);
    }
    SWEEP_EVERY
}

/// Each booking and alert an entry changed, whole (W11.30, W11.35).
pub fn announce(say: &dyn Fn(&str, &str, Vec<u8>), decided: &Decided) {
    let entry = &decided.entry;
    for booking in &decided.changes.bookings {
        let mut event = BookingChangedEvent {
            booking: Some(booking.clone()),
            entry: Some(entry.meta.clone()),
            journal: booking.last_change.clone(),
            cause: Some(entry.cause.clone()),
        };
        meridian_domain::money::fill_known(&mut event);
        say(
            BOOKING_UPDATED,
            "meridian.v1.BookingChangedEvent",
            event.encode_to_vec(),
        );
    }
    for alert in &decided.changes.alerts {
        say(
            ALERT_CHANGED,
            "meridian.v1.AlertChangedEvent",
            AlertChangedEvent {
                alert: Some(alert.clone()),
                journal: alert.last_change.clone(),
                cause: Some(entry.cause.clone()),
            }
            .encode_to_vec(),
        );
    }
}

fn booking_reply(made: &Made, booking_id: &str) -> Vec<u8> {
    let booking = made
        .changes
        .bookings
        .iter()
        .find(|held| held.booking_id == booking_id)
        .cloned()
        .or_else(|| made.book.ledger.booking_record(booking_id).ok());
    let mut reply = BookingReply {
        journal: booking.as_ref().and_then(|held| held.last_change.clone()),
        booking,
        entry: Some(made.entry.meta.clone()),
    };
    meridian_domain::money::fill_known(&mut reply);
    reply.encode_to_vec()
}

fn alert_reply(made: &Made) -> Vec<u8> {
    let alert = made.changes.alerts.first().cloned();
    AlertReply {
        journal: alert.as_ref().and_then(|held| held.last_change.clone()),
        alert,
    }
    .encode_to_vec()
}

fn owner(store: &dyn Store, record: Record, id: &str, named: &str) -> Result<String, String> {
    if id.is_empty() {
        return Err(StoreError::Malformed {
            fields: vec![named.into()],
            words: "the command names no record".into(),
        }
        .on_the_bus());
    }
    store
        .owner(record, id)
        .map_err(|failed| failed.on_the_bus())?
        .ok_or_else(|| StoreError::Invalid(format!("the book holds no record {id}")).on_the_bus())
}

/// Each account's attributes, read before the lock (W11.27): which are
/// marked error accounts or allocation accounts. Refused where a read is
/// not answered -- the ownership record silent for an account not found
/// yet -- never taken for "not marked" (M2 section 5 rule 8; review rows
/// PR 1 R4 F5).
pub fn account_marks(
    store: &dyn Store,
    accounts: impl IntoIterator<Item = String>,
) -> crate::store::Result<BTreeMap<String, meridian_domain::v1::AccountAttributes>> {
    let mut marks = BTreeMap::new();
    for account in accounts {
        if account.is_empty() || marks.contains_key(&account) {
            continue;
        }
        let page = store.attributes(&AttributesRead {
            scope: Scope::Everything,
            account_id: account.clone(),
            since: None,
            limit: 1,
            cursor: String::new(),
        })?;
        if let Some(held) = page.records.into_iter().next() {
            marks.insert(account, held);
        }
    }
    Ok(marks)
}

/// A block's members, each read from its own account before the lock
/// (W11.1). One the book does not hold is left out, and the decision names
/// it. Refused where a read is not answered -- the ownership record silent
/// for an account not found yet -- never taken for "not held" (M2 section
/// 5 rule 8; review rows PR 1 R4 F5).
pub fn member_views(
    store: &dyn Store,
    members: &[String],
) -> crate::store::Result<BTreeMap<String, MemberView>> {
    let mut views = BTreeMap::new();
    for member in members {
        let Some(account) = store.owner(Record::Order, member)? else {
            continue;
        };
        let book = store.book(&account)?;
        let Some(held) = book.ledger.orders.get(member) else {
            continue;
        };
        let state = book.ledger.state(member).unwrap_or_default();
        let idle = book
            .ledger
            .quantities(member)
            .ok()
            .and_then(|quantities| quantities.idle)
            .and_then(|idle| meridian_domain::exact::Exact::from_wire(&idle).ok())
            .unwrap_or(meridian_domain::exact::Exact::ZERO);
        let instructed = match held.order.allocation_instruction.as_ref() {
            Some(instruction) if !instruction.lines.is_empty() => instruction
                .lines
                .iter()
                .map(|line| line.account_id.clone())
                .collect(),
            _ => vec![account.clone()],
        };
        let in_block = store
            .blocks_naming(member)?
            .into_iter()
            .next()
            .map(|(_, block)| block)
            .unwrap_or_default();
        let value_key = if held.order.value_date.is_empty() {
            format!("spot@{}", crate::dates::date_of(held.opened_at_ns))
        } else {
            held.order.value_date.clone()
        };
        views.insert(
            member.clone(),
            MemberView {
                order_id: member.clone(),
                account_id: account,
                instrument_id: held.order.instrument_id.clone(),
                side: held.order.side,
                state: state as i32,
                idle,
                instructed,
                in_block,
                quote_currency: held.order.quote_currency_instrument_id.clone(),
                value_key,
            },
        );
    }
    Ok(views)
}

/// The setting with its count (W11.37): the live orders across the
/// deployment whose instrument's record is provisional, naming no account
/// and no order. Refused where the orders are not read, never counted as
/// none.
pub fn local_record_orders_setting(
    bus: &Bus,
    store: &dyn Store,
) -> crate::store::Result<LocalRecordOrdersSetting> {
    let allows = local_record_orders(store)?.unwrap_or(true);
    let instruments = store.live_order_instruments()?;
    let mut distinct: Vec<String> = instruments.clone();
    distinct.sort();
    distinct.dedup();
    let found = references(bus, &distinct, bus.clock().now_ns());
    let count = instruments
        .iter()
        .filter(|id| found.records.get(*id).is_some_and(|says| says.provisional))
        .count();
    Ok(LocalRecordOrdersSetting {
        allows_local_record_orders: allows,
        open_order_count: count as i64,
    })
}

const NOTHING_OWED: &str = "the child entry was made already";

/// The partition each account a booking allocates to is in, read before the
/// lock (step 3d; section 6.3): in every profile (M8 4.2, K7), so a leg to
/// another account balances through `~clearing/<partition>` -- with one
/// partition, that partition's own -- and the booking posts once each child
/// is journalled. Never `None`. Refused where the ownership record does
/// not answer for an account not found yet: never taken for "not placed"
/// (M2 section 5 rule 8).
pub fn clearing_partitions(
    store: &dyn Store,
    accounts: impl IntoIterator<Item = String>,
) -> crate::store::Result<Option<BTreeMap<String, String>>> {
    let accounts: Vec<String> = accounts.into_iter().collect();
    #[cfg(test)]
    if crate::conservation::before_clearing(&accounts) {
        return Ok(None);
    }
    accounts
        .into_iter()
        .map(|account| {
            let partition = store.partition_now(&account)?.unwrap_or_default();
            Ok((account, partition))
        })
        .collect::<crate::store::Result<_>>()
        .map(Some)
}

/// The idempotency key of a booking's post (step 3d; ruled 2026-11-13):
/// `booking-post:<booking_id>`, a replaced version's with its number.
pub fn post_key(booking_id: &str, version: u32) -> String {
    if version <= 1 {
        format!("booking-post:{booking_id}")
    } else {
        format!("booking-post:{booking_id}/{version}")
    }
}

/// A booking posted in `account`, the book's own act, where its pending
/// marker's children are each journalled. Says whether it posted now.
pub fn post_owed(
    bus: &Bus,
    store: &dyn Store,
    account: &str,
    booking_id: &str,
    version: u32,
) -> usize {
    meridian_bus::routing::asked::within_own(|| {
        let ctx = own_context(bus);
        let key = post_key(booking_id, version);
        let acted = store.act(account, "", &key, key.as_bytes(), &mut |book, head| {
            match booking::post_booking(book, head, &ctx, booking_id)? {
                Some(made) => Ok(crate::service::decided(made, Vec::new())),
                None => Err(StoreError::Invalid(NOTHING_OWED.into())),
            }
        });
        said(bus, acted, None, None)
    })
}

/// A booking awaiting its children past its bound held in `account`, its
/// alert raised (step 3d; ruled 2026-11-13). Says whether it held it now.
pub fn hold_owed(
    bus: &Bus,
    store: &dyn Store,
    account: &str,
    booking_id: &str,
    version: u32,
) -> usize {
    let ctx = own_context(bus);
    let key = format!("booking-pending-held:{booking_id}/{version}");
    let acted =
        store.act(
            account,
            "",
            &key,
            key.as_bytes(),
            &mut |book, head| match booking::hold_pending(book, head, &ctx, booking_id)? {
                Some(made) => Ok(crate::service::decided(made, Vec::new())),
                None => Err(StoreError::Invalid(NOTHING_OWED.into())),
            },
        );
    said(bus, acted, None, None)
}

/// The book's own acts' context: its instance, now.
fn own_context(bus: &Bus) -> Context {
    let now = bus.clock().now_ns();
    Context {
        instance_id: bus.instance_id().to_string(),
        event_time_ns: now,
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    }
}

/// The child entries a booking owes, each in its account's own partition,
/// idempotent by its key: what a booking's commit and the sweep both make.
/// Then each booking whose children all landed is posted (step 3d). Says how
/// many entries it made.
pub fn make_children(
    bus: &Bus,
    store: &dyn Store,
    moves: &[ChildMove],
    withdrawals: &[(String, String, String)],
    correlation: Option<&str>,
    causation: Option<&str>,
) -> usize {
    make_children_landed(bus, store, moves, withdrawals, correlation, causation).0
}

/// [`make_children`], with the (booking, allocation) of each child that is
/// journalled, now or before.
pub fn make_children_landed(
    bus: &Bus,
    store: &dyn Store,
    moves: &[ChildMove],
    withdrawals: &[(String, String, String)],
    correlation: Option<&str>,
    causation: Option<&str>,
) -> (usize, BTreeSet<(String, String)>) {
    make_children_lost(
        bus,
        store,
        moves,
        withdrawals,
        &BTreeSet::new(),
        correlation,
        causation,
    )
}

/// [`make_children_landed`], each withdrawal of a booking in `lost` -- one
/// not in its account at all -- saying so (step 3d; section 6.4).
pub fn make_children_lost(
    bus: &Bus,
    store: &dyn Store,
    moves: &[ChildMove],
    withdrawals: &[(String, String, String)],
    lost: &BTreeSet<String>,
    correlation: Option<&str>,
    causation: Option<&str>,
) -> (usize, BTreeSet<(String, String)>) {
    meridian_bus::routing::asked::within_own(|| {
        let mut landed = BTreeSet::new();
        let mut made = 0;
        let now = bus.clock().now_ns();
        let ctx = Context {
            instance_id: bus.instance_id().to_string(),
            event_time_ns: now,
            received_at_ns: now,
            committed_at_ns: now,
            ..Default::default()
        };
        for (account, booking_id, allocation_id) in withdrawals {
            let key = format!("allocation-out:{booking_id}:{allocation_id}");
            let mut at: crate::conservation::DecidedAt = None;
            let acted = store.act(account, "", &key, key.as_bytes(), &mut |book, head| {
                at = Some((book.partition.clone(), head));
                match booking::withdraw_allocation_because(
                    book,
                    head,
                    &ctx,
                    booking_id,
                    allocation_id,
                    lost.contains(booking_id),
                )? {
                    Some(made) => Ok(crate::service::decided(made, Vec::new())),
                    None => Err(StoreError::Invalid(NOTHING_OWED.into())),
                }
            });
            let acted = crate::conservation::kept_if_unbalanced(store, &at, &key, acted, now);
            made += said(bus, acted, correlation, causation);
        }
        for moved in moves {
            let key = format!(
                "allocation-in:{}:{}",
                moved.booking_id, moved.allocation.allocation_id
            );
            let mut at: crate::conservation::DecidedAt = None;
            let acted = store.act(
                &moved.allocation.account_id,
                "",
                &key,
                key.as_bytes(),
                &mut |book, head| {
                    at = Some((book.partition.clone(), head));
                    match booking::receive_allocation(book, head, &ctx, moved)? {
                        Some(made) => Ok(crate::service::decided(made, Vec::new())),
                        None => Err(StoreError::Invalid(NOTHING_OWED.into())),
                    }
                },
            );
            let acted = crate::conservation::kept_if_unbalanced(store, &at, &key, acted, now);
            let journalled = match &acted {
                Ok(_) => true,
                Err(StoreError::Invalid(said)) => said == NOTHING_OWED,
                Err(_) => false,
            };
            if journalled {
                landed.insert((
                    moved.booking_id.clone(),
                    moved.allocation.allocation_id.clone(),
                ));
            }
            made += said(bus, acted, correlation, causation);
        }
        // Step 3d (section 6.3): each cleared booking whose every child here
        // landed posts; one whose did not waits for the sweep.
        let mut bookings: BTreeMap<(String, String), bool> = BTreeMap::new();
        for moved in moves.iter().filter(|moved| moved.cleared) {
            let all = bookings
                .entry((moved.from_account.clone(), moved.booking_id.clone()))
                .or_insert(true);
            *all &= landed.contains(&(
                moved.booking_id.clone(),
                moved.allocation.allocation_id.clone(),
            ));
        }
        for ((account, booking_id), all) in bookings {
            if all {
                let version = store
                    .book(&account)
                    .ok()
                    .and_then(|book| {
                        book.ledger
                            .bookings
                            .get(&booking_id)
                            .map(|held| held.version)
                    })
                    .unwrap_or(1);
                made += post_owed(bus, store, &account, &booking_id, version);
            }
        }
        (made, landed)
    })
}

fn said(
    bus: &Bus,
    acted: Result<Acted, StoreError>,
    correlation: Option<&str>,
    causation: Option<&str>,
) -> usize {
    // Said of the child, never of the act it follows, committed here.
    meridian_bus::owners::answered_here();
    match acted {
        Ok(Acted::Committed(decided)) => {
            crate::service::announce(bus, &decided, correlation, causation);
            1
        }
        Err(StoreError::Invalid(said)) if said == NOTHING_OWED => 0,
        // Another writer group's account (step 3d): its own writer does it.
        Ok(Acted::Duplicate(_)) | Err(StoreError::NotOwned { .. }) => 0,
        Err(failed) => {
            tracing::warn!(%failed, "a booking's child entry could not be made; the sweep makes it");
            0
        }
    }
}

/// The child entries linking each of a net's members to it (W11.1, contract
/// v27), each in the member's own account, idempotent by its key. Says how
/// many it made.
pub fn link_net_members(
    bus: &Bus,
    store: &dyn Store,
    net_account_id: &str,
    net_order_id: &str,
    members: &[String],
) -> usize {
    meridian_bus::routing::asked::within_own(|| {
        let now = bus.clock().now_ns();
        let ctx = Context {
            instance_id: bus.instance_id().to_string(),
            event_time_ns: now,
            received_at_ns: now,
            committed_at_ns: now,
            ..Default::default()
        };
        let mut made = 0;
        for member in members {
            let Ok(Some(account)) = store.owner(Record::Order, member) else {
                continue;
            };
            let key = format!("net-link:{net_order_id}:{member}");
            let acted = store.act(&account, "", &key, key.as_bytes(), &mut |book, head| {
                match crate::order_decide::link_net_member(
                    book,
                    head,
                    &ctx,
                    member,
                    net_order_id,
                    net_account_id,
                )? {
                    Some(made) => Ok(crate::service::decided(made, Vec::new())),
                    None => Err(StoreError::Invalid(NOTHING_OWED.into())),
                }
            });
            made += said(bus, acted, None, None);
        }
        made
    })
}

/// Every child entry owed, across the deployment (W11.30): each allocation of
/// a live booking received by its account, and each received allocation its
/// booking no longer carries withdrawn. Says how many it made.
pub fn sweep_children(bus: &Bus, store: &dyn Store) -> Result<usize, String> {
    // One account replayed at a time, its book dropped before the next
    // (approved 2026-10-15, after the book's pod was OOMKilled): what the
    // cross-account checks need is kept as keys alone -- the allocations
    // each account received, and those each live booking carries.
    let accounts = store.accounts().map_err(|failed| failed.to_string())?;
    let mut moves = Vec::new();
    let mut received_by: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut carried_by: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut receiving: Vec<(String, String, String, String)> = Vec::new();
    let mut nets: Vec<(String, String, Vec<String>)> = Vec::new();
    // Step 3d (section 6.3): each booking awaiting its children in other
    // partitions -- its account, ID, version, the allocations it awaits and
    // since when -- resumed from the legs that survive.
    let mut awaiting: Vec<(String, String, u32, Vec<String>, i64)> = Vec::new();
    // Every booking each account holds, cancelled or not.
    let mut booked: BTreeSet<(String, String)> = BTreeSet::new();
    for account in &accounts {
        let book = store.book(account).map_err(|failed| failed.to_string())?;
        for (id, held) in &book.ledger.bookings {
            booked.insert((account.clone(), id.clone()));
            if held.state == meridian_domain::v1::BookingState::Cancelled {
                continue;
            }
            if !held.posted && !held.pending.is_empty() {
                awaiting.push((
                    account.clone(),
                    id.clone(),
                    held.version,
                    held.pending
                        .iter()
                        .map(|(_, allocation_id, _)| allocation_id.clone())
                        .collect(),
                    held.pending_since_ns,
                ));
            }
            for allocation in &held.booking.allocations {
                carried_by.insert((
                    account.clone(),
                    id.clone(),
                    allocation.allocation_id.clone(),
                ));
            }
            let members: Vec<String> = book
                .ledger
                .orders
                .get(&held.booking.order_id)
                .map(|order| booking::joined_members(&order.order))
                .unwrap_or_default();
            let ctx = Context {
                members: member_views(store, &members).map_err(|failed| failed.to_string())?,
                ..Default::default()
            };
            moves.extend(booking::child_moves(&book, id, &ctx).map_err(|f| f.to_string())?);
        }
        // Contract v27 (W11.1): each live net's members linked to it.
        for (id, held) in &book.ledger.orders {
            if !held.order.net_member_order_ids.is_empty()
                && book.ledger.order_live(id).unwrap_or(false)
            {
                nets.push((
                    account.clone(),
                    id.clone(),
                    held.order.net_member_order_ids.clone(),
                ));
            }
        }
        for ((booking_id, allocation_id), received) in &book.ledger.received {
            received_by.insert((account.clone(), booking_id.clone(), allocation_id.clone()));
            if !received.withdrawn {
                receiving.push((
                    account.clone(),
                    booking_id.clone(),
                    allocation_id.clone(),
                    received.from_account.clone(),
                ));
            }
        }
    }
    moves.retain(|moved| {
        !received_by.contains(&(
            moved.allocation.account_id.clone(),
            moved.booking_id.clone(),
            moved.allocation.allocation_id.clone(),
        ))
    });
    // A booking not in its account at all, though an allocation of it was
    // received: lost by a restore across databases, each taken to its time
    // (step 3d; section 6.4). Its child reversed, saying so.
    let lost: BTreeSet<String> = receiving
        .iter()
        .filter(|(_, booking_id, _, from)| !booked.contains(&(from.clone(), booking_id.clone())))
        .map(|(_, booking_id, _, _)| booking_id.clone())
        .collect();
    let withdrawals: Vec<(String, String, String)> = receiving
        .into_iter()
        .filter(|(_, booking_id, allocation_id, from)| {
            !carried_by.contains(&(from.clone(), booking_id.clone(), allocation_id.clone()))
        })
        .map(|(account, booking_id, allocation_id, _)| (account, booking_id, allocation_id))
        .collect();
    let (mut made, landed) =
        make_children_lost(bus, store, &moves, &withdrawals, &lost, None, None);
    for (account, net, members) in &nets {
        made += link_net_members(bus, store, account, net, members);
    }
    // Each booking awaiting its children: posted where every one is
    // journalled, a crash between its last child and its post put right;
    // held, its alert raised, where one is not past the bound. Nothing is
    // voided.
    let received: BTreeSet<(String, String)> = received_by
        .iter()
        .map(|(_, booking_id, allocation_id)| (booking_id.clone(), allocation_id.clone()))
        .chain(landed)
        .collect();
    let now = bus.clock().now_ns();
    for (account, booking_id, version, allocations, since) in awaiting {
        let complete = allocations
            .iter()
            .all(|allocation_id| received.contains(&(booking_id.clone(), allocation_id.clone())));
        let posted = complete && post_owed(bus, store, &account, &booking_id, version) > 0;
        made += usize::from(posted);
        if !posted && now - since >= booking::PENDING_BOUND_NS {
            made += hold_owed(bus, store, &account, &booking_id, version);
        }
    }
    Ok(made)
}

/// Sweep now, and then every `every`, for as long as the process runs.
pub async fn sweep_forever(bus: Arc<Bus>, store: Arc<dyn Store>, every: Duration) {
    loop {
        let (sweeping, holding) = (bus.clone(), store.clone());
        match tokio::task::spawn_blocking(move || sweep_children(&sweeping, holding.as_ref())).await
        {
            Ok(Ok(made)) if made > 0 => {
                tracing::info!(made, "child entries a booking owed were made")
            }
            Ok(Ok(_)) => {}
            Ok(Err(why)) => tracing::warn!(why, "could not sweep for the child entries owed"),
            Err(failed) => tracing::warn!(%failed, "the child-entry sweep failed"),
        }
        tokio::time::sleep(every).await;
    }
}

/// The upgrade's record of the agents' guard on (contract v26, W11.38,
/// decisions/031): once, the book's own act, at the moment it ran. Says
/// whether it recorded it.
pub fn backfill_agent_orders_demo_only(bus: &Bus, store: &dyn Store) -> Result<bool, String> {
    if agent_orders_demo_only(store)
        .map_err(|f| f.to_string())?
        .is_some()
    {
        return Ok(false);
    }
    let now = bus.clock().now_ns();
    let ctx = Context {
        instance_id: bus.instance_id().to_string(),
        event_time_ns: now,
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    };
    let key = "agent-orders-demo-only:default";
    let acted = store.act(
        CONTROL_ACCOUNT,
        "",
        key,
        key.as_bytes(),
        &mut |book, head| {
            if book.ledger.agent_orders_demo_only.is_some() {
                return Err(StoreError::Invalid(NOTHING_OWED.into()));
            }
            let draft = crate::decide::Draft {
                entry_id: ctx.mint(crate::ids::ENTRY),
                kind: "agent-orders-demo-only-backfilled",
                effective_date: ctx.today(),
                reason: "contract v26: agents may place orders on demo connections only, the \
                         guard recorded on at the upgrade (W11.38, decisions/031)"
                    .into(),
                break_ids: Vec::new(),
                idempotency_key: key.into(),
                actor: ctx.actor(),
                body: crate::journal::Body {
                    acts: vec![crate::orders::Act::AgentOrdersDemoOnlySet { on: true }],
                    ..Default::default()
                },
            };
            let made = crate::decide::made(book, head, &ctx, draft)?;
            Ok(crate::service::decided(made, Vec::new()))
        },
    );
    match acted {
        Ok(Acted::Committed(_)) => Ok(true),
        Ok(Acted::Duplicate(_)) => Ok(false),
        Err(StoreError::Invalid(said)) if said == NOTHING_OWED => Ok(false),
        // Another writer group's account (step 3d): its own writer does it.
        Err(StoreError::NotOwned { .. }) => Ok(false),
        Err(failed) => Err(failed.to_string()),
    }
}

/// The upgrade's record of the escape hatch on by default (W11.36,
/// decisions/031): once, the book's own act, at the moment it ran. Says
/// whether it recorded it.
pub fn backfill_local_record_orders(bus: &Bus, store: &dyn Store) -> Result<bool, String> {
    if local_record_orders(store)
        .map_err(|f| f.to_string())?
        .is_some()
    {
        return Ok(false);
    }
    let now = bus.clock().now_ns();
    let ctx = Context {
        instance_id: bus.instance_id().to_string(),
        event_time_ns: now,
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    };
    let key = "local-record-orders:default";
    let acted = store.act(
        CONTROL_ACCOUNT,
        "",
        key,
        key.as_bytes(),
        &mut |book, head| {
            if book.ledger.local_record_orders.is_some() {
                return Err(StoreError::Invalid(NOTHING_OWED.into()));
            }
            let draft = crate::decide::Draft {
                entry_id: ctx.mint(crate::ids::ENTRY),
                kind: "local-record-orders-backfilled",
                effective_date: ctx.today(),
                reason: "contract v24: orders on local records allowed by default, the escape \
                         hatch recorded on at the upgrade (W11.36, decisions/031)"
                    .into(),
                break_ids: Vec::new(),
                idempotency_key: key.into(),
                actor: ctx.actor(),
                body: crate::journal::Body {
                    acts: vec![crate::orders::Act::LocalRecordOrdersSet { allows: true }],
                    ..Default::default()
                },
            };
            let made = crate::decide::made(book, head, &ctx, draft)?;
            Ok(crate::service::decided(made, Vec::new()))
        },
    );
    match acted {
        Ok(Acted::Committed(_)) => Ok(true),
        Ok(Acted::Duplicate(_)) => Ok(false),
        Err(StoreError::Invalid(said)) if said == NOTHING_OWED => Ok(false),
        // Another writer group's account (step 3d): its own writer does it.
        Err(StoreError::NotOwned { .. }) => Ok(false),
        Err(failed) => Err(failed.to_string()),
    }
}

/// One command decided in `account_id`'s book, its refusal said on the bus.
#[allow(clippy::too_many_arguments)]
fn act(
    bus: &Bus,
    store: &dyn Store,
    envelope: &Envelope,
    ctx: Context,
    account_id: &str,
    idempotency_key: &str,
    reply_type: &str,
    decide: &crate::service::Deciding<'_>,
) -> Result<(String, Vec<u8>), String> {
    command_store(
        bus,
        store,
        envelope,
        ctx,
        account_id,
        idempotency_key,
        reply_type,
        decide,
    )
    .map_err(|failed| failed.on_the_bus())
}

/// The accounts a booking's allocations name.
fn allocation_accounts(allocations: &[meridian_domain::v1::Allocation]) -> Vec<String> {
    allocations
        .iter()
        .map(|allocation| allocation.account_id.clone())
        .collect()
}

/// Register every handler booking, the alert and the escape hatch serve.
pub fn serve(bus: Arc<Bus>, store: Arc<dyn Store>, clock: Arc<dyn Clock>) {
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(SET_ALLOCATION_INSTRUCTION, move |envelope| {
            let request: SetAllocationInstructionRequest =
                decode(&envelope, "meridian.v1.SetAllocationInstructionRequest")?;
            let ctx = context_of(&envelope, clock.as_ref());
            let account = owner(store.as_ref(), Record::Order, &request.order_id, "order_id")?;
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.OrderReply",
                &|book, head, ctx| {
                    let made = booking::set_allocation_instruction(book, head, ctx, &request)?;
                    let order = made.book.ledger.order_record(&request.order_id, false).ok();
                    let mut reply = meridian_domain::v1::OrderReply {
                        journal: order.as_ref().and_then(|order| order.last_change.clone()),
                        order,
                        entry: Some(made.entry.meta.clone()),
                        change_request_id: String::new(),
                    };
                    meridian_domain::money::fill_known(&mut reply);
                    Ok((made, reply.encode_to_vec()))
                },
            )
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(BOOK_ORDER, move |envelope| {
            let request: BookOrderRequest = decode(&envelope, "meridian.v1.BookOrderRequest")?;
            crate::cash::ensure_blocking(
                &bus2,
                &store,
                &meridian_domain::money::codes(&request),
                clock.now_ns(),
            );
            let mut ctx = context_of(&envelope, clock.as_ref());
            let account = owner(store.as_ref(), Record::Order, &request.order_id, "order_id")?;
            ctx.account_marks =
                account_marks(store.as_ref(), allocation_accounts(&request.allocations))
                    .map_err(|failed| failed.on_the_bus())?;
            ctx.clearing =
                clearing_partitions(store.as_ref(), allocation_accounts(&request.allocations))
                    .map_err(|failed| failed.on_the_bus())?;
            let members = block_members(store.as_ref(), &account, &request.order_id)?;
            ctx.members =
                member_views(store.as_ref(), &members).map_err(|failed| failed.on_the_bus())?;
            order_records(
                &bus2,
                store.as_ref(),
                &account,
                &request.order_id,
                &request.execution_ids,
                &mut ctx,
            )?;
            let decided_ctx = ctx.clone();
            let booked = std::sync::Mutex::new(None::<(String, Book)>);
            let answer = act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.BookingReply",
                &|book, head, ctx| {
                    let made = booking::book_order(book, head, ctx, &request)?;
                    let booking_id = made
                        .entry
                        .body
                        .acts
                        .iter()
                        .find_map(|act| match act {
                            crate::orders::Act::BookingOpened { booking, .. } => {
                                Some(booking.booking_id.clone())
                            }
                            _ => None,
                        })
                        .unwrap_or_default();
                    *booked.lock().expect("unpoisoned") =
                        Some((booking_id.clone(), made.book.clone()));
                    let reply = booking_reply(&made, &booking_id);
                    Ok((made, reply))
                },
            )?;
            if let Some((booking_id, book)) = booked.lock().expect("unpoisoned").take() {
                let moves = booking::child_moves(&book, &booking_id, &decided_ctx)
                    .unwrap_or_else(left_to_the_sweep);
                let meta = envelope.meta.as_ref();
                make_children(
                    &bus2,
                    store.as_ref(),
                    &moves,
                    &[],
                    meta.map(|meta| meta.correlation_id.as_str()),
                    meta.map(|meta| meta.message_id.as_str()),
                );
            }
            Ok(answer)
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(HAND_OFF_BOOKING, move |envelope| {
            let request: HandOffBookingRequest =
                decode(&envelope, "meridian.v1.HandOffBookingRequest")?;
            let mut ctx = context_of(&envelope, clock.as_ref());
            let account = owner(
                store.as_ref(),
                Record::Booking,
                &request.booking_id,
                "booking_id",
            )?;
            let (order_id, executions) =
                booking_order(store.as_ref(), &account, &request.booking_id)?;
            order_records(
                &bus2,
                store.as_ref(),
                &account,
                &order_id,
                &executions,
                &mut ctx,
            )?;
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.BookingReply",
                &|book, head, ctx| {
                    let made = booking::hand_off_booking(book, head, ctx, &request)?;
                    let reply = booking_reply(&made, &request.booking_id);
                    Ok((made, reply))
                },
            )
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(CORRECT_BOOKING, move |envelope| {
            let request: CorrectBookingRequest =
                decode(&envelope, "meridian.v1.CorrectBookingRequest")?;
            crate::cash::ensure_blocking(
                &bus2,
                &store,
                &meridian_domain::money::codes(&request),
                clock.now_ns(),
            );
            let mut ctx = context_of(&envelope, clock.as_ref());
            let account = owner(
                store.as_ref(),
                Record::Booking,
                &request.booking_id,
                "booking_id",
            )?;
            ctx.account_marks =
                account_marks(store.as_ref(), allocation_accounts(&request.allocations))
                    .map_err(|failed| failed.on_the_bus())?;
            ctx.clearing =
                clearing_partitions(store.as_ref(), allocation_accounts(&request.allocations))
                    .map_err(|failed| failed.on_the_bus())?;
            // A block's members, read from their own accounts, as its booking
            // read them: a replace allocates to the same instructed accounts.
            let (order_id, executions) =
                booking_order(store.as_ref(), &account, &request.booking_id)?;
            let members = block_members(store.as_ref(), &account, &order_id)?;
            ctx.members =
                member_views(store.as_ref(), &members).map_err(|failed| failed.on_the_bus())?;
            order_records(
                &bus2,
                store.as_ref(),
                &account,
                &order_id,
                &executions,
                &mut ctx,
            )?;
            let decided_ctx = ctx.clone();
            let corrected = std::sync::Mutex::new(None::<(Book, Book)>);
            let answer = act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.BookingReply",
                &|book, head, ctx| {
                    let made = booking::correct_booking(book, head, ctx, &request)?;
                    *corrected.lock().expect("unpoisoned") =
                        Some((book.clone(), made.book.clone()));
                    let reply = booking_reply(&made, &request.booking_id);
                    Ok((made, reply))
                },
            )?;
            if let Some((before, after)) = corrected.lock().expect("unpoisoned").take() {
                // The version before withdrawn from each other account, and
                // a replace's new allocations received (W11.29, W11.30).
                let withdrawals: Vec<(String, String, String)> = before
                    .ledger
                    .bookings
                    .get(&request.booking_id)
                    .map(|held| {
                        booking::allocations_elsewhere(&held.booking)
                            .into_iter()
                            .map(|allocation| {
                                (
                                    allocation.account_id,
                                    request.booking_id.clone(),
                                    allocation.allocation_id,
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let id = &request.booking_id;
                let moves = corrected_moves(store.as_ref(), &account, &after, id, &decided_ctx)
                    .unwrap_or_else(left_to_the_sweep);
                let meta = envelope.meta.as_ref();
                make_children(
                    &bus2,
                    store.as_ref(),
                    &moves,
                    &withdrawals,
                    meta.map(|meta| meta.correlation_id.as_str()),
                    meta.map(|meta| meta.message_id.as_str()),
                );
            }
            Ok(answer)
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(REPORT_GIVE_UP, move |envelope| {
            let request: ReportGiveUpRequest =
                decode(&envelope, "meridian.v1.ReportGiveUpRequest")?;
            let ctx = context_of(&envelope, clock.as_ref());
            // A give-up naming no execution the book holds is kept as an
            // unplaced fact, the report whole in its own arm, naming no
            // account (contract v25, W11.32; decision 30), as an execution
            // the book cannot place is (W11.13), its reason from contract
            // v26 UNPLACED_REASON_UNKNOWN_EXECUTION. Held to its shape first.
            if !request.execution_id.is_empty()
                && store
                    .owner(Record::Execution, &request.execution_id)
                    .map_err(|failed| failed.on_the_bus())?
                    .is_none()
            {
                booking::give_up_holds(&request).map_err(|failed| failed.on_the_bus())?;
                return crate::order_service::no_account(
                    &bus2,
                    store.as_ref(),
                    &envelope,
                    ctx,
                    meridian_domain::v1::unplaced_fact::Fact::GiveUp(request.clone()),
                    meridian_domain::v1::UnplacedReason::UnknownExecution,
                    "",
                    request.raw_record.clone(),
                );
            }
            let account = owner(
                store.as_ref(),
                Record::Execution,
                &request.execution_id,
                "execution_id",
            )?;
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.FactReply",
                &|book, head, ctx| {
                    let made = booking::report_give_up(book, head, ctx, &request)?;
                    let mut reply = FactReply {
                        execution: made
                            .book
                            .ledger
                            .executions
                            .get(&request.execution_id)
                            .map(|held| held.execution.clone()),
                        entry: Some(made.entry.meta.clone()),
                        journal: Some(made.changes.first.clone()),
                        ..Default::default()
                    };
                    meridian_domain::money::fill_known(&mut reply);
                    Ok((made, reply.encode_to_vec()))
                },
            )
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(RECORD_SLEEVE_CROSS, move |envelope| {
            let request: RecordSleeveCrossRequest =
                decode(&envelope, "meridian.v1.RecordSleeveCrossRequest")?;
            crate::cash::ensure_blocking(
                &bus2,
                &store,
                &meridian_domain::money::codes(&request),
                clock.now_ns(),
            );
            let ctx = context_of(&envelope, clock.as_ref());
            let account = request
                .sleeve_cross
                .as_ref()
                .map(|cross| cross.account_id.clone())
                .unwrap_or_default();
            if account.is_empty() {
                return Err(StoreError::Malformed {
                    fields: vec!["sleeve_cross.account_id".into()],
                    words: "a sleeve cross names its account".into(),
                }
                .on_the_bus());
            }
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.SleeveCrossReply",
                &|book, head, ctx| {
                    let made = booking::record_sleeve_cross(book, head, ctx, &request)?;
                    let cross = made.entry.body.acts.iter().find_map(|act| match act {
                        crate::orders::Act::SleeveCrossed { cross } => Some(cross.clone()),
                        _ => None,
                    });
                    let mut reply = SleeveCrossReply {
                        sleeve_cross: cross,
                        journal: Some(made.changes.first.clone()),
                    };
                    meridian_domain::money::fill_known(&mut reply);
                    Ok((made, reply.encode_to_vec()))
                },
            )
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(RAISE_ALERT, move |envelope| {
            let request: RaiseAlertRequest = decode(&envelope, "meridian.v1.RaiseAlertRequest")?;
            let ctx = context_of(&envelope, clock.as_ref());
            if request.account_id.is_empty() {
                return Err(StoreError::Malformed {
                    fields: vec!["account_id".into()],
                    words: "an alert names its account".into(),
                }
                .on_the_bus());
            }
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &request.account_id,
                &request.idempotency_key,
                "meridian.v1.AlertReply",
                &|book, head, ctx| {
                    let made = booking::raise_alert(book, head, ctx, &request)?;
                    let reply = alert_reply(&made);
                    Ok((made, reply))
                },
            )
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(ACKNOWLEDGE_ALERT, move |envelope| {
            let request: AcknowledgeAlertRequest =
                decode(&envelope, "meridian.v1.AcknowledgeAlertRequest")?;
            let ctx = context_of(&envelope, clock.as_ref());
            let account = owner(store.as_ref(), Record::Alert, &request.alert_id, "alert_id")?;
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                &account,
                &request.idempotency_key,
                "meridian.v1.AlertReply",
                &|book, head, ctx| {
                    let made = booking::acknowledge_alert(book, head, ctx, &request)?;
                    let alert = made.book.ledger.alerts.get(&request.alert_id).cloned();
                    let reply = AlertReply {
                        journal: alert.as_ref().and_then(|held| held.last_change.clone()),
                        alert,
                    }
                    .encode_to_vec();
                    Ok((made, reply))
                },
            )
        });
    }
    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(SET_LOCAL_RECORD_ORDERS, move |envelope| {
            let request: SetLocalRecordOrdersRequest =
                decode(&envelope, "meridian.v1.SetLocalRecordOrdersRequest")?;
            let ctx = context_of(&envelope, clock.as_ref());
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                CONTROL_ACCOUNT,
                &request.idempotency_key,
                "meridian.v1.LocalRecordOrdersSetting",
                &|book, head, ctx| {
                    let made = booking::set_local_record_orders(book, head, ctx, &request)?;
                    let reply = LocalRecordOrdersSetting {
                        allows_local_record_orders: request.allows_local_record_orders,
                        open_order_count: 0,
                    }
                    .encode_to_vec();
                    Ok((made, reply))
                },
            )
            .map(|(kind, committed)| {
                // The count as of the answer, read after the entry commits;
                // where that read fails, the answer the commit made.
                let read = local_record_orders_setting(&bus2, store.as_ref());
                (
                    kind,
                    read.map_or(committed, |setting| setting.encode_to_vec()),
                )
            })
        });
    }

    {
        let (bus2, store, clock) = (bus.clone(), store.clone(), clock.clone());
        bus.serve(SET_AGENT_ORDERS_DEMO_ONLY, move |envelope| {
            let request: SetAgentOrdersDemoOnlyRequest =
                decode(&envelope, "meridian.v1.SetAgentOrdersDemoOnlyRequest")?;
            let ctx = context_of(&envelope, clock.as_ref());
            act(
                &bus2,
                store.as_ref(),
                &envelope,
                ctx,
                CONTROL_ACCOUNT,
                &request.idempotency_key,
                "meridian.v1.AgentOrdersDemoOnlySetting",
                &|book, head, ctx| {
                    let made = booking::set_agent_orders_demo_only(book, head, ctx, &request)?;
                    let reply = AgentOrdersDemoOnlySetting {
                        agent_orders_demo_only: request.agent_orders_demo_only,
                    }
                    .encode_to_vec();
                    Ok((made, reply))
                },
            )
        });
    }
    {
        let reading = store.clone();
        bus.serve(READ_AGENT_ORDERS_DEMO_ONLY, move |envelope| {
            let _: ReadAgentOrdersDemoOnlyRequest =
                decode(&envelope, "meridian.v1.ReadAgentOrdersDemoOnlyRequest")?;
            Ok((
                "meridian.v1.AgentOrdersDemoOnlySetting".to_string(),
                AgentOrdersDemoOnlySetting {
                    agent_orders_demo_only: agent_orders_demo_only(reading.as_ref())
                        .map_err(|failed| failed.on_the_bus())?
                        .unwrap_or(true),
                }
                .encode_to_vec(),
            ))
        });
    }

    let (reading, asking) = (store.clone(), bus.clone());
    bus.serve(READ_LOCAL_RECORD_ORDERS, move |envelope| {
        let _: ReadLocalRecordOrdersRequest =
            decode(&envelope, "meridian.v1.ReadLocalRecordOrdersRequest")?;
        Ok((
            "meridian.v1.LocalRecordOrdersSetting".to_string(),
            local_record_orders_setting(&asking, reading.as_ref())
                .map_err(|failed| failed.on_the_bus())?
                .encode_to_vec(),
        ))
    });

    // W9.10 (contract v25; ruling 155): the book's health per account, for
    // a deployment admin through the dashboard, paged by account.
    let reading = store.clone();
    bus.serve(READ_BOOK_HEALTH, move |envelope| {
        let request: meridian_domain::v1::ReadBookHealthRequest =
            decode(&envelope, "meridian.v1.ReadBookHealthRequest")?;
        let limit = match request.page_size {
            n if n <= 0 => 100,
            n => (n as usize).min(1_000),
        };
        let only = (!request.account_id.is_empty()).then_some(request.account_id.as_str());
        let mut accounts = reading
            .book_health(only, &request.cursor, limit + 1)
            .map_err(|failed| failed.on_the_bus())?;
        let next_cursor = if accounts.len() > limit {
            accounts.truncate(limit);
            accounts
                .last()
                .map(|last| last.account_id.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        let reply = meridian_domain::v1::ReadBookHealthReply {
            accounts,
            next_cursor,
        };
        Ok((
            "meridian.v1.ReadBookHealthReply".to_string(),
            reply.encode_to_vec(),
        ))
    });

    let reading = store.clone();
    bus.serve(LIST_BOOKINGS, move |envelope| {
        let request: ListBookingsRequest = decode(&envelope, "meridian.v1.ListBookingsRequest")?;
        let page = reading
            .bookings(&BookingsRead {
                scope: scope_of(&envelope),
                account_id: request.account_id.clone(),
                since: mark_of(request.since.as_ref()),
                state: request.state,
                limit: page_limit(
                    request.page_size,
                    bounds::LIST_BOOKINGS_REQUEST_PAGE_SIZE_RANGE,
                ),
                cursor: request.cursor.clone(),
            })
            .map_err(|failed| failed.on_the_bus())?;
        let mut reply = ListBookingsReply {
            bookings: page.records,
            watermark: Some(crate::store::watermark_for(
                reading.as_ref(),
                &request.account_id,
                &page.as_of,
            )),
            next_cursor: page.next_cursor,
        };
        meridian_domain::money::fill_known(&mut reply);
        Ok((
            "meridian.v1.ListBookingsReply".to_string(),
            reply.encode_to_vec(),
        ))
    });

    let reading = store;
    bus.serve(LIST_ALERTS, move |envelope| {
        let request: ListAlertsRequest = decode(&envelope, "meridian.v1.ListAlertsRequest")?;
        let page = reading
            .alerts(&AlertsRead {
                scope: scope_of(&envelope),
                account_id: request.account_id.clone(),
                since: mark_of(request.since.as_ref()),
                state: request.state,
                kind: request.kind,
                limit: page_limit(
                    request.page_size,
                    bounds::LIST_ALERTS_REQUEST_PAGE_SIZE_RANGE,
                ),
                cursor: request.cursor.clone(),
            })
            .map_err(|failed| failed.on_the_bus())?;
        Ok((
            "meridian.v1.ListAlertsReply".to_string(),
            ListAlertsReply {
                alerts: page.records,
                watermark: Some(crate::store::watermark_for(
                    reading.as_ref(),
                    &request.account_id,
                    &page.as_of,
                )),
                next_cursor: page.next_cursor,
            }
            .encode_to_vec(),
        ))
    });
}

/// The order a booking books and the executions it books, from its
/// account's journal. Refused where the book is not read, never taken for
/// "no order" (M2 section 5 rule 8).
fn booking_order(
    store: &dyn Store,
    account: &str,
    booking_id: &str,
) -> Result<(String, Vec<String>), String> {
    let book = store.book(account).map_err(|failed| failed.on_the_bus())?;
    Ok(book
        .ledger
        .bookings
        .get(booking_id)
        .map(|held| {
            let booking = &held.booking;
            (booking.order_id.clone(), booking.execution_ids.clone())
        })
        .unwrap_or_default())
}

/// A block's members, where the order is one (W11.1). Refused where the
/// book is not read, never taken for "no members" (M2 section 5 rule 8).
pub(crate) fn block_members(
    store: &dyn Store,
    account: &str,
    order_id: &str,
) -> Result<Vec<String>, String> {
    let book = store.book(account).map_err(|failed| failed.on_the_bus())?;
    Ok(book
        .ledger
        .orders
        .get(order_id)
        .map(|held| booking::joined_members(&held.order))
        .unwrap_or_default())
}
