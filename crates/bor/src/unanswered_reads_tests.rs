//! A read that is not answered never decides an act (M2 section 5 rule 8;
//! the review of PR 257, finding 1): the instrument store away, or a book
//! not read, is never "no record", and a fill is never priced at a
//! multiplier of one for it. The act is refused to be sent again, nothing
//! recorded (`REFUSAL_REASON_REFERENCE_UNAVAILABLE`; the posting rules'
//! refusal table, ReportExecution).

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

/// The call's record by another ID, which became [`CALL_230`] (W3.8): one
/// instrument, two records asked for by two IDs.
const CALL_230_LOCAL: &str = "LCL-01J8XQ4M7K000000AAPLC230";

/// The instrument store, answering what [`wired`]'s does for a listed
/// call, a bond, a pool and the francs, until it goes `away`: then every
/// request fails, as one not answered in time does.
fn instrument_store(w: &Wired) -> Arc<AtomicBool> {
    let away = Arc::new(AtomicBool::new(false));
    let gone = Arc::clone(&away);
    w.bus.serve(RESOLVE_INSTRUMENT, move |envelope| {
        if gone.load(Ordering::SeqCst) {
            return Err("the instrument store is away".into());
        }
        let asked = ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        let record = |asset_class: AssetClass, currency: &str| InstrumentRecord {
            instrument_id: asked.instrument_id.clone(),
            asset_class: asset_class as i32,
            currency: currency.into(),
            version: 3,
            ..Default::default()
        };
        let instrument = match asked.instrument_id.as_str() {
            CHF => Some(record(AssetClass::Cash, "CHF")),
            CALL_230 | CALL_230_LOCAL => Some(InstrumentRecord {
                instrument_type: InstrumentType::ListedOption as i32,
                listed_option: Some(ListedOption {
                    contract_multiplier: d("100"),
                    ..Default::default()
                }),
                ..record(AssetClass::Derivative, "CHF")
            }),
            BOND => Some(InstrumentRecord {
                instrument_type: InstrumentType::Bond as i32,
                bond: Some(Bond {
                    minimum_denomination: d("1000"),
                    denomination_increment: d("1000"),
                    ..Default::default()
                }),
                ..record(AssetClass::Debt, "CHF")
            }),
            POOL => Some(InstrumentRecord {
                instrument_type: InstrumentType::MbsPool as i32,
                mbs_pool: Some(MbsPool::default()),
                ..record(AssetClass::Debt, "CHF")
            }),
            _ => None,
        };
        Ok((
            "meridian.v1.ResolveInstrumentReply".into(),
            ResolveInstrumentReply {
                found: instrument.is_some(),
                instrument,
            }
            .encode_to_vec(),
        ))
    });
    away
}

fn call_order() -> ProposeOrderRequest {
    ProposeOrderRequest {
        instrument_id: CALL_230.into(),
        position_effect: PositionEffect::Open as i32,
        limit_price: usd("2.50"),
        ..buy("1")
    }
}

fn cash(w: &Wired) -> Exact {
    cash_of(w).parse().unwrap()
}

fn executions(w: &Wired) -> usize {
    w.store.book(ACC).unwrap().ledger.executions.len()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_is_never_priced_at_one_because_the_instrument_store_did_not_answer() {
    // One call of multiplier 100 bought at 2.50 is 250.00, never 2.50. The
    // fill names its placement and no instrument, as a venue's does.
    let w = wired();
    let away = instrument_store(&w);
    let (_, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-AWAY-1");
    filled.price = usd("2.50");
    filled.idempotency_key = "fill:VENUE-AWAY-1".into();
    away.store(true, Ordering::SeqCst);
    let refused = execute(&w, &filled).await.unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    assert_eq!(executions(&w), 0, "nothing recorded");
    assert_eq!(cash_of(&w), "0", "no cash moved");
    // Sent again under its key once the store answers: recorded once, at
    // its multiplier.
    away.store(false, Ordering::SeqCst);
    let first = execute(&w, &filled).await.unwrap().execution.unwrap();
    assert_eq!(cash_of(&w), "-250.00");
    // And again, while the store is away once more: the fill is recorded
    // already, and nothing is recorded twice.
    away.store(true, Ordering::SeqCst);
    let _ = execute(&w, &filled).await;
    away.store(false, Ordering::SeqCst);
    let again = execute(&w, &filled).await.unwrap().execution.unwrap();
    assert_eq!(again.execution_id, first.execution_id);
    assert_eq!(executions(&w), 1, "recorded once");
    assert_eq!(cash_of(&w), "-250.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_debt_records_and_a_pools_fill_wait_for_the_instrument_store_too() {
    // A bond's fill is per 100 of face; a pool's is at its factor, to the
    // cent. Neither is priced as a share's while its record is not read.
    let w = wired();
    let away = instrument_store(&w);
    let (_, bond) = placed(&w, bond_order("50000"), "50000").await;
    let pool = ProposeOrderRequest {
        instrument_id: POOL.into(),
        price_basis: PriceBasis::PercentOfPar as i32,
        limit_price: usd("98.50"),
        ..buy("1000000")
    };
    let (_, pool) = placed(&w, pool, "1000000").await;
    let mut of_bond = fill(&bond, "50000", "TRACE-AWAY-1");
    of_bond.price = usd("98.375");
    of_bond.price_basis = PriceBasis::PercentOfPar as i32;
    let mut of_pool = fill(&pool, "500000", "POOL-AWAY-1");
    of_pool.price = usd("98.00");
    of_pool.factor_used = d("0.5");
    away.store(true, Ordering::SeqCst);
    for filled in [&of_bond, &of_pool] {
        let refused = execute(&w, filled).await.unwrap_err();
        assert_eq!(
            code(&refused),
            Some(RefusalReason::ReferenceUnavailable),
            "{refused}"
        );
    }
    assert_eq!(executions(&w), 0, "nothing recorded");
    assert_eq!(cash_of(&w), "0", "no cash moved");
    away.store(false, Ordering::SeqCst);
    execute(&w, &of_bond).await.unwrap();
    // 50,000 of face at 98.375 per 100.
    assert_eq!(cash(&w), "-49187.5".parse().unwrap());
    execute(&w, &of_pool).await.unwrap();
    // 500,000 original face at a factor of 0.5, at 98 per 100: 245,000.
    assert_eq!(cash(&w), "-294187.5".parse().unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_naming_no_account_is_kept_unplaced_while_the_instrument_store_is_away() {
    // It prices nothing: a fact the book cannot place is kept, never
    // refused for a record it does not read (requirement 13).
    let w = wired();
    let away = instrument_store(&w);
    let (_, placement) = placed(&w, call_order(), "1").await;
    let mut unmapped = fill(&placement, "1", "VENUE-AWAY-2");
    unmapped.account_id = String::new();
    unmapped.instrument_id = CALL_230.into();
    away.store(true, Ordering::SeqCst);
    let kept = execute(&w, &unmapped).await.unwrap().unplaced.unwrap();
    assert_eq!(kept.reason, UnplacedReason::UnmappedVenueAccount as i32);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accept_is_never_priced_at_one_because_the_instrument_store_did_not_answer() {
    // A venue's fill on no order, accepted onto a new one: the accept
    // writes the fill's lines, by its record's multiplier (row e3).
    let w = wired();
    let away = instrument_store(&w);
    waits(&w, ACC, false).await;
    let mut done = unmatched("1", "VENUE-AWAY-3", Side::Buy);
    done.instrument_id = CALL_230.into();
    done.price = usd("2.50");
    let execution = execute(&w, &done).await.unwrap().execution.unwrap();
    away.store(true, Ordering::SeqCst);
    let id = execution.execution_id.as_str();
    let refused = accept(&w, &[id], to_new_order("core"), &person(TRADER))
        .await
        .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    assert_eq!(cash_of(&w), "0", "no cash moved");
    away.store(false, Ordering::SeqCst);
    accept(&w, &[id], to_new_order("core"), &person(TRADER))
        .await
        .unwrap();
    assert_eq!(cash_of(&w), "-250.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_booking_never_grosses_its_fills_at_one_because_the_instrument_store_did_not_answer() {
    // A booking's executions gross as their fills did (559): one call at
    // 2.50 is 250.00 of gross, and a booking stating that is not refused
    // as unbalanced because the record was not read.
    let w = wired();
    let away = instrument_store(&w);
    let (order, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-AWAY-4");
    filled.price = usd("2.50");
    let execution = execute(&w, &filled).await.unwrap().execution.unwrap();
    let booking = BookOrderRequest {
        order_id: order.order_id.clone(),
        execution_ids: vec![execution.execution_id],
        allocations: vec![Allocation {
            account_id: ACC.into(),
            quantity: d("1"),
            average_price: usd("2.50"),
            gross_amount: usd("250.00"),
            net_amount: usd("250.00"),
            ..Default::default()
        }],
        hand_off: false,
        idempotency_key: String::new(),
    };
    let book = |booking: BookOrderRequest| {
        let w = &w;
        async move {
            send_from(
                &w.bus,
                BOOK_ORDER,
                "meridian.v1.BookOrderRequest",
                &booking,
                &person(TRADER),
            )
            .await
        }
    };
    away.store(true, Ordering::SeqCst);
    let refused = book(booking.clone()).await.unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    away.store(false, Ordering::SeqCst);
    book(booking).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_is_refused_to_be_sent_again_while_its_accounts_book_is_not_read() {
    // The fill names its placement and no instrument: the book read before
    // the lock finds it. That read failing is never "no instrument".
    let w = wired();
    instrument_store(&w);
    let (_, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-AWAY-5");
    filled.price = usd("2.50");
    w.store.unreadable(Some(ACC));
    let refused = execute(&w, &filled).await.unwrap_err();
    w.store.unreadable(None);
    assert!(refused.contains("unavailable"), "{refused}");
    assert_eq!(executions(&w), 0, "nothing recorded");
    execute(&w, &filled).await.unwrap();
    assert_eq!(cash_of(&w), "-250.00");
}

/// The admin turns orders on local records off (W11.36).
async fn local_records_off(w: &Wired) {
    send_from(
        &w.bus,
        crate::booking_service::SET_LOCAL_RECORD_ORDERS,
        "meridian.v1.SetLocalRecordOrdersRequest",
        &SetLocalRecordOrdersRequest {
            allows_local_record_orders: false,
            reason: "orders only on the platform's records".into(),
            idempotency_key: String::new(),
        },
        &As {
            person: Some(ADMIN),
            allowed: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_escape_hatch_turned_off_is_never_read_as_on_because_its_read_failed() {
    // W11.36: the admin turned orders on local records off. The control
    // partition unreadable, a proposal on one is refused to be asked again,
    // never admitted by the setting's default.
    let w = wired();
    waits(&w, ACC, false).await;
    local_records_off(&w).await;
    let local = ProposeOrderRequest {
        instrument_id: LOCAL.into(),
        ..buy("10")
    };
    w.store.unreadable(Some(crate::store::CONTROL_ACCOUNT));
    let refused = propose(&w, &local).await.unwrap_err();
    w.store.unreadable(None);
    assert_eq!(
        code(&refused),
        Some(RefusalReason::DatabaseUnavailable),
        "{refused}"
    );
    let refused = propose(&w, &local).await.unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::LocalRecordNotAllowed),
        "{refused}"
    );
}

// ── A record not read is never priced (DL 2026-12-23 22:59, ruling 2) ────

/// `decide` under ACC's lock with the context a handler's reads left, as
/// the handler's act runs it; what the store answered.
fn under_the_lock(
    w: &Wired,
    key: &str,
    decide: impl Fn(&crate::book::Book, u64) -> crate::store::Result<crate::decide::Made>,
) -> Result<(), String> {
    w.store
        .act(ACC, key, key, &[], &mut |book, head| {
            Ok(crate::service::decided(decide(book, head)?, Vec::new()))
        })
        .map(|_| ())
        .map_err(|refused| refused.on_the_bus())
}

/// What a handler's context holds when every read it made was answered and
/// none of them was of the instrument its lock then prices: a placement
/// made between its book read and its lock, or a fill matched under the
/// lock to an order of another ID.
fn answered_without_the_instrument() -> crate::decide::Context {
    crate::decide::Context {
        instance_id: ME.into(),
        received_at_ns: NOW,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_is_priced_by_its_orders_record_whatever_instrument_it_names() {
    // The venue names the fill's instrument by another ID than its order's
    // (contract v23 asks for one only on a fill naming no placement). The
    // order's record prices it: 250.00, never 2.50 because the record read
    // was the named one's.
    let w = wired();
    instrument_store(&w);
    let (_, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-NAMED-1");
    filled.price = usd("2.50");
    filled.instrument_id = AAPL.into();
    execute(&w, &filled).await.unwrap();
    assert_eq!(cash_of(&w), "-250.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_is_never_priced_by_a_record_its_handler_did_not_read() {
    // No read failed: the handler read what the book named before the
    // lock, and under the lock the fill is on an order for a call whose
    // record it never read. Refused to be sent again, nothing recorded:
    // never 2.50 for 250.00.
    let w = wired();
    instrument_store(&w);
    let (_, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-UNREAD-1");
    filled.price = usd("2.50");
    let ctx = answered_without_the_instrument();
    let refused = under_the_lock(&w, "fill:VENUE-UNREAD-1", |book, head| {
        crate::order_decide::report_execution(book, head, &ctx, &filled)
    })
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    assert_eq!(executions(&w), 0, "nothing recorded");
    assert_eq!(cash_of(&w), "0", "no cash moved");
    // Sent again, its handler reads the order's record: 250.00.
    execute(&w, &filled).await.unwrap();
    assert_eq!(cash_of(&w), "-250.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accept_is_never_priced_by_a_record_its_handler_did_not_read() {
    let w = wired();
    instrument_store(&w);
    waits(&w, ACC, false).await;
    let mut done = unmatched("1", "VENUE-UNREAD-2", Side::Buy);
    done.instrument_id = CALL_230.into();
    done.price = usd("2.50");
    let execution = execute(&w, &done).await.unwrap().execution.unwrap();
    let request = AcceptExecutionRequest {
        execution_ids: vec![execution.execution_id.clone()],
        matched_order: to_new_order("core"),
        note: "Confirmed with the client by phone".into(),
        idempotency_key: String::new(),
    };
    let ctx = crate::decide::Context {
        acting_for: TRADER.into(),
        ..answered_without_the_instrument()
    };
    let refused = under_the_lock(&w, "accept:VENUE-UNREAD-2", |book, head| {
        crate::order_decide::accept_execution(book, head, &ctx, &request, &|_| None)
    })
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    assert_eq!(cash_of(&w), "0", "no cash moved");
}

#[test]
fn a_record_not_read_and_one_that_states_no_multiplier_are_two_answers() {
    // Read and stating one; read and stating none (an equity's, or a
    // record the store does not hold); never read.
    let mut ctx = the_calls_context();
    ctx.records.insert(AAPL.into(), Default::default());
    assert_eq!(ctx.multiplier(CALL_230).unwrap().to_string(), "100");
    assert_eq!(ctx.multiplier(AAPL).unwrap(), Exact::ONE);
    assert_eq!(ctx.fill_multiplier(AAPL, None).unwrap(), Exact::ONE);
    assert!(!ctx.is_debt(AAPL).unwrap() && !ctx.is_pooled(AAPL).unwrap());
    let unread = [
        ctx.multiplier(BOND).map(|_| ()),
        ctx.fill_multiplier(BOND, None).map(|_| ()),
        ctx.is_debt(BOND).map(|_| ()),
        ctx.is_pooled(POOL).map(|_| ()),
    ];
    for answer in unread {
        let refused = answer.unwrap_err().on_the_bus();
        assert_eq!(
            code(&refused),
            Some(RefusalReason::ReferenceUnavailable),
            "{refused}"
        );
    }
}

fn the_calls_context() -> crate::decide::Context {
    crate::decide::Context {
        records: the_calls_record_read(),
        ..Default::default()
    }
}

// ── What is refused is never refused for good (PR 257, the book's close) ──

/// One call at 2.50, of multiplier 100: 250.00 of gross, to `account`.
fn one_calls_worth(account: &str) -> Allocation {
    Allocation {
        account_id: account.into(),
        quantity: d("1"),
        average_price: usd("2.50"),
        gross_amount: usd("250.00"),
        net_amount: usd("250.00"),
        ..Default::default()
    }
}

/// The executions booked as the order's, whole, to `allocations`.
async fn booked(
    w: &Wired,
    order_id: &str,
    execution_ids: Vec<String>,
    allocations: Vec<Allocation>,
) -> Result<Booking, String> {
    send_from(
        &w.bus,
        BOOK_ORDER,
        "meridian.v1.BookOrderRequest",
        &BookOrderRequest {
            order_id: order_id.into(),
            execution_ids,
            allocations,
            hand_off: false,
            idempotency_key: String::new(),
        },
        &everywhere(TRADER),
    )
    .await
    .map(|reply| BookingReply::decode(&reply[..]).unwrap().booking.unwrap())
}

/// A user whose write scope is every account's.
fn everywhere(subject: &'static str) -> As {
    As {
        scope: None,
        ..person(subject)
    }
}

async fn handed_off(w: &Wired, booking_id: &str) -> Result<Booking, String> {
    send_from(
        &w.bus,
        crate::booking_service::HAND_OFF_BOOKING,
        "meridian.v1.HandOffBookingRequest",
        &HandOffBookingRequest {
            booking_id: booking_id.into(),
            close: false,
            idempotency_key: String::new(),
        },
        &person(TRADER),
    )
    .await
    .map(|reply| BookingReply::decode(&reply[..]).unwrap().booking.unwrap())
}

/// The sweep of what bookings owe, as the process runs it.
fn swept_children(w: &Wired) -> usize {
    tokio::task::block_in_place(|| {
        crate::booking_service::sweep_children(&w.bus, w.store.as_ref()).unwrap()
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_booking_of_a_multiplier_owed_its_post_is_held_and_then_posted_by_the_sweep() {
    // The sweep reads no record. It decides a post and a hold by the
    // booking's own children and time, never by its executions' gross: a
    // booking of a call of multiplier 100 is posted by it as a share's is.
    let w = wired();
    instrument_store(&w);
    waits(&w, OTHER, false).await;
    let (order, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-SWEEP-1");
    filled.price = usd("2.50");
    let execution = execute(&w, &filled).await.unwrap().execution.unwrap();
    order_command(
        &w,
        crate::booking_service::SET_ALLOCATION_INSTRUCTION,
        "meridian.v1.SetAllocationInstructionRequest",
        &SetAllocationInstructionRequest {
            order_id: order.order_id.clone(),
            allocation_instruction: Some(AllocationInstruction {
                lines: vec![AllocationLine {
                    account_id: OTHER.into(),
                    quantity: d("1"),
                    ..Default::default()
                }],
            }),
            reason: "the client's account".into(),
            idempotency_key: String::new(),
        },
        &everywhere(PM),
    )
    .await
    .unwrap();
    // The writer stops before the child: the booking is owed its post.
    w.store
        .crash_when(Some(Box::new(|_, key| key.starts_with("allocation-in:"))));
    let booking = booked(
        &w,
        &order.order_id,
        vec![execution.execution_id],
        vec![one_calls_worth(OTHER)],
    )
    .await
    .unwrap();
    let held = || {
        let book = w.store.book(ACC).unwrap();
        book.ledger.bookings[&booking.booking_id].clone()
    };
    assert!(!held().posted && held().held_alert.is_empty());
    // Past its bound the sweep holds it, its alert raised.
    w.clock.advance(crate::booking::PENDING_BOUND_NS + 1);
    assert_eq!(swept_children(&w), 1);
    assert!(!held().posted && !held().held_alert.is_empty());
    // The child can be made: the same sweep makes it and posts the booking.
    w.store.crash_when(None);
    assert_eq!(swept_children(&w), 2, "the child, and the post");
    assert!(held().posted);
    assert_eq!(
        cash_of(&w),
        "0",
        "250.00 out by the fill, and to the client"
    );
    assert_eq!(swept_children(&w), 0, "nothing owed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_childs_execution_by_another_id_is_booked_as_its_parents() {
    // A booking books its order's executions and its children's (W11.1).
    // The venue's fill named the call by a local ID that became the
    // order's, and a person accepted it onto a child: its record is
    // another's than the parent's, and no execution on the parent names it.
    crate::became::record(CALL_230_LOCAL, CALL_230);
    let w = wired();
    instrument_store(&w);
    waits(&w, ACC, false).await;
    let parent = propose(&w, &call_order()).await.unwrap();
    release(&w, &parent.order_id).await.unwrap();
    let child = send_from(
        &w.bus,
        PROPOSE_ORDER,
        "meridian.v1.ProposeOrderRequest",
        &ProposeOrderRequest {
            link: Some(OrderLink {
                kind: OrderLinkKind::Split as i32,
                parent_order_id: parent.order_id.clone(),
            }),
            ..call_order()
        },
        &person(TRADER),
    )
    .await
    .map(|reply| OrderReply::decode(&reply[..]).unwrap().order.unwrap())
    .unwrap();
    let mut done = unmatched("1", "VENUE-CHILD-1", Side::Buy);
    done.instrument_id = CALL_230_LOCAL.into();
    done.price = usd("2.50");
    let execution = execute(&w, &done).await.unwrap().execution.unwrap();
    accept(
        &w,
        &[execution.execution_id.as_str()],
        to_order(&child.order_id),
        &person(TRADER),
    )
    .await
    .unwrap();
    assert_eq!(cash_of(&w), "-250.00");
    let booking = booked(
        &w,
        &parent.order_id,
        vec![execution.execution_id],
        vec![one_calls_worth(ACC)],
    )
    .await
    .unwrap();
    let booking = handed_off(&w, &booking.booking_id).await.unwrap();
    assert_eq!(booking.state, BookingState::HandedOff as i32);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_booking_whose_execution_was_corrected_onto_another_order_is_decided() {
    // The booking's execution as it stands is the correction, which the
    // venue reported on another order's placement: a bond's. The hand-off
    // reads its record, and says what differs.
    let w = wired();
    instrument_store(&w);
    let (order, placement) = placed(&w, call_order(), "1").await;
    let mut filled = fill(&placement, "1", "VENUE-MOVED-1");
    filled.price = usd("2.50");
    let execution = execute(&w, &filled).await.unwrap().execution.unwrap();
    let booking = booked(
        &w,
        &order.order_id,
        vec![execution.execution_id.clone()],
        vec![one_calls_worth(ACC)],
    )
    .await
    .unwrap();
    let (_, other) = placed(&w, bond_order("50000"), "50000").await;
    let mut corrected = fill(&other, "1", "VENUE-MOVED-2");
    corrected.price = usd("98.00");
    corrected.supersedes = execution.execution_id;
    execute(&w, &corrected).await.unwrap();
    let booking = handed_off(&w, &booking.booking_id).await.unwrap();
    assert_eq!(booking.state, BookingState::Held as i32);
    assert!(booking.held_reason.contains("gross"), "{booking:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_backfill_reads_the_record_of_every_execution_it_asks_about() {
    // The writer's clock stepped back between a fill and its booking: the
    // booking's ID is of a time before the backfill's cutoff, its
    // execution's of one after it. The backfill asks what the booking's
    // execution is of, so it reads that record too: unread, it was refused
    // at every start, and no account after this one was ever backfilled.
    let w = wired();
    instrument_store(&w);
    let (_, call) = placed(&w, call_order(), "1").await;
    execute(&w, &fill(&call, "1", "VENUE-CALL-1"))
        .await
        .unwrap();
    let (order, placement) = placed(&w, bond_order("50000"), "50000").await;
    let second = 1_000_000_000;
    w.clock.set(NOW + 2 * second);
    let mut filled = fill(&placement, "50000", "TRACE-BACK-1");
    filled.price = usd("98.375");
    let execution = execute(&w, &filled).await.unwrap().execution.unwrap();
    w.clock.set(NOW);
    booked(
        &w,
        &order.order_id,
        vec![execution.execution_id],
        vec![Allocation {
            account_id: ACC.into(),
            quantity: d("50000"),
            average_price: usd("98.375"),
            gross_amount: usd("49187.50"),
            net_amount: usd("49187.50"),
            ..Default::default()
        }],
    )
    .await
    .unwrap();
    w.clock.set(NOW + second);
    let backfilled = tokio::task::block_in_place(|| {
        crate::fixed_income_backfill::backfill(&w.bus, w.store.as_ref())
    });
    assert_eq!(backfilled, Ok(1), "the bond's booking");
}

/// A venue's fill of 500,000 of the pool at 98, on no order, stating no
/// factor.
fn pool_on_no_order(venue_id: &str) -> ReportExecutionRequest {
    let mut done = unmatched("500000", venue_id, Side::Buy);
    done.instrument_id = POOL.into();
    done.price = usd("98.00");
    done
}

/// `execution` accepted onto a new order.
async fn accepted_new(w: &Wired, execution: &Execution) -> Result<AcceptExecutionReply, String> {
    let id = execution.execution_id.as_str();
    accept(w, &[id], to_new_order("core"), &person(TRADER)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pools_fill_on_no_order_is_accepted_at_its_factor_though_its_record_was_not_read() {
    // The instrument store away, the book cannot tell the fill is a pool's
    // and takes no factor for it: it is kept, moving nothing. Its accept is
    // of 500,000 x 0.505 x 0.98, 247,450.00: never 490,000.00, the face
    // priced as though no factor applied.
    let w = wired();
    let away = instrument_store(&w);
    lake_answering(&w, Arc::new(AtomicBool::new(true)));
    waits(&w, ACC, false).await;
    away.store(true, Ordering::SeqCst);
    let reported = execute(&w, &pool_on_no_order("POOL-NONE-1")).await.unwrap();
    away.store(false, Ordering::SeqCst);
    let execution = reported.execution.unwrap();
    assert!(execution.factor_taken.is_none());
    let reply = accepted_new(&w, &execution).await.unwrap();
    assert_eq!(cash_of(&w), "-247450.00");
    // Kept with the fill, so its booking grosses it as its cash moved.
    let accepted = &reply.executions[0];
    assert_eq!(read(&accepted.factor_taken), "0.505");
    let booking = booked(
        &w,
        &accepted.order_id,
        vec![accepted.execution_id.clone()],
        vec![Allocation {
            account_id: ACC.into(),
            quantity: d("500000"),
            average_price: usd("98.00"),
            gross_amount: usd("247450.00"),
            net_amount: usd("247450.00"),
            ..Default::default()
        }],
    )
    .await
    .unwrap();
    assert_eq!(booking.state, BookingState::Booked as i32);
    // And a rebuild from the journal holds what the book does.
    let journal = w.store.journal(ACC).unwrap();
    let replayed = crate::Book::replay(ACC, &journal[0].partition.clone(), &journal).unwrap();
    assert_eq!(
        replayed.ledger.executions[&execution.execution_id].factor_taken,
        "0.505"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accept_of_a_pools_fill_waits_for_the_factor_its_report_did_not_take() {
    // The lake silent, and then holding no row: the accept is refused, to
    // be sent again or naming the factor, and accepted once one is
    // published. Never priced as though none applied.
    let w = wired();
    instrument_store(&w);
    waits(&w, ACC, false).await;
    let reported = execute(&w, &pool_on_no_order("POOL-NONE-2")).await.unwrap();
    let execution = reported.execution.unwrap();
    let refused = accepted_new(&w, &execution).await.unwrap_err();
    assert!(refused.contains("sent again"), "{refused}");
    let publishing = Arc::new(AtomicBool::new(false));
    lake_answering(&w, publishing.clone());
    let refused = accepted_new(&w, &execution).await.unwrap_err();
    assert_eq!(named(&refused), vec!["factor_used"], "{refused}");
    assert_eq!(cash_of(&w), "0", "no cash moved");
    publishing.store(true, Ordering::SeqCst);
    accepted_new(&w, &execution).await.unwrap();
    assert_eq!(cash_of(&w), "-247450.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pools_fill_no_factor_is_published_for_is_accepted_once_corrected_to_state_one() {
    // An accept names no factor. Where the lake holds none for the pool,
    // the venue's correction states it, on no order as the fill is, and is
    // what is accepted.
    let w = wired();
    instrument_store(&w);
    waits(&w, ACC, false).await;
    lake_answering(&w, Arc::new(AtomicBool::new(false)));
    let reported = execute(&w, &pool_on_no_order("POOL-NONE-4")).await.unwrap();
    let execution = reported.execution.unwrap();
    let refused = accepted_new(&w, &execution).await.unwrap_err();
    assert_eq!(named(&refused), vec!["factor_used"], "{refused}");
    let mut corrected = pool_on_no_order("POOL-NONE-5");
    corrected.supersedes = execution.execution_id;
    corrected.factor_used = d("0.505");
    let corrected = execute(&w, &corrected).await.unwrap().execution.unwrap();
    accepted_new(&w, &corrected).await.unwrap();
    assert_eq!(cash_of(&w), "-247450.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_placed_pools_fill_is_refused_whenever_its_record_was_not_read() {
    // The handler asks the lake for no factor where the record was not
    // read ("not read" is not "not a pool"): the refusal always follows.
    let w = wired();
    let away = instrument_store(&w);
    lake_answering(&w, Arc::new(AtomicBool::new(true)));
    let pool = ProposeOrderRequest {
        instrument_id: POOL.into(),
        price_basis: PriceBasis::PercentOfPar as i32,
        limit_price: usd("98.50"),
        ..buy("500000")
    };
    let (_, placement) = placed(&w, pool, "500000").await;
    let mut filled = fill(&placement, "500000", "POOL-PLACED-1");
    filled.price = usd("98.00");
    away.store(true, Ordering::SeqCst);
    let refused = execute(&w, &filled).await.unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    assert_eq!(executions(&w), 0, "nothing recorded");
    away.store(false, Ordering::SeqCst);
    // Read, and matched under the lock to a pool the handler did not read.
    let ctx = answered_without_the_instrument();
    let refused = under_the_lock(&w, "fill:POOL-PLACED-1", |book, head| {
        crate::order_decide::report_execution(book, head, &ctx, &filled)
    })
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    execute(&w, &filled).await.unwrap();
    assert_eq!(cash_of(&w), "-247450.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provisional_factor_taken_at_the_accept_is_awaited_by_the_lot_it_opens() {
    // The factor taken at the accept is the latest before its month's, the
    // month's unpublished: its lot waits for that month as one a placed
    // fill opened does, and the revision finds the fill.
    let w = wired();
    instrument_store(&w);
    waits(&w, ACC, false).await;
    let mut done = pool_on_no_order("POOL-NONE-3");
    done.settlement_date = "2025-11-12".into();
    let execution = execute(&w, &done).await.unwrap().execution.unwrap();
    let rows = lake_holding(&w);
    rows.lock().unwrap().push(factor_row("202509", "0.505", 1));
    let reply = accepted_new(&w, &execution).await.unwrap();
    assert_eq!(reply.executions[0].factor_month_awaited, "202510");
    let lots = pool_lots(&w);
    assert_eq!(lots.len(), 1);
    assert_eq!(lots[0].factor_month_awaited, "202510");
    rows.lock().unwrap().push(factor_row("202510", "0.49", 1));
    assert_eq!(swept(&w), 1);
    // 500,000 x 0.98 x 0.49.
    assert_eq!(cash_of(&w), "-240100.00");
    assert!(pool_lots(&w)[0].factor_month_awaited.is_empty());
}

// ── The other reads before the lock (PR 257's sweep of the handlers) ──────

/// The refusal of a read a database did not answer.
fn database_unavailable(refused: &str) -> bool {
    code(refused) == Some(RefusalReason::DatabaseUnavailable) || refused.contains("unavailable")
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agents_order_is_never_refused_by_a_guard_that_was_not_read() {
    // W11.38: the agents' guard refuses an agent's placement on a live
    // connection for good, and records it. The control partition's book not
    // read, nothing says the guard is on: refused to be sent again, and
    // nothing is recorded. A placement's pause gate reads the same book
    // under the lock, so the guard's own read is asked here too.
    let w = wired();
    waits(&w, ACC, false).await;
    let order = propose(&w, &buy("10")).await.unwrap();
    release(&w, &order.order_id).await.unwrap();
    let agent = As {
        delegation: Some("DLG-agent-1"),
        ..person(TRADER)
    };
    let journalled = || w.store.journal(ACC).unwrap().len();
    let before = journalled();
    w.store.unreadable(Some(crate::store::CONTROL_ACCOUNT));
    let guard = crate::prior_reads::agent_orders_demo_only(w.store.as_ref());
    let refused = place(&w, &order.order_id, "10", &agent).await.unwrap_err();
    w.store.unreadable(None);
    assert!(guard.is_err(), "not read is not \"not stated\": {guard:?}");
    assert!(database_unavailable(&refused), "{refused}");
    assert_eq!(journalled(), before, "nothing recorded");
    let refused = place(&w, &order.order_id, "10", &agent).await.unwrap_err();
    assert!(
        refused.contains("agent_orders_demo_only is on"),
        "{refused}"
    );
    assert_eq!(journalled(), before + 1, "refused, and recorded");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_order_waits_for_the_read_of_its_parents_account() {
    // A child order is in its parent's account (Q6). Where that is not
    // read, the child is refused to be sent again, never admitted or
    // refused as though its parent were nowhere.
    let w = wired();
    waits(&w, ACC, false).await;
    let parent = propose(&w, &buy("10")).await.unwrap();
    release(&w, &parent.order_id).await.unwrap();
    let child = |account: &str| ProposeOrderRequest {
        account_id: account.into(),
        link: Some(OrderLink {
            kind: OrderLinkKind::Split as i32,
            parent_order_id: parent.order_id.clone(),
        }),
        ..buy("5")
    };
    let sent = |request: ProposeOrderRequest| {
        let bus = w.bus.clone();
        async move {
            send_from(
                &bus,
                PROPOSE_ORDER,
                "meridian.v1.ProposeOrderRequest",
                &request,
                &everywhere(TRADER),
            )
            .await
        }
    };
    w.store.unreadable(Some(&parent.order_id));
    let refused = sent(child(OTHER)).await.unwrap_err();
    w.store.unreadable(None);
    assert!(database_unavailable(&refused), "{refused}");
    let refused = sent(child(OTHER)).await.unwrap_err();
    assert_eq!(named(&refused), vec!["account_id"], "{refused}");
    sent(child(ACC)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accept_waits_for_the_read_of_where_each_execution_is() {
    // The first execution named finds the account; where each other is, is
    // its own read. Not read, it is never "the book holds no such
    // execution": the accept, and the don't-know, are sent again.
    let w = wired();
    waits(&w, ACC, false).await;
    let mut ids = Vec::new();
    for venue_id in ["VENUE-OWNER-1", "VENUE-OWNER-2"] {
        let done = unmatched("10", venue_id, Side::Buy);
        let execution = execute(&w, &done).await.unwrap().execution.unwrap();
        ids.push(execution.execution_id);
    }
    // The second as an ID the book holds nowhere until its read answers.
    let away = [ids[0].as_str(), "EXE-AWAY"];
    w.store.unreadable(Some("EXE-AWAY"));
    let accepted = accept(&w, &away, to_new_order("core"), &person(TRADER)).await;
    let known = dont_know(
        &w,
        &away,
        DkReason::NoMatchingOrder,
        "not ours",
        &person(TRADER),
    )
    .await;
    w.store.unreadable(None);
    let refused = accepted.unwrap_err();
    assert!(database_unavailable(&refused), "{refused}");
    let refused = known.unwrap_err();
    assert!(database_unavailable(&refused), "{refused}");
    // Read, and nowhere: that is another answer.
    let refused = accept(&w, &away, to_new_order("core"), &person(TRADER))
        .await
        .unwrap_err();
    assert!(!database_unavailable(&refused), "{refused}");
    let both = [ids[0].as_str(), ids[1].as_str()];
    accept(&w, &both, to_new_order("core"), &person(TRADER))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_is_never_recorded_as_decided_before_any_instruction() {
    // The book's own expiry records the control sequence it decided at. The
    // head not read, the pass fails and the order stays; the next pass
    // expires it, naming the head: never 0, "no instruction yet".
    let w = wired();
    waits(&w, ACC, false).await;
    let order = propose(&w, &buy("10")).await.unwrap();
    local_records_off(&w).await;
    let head = w.store.control_head().unwrap().unwrap();
    assert!(head > 0);
    w.clock.advance(12 * 3_600 * 1_000_000_000);
    let store: Arc<dyn Store> = w.store.clone();
    let pass = || tokio::task::block_in_place(|| expire_due(&w.bus, &store));
    w.store.unreadable(Some(crate::memory::CONTROL_HEAD));
    let failed = pass();
    w.store.unreadable(None);
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(state(&order_now(&w, &order.order_id)), OrderState::Proposed);
    assert_eq!(pass().unwrap(), 1);
    let journal = w.store.journal(ACC).unwrap();
    assert_eq!(journal.last().unwrap().meta.control_sequence, head);
}

/// An order whose act fails keeps no other back: the rest expire, and it is
/// expired by the next pass.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiry_that_fails_for_one_account_goes_on_to_the_others() {
    const OTHER: &str = "ACC-OTHER";
    let w = wired();
    let mut orders = Vec::new();
    for account in [ACC, OTHER] {
        waits(&w, account, false).await;
        let mut order = buy("10");
        order.account_id = account.into();
        orders.push(propose(&w, &order).await.unwrap().order_id);
    }
    w.clock.advance(12 * 3_600 * 1_000_000_000);
    let store: Arc<dyn Store> = w.store.clone();
    let pass = || tokio::task::block_in_place(|| expire_due(&w.bus, &store));
    let due = store.expiring(w.bus.clock().now_ns()).unwrap().orders;
    assert_eq!(due.len(), 2, "{due:?}");
    w.store.unreadable(Some(&due[0].0));
    let passed = pass();
    w.store.unreadable(None);
    assert_eq!(passed, Ok(1));
    let expired = |id: &str| state(&order_now(&w, id)) == OrderState::Expired;
    assert_eq!((expired(&due[0].1), expired(&due[1].1)), (false, true));
    assert_eq!(pass(), Ok(1));
    assert!(orders.iter().all(|id| expired(id)));
}

#[path = "factor_reads_tests.rs"]
mod factor_reads;
