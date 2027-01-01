//! A booking whose allocation is another writer group's account: its child
//! entry is made by that group's sweep alone (CTO batch 1226a, point 1).

use super::*;
use meridian_bor::booking_service::{sweep_children, sweep_every};
use std::time::Duration;

/// A booking of group 1's, its one allocation an account of group 0's: its
/// account and its ID.
async fn booked_elsewhere(h: &TwoDatabases) -> (String, String) {
    resolving_the_call(&h.one.0);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let within = Duration::from_secs(20);
    let (mine, theirs) = (partition_of(1, 0), partition_of(0, 0));
    let parent = accounts_in("ACC-CHILD-FROM", &mine, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let child = accounts_in("ACC-CHILD-TO", &theirs, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &parent, "no compliance here", within)
        .await
        .unwrap();
    let order = call_released(&h.one.0, &parent, within).await.unwrap();
    let placement = call_placed(&h.one.0, &order, within).await.unwrap();
    let filled = ReportExecutionRequest {
        placement_id: placement.placement_id,
        account_id: parent.clone(),
        ..venue_fill()
    };
    let fill = call_filled(&h.one.0, filled).await.unwrap();
    let _: OrderReply = order_within(
        &h.one.0,
        meridian_bor::booking_service::SET_ALLOCATION_INSTRUCTION,
        &SetAllocationInstructionRequest {
            order_id: order.order_id.clone(),
            allocation_instruction: Some(AllocationInstruction {
                lines: vec![AllocationLine {
                    account_id: child.clone(),
                    quantity: d("1"),
                    ..Default::default()
                }],
            }),
            reason: "the client's instruction arrived".into(),
            ..Default::default()
        },
        Some(PERSON),
        within,
    )
    .await
    .unwrap();
    let booked: BookingReply = order_within(
        &h.one.0,
        BOOK_ORDER,
        &BookOrderRequest {
            order_id: order.order_id,
            execution_ids: vec![fill],
            allocations: vec![Allocation {
                account_id: child.clone(),
                quantity: d("1"),
                average_price: usd("2.50"),
                gross_amount: usd("250"),
                net_amount: usd("250"),
                ..Default::default()
            }],
            ..Default::default()
        },
        Some(PERSON),
        within,
    )
    .await
    .unwrap();
    (parent, booked.booking.unwrap().booking_id)
}

/// `book`'s sweep, at `clock`.
fn swept_by(name: &str, book: &Arc<Spread>, clock: &Arc<meridian_clock::ManualClock>) {
    let bus = Bus::single(name, Arc::new(MemoryBackend::default()), clock.clone());
    sweep_children(&bus, book.as_ref()).unwrap();
}

/// The two groups' members sweep at the product's interval, the child's
/// just before the booking and the parent's as the bound passes: the worst
/// they can stand to each other. The booking awaits its child inside its
/// bound, so it is posted, and never held with an alert raised.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_booking_whose_child_is_another_groups_is_posted_and_never_held() {
    let h = blocking(two_databases);
    let (parent, id) = booked_elsewhere(&h).await;
    blocking(|| {
        let posted = || h.one.1.book(&parent).unwrap().ledger.bookings[&id].posted;
        let held = || {
            let journal = h.one.1.journal(&parent).unwrap();
            journal.iter().any(|entry| {
                entry.body.acts.iter().any(|act| {
                    matches!(act, meridian_bor::orders::Act::BookingHeld { booking_id, .. }
                        if *booking_id == id)
                })
            })
        };
        assert!(!posted(), "its child is another group's to make");

        let clock = Arc::new(meridian_clock::ManualClock::at(h.one.0.clock().now_ns()));
        // Half a minute a step, half an hour of them.
        const STEP: u64 = 30;
        let every = sweep_every(2).as_secs() / STEP;
        let bound = meridian_bor::booking::PENDING_BOUND_NS as u64 / 1_000_000_000 / STEP;
        for step in 1..=60 {
            clock.advance(STEP as i64 * 1_000_000_000);
            // The parent's first: a child it needs is not made for it.
            if step % every == bound % every {
                swept_by("bor-1", &h.one.1, &clock);
            }
            if step % every == 0 {
                swept_by("bor-0", &h.zero.1, &clock);
            }
            assert!(
                !held(),
                "held with its alert raised {}s after it was booked, its child's group not yet \
                 at its sweep",
                step * STEP
            );
        }
        assert!(posted(), "posted once its child is journalled");
    });
    blocking(move || drop(h));
}

/// The review of B2 part 4's book, finding 3: accounts switched to another
/// database and not opened there can't be read. One sweep in each group
/// still makes the child of a booking between two others and posts it, and
/// waits a move's hold once for them all. That hold spent, the accounts
/// after it are still read: a sweep whose wait for a session ended with the
/// hold read none of them, and posted nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn accounts_that_cant_be_read_stop_no_other_accounts_children() {
    let h = blocking(two_databases);
    let (parent, id) = booked_elsewhere(&h).await;
    let (from, to) = (partition_of(1, 0), partition_of(0, 0));
    let stuck = accounts_in("ACC-4FC-STUCK", &from, 3, &h.one.0, h.one.1.as_ref()).await;
    for account in &stuck {
        placing::stopped_after_its_close(&h, 1, account, &from, &to).await;
    }
    blocking(|| {
        for account in &stuck {
            let read = h.one.1.last_change(account).unwrap();
            assert!(h.one.1.switch_account(account, &from, &to, read).unwrap());
        }
        h.zero.1.book(&stuck[0]).expect_err("not opened yet");
        let clock = Arc::new(meridian_clock::ManualClock::at(h.one.0.clock().now_ns()));
        for (name, book) in [("bor-0", &h.zero.1), ("bor-1", &h.one.1)] {
            let began = std::time::Instant::now();
            swept_by(name, book, &clock);
            let hold = meridian_changes::moves::hold();
            assert!(began.elapsed() < hold * 2, "{name}: {:?}", began.elapsed());
        }
        assert!(
            h.one.1.book(&parent).unwrap().ledger.bookings[&id].posted,
            "the accounts read after the hold was spent had their child made and posted"
        );
    });
    blocking(move || drop(h));
}
