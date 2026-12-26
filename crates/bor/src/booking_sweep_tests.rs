//! The sweep of what bookings owe goes on past an account it can't read, and
//! decides nothing by what that account may hold (the review of B2 part 4's
//! book, finding 3).

use super::*;

/// The accounts of `n` partitions: [`ACC`], and one in another.
async fn two_partitions() -> (Wired, String) {
    let w = wired_with(MemoryStore::new().with_partitions(3));
    account(&w, ACC).await;
    let home = w.store.partition_of(ACC).unwrap();
    for n in 2..=12 {
        let other = format!("ACC-{n}");
        account(&w, &other).await;
        if w.store.partition_of(&other).unwrap() != home {
            return (w, other);
        }
    }
    panic!("an account in another partition");
}

/// Ten bought in [`ACC`], booked four to `other`.
async fn booked_to(w: &Wired, other: &str) -> Booking {
    let (order, executions) = filled_in(w, ACC, "10", &["10"]).await;
    let line = |account: &str, quantity: &str| AllocationLine {
        account_id: account.into(),
        quantity: d(quantity),
        ..Default::default()
    };
    let instruction = SetAllocationInstructionRequest {
        order_id: order.order_id.clone(),
        allocation_instruction: Some(AllocationInstruction {
            lines: vec![line(other, "4"), line(ACC, "6")],
        }),
        reason: "the client's split".into(),
        idempotency_key: String::new(),
    };
    order_command(
        w,
        SET_ALLOCATION_INSTRUCTION,
        "meridian.v1.SetAllocationInstructionRequest",
        &instruction,
        &anywhere(PM),
    )
    .await
    .unwrap();
    let allocations = vec![
        allocation(other, "4", "909.64"),
        allocation(ACC, "6", "1364.46"),
    ];
    book(w, &order.order_id, &executions, allocations, false)
        .await
        .unwrap()
}

/// No child is made while this is so, as where another writer group's sweep
/// is to make it.
fn children_stopped(w: &Wired, stopped: bool) {
    w.store.crash_when(stopped.then(|| {
        Box::new(|_: &str, key: &str| key.starts_with("allocation-in:")) as crate::memory::Crash
    }));
}

fn posted(w: &Wired, booking: &Booking) -> bool {
    w.store.book(ACC).unwrap().ledger.bookings[&booking.booking_id].posted
}

fn received(w: &Wired, account: &str, booking: &Booking) -> bool {
    let book = w.store.book(account).unwrap();
    let mut received = book.ledger.received.iter();
    received.any(|((id, _), held)| *id == booking.booking_id && !held.withdrawn)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_not_read_stops_no_other_accounts_booking() {
    let (w, other) = two_partitions().await;
    account(&w, "ACC-0-stuck").await;
    children_stopped(&w, true);
    let booking = booked_to(&w, &other).await;
    children_stopped(&w, false);
    assert!(!received(&w, &other, &booking) && !posted(&w, &booking));
    w.store.unreadable(Some("ACC-0-stuck"));
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(2));
    assert!(received(&w, &other, &booking) && posted(&w, &booking));
    legs_balance(&w);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_booking_whose_account_is_not_read_is_not_lost_and_its_child_stays() {
    let (w, other) = two_partitions().await;
    let booking = booked_to(&w, &other).await;
    assert!(received(&w, &other, &booking));
    w.store.unreadable(Some(ACC));
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(0));
    assert!(received(&w, &other, &booking), "nothing said it was gone");
    // Read again and corrected since: the child is withdrawn now.
    w.store.unreadable(None);
    let cancel = CorrectBookingRequest {
        booking_id: booking.booking_id.clone(),
        kind: BookingCorrectionKind::Cancel as i32,
        reason: "booked in error".into(),
        ..Default::default()
    };
    correct(&w, &cancel).await.unwrap();
    sweep_children(&w.bus, w.store.as_ref()).unwrap();
    assert!(!received(&w, &other, &booking));
    legs_balance(&w);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_booking_awaiting_a_child_whose_account_is_not_read_is_not_held() {
    let (w, listed) = two_partitions().await;
    // One in the book's listing, and one it holds no entry of yet.
    let home = w.store.partition_of(ACC).unwrap();
    let unlisted = (0..)
        .map(|n| format!("ACC-new-{n}"))
        .find(|account| crate::store::placement_of(account, 3) != home)
        .unwrap();
    for child in [listed, unlisted] {
        let alerts = || alerts_in(&w, ACC).len();
        let before = alerts();
        w.store.unreadable(Some(&child));
        let booking = booked_to(&w, &child).await;
        w.clock.advance(crate::booking::PENDING_BOUND_NS + 1);
        assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(0), "{child}");
        assert_eq!(alerts(), before, "{child}");
        // Read again, its child is made and it is posted, late and unheld.
        w.store.unreadable(None);
        assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(2), "{child}");
        assert!(received(&w, &child, &booking) && posted(&w, &booking));
        // And one whose child's account is read and has none is held.
        children_stopped(&w, true);
        booked_to(&w, &child).await;
        w.clock.advance(crate::booking::PENDING_BOUND_NS + 1);
        sweep_children(&w.bus, w.store.as_ref()).unwrap();
        assert_eq!(alerts(), before + 1, "{child}");
        children_stopped(&w, false);
        sweep_children(&w.bus, w.store.as_ref()).unwrap();
    }
    legs_balance(&w);
}
