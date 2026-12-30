//! The sweep of what bookings owe goes on past an account it can't read, and
//! decides nothing by what that account may hold (the review of B2 part 4's
//! book, finding 3).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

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
    booked_among(w, &[(other, "4", "909.64"), (ACC, "6", "1364.46")]).await
}

/// Ten bought in [`ACC`], booked among `shares`: an account, its quantity and
/// its amount.
async fn booked_among(w: &Wired, shares: &[(&str, &str, &str)]) -> Booking {
    let (order, executions) = filled_in(w, ACC, "10", &["10"]).await;
    let line = |(account, quantity, _): &(&str, &str, &str)| AllocationLine {
        account_id: account.to_string(),
        quantity: d(quantity),
        ..Default::default()
    };
    let instruction = SetAllocationInstructionRequest {
        order_id: order.order_id.clone(),
        allocation_instruction: Some(AllocationInstruction {
            lines: shares.iter().map(line).collect(),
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
    let shares = shares.iter();
    let allocations =
        shares.map(|(account, quantity, amount)| allocation(account, quantity, amount));
    book(
        w,
        &order.order_id,
        &executions,
        allocations.collect(),
        false,
    )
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

/// Two children, one's account not read: the other made in this pass posts
/// nothing, and the booking is posted once both are journalled.
#[tokio::test(flavor = "multi_thread")]
async fn a_booking_is_not_posted_by_the_one_child_a_pass_makes_of_two() {
    let (w, other) = two_partitions().await;
    let home = w.store.partition_of(ACC).unwrap();
    let another = (20..40)
        .map(|n| format!("ACC-{n}"))
        .find(|account| crate::store::placement_of(account, 3) != home);
    let another = another.unwrap();
    account(&w, &another).await;
    children_stopped(&w, true);
    let shares = [
        (other.as_str(), "4", "909.64"),
        (another.as_str(), "3", "682.23"),
        (ACC, "3", "682.23"),
    ];
    let booking = booked_among(&w, &shares).await;
    children_stopped(&w, false);
    w.store.unreadable(Some(&another));
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(1));
    assert!(received(&w, &other, &booking));
    assert!(!posted(&w, &booking), "posted, a child not journalled");
    w.store.unreadable(None);
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(2));
    assert!(received(&w, &another, &booking) && posted(&w, &booking));
    legs_balance(&w);
}

/// A sweep, `then` done once, right after its first read of [`ACC`]'s book
/// and before the accounts it reads next.
async fn swept_with<F>(w: &Arc<Wired>, then: impl FnOnce(Arc<Wired>) -> F + Send + 'static) -> usize
where
    F: std::future::Future<Output = ()>,
{
    let (once, runtime) = (Mutex::new(Some(then)), tokio::runtime::Handle::current());
    let (sweeping, doing) = (w.clone(), Arc::downgrade(w));
    w.store.on_read(Some(Arc::new(move |account: &str| {
        if account != ACC {
            return;
        }
        let then = once.lock().unwrap().take();
        if let Some(then) = then {
            runtime.block_on(then(doing.upgrade().unwrap()));
        }
    })));
    let made = tokio::task::spawn_blocking(move || {
        sweep_children(&sweeping.bus, sweeping.store.as_ref()).unwrap()
    });
    let made = made.await.unwrap();
    w.store.on_read(None);
    made
}

async fn cancelled(w: &Wired, booking: &Booking) {
    let cancel = CorrectBookingRequest {
        booking_id: booking.booking_id.clone(),
        kind: BookingCorrectionKind::Cancel as i32,
        reason: "booked in error".into(),
        ..Default::default()
    };
    correct(w, &cancel).await.unwrap();
}

/// What `account` received and holds, by its quantity.
fn holds(w: &Wired, account: &str) -> Vec<String> {
    let book = w.store.book(account).unwrap();
    let live = book.ledger.received.values().filter(|held| !held.withdrawn);
    live.map(|held| read(&held.allocation.quantity)).collect()
}

/// The parent's account is read before the child's: a booking made between
/// the two leaves the child seen and its booking not. It is not lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_whose_booking_was_made_between_two_reads_stays() {
    let (w, other) = two_partitions().await;
    let (w, child) = (Arc::new(w), other.clone());
    swept_with(&w, |w| async move {
        booked_to(&w, &child).await;
    })
    .await;
    assert_eq!(holds(&w, &other), ["4"], "reversed as lost");
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(0));
    assert_eq!(holds(&w, &other), ["4"]);
    legs_balance(&w);
}

/// The same of a replace's own new child, its booking known to the pass by
/// the version before.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_of_a_booking_replaced_between_two_reads_stays() {
    let (w, other) = two_partitions().await;
    let w = Arc::new(w);
    let booking = booked_to(&w, &other).await;
    hand_off(&w, &booking.booking_id, false).await.unwrap();
    let allocations = vec![
        allocation(&other, "5", "1137.05"),
        allocation(ACC, "5", "1137.05"),
    ];
    swept_with(&w, |w| async move {
        let replace = CorrectBookingRequest {
            booking_id: booking.booking_id.clone(),
            kind: BookingCorrectionKind::Replace as i32,
            allocations,
            reason: "the allocation was five and five".into(),
            ..Default::default()
        };
        correct(&w, &replace).await.unwrap();
    })
    .await;
    assert_eq!(holds(&w, &other), ["5"], "withdrawn, though carried");
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(0));
    legs_balance(&w);
}

/// A booking gone by a restore: its child is reversed only by a second read
/// of its account, one for all it lost, and none where nothing is withdrawn.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_is_withdrawn_by_a_second_read_of_its_parent_alone() {
    let (w, other) = two_partitions().await;
    let w = Arc::new(w);
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = |w: &Wired| {
        let (counting, of) = (reads.clone(), w.store.clone());
        reads.store(0, Ordering::SeqCst);
        of.on_read(Some(Arc::new(move |account: &str| {
            counting.fetch_add(usize::from(account == ACC), Ordering::SeqCst);
        })));
        let made = sweep_children(&w.bus, of.as_ref()).unwrap();
        of.on_read(None);
        (made, reads.load(Ordering::SeqCst))
    };
    let home = w.store.partition_of(ACC).unwrap();
    booked_to(&w, &other).await;
    let before = w.store.heads().unwrap()[&home].sequence;
    booked_to(&w, &other).await;
    booked_to(&w, &other).await;
    assert_eq!(counted(&w), (0, 1), "nothing to withdraw: read once");
    w.store.restore_partition_to(&home, before);

    // Its account not read the second time: nothing is withdrawn.
    let made = swept_with(&w, |w| async move {
        w.store.unreadable(Some(ACC));
    });
    assert_eq!(made.await, 0);
    assert_eq!(holds(&w, &other).len(), 3, "left to the next pass");
    w.store.unreadable(None);
    assert_eq!(counted(&w), (2, 2), "read again once for the two lost");
    assert_eq!(holds(&w, &other).len(), 1);
}

/// The other side: a booking cancelled after the pass read it and before it
/// makes the child. The child is made for a cancelled booking, and the next
/// pass takes it back in full.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_made_for_a_booking_cancelled_meanwhile_is_taken_back() {
    let (w, other) = two_partitions().await;
    let w = Arc::new(w);
    children_stopped(&w, true);
    let booking = booked_to(&w, &other).await;
    children_stopped(&w, false);
    let cancelling = booking.clone();
    let made = swept_with(&w, |w| async move { cancelled(&w, &cancelling).await }).await;
    assert_eq!((made, holds(&w, &other).len()), (1, 1), "made, not posted");
    assert!(!posted(&w, &booking), "a cancelled booking is not posted");
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(1));
    assert_eq!(holds(&w, &other).len(), 0);
    for (instrument, net) in legs_balance(&w) {
        assert!(net.is_zero(), "~clearing nets {net} in {instrument}");
    }
    assert!(aapl_in(&w, &other).is_none_or(|held| read(&held.trade_date_quantity) == "0"));
    assert_eq!(sweep_children(&w.bus, w.store.as_ref()), Ok(0));
}

/// A booking read with its child journalled, and replaced before the pass
/// posts it: the version that stands is not posted by the child of the one
/// before.
#[tokio::test(flavor = "multi_thread")]
async fn a_booking_replaced_before_its_post_waits_for_its_own_children() {
    let (w, other) = two_partitions().await;
    let w = Arc::new(w);
    w.store.crash_when(Some(Box::new(|_: &str, key: &str| {
        key.starts_with("booking-post:")
    })));
    let booking = booked_to(&w, &other).await;
    assert!(received(&w, &other, &booking) && !posted(&w, &booking));
    w.store.crash_when(None);
    hand_off(&w, &booking.booking_id, false).await.unwrap();
    let allocations = vec![
        allocation(&other, "5", "1137.05"),
        allocation(ACC, "5", "1137.05"),
    ];
    let replaced = booking.clone();
    swept_with(&w, |w| async move {
        children_stopped(&w, true);
        let replace = CorrectBookingRequest {
            booking_id: replaced.booking_id.clone(),
            kind: BookingCorrectionKind::Replace as i32,
            allocations,
            reason: "the allocation was five and five".into(),
            ..Default::default()
        };
        correct(&w, &replace).await.unwrap();
        children_stopped(&w, false);
    })
    .await;
    assert!(holds(&w, &other).is_empty(), "taken back by the replace");
    assert!(
        !posted(&w, &booking),
        "posted, its own child not journalled"
    );
    sweep_children(&w.bus, w.store.as_ref()).unwrap();
    assert_eq!(holds(&w, &other), ["5"]);
    assert!(posted(&w, &booking));
    legs_balance(&w);
}
