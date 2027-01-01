//! A write a move's switch holds as it is tried again, after a transaction
//! of it whose answer was lost: routed again for the hold, as any held
//! write is, and never said to be recorded nowhere.

use std::time::Duration;

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::store::StoreError;

/// A write of one row of `coinbase-1:hourly`, its caller waiting `wait`.
fn within(
    h: &Harness,
    wait: Duration,
) -> Result<meridian_domain::v1::RecordObservationsReply, String> {
    let row = close("coinbase-1", "k", BTC, "2026-10-07", "7");
    let until = Some(std::time::Instant::now() + wait);
    meridian_bus::read_after::within_deadline(until, || record(h, "coinbase-1", vec![row], ""))
}

fn dataset() -> String {
    let row = close("coinbase-1", "k", BTC, "2026-10-07", "7");
    row.meta.unwrap().source.unwrap().dataset
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_held_with_one_writer_group_keeps_its_rows_and_is_recorded_after() {
    let h = harness();
    h.store.hold_for(&dataset(), Duration::from_millis(200));
    let reply = within(&h, Duration::from_secs(5)).unwrap();
    assert_eq!((reply.recorded, reply.unchanged), (1, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_held_after_an_unknown_outcome_ends_unchanged_as_the_hold_does() {
    let h = harness();
    h.store
        .lose_answer_then_hold(&dataset(), Duration::from_millis(200));
    let reply = within(&h, Duration::from_secs(5)).unwrap();
    assert_eq!((reply.recorded, reply.unchanged), (0, 1));
}

/// Tried many times over the hold, and refused at its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_held_past_the_hold_after_an_unknown_outcome_is_said_to_be_unknown() {
    let h = harness();
    h.store
        .lose_answer_then_hold(&dataset(), Duration::from_secs(20));
    let began = std::time::Instant::now();
    let refused = within(&h, Duration::from_millis(1_500)).unwrap_err();
    assert!(began.elapsed() > Duration::from_millis(500), "routed again");
    assert!(refused.contains("the write may be recorded"), "{refused}");
    assert!(refused.contains("is switching to another"), "{refused}");
    assert!(!refused.contains("no room"), "{refused}");
    assert_eq!(h.store.heads().unwrap()[&dataset()], 1, "it was recorded");
}

/// `h`'s next write commits and loses its answer, and its tries after that
/// commit are refused as `refused` says, `times` of them.
fn lost_then(h: &Harness, times: usize, refused: fn() -> StoreError) {
    let writes = AtomicUsize::new(0);
    h.store.on_write(move |_| {
        let nth = writes.fetch_add(1, Ordering::SeqCst);
        match (1..=times).contains(&nth) {
            true => Err(refused()),
            false => Ok(()),
        }
    });
    h.store.lose_answer_then_hold(&dataset(), Duration::ZERO);
}

fn unread() -> StoreError {
    StoreError::RecordUnread("db error: canceling statement [sqlstate 57014]".into())
}

fn overloaded() -> StoreError {
    StoreError::Overloaded("overloaded: its sessions".into())
}

fn none_free() -> StoreError {
    StoreError::NoneFree("every session is held".into())
}

/// Its try again refused as the ownership record is not read, or for load:
/// said to be unknown, by nothing its caller would read as recorded nowhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_refused_for_now_after_an_unknown_outcome_is_said_to_be_unknown() {
    for refused in [unread, overloaded, none_free] {
        let h = harness();
        lost_then(&h, usize::MAX, refused);
        let said = within(&h, Duration::from_millis(1_500)).unwrap_err();
        assert!(said.contains("the write may be recorded"), "{said}");
        assert_eq!(meridian_bus::refusal_retry_after(&said), None, "{said}");
        assert!(!said.contains("[sqlstate 57014]"), "{said}");
        assert_eq!(h.store.heads().unwrap()[&dataset()], 1, "it was recorded");
    }
}

/// One refused for load is tried again within the hold, and found.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_refused_for_load_after_an_unknown_outcome_ends_unchanged() {
    let h = harness();
    lost_then(&h, 1, overloaded);
    let reply = within(&h, Duration::from_secs(5)).unwrap();
    assert_eq!((reply.recorded, reply.unchanged), (0, 1));
}

/// One refused since no session was free in its request's time is refused
/// as that time ends, for load and with its retry-after, and never tried
/// again within the hold: that time was what it had.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_no_session_was_free_for_is_not_tried_again_within_the_hold() {
    let h = harness();
    let tries = Arc::new(AtomicUsize::new(0));
    let tried = Arc::clone(&tries);
    h.store.on_write(move |_| {
        tried.fetch_add(1, Ordering::SeqCst);
        Err(none_free())
    });
    let said = within(&h, Duration::from_secs(5)).unwrap_err();
    assert_eq!(tries.load(Ordering::SeqCst), 1, "{said}");
    assert_eq!(said, overloaded_as(none_free()), "{said}");
    assert_eq!(meridian_bus::refusal_retry_after(&said), Some(1), "{said}");
}

/// How the bus carries a batch's own refusal for load, in `of`'s words.
fn overloaded_as(of: StoreError) -> String {
    StoreError::Overloaded(of.to_string()).on_the_bus()
}

/// Another database having recorded the rest: no refusal says by its
/// retry-after that nothing was, and one tried again within the hold still is.
#[test]
fn a_refusal_of_a_part_never_says_that_nothing_is_recorded() {
    use meridian_bus::routing::asked::{self, Asked};
    let lost = |refused: StoreError| refused.after_unknown("connection closed");
    let held = || StoreError::Held("a move's".into());
    let past = || StoreError::PastLockBudget("too many".into());
    for (refused, holds) in [
        (held(), true),
        (overloaded(), true),
        (none_free(), false),
        (past(), false),
        (unread(), false),
        (lost(held()), true),
        (lost(overloaded()), true),
        (lost(none_free()), false),
        (lost(past()), false),
        (lost(unread()), false),
    ] {
        let part = refused.in_part();
        assert_eq!(part.is_held(), holds, "{part:?}");
        let said = asked::within(Asked::new("g0", &[]), || part.on_the_bus());
        assert!(
            said.contains("some rows of its dataset are recorded"),
            "{said}"
        );
        assert_eq!(meridian_bus::refusal_retry_after(&said), None, "{said}");
    }
}

/// A read refused for load says when to ask again, as a write does; so does
/// one its caller's time ended before its database answered, as a read of a
/// silent one does.
#[test]
fn a_read_refused_for_load_or_by_its_callers_time_says_when_to_ask_again() {
    use meridian_bus::refusal_retry_after;
    let sources = meridian_domain::v1::SourceChoice::default();
    let load = StoreError::Overloaded("every session is held".into()).of_a_read(&sources);
    let reason = meridian_bus::read_refusal(&load).map(|(reason, _)| reason);
    let overloaded = meridian_pb::v1::RefusalReason::Overloaded as i32;
    assert_eq!(reason, Some(overloaded), "{load}");
    assert_eq!(refusal_retry_after(&load), Some(1), "{load}");
    let ended = StoreError::Unavailable("its caller's time ended before an answer came".into());
    let asked = || ended.of_a_read(&sources);
    let silent = || StoreError::Unavailable("lost [sqlstate 08006]".into()).of_a_read(&sources);
    for delivered in [false, true] {
        let [ended, silent] =
            [&asked as &dyn Fn() -> String, &silent].map(|read| match delivered {
                true => meridian_bus::routing::asked::within_any(read),
                false => read(),
            });
        assert_eq!(refusal_retry_after(&ended), refusal_retry_after(&silent));
    }
}
