//! A write a move's switch holds as it is tried again, after a transaction
//! of it whose answer was lost: routed again for the hold, as any held
//! write is, and never said to be recorded nowhere.

use std::time::Duration;

use super::*;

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
