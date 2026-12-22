//! A leased writer's seat take, and how it stands by again on its lease
//! where the record refuses the take for what time settles (M2 2.5).

use super::*;

/// Review rows PR 1 R5 F1: a writer that took its lease, told to stop
/// before its first try of its seat, ends its start holding nothing: its
/// lease is given up, for its standby to take at its next look (ruled
/// 2026-11-15). Before, it ended with the lease naming it, and its group
/// had no writer until the lease lapsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leased_writer_told_to_stop_before_its_first_seat_take_gives_its_lease_up() {
    let api = Unreliable::default();
    let elector = tokio::sync::Mutex::new(holding_on(&api).await);
    let (_tell, told) = tokio::sync::watch::channel(true);
    let mut tried = 0;
    let seated = tokio::task::block_in_place(|| {
        seated_holding_its_lease(
            &elector,
            "lake",
            (Duration::from_secs(1), None),
            &told,
            || {
                tried += 1;
                Ok(meridian_changes::TookOver::unnamed("seated"))
            },
        )
    });
    assert!(matches!(seated, Ok(None)), "told to stop: {seated:?}");
    assert_eq!(tried, 0, "it took a seat, told to stop");
    assert_eq!(
        api.holder(),
        "",
        "it stopped with the lease naming it: its group has no writer until it lapses"
    );
}
