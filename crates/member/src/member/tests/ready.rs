//! A standby's readiness is the process's own, what Kubernetes reads: the
//! readiness file and `SERVING`, never only what its following last said
//! ([`Asked::is_ready`]). The review of ebbdb1e5..c2c7e322, F1, F5 and F7.

use super::*;

/// The lag a member is ready under here: a third of a second.
const READY_LAG: Duration = Duration::from_millis(300);

/// The review's F1. A standby whose ask is taken, with a page missed and
/// the read of it slow: behind past its bound, it stays ready, since it
/// could take the Lease, and says its lag. Before, the read was minded by
/// the lag's rule whoever followed: the process turned not ready at its
/// bound while its following's last word, and its log, still said ready,
/// and the tests that read that word saw nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_behind_past_its_bound_through_a_slow_read_stays_ready_and_says_its_lag() {
    let record = Record::of(&[("P0", 3)]);
    let bus = Arc::new(Bus::single(
        "ready-behind",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    meridian_changes::serve(&bus, "book", record.clone());
    let seen = Arc::new(Asked::default());
    let following = tokio::spawn(follow_as(
        Arc::clone(&bus),
        "book",
        READY_LAG,
        None,
        Some(Arc::clone(&seen)),
    ));
    until("the standby's interest", || {
        meridian_changes::followed(&bus, "book")
    })
    .await;
    until("ready", ready).await;
    // P0 first heard at 4; then 5's page lost and 6's heard, the read of
    // the gap answered too late.
    record.head("P0", 4);
    meridian_changes::publish(&bus, "book", 3, &[record.change("P0", 4)]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    record.shape(|shape| {
        shape.heads.insert("P0".into(), 6);
        shape.hang.insert("P0".into());
    });
    meridian_changes::publish(&bus, "book", 5, &[record.change("P0", 6)]);
    until("the gap's read begun", || {
        !record.shape.lock().unwrap().hung.is_empty()
    })
    .await;
    let behind = Instant::now();
    let mut lag = 0;
    while behind.elapsed() < Duration::from_secs(4) {
        assert!(
            ready(),
            "the process is not ready {} ms into a slow read, behind past its bound of {} ms: \
             its ask was taken, it could take the Lease",
            behind.elapsed().as_millis(),
            READY_LAG.as_millis()
        );
        assert!(seen.is_ready(), "and its following says so too");
        lag = lag.max(said().lag_ms());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        lag >= 1_000,
        "its lag is reported while the read goes on: {lag} ms at most"
    );
    following.abort();
}
