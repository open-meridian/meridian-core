//! Retention goes by a licence heard since the lake started, never by the
//! one its store kept from before.

use std::time::Duration;

use super::*;

const DAILY: &str = "coinbase-1:daily";

/// The configuration with [`DAILY`]'s rows kept `retention_days`.
fn licensed(retention_days: u32) -> EntitlementsChangedEvent {
    let mut licensed = configuration(true, &[]);
    licensed.licences.push(DatasetLicence {
        dataset: DAILY.into(),
        kept: true,
        retention_days,
        ..Default::default()
    });
    licensed
}

/// A lake started two days after a row of [`DAILY`] was recorded, over a
/// store that kept a licence of one day.
fn started_again() -> (Arc<MemoryStore>, Arc<Lake>) {
    let h = harness();
    let row = close("coinbase-1", "k", BTC, "2026-10-07", "3");
    record(&h, "coinbase-1", vec![row], "").unwrap();
    h.store.keep_configuration(&licensed(1)).unwrap();
    let clock = Arc::new(ManualClock::at(NOW + 2 * DAY));
    let backend = Arc::new(MemoryBackend::new());
    let bus = Arc::new(Bus::single("lake-1", backend, clock.clone()));
    (h.store.clone(), service::serve(bus, h.store, clock))
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_waits_for_the_configuration_and_goes_by_the_one_heard() {
    let (store, lake) = started_again();
    lake.apply_retention();
    assert_eq!(store.removals().unwrap(), [], "by the licence kept");
    lake.configured(&licensed(0));
    lake.apply_retention();
    assert_eq!(store.removals().unwrap(), [], "by the licence heard");
}

/// The first round is the configuration's to begin, not the next hour's.
#[tokio::test(flavor = "multi_thread")]
async fn a_round_of_retention_runs_once_the_configuration_is_heard() {
    let (store, lake) = started_again();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(store.removals().unwrap(), [], "none is heard yet");
    lake.configured(&licensed(1));
    for _ in 0..100 {
        if !store.removals().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(store.removals().unwrap().len(), 1);
}
