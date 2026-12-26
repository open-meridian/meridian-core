//! Where the book's process, the instrument store's and analytics' send what
//! they ask of the lake, each on a bus of its own credential routed as its
//! main routes it (M5 5.1, 5.2). None of it needs the process's own crate,
//! so no binary is linked for it. Each runs alone (.config/nextest.toml): a
//! stand-in of one would answer another's asks.

use std::sync::Arc;

use meridian_analytics::debt::LIST_FACTORS;
use meridian_analytics::topics::{LIST_SERIES, RECORD_EXECUTION_COSTS};
use meridian_bus::routing::{OwnerMap, OwnerMapReader};
use meridian_bus::{Bus, NatsBackend};
use meridian_member::owner_map;

use super::as_the_runtime::{held, runtime_bus};
use super::asks_the_lake::{answers, lake_member, the_record, the_writer_with_no_reader_left};
use super::by_the_conductor::once_the_conductor_answers;

async fn owners() -> Arc<OwnerMapReader> {
    let record = |_| Box::pin(async { Ok(the_record()) }) as _;
    let needs = Box::new(|| vec!["lake".to_string()]);
    let reader = OwnerMapReader::on_the_record(Box::new(record), Arc::new(OwnerMap::new()), needs);
    reader.read().await.unwrap();
    Arc::new(reader)
}

/// `asking`, the bus of `component`'s process, routed as its main routes it:
/// of `any` with no control database; by the owners, of a lake reader at
/// `r0`, and of the lake's writer there with no reader left.
async fn at_r0_of_a_reader_else_the_writer(component: &str, asking: &Bus, topic: &str) {
    let reader = lake_member("reader", topic).await;
    held(&reader).await;
    assert!(std::env::var("MERIDIAN_CONTROL_DATABASE_URL").is_err());
    let none = owner_map::follow_on_the_record(component).unwrap();
    owner_map::route(asking, none).unwrap();
    assert_eq!(answers(asking, topic).await, "reader at any");

    reader.serve_as_reader_of(0).unwrap();
    held(&reader).await;
    owner_map::route(asking, Some(owners().await)).unwrap();
    assert_eq!(answers(asking, topic).await, "reader at r0");

    the_writer_with_no_reader_left(asking, topic, &reader).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_factors_are_asked_at_r0_of_a_lake_reader_and_of_the_writer_with_none() {
    let asking = runtime_bus("bor-1", "bor").await;
    at_r0_of_a_reader_else_the_writer("bor", &asking, LIST_FACTORS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_series_listing_is_asked_at_r0_of_a_lake_reader_and_of_the_writer_with_none() {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_INSTRUMENT")
        .expect("MERIDIAN_TEST_BROKER_URL_INSTRUMENT is not set; run `make test-broker`.");
    let backend = NatsBackend::connect(&url).await.unwrap();
    let asking = Bus::single("instrument-1", Arc::new(backend), meridian_member::clock());
    at_r0_of_a_reader_else_the_writer("instrument", &asking, LIST_SERIES).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_factors_are_asked_at_r0_once_the_conductor_has_answered_and_of_any_until_then() {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_ANALYTICS")
        .expect("MERIDIAN_TEST_BROKER_URL_ANALYTICS is not set; run `make test-broker`.");
    let backend = NatsBackend::connect(&url).await.unwrap();
    let asking = Bus::single("analytics-1", Arc::new(backend), meridian_member::clock());
    let asking = Arc::new(asking);
    let reader = lake_member("reader", LIST_FACTORS).await;
    reader.serve_as_reader_of(0).unwrap();
    held(&reader).await;

    // As its main routes it, the conductor not there yet.
    let owners = owner_map::follow("analytics", &asking);
    owner_map::route(&asking, Some(owners)).unwrap();
    assert_eq!(answers(&asking, LIST_FACTORS).await, "reader at any");

    let _conductor = once_the_conductor_answers(&asking, LIST_FACTORS, |_| the_record()).await;
    assert_eq!(answers(&asking, LIST_FACTORS).await, "reader at r0");
    let writer = the_writer_with_no_reader_left(&asking, LIST_FACTORS, &reader).await;

    // Its one write of the lake names several items, which nobody splits
    // yet: asked of `any`, as before.
    writer.serve(RECORD_EXECUTION_COSTS, |_| {
        let owner = meridian_bus::routing::asked::now().map(|asked| asked.owner);
        let said = format!("recorded at {}", owner.unwrap_or("any".to_string()));
        Ok(("said".to_string(), said.into_bytes()))
    });
    held(&writer).await;
    assert_eq!(
        answers(&asking, RECORD_EXECUTION_COSTS).await,
        "recorded at any"
    );
}
