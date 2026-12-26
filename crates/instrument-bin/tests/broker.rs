//! The instrument store's process on a real broker, by its own credential:
//! where it sends what it asks of the lake (M5 5.1, 5.2). Run by `make
//! test-broker`, which starts the broker; no database.

use std::sync::Arc;

use meridian_bus::{Bus, NatsBackend};

#[path = "../../member/tests/at_a_broker/as_the_runtime.rs"]
mod as_the_runtime;
#[path = "../../member/tests/at_a_broker/asks_the_lake.rs"]
mod asks_the_lake;
#[path = "../../member/tests/at_a_broker/by_the_record.rs"]
mod by_the_record;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_series_listing_is_asked_at_r0_of_a_lake_reader_and_of_the_writer_with_none() {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_INSTRUMENT")
        .expect("MERIDIAN_TEST_BROKER_URL_INSTRUMENT is not set; run `make test-broker`.");
    let backend = NatsBackend::connect(&url).await.unwrap();
    let asking = Bus::single("instrument-1", Arc::new(backend), meridian_member::clock());
    let topic = meridian_instrument::service::LIST_SERIES;
    by_the_record::at_r0_of_a_reader_else_the_writer("instrument", &asking, topic).await;
}
