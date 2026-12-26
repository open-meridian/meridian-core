//! The analytics process on a real broker, by its own credential: where it
//! sends what it asks of the lake, by the owner map the conductor answers it
//! (M5 5.1, 5.2). Run by `make test-broker`, which starts the broker; no
//! database.

use std::sync::Arc;
use std::time::Duration;

use meridian_analytics::debt::LIST_FACTORS;
use meridian_analytics::topics::RECORD_EXECUTION_COSTS;
use meridian_bus::{Bus, NatsBackend};
use meridian_member::owner_map;
use prost::Message;

#[path = "../../member/tests/at_a_broker/as_the_runtime.rs"]
mod as_the_runtime;
#[path = "../../member/tests/at_a_broker/asks_the_lake.rs"]
mod asks_the_lake;

use as_the_runtime::{held, runtime_bus};
use asks_the_lake::{answers, lake_member, the_record, the_writer_with_no_reader_left};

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

    let conductor = runtime_bus("conductor", "conductor").await;
    conductor.serve(meridian_bus::routing::READ_OWNER_MAP, |_| {
        let reply = the_record().encode_to_vec();
        Ok(("meridian.v1.ReadOwnerMapReply".to_string(), reply))
    });
    held(&conductor).await;
    // Asked for again within a few seconds, and by the map from then on.
    let mut asked = 0;
    while answers(&asking, LIST_FACTORS).await != "reader at r0" {
        asked += 1;
        assert!(asked < 100, "still asked of any, the conductor answering");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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
