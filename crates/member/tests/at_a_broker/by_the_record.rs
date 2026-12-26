//! A store's process that reads the owner map of the record, on a real
//! broker (M5 5.1). Shared, by its path, by the broker tests of the binaries
//! that do.

use std::sync::Arc;

use meridian_bus::routing::{OwnerMap, OwnerMapReader};
use meridian_bus::Bus;

use super::as_the_runtime::held;
use super::asks_the_lake::{answers, lake_member, the_record, the_writer_with_no_reader_left};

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
pub async fn at_r0_of_a_reader_else_the_writer(component: &str, asking: &Bus, topic: &str) {
    let reader = lake_member("reader", topic).await;
    held(&reader).await;
    assert!(std::env::var("MERIDIAN_CONTROL_DATABASE_URL").is_err());
    let none = meridian_member::owner_map::follow_on_the_record(component).unwrap();
    meridian_member::owner_map::route(asking, none).unwrap();
    assert_eq!(answers(asking, topic).await, "reader at any");

    reader.serve_as_reader_of(0).unwrap();
    held(&reader).await;
    meridian_member::owner_map::route(asking, Some(owners().await)).unwrap();
    assert_eq!(answers(asking, topic).await, "reader at r0");

    the_writer_with_no_reader_left(asking, topic, &reader).await;
}
