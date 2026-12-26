//! Where a store's process sends what it asks of the lake's control
//! partition (M5 5.1, 5.2, 5.4), shown on a real broker. Shared, by its
//! path, by the broker tests of the binaries that ask one.
//!
//! The lake's members are stand-ins, a bus each, answering `topic` as the
//! lake's do (crates/member/tests/postgres/broker_reads/owners.rs) and
//! saying who answered and at which owner value.

use std::sync::Arc;
use std::time::Duration;

use meridian_bus::routing::{asked, OwnerMap, OwnerMapReader};
use meridian_bus::Bus;
use meridian_domain::v1::{OwnerMapEntry, ReadOwnerMapReply, StoreShape};

use super::as_the_runtime::{held, runtime_bus};

/// A member of the lake, answering `topic` at `any` until it serves an
/// owner value as well.
async fn lake_member(name: &'static str, topic: &str) -> Bus {
    let bus = runtime_bus(name, "lake").await;
    bus.serve(topic, move |_| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        Ok(("said".to_string(), format!("{name} at {owner}").into()))
    });
    bus
}

/// Who answers ten asks of `topic`, one answer for them all.
async fn answers(asking: &Bus, topic: &str) -> String {
    let mut said = std::collections::BTreeSet::new();
    for _ in 0..10 {
        let within = Some(Duration::from_secs(5));
        let asked = asking.call(topic, "asked", Vec::new(), None, within).await;
        said.insert(String::from_utf8(asked.unwrap().1).unwrap());
    }
    assert_eq!(said.len(), 1, "{said:?}");
    said.pop_first().unwrap()
}

/// The owner map as the record holds it: the lake's control partition its
/// group 0's, read at `r0`.
async fn owners() -> Arc<OwnerMapReader> {
    let record = |_| {
        Box::pin(async {
            Ok(ReadOwnerMapReply {
                entries: vec![OwnerMapEntry {
                    store: "lake".into(),
                    item: "control".into(),
                    owner_segment: "g0".into(),
                    read_segment: "r0".into(),
                    generation: 1,
                    epoch: 1,
                    map_position: 1,
                    ..Default::default()
                }],
                map_position: 1,
                generation: 1,
                shapes: vec![StoreShape {
                    store: "lake".into(),
                    shape_number: 1,
                }],
                ..Default::default()
            })
        }) as _
    };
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

    let writer = lake_member("writer", topic).await;
    writer.serve_as_writer_of(0).unwrap();
    held(&writer).await;
    reader.leave_owners();
    held(&reader).await;
    assert_eq!(answers(asking, topic).await, "writer at r0");
}
