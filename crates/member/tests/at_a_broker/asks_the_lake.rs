//! Where a store's process sends what it asks of the lake's control
//! partition (M5 5.1, 5.2, 5.4), shown on a real broker. Shared, by its
//! path, by the broker tests of the binaries that ask one.
//!
//! The lake's members are stand-ins, a bus each, answering `topic` as the
//! lake's do (crates/member/tests/postgres/broker_reads/owners.rs) and
//! saying who answered and at which owner value.

use std::time::Duration;

use meridian_bus::routing::asked;
use meridian_bus::Bus;
use meridian_domain::v1::{OwnerMapEntry, ReadOwnerMapReply, StoreShape};

use super::as_the_runtime::{held, runtime_bus};

/// A member of the lake, answering `topic` at `any` until it serves an
/// owner value as well.
pub async fn lake_member(name: &'static str, topic: &str) -> Bus {
    let bus = runtime_bus(name, "lake").await;
    bus.serve(topic, move |_| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        Ok(("said".to_string(), format!("{name} at {owner}").into()))
    });
    bus
}

/// Who answers one ask of `topic`.
pub async fn answered(asking: &Bus, topic: &str) -> String {
    let within = Some(Duration::from_secs(5));
    let asked = asking.call(topic, "asked", Vec::new(), None, within).await;
    String::from_utf8(asked.unwrap().1).unwrap()
}

/// Who answers ten asks of `topic`, one answer for them all.
pub async fn answers(asking: &Bus, topic: &str) -> String {
    let mut said = std::collections::BTreeSet::new();
    for _ in 0..10 {
        said.insert(answered(asking, topic).await);
    }
    assert_eq!(said.len(), 1, "{said:?}");
    said.pop_first().unwrap()
}

/// The owner map as the record holds it: the lake's control partition its
/// group 0's, read at `r0`.
pub fn the_record() -> ReadOwnerMapReply {
    ReadOwnerMapReply {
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
    }
}

/// `topic`, answered at `r0` by `reader`, answered there by the lake's
/// writer once no reader is left.
pub async fn the_writer_with_no_reader_left(asking: &Bus, topic: &str, reader: &Bus) -> Bus {
    let writer = lake_member("writer", topic).await;
    writer.serve_as_writer_of(0).unwrap();
    held(&writer).await;
    reader.leave_owners();
    held(reader).await;
    assert_eq!(answers(asking, topic).await, "writer at r0");
    writer
}
