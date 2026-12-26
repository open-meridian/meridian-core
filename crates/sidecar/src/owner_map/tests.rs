use std::sync::Mutex;
use std::time::Duration;

use meridian_bus::routing::READ_OWNER_MAP;
use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::v1::{
    DatasetEntitlement, DatasetRef, PluginConfigurationChangedEvent, ReadOwnerMapReply,
    ReadOwnerMapRequest, StoreShape,
};

use super::*;
use crate::configuration::PLUGIN_CONFIGURATION_CHANGED;
use crate::service::Identity;

/// A sidecar of `roles` on a bus whose conductor answers the map at position
/// 5, and the position each request named.
fn asked_by(roles: &[&str]) -> (Arc<Bus>, Arc<Sidecar>, Arc<Mutex<Vec<u64>>>) {
    let bus = Arc::new(Bus::single(
        "sidecar-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1)),
    ));
    let asked: Arc<Mutex<Vec<u64>>> = Arc::default();
    let asks = Arc::clone(&asked);
    bus.serve(READ_OWNER_MAP, move |envelope| {
        let request = ReadOwnerMapRequest::decode(&envelope.payload[..]).unwrap();
        asks.lock().unwrap().push(request.after_map_position);
        let shape = |store: &str| StoreShape {
            store: store.into(),
            shape_number: 1,
        };
        let reply = ReadOwnerMapReply {
            map_position: 5,
            generation: 1,
            shapes: vec![shape("bor"), shape("lake")],
            ..Default::default()
        };
        Ok((
            "meridian.v1.ReadOwnerMapReply".into(),
            reply.encode_to_vec(),
        ))
    });
    let identity = Identity::new("p-1", roles.iter().map(|role| role.to_string()).collect());
    let sidecar = Arc::new(Sidecar::new(Arc::clone(&bus), "d-1", identity));
    (bus, sidecar, asked)
}

fn since(asked: &Mutex<Vec<u64>>) -> Vec<u64> {
    std::mem::take(&mut *asked.lock().unwrap())
}

/// The map is read within a second of the start, and whole again only where
/// what the plugin may see changed: a dataset it is entitled to, one it
/// serves, or its own configuration, which carries its accounts. Another
/// plugin's changes, and an entitlement said again, ask nothing.
#[tokio::test(start_paused = true)]
async fn a_plugins_map_is_read_whole_again_when_what_it_may_see_changes() {
    let (bus, sidecar, asked) = asked_by(&["oms"]);
    let reader = follow(&sidecar);
    let settle = || tokio::time::sleep(Duration::from_millis(100));
    assert!(reader.map().read_position().is_none());
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(since(&asked).first(), Some(&0));
    assert!(reader.map().read_position().is_some());

    let says = |entitled: &[&str], serves: &[(&str, &str)]| {
        let event = EntitlementsChangedEvent {
            datasets: serves
                .iter()
                .map(|(dataset, instance)| DatasetRef {
                    dataset: dataset.to_string(),
                    instance_id: instance.to_string(),
                    ..Default::default()
                })
                .collect(),
            entitlements: entitled
                .iter()
                .map(|dataset| DatasetEntitlement {
                    dataset: dataset.to_string(),
                    instance_id: "p-1".into(),
                    allowed: true,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let named = "meridian.v1.EntitlementsChangedEvent";
        bus.publish(
            ENTITLEMENTS_CHANGED,
            named,
            event.encode_to_vec(),
            None,
            None,
        )
        .unwrap();
    };
    let configured = |instance: &str| {
        let event = PluginConfigurationChangedEvent {
            plugin_instance_id: instance.into(),
            ..Default::default()
        };
        let named = "meridian.v1.PluginConfigurationChangedEvent";
        bus.publish(
            PLUGIN_CONFIGURATION_CHANGED,
            named,
            event.encode_to_vec(),
            None,
            None,
        )
        .unwrap();
    };
    let read_whole = async |what: &str, whole: bool| {
        settle().await;
        assert_eq!(since(&asked).first() == Some(&0), whole, "{what}");
    };
    says(&[], &[("a", "other-1")]);
    read_whole("first heard", true).await;
    says(&["a"], &[("a", "other-1")]);
    read_whole("entitled to a dataset", true).await;
    says(&["a"], &[("a", "other-1"), ("b", "other-1")]);
    read_whole("another plugin's dataset", false).await;
    says(&["a"], &[("a", "other-1"), ("b", "p-1")]);
    read_whole("a dataset of its own", true).await;
    configured("p-1");
    read_whole("its configuration", true).await;
    configured("other-1");
    read_whole("another plugin's configuration", false).await;
}

/// A sidecar makes a bus for each serving, whose runtime ends with it: a bus
/// that routes by its reader is let go of then, and the reader and its task
/// with it.
#[test]
fn a_servings_bus_and_the_reader_it_routes_by_are_gone_once_its_runtime_has_ended() {
    let serving = tokio::runtime::Runtime::new().unwrap();
    let (bus, reader) = serving.block_on(async {
        let (bus, sidecar, asked) = asked_by(&["oms"]);
        let reader = follow(&sidecar);
        meridian_clock::within(Duration::from_secs(10), async {
            while reader.map().read_position().is_none() {
                meridian_clock::wait(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the map was not read");
        assert!(!since(&asked).is_empty());
        let items = Arc::new(meridian_bus::routing::items_of);
        bus.route_by(Arc::clone(&reader), items).unwrap();
        (Arc::downgrade(&bus), Arc::downgrade(&reader))
    });
    assert!(reader.upgrade().is_some(), "its task reads on");
    serving.shutdown_timeout(Duration::from_secs(5));
    assert_eq!(bus.strong_count(), 0, "the bus is held");
    assert_eq!(reader.strong_count(), 0, "the reader is held");
}
