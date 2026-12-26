//! A bus on the test broker as the runtime, under its generated grants.
//! Shared, by its path, with the conductor binary's broker tests: no edge
//! between crates is taken for it.

use std::sync::Arc;

use meridian_bus::{Bus, NatsBackend};

pub async fn runtime_bus(name: &str, sender: &str) -> Bus {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_RUNTIME")
        .expect("MERIDIAN_TEST_BROKER_URL_RUNTIME is not set; run `make test-broker`.");
    let backend = NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker as the runtime");
    let bus = Bus::single(name, Arc::new(backend), meridian_member::clock());
    bus.send_as(sender).unwrap();
    bus
}

/// Every subscription held by the broker, none refused by a grant.
pub async fn held(bus: &Bus) {
    bus.subscribed()
        .await
        .expect("the runtime's grants hold every subscription, each owner value's among them");
}
