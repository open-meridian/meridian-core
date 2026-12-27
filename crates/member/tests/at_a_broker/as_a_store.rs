//! A bus on the test broker as one of the four stores, on its own
//! credential, under its generated grants.
//! Shared, by its path, with the conductor binary's broker tests: no edge
//! between crates is taken for it.

use std::sync::Arc;

use meridian_bus::{Bus, NatsBackend};

pub async fn store_bus(name: &str, store: &str) -> Bus {
    let variable = format!("MERIDIAN_TEST_BROKER_URL_{}", store.to_uppercase());
    let url = std::env::var(&variable)
        .unwrap_or_else(|_| panic!("{variable} is not set; run `make test-broker`."));
    let backend = NatsBackend::connect(&url)
        .await
        .unwrap_or_else(|failed| panic!("could not reach the test broker as {store}: {failed}"));
    let bus = Bus::single(name, Arc::new(backend), meridian_member::clock());
    bus.send_as(store).unwrap();
    bus
}

/// Every subscription held by the broker, none refused by a grant.
pub async fn held(bus: &Bus) {
    bus.subscribed()
        .await
        .expect("the store's grants hold every subscription, each owner value's among them");
}
