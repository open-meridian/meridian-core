//! Contract 32's street operations whose build is later (the contract-32
//! batch, row 5's R2: the command for the sync status a custody plugin
//! reports),
//! each answered `UNIMPLEMENTED` by a handler of its own until then, so an
//! asker hears at once that it is not served yet. A later build that serves
//! one replaces its stub and turns its test here on purpose.

use meridian_bus::Bus;

/// The street store's requests not served yet.
pub const NOT_SERVED: [&str; 1] = ["RecordSyncStatus"];

/// Register a stub for each of [`NOT_SERVED`].
pub fn serve(bus: &Bus) {
    for operation in NOT_SERVED {
        bus.serve_not_yet(operation);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use meridian_bus::{bus_tables::REQUESTS, Bus, BusError, MemoryBackend};

    async fn not_served(operation: &str) {
        let bus = Arc::new(Bus::single(
            "street-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1)),
        ));
        crate::service::serve(
            Arc::clone(&bus),
            Arc::new(crate::memory::MemoryStore::new()),
            Arc::new(meridian_clock::ManualClock::at(1)),
        );
        let topic = REQUESTS
            .iter()
            .find(|request| request.name == operation)
            .expect("a request of the contract")
            .topic;
        let answered = bus
            .call(
                topic,
                &format!("meridian.v1.{operation}Request"),
                Vec::new(),
                None,
                None,
            )
            .await;
        match answered {
            Err(BusError::HandlerFailed { detail, .. }) => {
                assert_eq!(detail, meridian_bus::not_served(operation))
            }
            other => panic!("{operation} is answered by a stub of its own, not {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn record_sync_status_is_not_served_yet() {
        not_served("RecordSyncStatus").await;
    }
}
