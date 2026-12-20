//! Contract 32's launcher operations whose build is later (the contract-32
//! batch, row 23: the conductor's read of the workloads the launcher made),
//! each answered `UNIMPLEMENTED` by a handler of its own until then, so an
//! asker hears at once that it is not served yet. A later build that serves
//! one replaces its stub and turns its test here on purpose.

use meridian_bus::Bus;

/// The launcher's requests not served yet.
pub const NOT_SERVED: [&str; 1] = ["ListLaunchedWorkloads"];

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

    #[tokio::test(flavor = "multi_thread")]
    async fn list_launched_workloads_is_not_served_yet() {
        let bus = Bus::single(
            "launcher-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1)),
        );
        super::serve(&bus);
        let topic = REQUESTS
            .iter()
            .find(|request| request.name == "ListLaunchedWorkloads")
            .expect("a request of the contract")
            .topic;
        let answered = bus
            .call(
                topic,
                "meridian.v1.ListLaunchedWorkloadsRequest",
                Vec::new(),
                None,
                None,
            )
            .await;
        match answered {
            Err(BusError::HandlerFailed { detail, .. }) => {
                assert_eq!(detail, meridian_bus::not_served("ListLaunchedWorkloads"))
            }
            other => panic!("answered by a stub of its own, not {other:?}"),
        }
    }
}
