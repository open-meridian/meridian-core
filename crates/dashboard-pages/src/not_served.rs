//! Contract 31's operations the dashboard answers whose build is v32's
//! (F-P6): the agent token a plugin asks for (v32 item 19), answered
//! `UNIMPLEMENTED` by a handler of its own until then.

use meridian_bus::Bus;

/// The operations, by their names in the contract's requests.
pub const NOT_SERVED: [&str; 1] = ["PluginRequestsAgentToken"];

/// Serve each with its stub, from now on.
pub fn serve(bus: &Bus) {
    for operation in NOT_SERVED {
        bus.serve_not_yet(operation);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use meridian_bus::{Bus, BusError, MemoryBackend};

    #[tokio::test(flavor = "multi_thread")]
    async fn plugin_requests_agent_token_is_not_served_yet() {
        let bus = Bus::single(
            "dashboard-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1)),
        );
        super::serve(&bus);
        let answered = bus
            .call(
                "platform.config.command.issue-agent-token",
                "meridian.v1.IssueAgentTokenRequest",
                Vec::new(),
                None,
                None,
            )
            .await;
        match answered {
            Err(BusError::HandlerFailed { detail, .. }) => {
                assert_eq!(detail, meridian_bus::not_served("PluginRequestsAgentToken"))
            }
            other => panic!("answered by a stub of its own, not {other:?}"),
        }
    }
}
