//! Contract 31's operations whose build is v32's (F-P6; the P31 plan, ruled
//! 2026-11-30): each served by a handler of its own that answers
//! `UNIMPLEMENTED` by name, so an asker hears at once that it is not served
//! yet, rather than nothing serving it. A later build that serves one
//! replaces its stub.

use crate::bus_tables::REQUESTS;
use crate::Bus;

impl Bus {
    /// Serve the contract's request `operation`, by its name in the
    /// contract's requests (`bus_tables::REQUESTS`), with
    /// [`crate::not_served`]. Its topic is the table's, never typed here.
    ///
    /// # Panics
    ///
    /// Where `operation` is not a request of the contract: a stub for an
    /// operation the contract does not carry is a mistake in the build.
    pub fn serve_not_yet(&self, operation: &'static str) {
        let topic = REQUESTS
            .iter()
            .find(|request| request.name == operation)
            .unwrap_or_else(|| panic!("{operation} is not a request of the contract"))
            .topic;
        self.serve(topic, move |_| Err(crate::not_served(operation)));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{read_refusal, read_refusal_status, Bus, BusError, MemoryBackend, RefusalStatus};

    #[tokio::test(flavor = "multi_thread")]
    async fn an_operation_not_served_yet_answers_unimplemented_by_name_with_no_reason_code() {
        let bus = Bus::single(
            "lake-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1)),
        );
        bus.serve_not_yet("ListWants");
        let failed = bus
            .call(
                "platform.lake.query.list-wants",
                "meridian.v1.ListWantsRequest",
                Vec::new(),
                None,
                None,
            )
            .await
            .expect_err("not served");
        let BusError::HandlerFailed { detail, .. } = failed else {
            panic!("a handler's answer, not {failed:?}");
        };
        assert_eq!(
            read_refusal_status(&detail),
            Some((
                RefusalStatus::Unimplemented,
                Vec::new(),
                "ListWants is not served yet"
            ))
        );
        assert!(read_refusal(&detail).is_none(), "never a reason code");
    }

    #[test]
    #[should_panic(expected = "NotARequest is not a request of the contract")]
    fn a_stub_for_an_operation_the_contract_does_not_carry_is_refused_at_once() {
        Bus::single(
            "lake-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1)),
        )
        .serve_not_yet("NotARequest");
    }
}
