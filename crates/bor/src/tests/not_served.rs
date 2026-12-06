//! Contract 31's book operations whose build is v32's (F-P6) each answer
//! `UNIMPLEMENTED` by name from a handler of their own, never by nothing
//! serving them; a later build that serves one turns its test here on
//! purpose.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn record_restore_resumed_is_not_served_yet() {
    let (bus, _) = wired_alone();
    let topic = meridian_bus::bus_tables::REQUESTS
        .iter()
        .find(|request| request.name == "RecordRestoreResumed")
        .expect("a request of the contract")
        .topic;
    let answered = bus
        .call(
            topic,
            "meridian.v1.RecordRestoreResumedRequest",
            Vec::new(),
            None,
            None,
        )
        .await;
    match answered {
        Err(meridian_bus::BusError::HandlerFailed { detail, .. }) => {
            assert_eq!(detail, meridian_bus::not_served("RecordRestoreResumed"))
        }
        other => panic!("answered by a stub of its own, not {other:?}"),
    }
}
