//! The operations of the contract this sidecar does not serve yet each
//! answer `UNIMPLEMENTED`, by name: a plugin learns it at once, and a later
//! build that serves one turns its test here on purpose.

use super::*;
use tonic::Code;

fn not_served<T: std::fmt::Debug>(answered: Result<Response<T>, Status>, operation: &str) {
    let status = answered.expect_err("not served");
    assert_eq!(status.code(), Code::Unimplemented, "{status:?}");
    assert!(status.message().starts_with(operation), "{status:?}");
}

#[tokio::test]
async fn read_kept_state_is_not_served_yet() {
    let answered = sidecar()
        .read_kept_state(Request::new(Default::default()))
        .await;
    not_served(answered, "ReadKeptState");
}

#[tokio::test]
async fn write_kept_state_is_not_served_yet() {
    let answered = sidecar()
        .write_kept_state(Request::new(Default::default()))
        .await;
    not_served(answered, "WriteKeptState");
}

#[tokio::test]
async fn delete_kept_state_is_not_served_yet() {
    let answered = sidecar()
        .delete_kept_state(Request::new(Default::default()))
        .await;
    not_served(answered, "DeleteKeptState");
}

#[tokio::test]
async fn list_kept_state_is_not_served_yet() {
    let answered = sidecar()
        .list_kept_state(Request::new(Default::default()))
        .await;
    not_served(answered, "ListKeptState");
}

#[tokio::test]
async fn now_is_not_served_yet() {
    let answered = sidecar().now(Request::new(Default::default())).await;
    not_served(answered, "Now");
}

#[tokio::test]
async fn issue_agent_token_is_not_served_yet() {
    let answered = sidecar()
        .issue_agent_token(Request::new(Default::default()))
        .await;
    not_served(answered, "IssueAgentToken");
}

#[test]
fn a_components_operation_not_served_yet_reaches_the_plugin_as_unimplemented_with_no_refusal() {
    // A bus-side stub's answer (contract 31, F-P6), as the sidecar sends it on.
    let status = crate::typed::refused(meridian_bus::BusError::HandlerFailed {
        topic: "platform.lake.query.list-wants".into(),
        detail: meridian_bus::not_served("ListWants"),
    });
    assert_eq!(status.code(), Code::Unimplemented, "{status:?}");
    assert_eq!(status.message(), "ListWants is not served yet");
    assert!(
        status
            .metadata()
            .get_bin(crate::typed::REFUSAL_METADATA)
            .is_none(),
        "no Refusal until v32"
    );
}
