//! Contract 31's configuration operations whose build is v32's (F-P6) each
//! answer `UNIMPLEMENTED` by name from a handler of their own, never by
//! nothing serving them; a later build that serves one turns its test here
//! on purpose.

use super::*;

async fn not_served(operation: &str) {
    let h = harness("dashboard-1");
    let topic = meridian_bus::bus_tables::REQUESTS
        .iter()
        .find(|request| request.name == operation)
        .expect("a request of the contract")
        .topic;
    let answered = h
        .bus
        .call(
            topic,
            &format!("meridian.v1.{operation}Request"),
            Vec::new(),
            None,
            None,
        )
        .await;
    match answered {
        Err(meridian_bus::BusError::HandlerFailed { detail, .. }) => {
            assert_eq!(detail, meridian_bus::not_served(operation))
        }
        other => panic!("{operation} is answered by a stub of its own, not {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn read_owner_map_is_not_served_yet() {
    not_served("ReadOwnerMap").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn list_restores_is_not_served_yet() {
    not_served("ListRestores").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_restore_is_not_served_yet() {
    not_served("ReadRestore").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resume_after_restore_is_not_served_yet() {
    not_served("ResumeAfterRestore").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn set_egress_approval_is_not_served_yet() {
    not_served("SetEgressApproval").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn list_egress_approvals_is_not_served_yet() {
    not_served("ListEgressApprovals").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn list_access_changes_is_not_served_yet() {
    not_served("ListAccessChanges").await;
}

// Contract 32 (row 5, R1, R3 and R4): the reports recorded by asking.

#[tokio::test(flavor = "multi_thread")]
async fn record_sign_in_is_not_served_yet() {
    not_served("RecordSignIn").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn record_external_accounts_is_not_served_yet() {
    not_served("RecordExternalAccounts").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn record_venue_catalogue_is_not_served_yet() {
    not_served("RecordVenueCatalogue").await;
}
