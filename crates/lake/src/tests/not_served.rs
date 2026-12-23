//! Contract 31's lake operations whose build is v32's (F-P6) each answer
//! `UNIMPLEMENTED` by name from a handler of their own, never by nothing
//! serving them; a later build that serves one turns its test here on
//! purpose.

use super::*;

async fn not_served(operation: &str) {
    let h = harness();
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
async fn register_wants_is_not_served_yet() {
    not_served("RegisterWants").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_wants_is_not_served_yet() {
    not_served("CancelWants").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn list_wants_is_not_served_yet() {
    not_served("ListWants").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn answer_want_is_not_served_yet() {
    not_served("AnswerWant").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_kept_state_is_not_served_yet() {
    not_served("ReadKeptState").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn write_kept_state_is_not_served_yet() {
    not_served("WriteKeptState").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_kept_state_is_not_served_yet() {
    not_served("DeleteKeptState").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn list_kept_state_is_not_served_yet() {
    not_served("ListKeptState").await;
}

// Contract 32 (row 16): a dataset's subjects, built after the lake lane.
#[tokio::test(flavor = "multi_thread")]
async fn list_dataset_subjects_is_not_served_yet() {
    not_served("ListDatasetSubjects").await;
}
