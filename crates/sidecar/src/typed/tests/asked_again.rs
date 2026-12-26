//! What a plugin is told to ask again, and when (M5 5.3, "Toward the
//! plugin"): a refusal marked with a retry-after between components
//! ([`meridian_bus::refusal_status_retrying`]) carries it, whatever its
//! words, and one that may stand for something recorded carries none.

use meridian_bus::routing::{self, asked};
use meridian_bus::{refusal_status_retrying, refusal_with_status, RefusalStatus};
use tonic::{Code, Status};

use super::each_account::{owned, propose, recorded, retry_after, scope, served, Ends};
use super::each_account::{CALL, FIVE_S, PROPOSE};

/// The plugin's call of one account, its member ending it with `detail`.
async fn refused_with(detail: String) -> Status {
    let (sidecar, book) = served(&scope(&["A"]), FIVE_S).await;
    let ends = Ends::Refused(detail);
    book.lock().unwrap().ends.insert("A".into(), ends);
    let refused = propose(&sidecar, &[("A", "i-0")]).await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[]), "nothing recorded");
    refused
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_nobody_served_before_its_deadline_reaches_the_plugin_with_a_retry_after() {
    let said = refused_with(routing::held_out(PROPOSE, "g1")).await;
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ownership_refusal_reaches_the_plugin_unavailable_with_a_retry_after() {
    for detail in [
        asked::not_the_owner("P0 is writer group 1's"),
        refusal_status_retrying(
            RefusalStatus::Unavailable,
            1,
            format!("{} this writer's epoch is no longer P0's", routing::FENCED),
        ),
    ] {
        let said = refused_with(detail).await;
        assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 1));
    }
}

/// Its words are the store's own, which the sidecar reads nothing of.
#[tokio::test(flavor = "multi_thread")]
async fn a_hold_that_ended_reaches_the_plugin_with_its_retry_after() {
    let held = "account A is being moved and is not open yet: ask again in a moment";
    let detail = refusal_status_retrying(RefusalStatus::Unavailable, 1, held);
    let said = refused_with(detail).await;
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 1));
    assert_eq!(said.message(), held);
}

/// UNAVAILABLE without the mark, as a hand-on whose answer was lost says it,
/// and no answer at all: nothing says that the request was not recorded.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_may_have_been_recorded_carries_no_retry_after() {
    let lost = "writer group 1 did not answer: ask again";
    let detail = refusal_with_status(RefusalStatus::Unavailable, &[], lost);
    let said = refused_with(detail).await;
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 0));

    let wait = std::time::Duration::from_millis(300);
    let (sidecar, book) = served(&scope(&["A"]), wait).await;
    let gone = Ends::RecordedAndGone;
    book.lock().unwrap().ends.insert("A".into(), gone);
    let said = propose(&sidecar, &[("A", "i-0")]).await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[("A", "i-0")]));
    assert_eq!(said.code(), Code::DeadlineExceeded, "{said}");
    assert_eq!(retry_after(&said), 0);
}

/// A call asked as a request for each account, one's part recorded and the
/// other's held out: the call was recorded in part, so it is not marked.
/// With no part recorded it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_recorded_in_part_carries_no_retry_after() {
    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    let held_out = || Ends::Refused(routing::held_out(PROPOSE, "g1"));
    book.lock().unwrap().ends.insert("A".into(), held_out());
    let said = propose(&sidecar, &CALL).await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[("B", "i-0"), ("B", "i-2")]));
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 0));

    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    for account in ["A", "B"] {
        book.lock().unwrap().ends.insert(account.into(), held_out());
    }
    let said = propose(&sidecar, &CALL).await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[]));
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 1));
}
