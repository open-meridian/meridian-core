//! What a plugin is told to ask again, and when (M5 5.3, "Toward the
//! plugin"): a refusal marked with a retry-after between components
//! ([`meridian_bus::refusal_status_retrying`]) carries it, whatever its
//! words, and one that may stand for something recorded carries none.

use meridian_bus::routing::{self, asked};
use meridian_bus::{
    refusal_retrying, refusal_status_retrying, refusal_status_with_facts, refusal_with_facts,
    refusal_with_status, BusError, RefusalStatus,
};
use meridian_pb::v1::refusal_facts::Kind;
use meridian_pb::v1::{OwnershipFacts, Refusal, RefusalFacts, RefusalReason};
use prost::Message;
use tonic::{Code, Status};

use super::each_account::{owned, propose, propose_keyed, recorded, retry_after, scope, served};
use super::each_account::{Ends, CALL, FIVE_S, PROPOSE};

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

/// The facts an owner's member answers with (M5 5.3), its "not the owner" and
/// its fenced writer's refusal, reach the plugin beside the retry-after (M5
/// 5.4, "with the reason and the facts"); a refusal that carries none says
/// none.
#[tokio::test(flavor = "multi_thread")]
async fn an_ownership_refusal_reaches_the_plugin_with_its_facts() {
    let owned_elsewhere = RefusalFacts {
        kind: Some(Kind::Ownership(OwnershipFacts {
            item: "P0".into(),
            owner_segment: "g1".into(),
            owner_generation: 1,
            owner_epoch: 7,
            ..Default::default()
        })),
    };
    let not_the_owner = RefusalReason::NotTheOwner;
    let unavailable = RefusalStatus::Unavailable;
    for (detail, reason, facts) in [
        (
            refusal_with_facts(not_the_owner as i32, &owned_elsewhere, "not the owner"),
            not_the_owner,
            Some(&owned_elsewhere),
        ),
        (
            refusal_status_with_facts(unavailable, 1, &owned_elsewhere, routing::FENCED),
            RefusalReason::Unspecified,
            Some(&owned_elsewhere),
        ),
        (
            refusal_status_retrying(unavailable, 1, routing::FENCED),
            RefusalReason::Unspecified,
            None,
        ),
    ] {
        let said = refused_with(detail).await;
        let carried = said.metadata().get_bin(super::super::REFUSAL_METADATA);
        let bytes = carried.expect("a refusal").to_bytes().unwrap();
        let refusal = Refusal::decode(bytes.as_ref()).unwrap();
        assert_eq!(
            (said.code(), refusal.retry_after_seconds),
            (Code::Unavailable, 1)
        );
        assert_eq!(refusal.reason, reason as i32);
        assert_eq!(refusal.facts.as_ref(), facts, "{said}");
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

/// A call asked as a request for each account, with no idempotency key, one's
/// part recorded and the other's held out: sent again, the part recorded would
/// be recorded twice, so it is not marked. With no part recorded it is.
///
/// Refused for load, its reason alone has an SDK send it again (the Python
/// SDK's `load_wait`), so it names none.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_recorded_in_part_carries_no_retry_after() {
    for reason in [RefusalReason::Overloaded, RefusalReason::RateLimited] {
        let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
        let full = Ends::Refused(refusal_retrying(reason as i32, 2, "the book is full"));
        book.lock().unwrap().ends.insert("A".into(), full);
        let said = propose_keyed(&sidecar, &CALL, "").await.unwrap_err();
        assert_eq!(recorded(&book), owned(&[("B", "i-0"), ("B", "i-2")]));
        assert_eq!(said.code(), Code::ResourceExhausted);
        let named = super::reason(&said);
        assert_eq!(named, Some(RefusalReason::Unspecified), "{said}");
        assert_eq!(retry_after(&said), 0);
        let words = "the book is full; another part of this call was recorded";
        assert!(said.message().starts_with(words), "{said}");
    }

    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    let held_out = || Ends::Refused(routing::held_out(PROPOSE, "g1"));
    book.lock().unwrap().ends.insert("A".into(), held_out());
    let said = propose_keyed(&sidecar, &CALL, "").await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[("B", "i-0"), ("B", "i-2")]));
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 0));

    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    for account in ["A", "B"] {
        book.lock().unwrap().ends.insert(account.into(), held_out());
    }
    let said = propose_keyed(&sidecar, &CALL, "").await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[]));
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 1));
}

/// The same call with a key: the part recorded is found again by it, so the
/// whole call is safe to send again, and is marked. Sent again it is answered
/// whole, and nothing is recorded twice. One whose part's outcome is not known
/// is still not known, and carries none.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_with_a_key_recorded_in_part_keeps_its_refusals_retry_after() {
    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    let held_out = Ends::Refused(routing::held_out(PROPOSE, "g1"));
    book.lock().unwrap().ends.insert("A".into(), held_out);
    let said = propose(&sidecar, &CALL).await.unwrap_err();
    assert_eq!(recorded(&book), owned(&[("B", "i-0"), ("B", "i-2")]));
    assert_eq!((said.code(), retry_after(&said)), (Code::Unavailable, 1));
    book.lock().unwrap().ends.clear();
    assert_eq!(propose(&sidecar, &CALL).await.unwrap(), owned(&CALL));
    let once = owned(&[("A", "i-1"), ("B", "i-0"), ("B", "i-2")]);
    assert_eq!(recorded(&book), once);

    let wait = std::time::Duration::from_millis(300);
    let (sidecar, book) = served(&scope(&["A", "B"]), wait).await;
    let held_out = Ends::Refused(routing::held_out(PROPOSE, "g1"));
    let ends = [("A", held_out), ("B", Ends::RecordedAndGone)];
    let ends = ends.map(|(account, end)| (account.to_string(), end));
    book.lock().unwrap().ends.extend(ends);
    let said = propose(&sidecar, &CALL).await.unwrap_err();
    assert_eq!(
        (said.code(), retry_after(&said)),
        (Code::DeadlineExceeded, 0)
    );
}

/// A topic the contract gives a component to serve, whichever it is, with
/// nobody there: nothing was delivered, and its writer may be changing over.
/// A topic no component serves says no more than that nothing serves it.
#[tokio::test(flavor = "multi_thread")]
async fn a_stores_topic_nobody_serves_is_marked_and_no_other_is() {
    let nobody = |topic: &str| {
        let said = super::super::refused(BusError::NoHandler(topic.to_string()));
        assert_eq!(said.code(), Code::Unavailable);
        assert_eq!(said.message(), format!("nothing serves {topic}"));
        let reason = super::reason(&said).unwrap_or_default();
        assert_eq!(reason, RefusalReason::Unspecified, "no reason code");
        retry_after(&said)
    };
    for topic in [
        PROPOSE,
        "platform.lake.command.record-prices",
        "platform.reference.query.resolve-identifier",
        "platform.street.command.record-activity",
    ] {
        assert_eq!(nobody(topic), 1, "{topic}");
    }
    assert_eq!(nobody("platform.nobodys.query.anything"), 0);

    // One part of a call with no key recorded, and nobody there for the next.
    let said = super::super::refused(BusError::NoHandler(PROPOSE.to_string()));
    assert_eq!(retry_after(&super::super::recorded_in_part(said)), 0);
}
