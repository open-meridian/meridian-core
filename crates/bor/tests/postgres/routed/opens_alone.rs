//! What one of the book's writers asks another for (M5 3.6, row 2): the open
//! of an account whose move is closed, and nothing else.

use super::*;
use meridian_bor::moves::MOVE_ACCOUNT;

/// `account`'s move to `to` asked of `owner` as the book itself, over the
/// broker: its verified sender is `bor`.
fn asked_by_the_book(
    h: &TwoDatabases,
    owner: u32,
    account: &str,
    to: &str,
) -> Result<meridian_domain::v1::AccountMoved, String> {
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "to the other writer group".into(),
        idempotency_key: String::new(),
    };
    let row = moved_in::row_of(h, to);
    let by = meridian_bus::Stamp {
        acting_for_subject: PERSON.into(),
        ..Default::default()
    };
    let named = OwnershipFacts {
        item: to.to_string(),
        owner_segment: format!("g{owner}"),
        owner_generation: row.token.generation,
        owner_epoch: row.token.epoch,
        ..Default::default()
    };
    let bus = if owner == 0 { &h.one.0 } else { &h.zero.0 };
    let (kind, wait) = ("meridian.v1.MoveAccountRequest", None);
    let asked = bus.call_named(
        MOVE_ACCOUNT,
        &named,
        kind,
        request.encode_to_vec(),
        wait,
        &by,
    );
    let answered = tokio::runtime::Handle::current().block_on(asked);
    let (_, reply) = answered.map_err(|failed| match failed {
        meridian_bus::BusError::HandlerFailed { detail, .. } => detail,
        other => other.to_string(),
    })?;
    let reply = meridian_domain::v1::MoveAccountReply::decode(&reply[..]).unwrap();
    Ok(reply.moved.unwrap())
}

/// A late request of the book's own for a move finished long since reaches
/// an account that has moved on: refused FAILED_PRECONDITION, nothing
/// recorded, the account open where it is. One for a move that stands opened
/// is answered as it opened (CTO batch 1226f, point 1).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_late_request_of_the_books_own_never_closes_an_account_that_has_moved_on() {
    let h = blocking(two_databases);
    let (home, away) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-LATE", &home, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let entries = || h.zero.1.journal(&account).unwrap().len();
        let moved = |first: &str, to: &str| {
            let at = |owner: &str| moved_at(&h, owner, &account, to);
            on_any(MOVE_ACCOUNT, (&account, true), first, at).1.unwrap()
        };
        let opened = moved("g0", &away);
        let before = entries();
        let again = asked_by_the_book(&h, 1, &account, &away).expect("answered as it opened");
        assert_eq!(again.opening_sequence, opened.opening_sequence);
        assert_eq!(entries(), before, "opened once");
        moved("g1", &home);
        let before = entries();
        let refused = asked_by_the_book(&h, 0, &account, &away).unwrap_err();
        let status = meridian_bus::read_refusal_status(&refused).map(|(status, _, _)| status);
        assert_eq!(
            status,
            Some(meridian_bus::RefusalStatus::FailedPrecondition),
            "{refused}"
        );
        assert_eq!(entries(), before, "nothing recorded: {refused}");
        assert!(placing::opened_in(&h, &account, &home), "open where it is");
    });
    blocking(move || drop(h));
}
