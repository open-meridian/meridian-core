//! The second pair of eyes at the book (M8 section 8; v32.10's "maker ≠
//! checker"): with the firm's gate on for an act, one naming no preparer is
//! refused `SECOND_PAIR_REQUIRED`, one made by its own preparer
//! `MAKER_IS_CHECKER` (8.2 rule 1), and an approval or an override by the
//! order version's maker, or by whoever required the approval,
//! `MAKER_IS_CHECKER` too (rule 2); nothing is recorded for a refusal (rule
//! 4), and each gated entry records its preparer and `prepared_call_id`
//! (rule 3). T22, T23's book half, T24's PR half.
//!
//! The gate and the preparer reach the book only from the dashboard's
//! verified act assertion (8.1), which v32 item 8 builds: until then the
//! context reads the gate off, so these tests set both on the context
//! directly and send the command through the book's own command path.

use super::*;

use crate::store::StoreError;

const PREPARED: &str = "PC-01JAD3R5N8M00000000000001";

fn by(subject: &str) -> Actor {
    Actor {
        kind: Some(actor::Kind::Person(PersonActor {
            subject: subject.into(),
            ..Default::default()
        })),
    }
}

/// An approval decision on `order_id`.
fn decision(order_id: &str, decision: ApprovalDecision, key: &str) -> DecideApprovalRequest {
    DecideApprovalRequest {
        order_id: order_id.into(),
        decision: decision as i32,
        reason: "within the desk's limit".into(),
        idempotency_key: key.into(),
    }
}

/// How a gated act is sent: by `actor`, with the firm's gate as `gate`
/// says and `preparer` as the act assertion would name it.
struct Gated<'a> {
    actor: &'a str,
    gate: bool,
    preparer: Option<&'a str>,
}

/// `request` decided through the book's command path, as `gated` says.
fn approve(
    w: &Wired,
    gated: &Gated<'_>,
    request: &DecideApprovalRequest,
) -> Result<(), StoreError> {
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            message_id: format!("msg-{}", request.idempotency_key),
            publisher_instance_id: ME.into(),
            acting_for_subject: gated.actor.into(),
            // A sidecar stamps the prepared change's ID whatever the
            // assertion says of its preparer.
            prepared_call_id: PREPARED.into(),
            account_scope: vec![ACC.into()],
            account_scope_applies: true,
            ..Default::default()
        }),
        payload: request.encode_to_vec(),
        ..Default::default()
    };
    let mut ctx = crate::service::context_of(&envelope, w.clock.as_ref());
    ctx.second_pair = gated.gate;
    ctx.preparer = gated.preparer.map(by);
    crate::service::command_store(
        &w.bus,
        w.store.as_ref(),
        &envelope,
        ctx,
        ACC,
        &request.idempotency_key,
        "meridian.v1.OrderReply",
        &|book, head, ctx| {
            let made = crate::order_decide::decide_approval(book, head, ctx, request)?;
            Ok((made, Vec::new()))
        },
    )
    .map(|_| ())
}

fn reason(refused: Result<(), StoreError>) -> Option<RefusalReason> {
    match refused {
        Err(StoreError::Refused { reason, .. }) => Some(reason),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn entries(w: &Wired) -> Vec<crate::journal::Entry> {
    w.store.journal(ACC).unwrap()
}

/// An order PM proposed, held for approval that `requirer` required, on an
/// account that waits for no compliance check.
async fn awaiting_approval(w: &Wired, requirer: &'static str) -> Order {
    let order = propose(w, &buy("10")).await.unwrap();
    order_command(
        w,
        DECIDE_APPROVAL,
        "meridian.v1.DecideApprovalRequest",
        &decision(&order.order_id, ApprovalDecision::Require, ""),
        &person(requirer),
    )
    .await
    .unwrap();
    order
}

/// An order PM proposed, blocked by a check, on an account that waits for
/// no compliance check.
async fn blocked(w: &Wired) -> Order {
    let order = propose(w, &buy("10")).await.unwrap();
    order_command(
        w,
        RECORD_CHECK,
        "meridian.v1.RecordCheckRequest",
        &RecordCheckRequest {
            order_id: order.order_id.clone(),
            verdict: CheckVerdict::Block as i32,
            ..Default::default()
        },
        &person(ADMIN),
    )
    .await
    .unwrap();
    order
}

// ── T22: maker is not checker, on approvals (8.2 rule 2; 8.3) ───────────────

#[tokio::test(flavor = "multi_thread")]
async fn t22_with_the_gate_on_an_approval_follows_8_3s_rows() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = awaiting_approval(&w, ADMIN).await;
    let before = entries(&w).len();
    // Row 3a: P, the order's maker, makes it from their own prepared change.
    let own = Gated {
        actor: PM,
        gate: true,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-3a");
    assert_eq!(
        reason(approve(&w, &own, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
    // P makes it from Q's: P made the order version.
    let maker = Gated {
        actor: PM,
        gate: true,
        preparer: Some(TRADER),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-maker");
    assert_eq!(
        reason(approve(&w, &maker, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
    // Row 3b: Q prepares it and Q makes it.
    let self_prepared = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(TRADER),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-3b");
    assert_eq!(
        reason(approve(&w, &self_prepared, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
    // Row 3c: Q approves directly, no prepared change.
    let direct = Gated {
        actor: TRADER,
        gate: true,
        preparer: None,
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-3c");
    assert_eq!(
        reason(approve(&w, &direct, &request)),
        Some(RefusalReason::SecondPairRequired)
    );
    // Nothing recorded for any refusal (rule 4).
    assert_eq!(entries(&w).len(), before);
    // Row 3: P prepared it, Q makes it: recorded.
    let other = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-3");
    approve(&w, &other, &request).unwrap();
    assert_eq!(entries(&w).len(), before + 1);
    assert!(!holds(
        &order_now(&w, &order.order_id),
        OrderCondition::ApprovalRequired
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_with_the_gate_on_whoever_required_the_approval_does_not_approve() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = awaiting_approval(&w, ADMIN).await;
    let requirer = Gated {
        actor: ADMIN,
        gate: true,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-req");
    assert_eq!(
        reason(approve(&w, &requirer, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_with_the_gate_on_the_requester_of_the_versions_change_does_not_approve() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = awaiting_approval(&w, ADMIN).await;
    // TRADER's amendment makes the version being approved.
    order_command(
        &w,
        REQUEST_ORDER_CHANGE,
        "meridian.v1.RequestOrderChangeRequest",
        &RequestOrderChangeRequest {
            order_id: order.order_id.clone(),
            change: Some(OrderChange {
                kind: OrderChangeKind::Amend as i32,
                limit_price: usd("101"),
                ..Default::default()
            }),
            reason: "a tighter limit".into(),
            ..Default::default()
        },
        &person(TRADER),
    )
    .await
    .unwrap();
    let changer = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-chg");
    assert_eq!(
        reason(approve(&w, &changer, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
    // Someone who neither made the version nor required it approves.
    let checker = Gated {
        actor: "local|checker",
        gate: true,
        preparer: Some(TRADER),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-ok");
    approve(&w, &checker, &request).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_with_the_gate_on_a_self_override_is_refused_and_another_persons_recorded() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = blocked(&w).await;
    let own = Gated {
        actor: PM,
        gate: true,
        preparer: Some(TRADER),
    };
    let request = decision(&order.order_id, ApprovalDecision::Override, "t22-ovr-own");
    assert_eq!(
        reason(approve(&w, &own, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
    let other = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Override, "t22-ovr-other");
    approve(&w, &other, &request).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn t22_with_the_gate_off_a_self_approval_and_a_self_override_are_recorded() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = awaiting_approval(&w, PM).await;
    let off = Gated {
        actor: PM,
        gate: false,
        preparer: None,
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t22-off");
    approve(&w, &off, &request).unwrap();
    let blocked = blocked(&w).await;
    let request = decision(&blocked.order_id, ApprovalDecision::Override, "t22-off-ovr");
    approve(&w, &off, &request).unwrap();
}

// ── T23's book half: any gated act (8.2 rule 1) ─────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn t23_a_gated_act_naming_no_preparer_or_made_by_it_is_refused_and_records_nothing() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = propose(&w, &buy("10")).await.unwrap();
    let before = entries(&w).len();
    // Requiring approval is no approval: rule 2 does not reach it, rule 1
    // does. The stamped prepared change's ID names no preparer.
    let request = decision(&order.order_id, ApprovalDecision::Require, "t23-none");
    let none = Gated {
        actor: TRADER,
        gate: true,
        preparer: None,
    };
    assert_eq!(
        reason(approve(&w, &none, &request)),
        Some(RefusalReason::SecondPairRequired)
    );
    let request = decision(&order.order_id, ApprovalDecision::Require, "t23-own");
    let own = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(TRADER),
    };
    assert_eq!(
        reason(approve(&w, &own, &request)),
        Some(RefusalReason::MakerIsChecker)
    );
    assert_eq!(entries(&w).len(), before);
    // A person's make from another's prepared change is recorded as theirs
    // (rule 4).
    let request = decision(&order.order_id, ApprovalDecision::Require, "t23-other");
    let other = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(ADMIN),
    };
    approve(&w, &other, &request).unwrap();
    let recorded = entries(&w).pop().unwrap();
    assert_eq!(recorded.meta.actor, Some(actor_with_prepared(TRADER)));
}

#[tokio::test(flavor = "multi_thread")]
async fn t23_the_gate_reads_off_from_an_envelope_until_the_act_assertion_is_verified() {
    // Whatever the request or a stamp carries, the context takes neither
    // the gate nor the preparer from it (8.1: only from the verified act
    // assertion).
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            acting_for_subject: TRADER.into(),
            prepared_call_id: PREPARED.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let clock = meridian_clock::ManualClock::at(NOW);
    let ctx = crate::service::context_of(&envelope, &clock);
    assert!(!ctx.second_pair);
    assert_eq!(ctx.preparer, None);
}

// ── T24's PR half: the record (8.2 rule 3) ──────────────────────────────────

fn actor_with_prepared(subject: &str) -> Actor {
    Actor {
        kind: Some(actor::Kind::Person(PersonActor {
            subject: subject.into(),
            prepared_call_id: PREPARED.into(),
            ..Default::default()
        })),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn t24_a_gated_entry_records_its_preparer_and_prepared_change() {
    let w = wired();
    waits(&w, ACC, false).await;
    let order = awaiting_approval(&w, ADMIN).await;
    let other = Gated {
        actor: TRADER,
        gate: true,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t24-on");
    approve(&w, &other, &request).unwrap();
    let recorded = entries(&w).pop().unwrap();
    assert_eq!(recorded.meta.preparer, Some(by(PM)));
    assert_eq!(recorded.meta.actor, Some(actor_with_prepared(TRADER)));
    // With the gate off, nothing is recorded as its preparer.
    let order = awaiting_approval(&w, ADMIN).await;
    let off = Gated {
        actor: TRADER,
        gate: false,
        preparer: Some(PM),
    };
    let request = decision(&order.order_id, ApprovalDecision::Approve, "t24-off");
    approve(&w, &off, &request).unwrap();
    assert_eq!(entries(&w).pop().unwrap().meta.preparer, None);
}
