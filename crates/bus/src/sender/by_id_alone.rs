//! The commands that name their record by its ID alone, whose account their
//! sidecar cannot check, held to the write scope it stamps on them (W4.9;
//! M5 3.5).

use super::asked::account_scope;
use crate::{refusal_with_status, MessageMeta, RefusalStatus};

/// The commands that name a record by its ID alone -- an order, a placement,
/// a change request or a locate -- and no account (contract v22; W4.9, W11;
/// the order-path plan's protos, point 8, ruled 2026-10-12): admitted on the
/// role's grant and stamped with the sending instance's write scope, narrowed
/// to the person's write access where it acts for one, which the book checks
/// the record's account against ([`scoped`]). The sidecar's generated
/// operations hand these no account; a test there holds this list to them.
pub const BY_ID_ALONE: [&str; 25] = [
    "meridian.v1.RequestOrderChangeRequest",
    "meridian.v1.RecordCheckRequest",
    "meridian.v1.DecideApprovalRequest",
    "meridian.v1.ReleaseOrderRequest",
    "meridian.v1.SetWorkingConditionRequest",
    "meridian.v1.CreatePlacementRequest",
    "meridian.v1.RequestPlacementChangeRequest",
    "meridian.v1.ReportPlacementRequest",
    "meridian.v1.ReportChargeRequest",
    "meridian.v1.AcknowledgeOrderConditionRequest",
    "meridian.v1.RecordLocateUseRequest",
    // Contract v23 (W11.23, W11.24): executions named by their IDs alone.
    "meridian.v1.AcceptExecutionRequest",
    "meridian.v1.DontKnowExecutionRequest",
    // Contract v24 (W11.26 to W11.34): an order's instruction and its
    // booking named by the order, a booking by its ID, a give-up's answer by
    // its execution, a sleeve cross by the account its record names, and an
    // alert by its ID.
    "meridian.v1.SetAllocationInstructionRequest",
    "meridian.v1.BookOrderRequest",
    "meridian.v1.HandOffBookingRequest",
    "meridian.v1.CorrectBookingRequest",
    "meridian.v1.ReportGiveUpRequest",
    "meridian.v1.RecordSleeveCrossRequest",
    "meridian.v1.AcknowledgeAlertRequest",
    // Contract v27 (W11.40, W11.41): an RFQ placement's quote and its pick,
    // named by the placement.
    "meridian.v1.ReportPlacementQuoteRequest",
    "meridian.v1.PickPlacementQuoteRequest",
    // Contract v28 (W9.16 to W9.18): a lifecycle event names its account
    // inside the event, each event's held to the scope; a release names
    // the proposed event by its ID.
    "meridian.v1.RecordLifecycleEventRequest",
    "meridian.v1.ProposeLifecycleEventsRequest",
    "meridian.v1.ReleaseLifecycleEventRequest",
];

/// Whether a command of `payload_type` says which accounts it may write,
/// `meta` its envelope's: one of [`BY_ID_ALONE`] a plugin sent, or nobody,
/// with no scope applying is refused, naming the field. A sidecar always
/// stamps it, an empty one too; a component's own needs none.
///
/// Asked before anything of the command is looked up or recorded.
pub fn scoped(meta: Option<&MessageMeta>, payload_type: &str) -> Result<(), String> {
    let applies = meta.is_some_and(|meta| meta.account_scope_applies);
    // A component's own request that says none is held to none.
    if applies || !BY_ID_ALONE.contains(&payload_type) || account_scope(meta).is_none() {
        return Ok(());
    }
    Err(refusal_with_status(
        RefusalStatus::PermissionDenied,
        &["account_scope_applies".to_string()],
        "account_scope_applies: a plugin's command naming its record by ID alone says the \
         accounts it may write, as its sidecar does, and this one says no scope applies",
    ))
}
