//! What a refusal of the bus's own is to the terminal.

use super::*;

/// v32 item 15: an act refused unserved, its caller's deadline passed, is 503
/// as it was before it carried a reason: nothing of the deployment's stands
/// in its way, so never the 409 of a check that stopped it.
#[test]
fn an_act_refused_as_past_its_deadline_is_503() {
    let late = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
    let detail = meridian_bus::refusal(late, "refused at admission");
    assert_eq!(
        registry_refused(&detail).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        store_refused(detail).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}
