//! Parity: the sidecar's hand code against the contract's generated tables
//! (G7c, pass 1 of the contract registry).
//!
//! typed.rs's load arm and the sidecar's constants keep deciding; these
//! tests hold each against what `crate::refusals` and
//! `meridian_bus::constants` give, at the one commit where both are present.

use meridian_bus::BusError;
use meridian_pb::v1::{Refusal, RefusalReason};
use prost::Message;

/// How long a refusal `typed.rs` answers a component's refusal with says to
/// wait, from its metadata: none where it carries no retry-after.
fn retry_after(detail: String) -> Option<u32> {
    let status = crate::typed::refused(BusError::HandlerFailed {
        topic: "platform.lake.command.record-prices".into(),
        detail,
    });
    // A shard-fenced refusal also tells the process it is fenced.
    crate::shards::clear_fenced();
    let carried = status.metadata().get_bin(crate::REFUSAL_METADATA)?;
    let refusal = Refusal::decode(carried.to_bytes().ok()?.as_ref()).ok()?;
    (refusal.retry_after_seconds > 0).then_some(refusal.retry_after_seconds)
}

/// Refusal retry-after (spec 6.2, unit (reason, retry-after)): for every
/// value of the enum, a component's refusal carrying a retry-after answers
/// the plugin with it exactly where the generated table says its store sets
/// one -- typed.rs's load arm, OVERLOADED and RATE_LIMITED -- and with none
/// for every other reason, whose arms drop it.
#[test]
fn the_load_arm_carries_a_retry_after_where_the_contract_says_the_store_sets_one() {
    let mut differ = Vec::new();
    let mut set = Vec::new();
    for number in 0..=i32::from(u8::MAX) {
        let Ok(reason) = RefusalReason::try_from(number) else {
            continue;
        };
        let carried = retry_after(meridian_bus::refusal_retrying(number, 7, "refused"));
        let generated = crate::refusals::retry_after_set_by_store(reason);
        if generated {
            set.push(reason);
        }
        if (carried == Some(7)) != generated || carried.is_some_and(|seconds| seconds != 7) {
            differ.push((reason, carried, generated));
        }
    }
    assert_eq!(
        differ,
        Vec::new(),
        "retry-afters the load arm and the contract disagree on"
    );
    assert_eq!(set, [RefusalReason::Overloaded, RefusalReason::RateLimited]);
}

/// Constants (spec 6.2): the sidecar's hand constants are the values the
/// contract's constants give.
#[test]
fn the_sidecars_hand_constants_are_the_contracts() {
    use meridian_bus::constants;

    assert_eq!(crate::CONTRACT_CURRENT, constants::CONTRACT_CURRENT);
    assert_eq!(crate::CONTRACT_FLOOR, constants::CONTRACT_FLOOR);
    assert_eq!(
        crate::service_account::ANSWERED_WITHIN,
        constants::SERVICE_ACCOUNT_ANSWERED_WITHIN
    );
}
