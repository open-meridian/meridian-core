//! What a committed booking or correction owes other accounts, worked out
//! once its act has committed: a failure here is never the act's answer.

use crate::book::Book;
use crate::booking::{self, ChildMove};
use crate::booking_service::{block_members, member_views};
use crate::decide::Context;
use crate::store::Store;

/// The child entries a correction of `booking_id` in `account` owes, `after`
/// its book as committed: none where it is cancelled. A block's members are
/// read from their own accounts.
pub(crate) fn corrected_moves(
    store: &dyn Store,
    account: &str,
    after: &Book,
    booking_id: &str,
    decided: &Context,
) -> Result<Vec<ChildMove>, String> {
    let Some(held) = after
        .ledger
        .bookings
        .get(booking_id)
        .filter(|held| held.state != meridian_domain::v1::BookingState::Cancelled)
    else {
        return Ok(Vec::new());
    };
    let members = block_members(store, account, &held.booking.order_id)?;
    let ctx = Context {
        members: member_views(store, &members).map_err(|failed| failed.to_string())?,
        ..decided.clone()
    };
    booking::child_moves(after, booking_id, &ctx).map_err(|failed| failed.to_string())
}

/// No child entries now, where a committed act's could not be worked out:
/// warned of, and the sweep makes them.
pub(crate) fn left_to_the_sweep(failed: impl std::fmt::Display) -> Vec<ChildMove> {
    tracing::warn!(%failed, "a committed booking's child entries could not be worked out; the sweep makes them");
    Vec::new()
}
