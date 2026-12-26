//! A venue's fact that is not its placement's to report, met by a member
//! that does not write the placement's account (M5 5.4). It is kept in the
//! book of no account, whose partition may be this member's.

use crate::decide::Context;
use crate::service::Deciding;
use crate::store::{actor_key, Store, StoreError};

/// `refused` as it is, but where it says `account_id` is another writer
/// group's and `decide` keeps the fact unplaced, [`StoreError::Unplace`]:
/// what its owner would answer. Its asker follows one ownership refusal, so
/// sent to that owner first the fact would be refused by one group or the
/// other each time it was sent, and kept nowhere.
///
/// The account's book is read where it is written, and decides nothing
/// else: a fact its book holds already under `key`, by this sender, is its
/// owner's to answer, and so is one whose book is not read.
pub(crate) fn judged_here(
    store: &dyn Store,
    ctx: &Context,
    account_id: &str,
    key: &str,
    decide: &Deciding<'_>,
    refused: StoreError,
) -> StoreError {
    if !matches!(refused, StoreError::NotOwned { .. }) {
        return refused;
    }
    let sender = actor_key(&ctx.actor());
    let unplaced = meridian_bus::routing::asked::within_own(|| {
        let book = store.book(account_id).ok()?;
        // Of no sequence: nothing decided here is written there.
        let Err(unplaced @ StoreError::Unplace { .. }) = decide(&book, 0, ctx) else {
            return None;
        };
        let held = !key.is_empty()
            && store.journal(account_id).ok()?.iter().any(|entry| {
                let by = entry.meta.actor.as_ref().map(actor_key);
                entry.idempotency_key == key && by.as_ref() == Some(&sender)
            });
        (!held).then_some(unplaced)
    });
    match unplaced {
        Some(unplaced) => {
            // Not handed on to the account's owner: it is kept here, or the
            // book of no account names its own.
            meridian_bus::owners::answered_here();
            unplaced
        }
        None => refused,
    }
}
