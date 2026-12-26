//! What a booking or an order act reads before its account's lock, for
//! what the lock's decision needs of another book or another store: the
//! order's instrument's record, and the control partition's settings. A
//! read not answered is never "no record" or a setting's default: the act
//! is refused to be sent again, nothing recorded (M2 section 5 rule 8; the
//! review of PR 257, finding 1).

use meridian_bus::Bus;

use crate::decide::Context;
use crate::service::{latest_factor, references, settlement_month, FactorRead};
use crate::store::{Store, StoreError, CONTROL_ACCOUNT};

/// What the instrument store says of the order's instrument, and of each of
/// `execution_ids`', the ones the lock's booking grosses, read before the
/// lock: a series' multiplier (559) and from contract v29 a debt
/// record's, whose fills are priced per 100 of face (986, 987), so a
/// booking's executions gross as their fills did.
///
/// A book or a record not read is never "none", which would gross a
/// series' fill at one: the command is refused to be sent again (M2
/// section 5 rule 8; review-pr257 finding 1's sweep).
pub(crate) fn order_records(
    bus: &Bus,
    store: &dyn Store,
    account: &str,
    order_id: &str,
    execution_ids: &[String],
    ctx: &mut Context,
) -> Result<(), String> {
    let book = store.book(account).map_err(|failed| failed.on_the_bus())?;
    let Some(held) = book.ledger.orders.get(order_id) else {
        return Ok(());
    };
    let mut named: Vec<String> = vec![held.order.instrument_id.clone()];
    named.extend(held.order.legs.iter().map(|leg| leg.instrument_id.clone()));
    // Each execution booked is grossed by its own instrument's record, as
    // it stands: a child's fill, or one accepted by another ID, or what
    // corrected one onto another order, is of a record no order here names.
    named.extend(
        execution_ids
            .iter()
            .filter_map(|id| crate::booking::as_it_stands(&book, id))
            .map(|execution| execution.instrument_id.clone()),
    );
    named.retain(|id| !id.is_empty());
    named.sort();
    named.dedup();
    let found = references(bus, &named, ctx.received_at_ns);
    ctx.records.extend(found.records);
    ctx.reference_unavailable |= found.unavailable;
    ctx.references_answered()
        .map_err(|failed| failed.on_the_bus())
}

/// The factor of each pool's or tranche's fill an accept names that holds
/// none, read before the lock as its report reads it (W11.11): the report
/// took none where the instrument store or the lake did not answer it, or
/// no row was published yet. The lock refuses to price one still without.
pub(crate) fn factors_to_accept(
    bus: &Bus,
    store: &dyn Store,
    account: &str,
    execution_ids: &[String],
    ctx: &mut Context,
) -> Result<(), String> {
    let book = store.book(account).map_err(|failed| failed.on_the_bus())?;
    for id in execution_ids {
        let Some(held) = book.ledger.executions.get(id) else {
            continue;
        };
        let execution = &held.execution;
        let pooled = ctx.is_pooled(&execution.instrument_id);
        if held.factor().is_some() || !pooled.map_err(|failed| failed.on_the_bus())? {
            continue;
        }
        let month = settlement_month(&[
            &execution.settlement_date,
            &execution.computed_settlement_date,
            &execution.trade_date,
        ]);
        match month.map(|month| latest_factor(bus, &execution.instrument_id, &month)) {
            Some(FactorRead::Taken(factor, row)) => {
                ctx.accepted_factors.insert(id.clone(), (factor, row));
            }
            Some(FactorRead::Unavailable) => {
                ctx.factors_unavailable = true;
                // The accept prices its fills in the order it names them and
                // is refused at this one, to be sent again, whatever the
                // later ones' factors are: they are not asked for.
                if crate::orders::moves_position(execution) {
                    break;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The escape hatch's setting in force (W11.36), read from the control
/// partition: `None` before anything stated it, which reads as on. A read
/// not answered is never that: an admin's "off" is not read as on.
pub fn local_record_orders(store: &dyn Store) -> crate::store::Result<Option<bool>> {
    Ok(control_book(store)?.ledger.local_record_orders)
}

/// The control partition's book, for a setting read before the lock. Not
/// read, the act is refused to be asked again, as the kill gate refuses
/// (REFUSAL_REASON_DATABASE_UNAVAILABLE; M8 7.2), never decided by the
/// setting's default (M2 section 5 rule 8).
fn control_book(store: &dyn Store) -> crate::store::Result<crate::book::Book> {
    store.book(CONTROL_ACCOUNT).map_err(|failed| {
        StoreError::refused(
            meridian_pb::v1::RefusalReason::DatabaseUnavailable,
            format!(
                "the deployment's settings in force could not be read ({failed}); nothing was \
                 recorded; ask again"
            ),
        )
    })
}

/// The agents' guard as the control partition states it (contract v26,
/// W11.38): `None` before anything stated it, which reads as on.
pub fn agent_orders_demo_only(store: &dyn Store) -> crate::store::Result<Option<bool>> {
    Ok(control_book(store)?.ledger.agent_orders_demo_only)
}
