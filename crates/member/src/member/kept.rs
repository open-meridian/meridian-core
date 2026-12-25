//! A leased writer's three loops, from when it writes until it steps down
//! ([`super::Holding::keep`]): its renewals, its look at its store's head
//! epoch, and, for a store's writer, its look at what the broker refuses
//! it (`refused.rs`). Over any Leases, so a test drives the loops a writer
//! runs and not one of them alone.

use std::sync::Arc;

use meridian_bus::Bus;

use super::{refused, renew_while_writing, watch_the_epoch, Asked, ServingOn};
use crate::lease::{Elector, Leases};

/// Keep `elector`'s lease as `component`'s writer, stepping down with
/// `down`. `refused_by` is the bus and the change log's domain of a
/// store's writer, whose standby's ask is its gate (M2 4.1.2): none for a
/// writer whose standby asks nobody. `renewing` says its renewals run
/// already, begun at its take (`taking.rs`; M2 4.1 step 1): none is begun
/// beside them.
pub(crate) fn leased<L, M, E, D>(
    elector: Arc<tokio::sync::Mutex<Elector<L>>>,
    renewing: bool,
    refused_by: Option<(Arc<Bus>, &'static str)>,
    (component, serving_on): (&'static str, ServingOn),
    mine: M,
    epoch_now: Arc<E>,
    down: D,
) where
    L: Leases + 'static,
    M: Fn() -> u64 + Send + Sync + 'static,
    E: Fn() -> Result<u64, String> + Send + Sync + 'static,
    D: Fn(&'static str, &str) + Send + Sync + 'static,
{
    let down = Arc::new(down);
    if let Some((bus, domain)) = refused_by {
        let downing = Arc::clone(&down);
        tokio::spawn(refused::while_writing(
            Asked::asking(&bus, domain),
            Arc::clone(&elector),
            (component, serving_on.clone()),
            move |component, why| downing(component, why),
        ));
    }
    let downing = Arc::clone(&down);
    tokio::spawn(watch_the_epoch(
        Arc::clone(&elector),
        component,
        serving_on.clone(),
        mine,
        epoch_now,
        move |component, why| downing(component, why),
    ));
    if renewing {
        return;
    }
    tokio::spawn(renew_while_writing(
        elector,
        component,
        serving_on,
        move |component, why| down(component, why),
    ));
}
