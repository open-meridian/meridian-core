//! The launcher's turns (decisions-log 2026-12-06, "The late-create race:
//! CONSENSUS as amended"). A create and a remove, of any instance, each
//! hold `launching` while they look and act: a remove asked after a create
//! waits for a create already holding it, or already waiting for it
//! (tokio's Mutex grants it in the order asked), and removes what that
//! create made. Neither acts for a caller that has stopped waiting (the
//! rule of 2026-11-10, "a request whose caller has stopped waiting is
//! dropped", carried past admission): its deadline is the request's own,
//! counted from its receipt (`read_after::deadline`). So a create admitted
//! in time and slow to its Deployment -- behind another create at the lock,
//! or its own storage -- makes nothing once the conductor has given up on
//! it, and the conductor's remove that follows finds all there is.

use std::time::Instant;

use super::{shards_account_of, stop_launched, Kind, Objects, Workloads};

/// Refused where the caller of the request this thread answers has stopped
/// waiting for it: nothing is `act` for a caller that hears no answer.
pub fn still_waited_for(instance: &str, act: &str) -> Result<(), String> {
    match meridian_bus::read_after::deadline() {
        Some(deadline) if Instant::now() >= deadline => Err(format!(
            "{instance} was not {act}: its caller stopped waiting first, so nothing was done"
        )),
        _ => Ok(()),
    }
}

/// A create's Deployment, made last and under `launching` (its caller holds
/// it): refused, and nothing made, once its caller has stopped waiting.
pub fn make_if_waited_for<T>(
    instance: &str,
    make: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    still_waited_for(instance, "made")?;
    make()
}

/// A create, in its turn (`Launcher::create` in `launcher-bin/src/main.rs`):
/// `launching` held while it is `prepare`d -- its look for a workload, its
/// account and Leases, its storage claim and copy -- and its Deployment
/// `make`, made last ([`make_if_waited_for`]). Refused as its turn comes
/// where its caller stopped waiting while it waited for it, so nothing of
/// it is made (review finding 4). On a handler's blocking thread, as every
/// ask of the cluster there.
pub fn create_in_turn<P, T>(
    launching: &tokio::sync::Mutex<()>,
    instance: &str,
    prepare: impl FnOnce() -> Result<P, String>,
    make: impl FnOnce(P) -> Result<T, String>,
) -> Result<T, String> {
    let _launching = launching.blocking_lock();
    still_waited_for(instance, "made")?;
    let prepared = prepare()?;
    make_if_waited_for(instance, || make(prepared))
}

/// What a remove found in its turn.
pub struct Removed {
    /// The instance's own account, where it runs as several pods and the
    /// account is there (item 31).
    pub account: Option<String>,
    /// The Deployments deleted.
    pub gone: Vec<String>,
}

/// A remove, in its turn: `launching` held around its look for the
/// instance's account and its Deployments' deletion; refused, and nothing
/// removed, once its caller has stopped waiting.
pub async fn remove_in_turn<K: Objects + Workloads>(
    kube: &K,
    launching: &tokio::sync::Mutex<()>,
    shards: Option<&str>,
    instance: &str,
) -> Result<Removed, String> {
    let _launching = launching.lock().await;
    still_waited_for(instance, "removed")?;
    let account = match shards_account_of(shards, instance) {
        Some(account) => kube
            .get(Kind::ServiceAccount, &account)
            .await?
            .map(|_| account),
        None => None,
    };
    let gone = stop_launched(kube, instance).await?;
    Ok(Removed { account, gone })
}
