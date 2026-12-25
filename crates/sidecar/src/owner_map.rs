//! The owner map a plugin's sidecar holds (M5 5.1): of the stores its
//! instance's roles send a routed request to, asked of the conductor on a
//! timer for as long as the sidecar serves.
//!
//! What the plugin may see of it changes with the datasets it reads or
//! writes and with the accounts it reads. An entry it could not see before is
//! older than the position it holds, so a change is told to the reader,
//! which reads the map whole.

use std::collections::BTreeSet;
use std::sync::Arc;

use meridian_bus::routing::{OwnerMap, OwnerMapReader};
use meridian_domain::v1::EntitlementsChangedEvent;
use prost::Message as _;

use crate::lake::ENTITLEMENTS_CHANGED;
use crate::service::Sidecar;

/// The reader of the map of `sidecar`'s plugin, reading from now on. Inside a
/// runtime, whose end ends the reading. It holds the sidecar's bus, so one
/// that routes by it is never freed: the runtime's end closes its connection,
/// and a serving's bus and map stay in memory until the process ends.
pub fn follow(sidecar: &Arc<Sidecar>) -> Arc<OwnerMapReader> {
    let needs: Vec<String> = meridian_grants::role_stores(&sidecar.identity.roles)
        .into_iter()
        .map(String::from)
        .collect();
    let bus = Arc::clone(&sidecar.bus);
    let map = Arc::new(OwnerMap::new());
    let kept = Arc::new(OwnerMapReader::new(
        bus,
        map,
        Box::new(move || needs.clone()),
    ));
    let reader = Arc::clone(&kept);
    let mut entitled = sidecar.bus.subscribe_every(ENTITLEMENTS_CHANGED);
    let mut configured = sidecar.configuration.changes();
    let instance = sidecar.identity.instance_id.clone();
    tokio::spawn(async move {
        let hearing = async {
            let mut held = None;
            loop {
                tokio::select! {
                    Some(delivery) = entitled.recv() => {
                        let payload = &delivery.envelope.payload[..];
                        // One that does not read is said where the lake's
                        // reads hear it.
                        let Ok(event) = EntitlementsChangedEvent::decode(payload) else {
                            continue;
                        };
                        let mine = Some(datasets(&event, &instance));
                        if mine != held {
                            held = mine;
                            reader.scope_changed();
                        }
                    }
                    Ok(()) = configured.changed() => reader.scope_changed(),
                    else => return,
                }
            }
        };
        tokio::join!(reader.follow(), hearing);
    });
    kept
}

/// The datasets `instance` sees owners of: those it is entitled to, and
/// those it serves.
fn datasets(event: &EntitlementsChangedEvent, instance: &str) -> BTreeSet<String> {
    let serves = event
        .datasets
        .iter()
        .filter(|held| held.instance_id == instance)
        .map(|held| held.dataset.clone());
    meridian_domain::lake::entitled_fields(event, instance)
        .into_keys()
        .chain(serves)
        .collect()
}

#[cfg(test)]
mod tests;
