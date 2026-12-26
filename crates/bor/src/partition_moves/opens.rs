//! A partition switched to another writer group (M2 4.2 step 5; DL
//! 2026-12-20, ruling A) is opened from the ownership record by that
//! group's own writer: its follower, or the first act or read of it.

use std::sync::Arc;

use super::MOVE_PARTITION;
use crate::postgres::PostgresStore;
use crate::store::{Store, StoreError, CONTROL_PARTITION};

/// A writer group's follower: the partitions' owners read again from now
/// on into `stores`, one member's, and each partition the record gives this
/// group and it has not opened, opened from the record
/// ([`PostgresStore::opens_owned`]) -- so one nobody has written opens for a
/// reader asked for it, which cannot open it, within the hold it waits
/// ([`meridian_changes::moves::follow_every`]). Each database's opens on
/// their own: one that does not answer holds up its own alone.
pub async fn follow_owners(stores: Vec<Arc<PostgresStore>>) {
    let every = meridian_changes::moves::follow_every(meridian_changes::moves::hold());
    let mut opening: Vec<Option<tokio::task::JoinHandle<()>>> =
        stores.iter().map(|_| None).collect();
    loop {
        meridian_clock::wait(every).await;
        let reading = stores.clone();
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(failed) = PostgresStore::read_owners_from(&reading) {
                tracing::debug!(%failed, "the writer groups were not read again");
            }
        })
        .await;
        for (store, last) in stores.iter().zip(&mut opening) {
            if last.as_ref().is_none_or(|last| last.is_finished()) {
                let store = Arc::clone(store);
                *last = Some(tokio::task::spawn_blocking(move || store.opens_owned()));
            }
        }
    }
}

/// Answer a partition's move asked of a writer group's member that does not
/// run the moves: "not the owner" with the facts, as every other command at
/// the wrong group (M5 5.3). The control partition's group runs each, and
/// the asker follows the answer there.
pub fn refuse_moves(bus: &Arc<meridian_bus::Bus>, store: Arc<PostgresStore>) {
    bus.serve(MOVE_PARTITION, move |_| {
        let refused = store.answers_as_routed(CONTROL_PARTITION);
        let refused = refused.err().unwrap_or(StoreError::NotOwned {
            group: 0,
            partition: CONTROL_PARTITION.to_string(),
        });
        Err(refused.on_the_bus())
    });
}
