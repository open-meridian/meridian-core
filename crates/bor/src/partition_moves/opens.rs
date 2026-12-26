//! The handed-on open (M2 4.2 step 5; DL 2026-12-20, ruling A): the mover
//! hands a partition its move switched to another writer group to that
//! group's member, whose writer opens it from the ownership record.

use std::sync::Arc;

use meridian_domain::v1::{MoveBookPartitionReply, MoveBookPartitionRequest};
use prost::Message;

use super::{HandOpen, MOVE_PARTITION};
use crate::postgres::PostgresStore;
use crate::store::{Store, StoreError, CONTROL_PARTITION};

/// The mover's hand-on of a partition's open over `bus` ([`Mover::
/// handing_opens`]): a [`MOVE_PARTITION`] naming the partition and the
/// group the record names for it, handed to that group's member on the
/// book's internal topic, which opens it from the record
/// ([`serve_opens`]). Made where the member's runtime is current, and
/// called from the mover's own threads.
pub fn opens_handed_on(bus: Arc<meridian_bus::Bus>) -> Arc<HandOpen> {
    let runtime = tokio::runtime::Handle::try_current().ok();
    Arc::new(move |partition: &str, group: u32| {
        let _entered = runtime.as_ref().map(tokio::runtime::Handle::enter);
        let now = bus.clock().now_ns();
        let envelope = meridian_bus::Envelope {
            meta: Some(meridian_bus::MessageMeta {
                topic: MOVE_PARTITION.into(),
                publisher_instance_id: bus.instance_id().to_string(),
                message_id: format!("partition-open:{partition}:{group}:{now}"),
                published_at_ns: now,
                deadline_ns: bus.deadline_from(now),
                ..Default::default()
            }),
            payload_type: "meridian.v1.MoveBookPartitionRequest".into(),
            payload: MoveBookPartitionRequest {
                partition: partition.to_string(),
                target_group: group,
                ..Default::default()
            }
            .encode_to_vec(),
        };
        bus.hand_to_owner(group, MOVE_PARTITION, envelope)
            .map(|_| ())
    })
}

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

/// Serve the mover's hand-on of a partition's open (a writer group's
/// member that does not hold the control partition; M2 4.2 step 5; DL
/// 2026-12-20, ruling A): a [`MOVE_PARTITION`] handed here by the mover
/// names a partition the record's switch gave this group, and its writer
/// opens it from the record's row in the database that row names
/// ([`PostgresStore::open_from_record`]) -- learning its token, opening
/// its head, serving it -- so a read of it is answered before its first
/// write. A row that is not this writer's to open opens nothing and is
/// refused, to be asked again; one handed here naming another group is
/// refused the same way. A request not handed here is the control
/// group's to run, and is handed to it.
pub fn serve_opens(bus: &Arc<meridian_bus::Bus>, stores: Vec<Arc<PostgresStore>>) {
    bus.serve(MOVE_PARTITION, move |envelope| {
        let request: MoveBookPartitionRequest =
            crate::service::decode(&envelope, "meridian.v1.MoveBookPartitionRequest")?;
        if !meridian_bus::owners::handed() {
            // Addressed to this group's owner value: "not the owner" with
            // the facts, and never handed on (M5 5.3).
            if let Some(store) = stores.first() {
                store
                    .answers_as_routed(CONTROL_PARTITION)
                    .map_err(|refused| refused.on_the_bus())?;
            }
            meridian_bus::owners::hand_to(0);
            return Err(StoreError::NotOwned {
                group: 0,
                partition: CONTROL_PARTITION.to_string(),
            }
            .on_the_bus());
        }
        // Handed here for another group to open: never this member's, and
        // refused, nothing opened and nothing handed on (DL 2026-12-20,
        // rows 5f's stopped questions, B).
        let mine = stores.first().map(|store| store.groups().mine());
        if mine.is_some_and(|mine| mine != request.target_group) {
            return Err(StoreError::Unavailable(format!(
                "partition {} was handed to this writer group to open for writer group {}, \
                 which it is not: not opened",
                request.partition, request.target_group
            ))
            .on_the_bus());
        }
        let mut opened = None;
        for store in &stores {
            match store.open_from_record(&request.partition) {
                Ok(Some(epoch)) => {
                    opened = Some(epoch);
                    break;
                }
                Ok(None) => {}
                Err(failed) => return Err(failed.on_the_bus()),
            }
        }
        if opened.is_none() {
            return Err(StoreError::Unavailable(format!(
                "partition {} is not this writer group's to open as the record holds it: ask \
                 again",
                request.partition
            ))
            .on_the_bus());
        }
        Ok((
            "meridian.v1.MoveBookPartitionReply".to_string(),
            MoveBookPartitionReply::default().encode_to_vec(),
        ))
    });
}
