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
    let mut said = OwnersRead::default();
    loop {
        meridian_clock::wait(every).await;
        let reading = stores.clone();
        let read =
            tokio::task::spawn_blocking(move || PostgresStore::read_owners_from(&reading)).await;
        if let Ok(read) = read {
            said.answered(read.map(drop).map_err(|failed| failed.to_string()));
        }
        for (store, last) in stores.iter().zip(&mut opening) {
            if last.as_ref().is_none_or(|last| last.is_finished()) {
                let store = Arc::clone(store);
                *last = Some(tokio::task::spawn_blocking(move || store.opens_owned()));
            }
        }
    }
}

/// What the last read of the partitions' owners answered, so that a change
/// of it alone is said: a member cut off from the ownership record keeps
/// the groups it last read, for as long as it is.
#[derive(Default)]
struct OwnersRead {
    failing: Option<String>,
}

impl OwnersRead {
    fn answered(&mut self, read: Result<(), String>) {
        let failing = read.err();
        if failing == self.failing {
            return;
        }
        match &failing {
            Some(failed) => {
                tracing::warn!(%failed, "the writer groups were not read again: this member goes by those it read last");
            }
            None => tracing::info!("the writer groups are read again"),
        }
        self.failing = failing;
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::{Level, Metadata};

    use super::OwnersRead;

    /// The level of each event said on its thread.
    #[derive(Clone, Default)]
    struct Heard(Arc<Mutex<Vec<Level>>>);

    impl tracing::Subscriber for Heard {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            self.0.lock().unwrap().push(*event.metadata().level());
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// A read of the owners that fails is warned of once, not once a pass,
    /// and again only where it fails for another reason or after one that
    /// answered.
    #[test]
    fn a_failed_owners_read_is_warned_of_once_a_change_of_its_answer() {
        let heard = Heard::default();
        let silent = || Err("the control database is silent".to_string());
        let gone = || Err("the control database is gone".to_string());
        let answers = [
            Ok(()),
            silent(),
            silent(),
            silent(),
            gone(),
            Ok(()),
            Ok(()),
            silent(),
        ];
        tracing::subscriber::with_default(heard.clone(), || {
            let mut read = OwnersRead::default();
            answers.into_iter().for_each(|answer| read.answered(answer));
        });
        assert_eq!(
            *heard.0.lock().unwrap(),
            [Level::WARN, Level::WARN, Level::INFO, Level::WARN]
        );
    }
}
