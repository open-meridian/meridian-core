//! A member's reader of the owner map (M5 5.1): one with a login to the
//! control database, readers among them, asks the record there, and never
//! the conductor.
//!
//! Each ask is a session of its own, off the runtime, as every other of a
//! member's on the record is. It is given up after
//! [`meridian_changes::DATABASE_GIVE_UP`] (M2 6.1), connecting included,
//! and one under way is never followed by another: a database that takes
//! what it is sent and answers nothing holds one thread and one session,
//! however often the map is asked for. What a member holds is no part of
//! this: its map stays as it was, and it writes on under its tokens (M5
//! 7.1).

use std::sync::Arc;

use meridian_bus::routed::component_stores;
use meridian_bus::routing::{OwnerMap, OwnerMapReader};
use meridian_changes::generation::Unread;
use meridian_changes::owner_map::{request, Deadline, NotRead};
use meridian_changes::{seat, DATABASE_GIVE_UP};
use meridian_domain::v1::{ReadOwnerMapReply, ReadOwnerMapRequest};

use crate::record::Opening;

/// The reader of `map` for `component`, through sessions `open` makes,
/// needing the stores its requests are routed to. It only reads, so its
/// sessions are not looked at and raise nothing: a record not raised for its
/// database's timeline answers no read (M2 6.4).
pub fn on_the_record(component: &str, open: Arc<Opening>, map: Arc<OwnerMap>) -> OwnerMapReader {
    let stores: Vec<&'static str> = component_stores(component).into_iter().collect();
    let needs: Vec<String> = stores.iter().map(|store| store.to_string()).collect();
    let asked = Arc::new(Record {
        open,
        stores,
        under_way: Arc::default(),
    });
    let ask = move |request| {
        let asked = Arc::clone(&asked);
        Box::pin(async move { asked.ask(request).await }) as _
    };
    OwnerMapReader::on_the_record(Box::new(ask), map, Box::new(move || needs.clone()))
}

struct Record {
    open: Arc<Opening>,
    stores: Vec<&'static str>,
    /// Held by the ask under way until its session has ended, whoever still
    /// waits for it.
    under_way: Arc<tokio::sync::Mutex<()>>,
}

impl Record {
    async fn ask(&self, request: ReadOwnerMapRequest) -> Result<ReadOwnerMapReply, String> {
        let by = Deadline::within(DATABASE_GIVE_UP);
        let answered = async {
            let alone = Arc::clone(&self.under_way).lock_owned().await;
            let (open, stores) = (Arc::clone(&self.open), self.stores.clone());
            tokio::task::spawn_blocking(move || {
                let _alone = alone;
                let mut client = open().map_err(|failed| match failed {
                    Unread::Failed(words) => silent(&seat::silent(&words)),
                    no_right => silent(&String::from(no_right)),
                })?;
                request::answered(&mut client, by, &stores, &request)
            })
            .await
            .unwrap_or_else(|failed| Err(silent(&format!("its call did not finish: {failed}"))))
        };
        meridian_clock::within(DATABASE_GIVE_UP, answered)
            .await
            .unwrap_or_else(|_| {
                Err(silent(&seat::silent(&format!(
                    "no answer in {} s",
                    DATABASE_GIVE_UP.as_secs()
                ))))
            })
    }
}

fn silent(why: &str) -> String {
    request::refused(NotRead::Silent(why.to_string()))
}

#[cfg(test)]
mod tests;
