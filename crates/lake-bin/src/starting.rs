//! How a reader of the lake in several databases starts beside one that does
//! not answer (M2 6.2): its stores made without waiting for it, what the
//! ownership record names there refused by name, and begun as it answers. A
//! writer and a lake of one database start from every database, as they
//! always have; a reader of several with no record wired does not start.

use std::sync::Arc;
use std::time::Duration;

use meridian_changes::databases::Databases;
use meridian_changes::not_begun::NotBegun;
use meridian_lake::store::StoreError;
use meridian_lake::PostgresStore;
use meridian_member::member::{starts_as_reader, Followed};
use meridian_member::{until_it_succeeds, var, wait_until, Wait};

/// What this process will not have begun, where it starts so.
pub fn not_begun(databases: &Databases) -> Option<Arc<NotBegun>> {
    let beside_a_silent_one = databases.several()
        && starts_as_reader() == Ok(true)
        && var(meridian_member::record::URL_VAR).is_some();
    beside_a_silent_one.then(|| Arc::new(NotBegun::new("lake")))
}

/// Waited for until each of `stores` that answers is at the schema this
/// binary serves and seeded in the ownership record, and at least one is.
/// One that is silent is not waited for, nor one that falls silent
/// meanwhile. One that says its schema is newer ends the start; one that
/// says so later is not begun.
pub fn one_answers(stores: &[Arc<PostgresStore>]) -> Result<(), String> {
    wait_until("each of the lake's databases that answers", || {
        let mut seeded = false;
        let (mut silent, mut unseeded) = (None, None);
        for (d, store) in stores.iter().enumerate() {
            let said = |failed: StoreError| Some(format!("database {d}: {failed}"));
            if let Err(failed) = store.answers() {
                silent = silent.or(said(failed));
                continue;
            }
            match store.seeded() {
                Ok(_) => seeded = true,
                Err(failed @ StoreError::SchemaAhead(_)) => {
                    return Err(Wait::Refused(failed.to_string()))
                }
                Err(failed) => unseeded = unseeded.or(said(failed)),
            }
        }
        match unseeded.or(silent.filter(|_| !seeded)) {
            Some(failed) => Err(Wait::NotYet(failed)),
            None => Ok(()),
        }
    })
}

/// Where the reader starts following from: the heads of those of `stores`
/// that answer, waited for until one does, the rest's ranges in `left`.
/// `stores` have followed the ownership record.
pub async fn followed(stores: &[Arc<PostgresStore>], left: &Arc<NotBegun>) -> Arc<Followed> {
    let stores = stores.to_vec();
    let read = move || {
        let named = stores[0]
            .named_in_record()
            .ok_or("where the lake's ranges are was not read yet")?;
        PostgresStore::heads_answering(&stores, &named)
    };
    let mut made = None;
    let pause = Duration::from_secs(1);
    let what = "the heads of the lake's databases that answer";
    until_it_succeeds(what, pause, pause, || {
        let asked = tokio::task::block_in_place(|| {
            Followed::from_answering(read.clone(), Arc::clone(left))
        });
        std::future::ready(asked.map(|followed| made = Some(followed)))
    })
    .await;
    made.expect("asked until it was made")
}
