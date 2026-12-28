//! A database gone silent under its migrate, as one restarting behind a
//! cut network is: waited for, and the step made again once it answers.

use std::cell::Cell;

use meridian_changes::scratch::silence::Silence;
use meridian_lake::postgres::PostgresStore;
use meridian_lake::store::{Store, StoreError};
use meridian_member::Wait;

use super::{scratch_schema, url_for};

#[test]
fn a_database_silent_between_the_connect_and_the_migration_is_migrated_once_it_answers() {
    let schema = scratch_schema("silent");
    let own = url_for(schema.name(), None);
    let silence = Silence::before(&own);
    let clock = meridian_clock::SystemClock;
    let made = Cell::new(0);
    let done = meridian_member::migrate_once_it_answers(
        "the lake's database",
        &silence.through(&own),
        |url| PostgresStore::connect(url, 1).map_err(|failed| failed.to_string()),
        |store, lock_waits| {
            made.set(made.get() + 1);
            if made.get() == 1 {
                silence.falls();
            }
            let migrated = store.migrate_within(&clock, lock_waits);
            silence.ends();
            migrated.map_err(|failed| failed.to_string())
        },
    );
    assert_eq!((done, made.get()), (Ok(()), 2));
}

/// A reader of one database whose leader is away as it reads its first
/// heads: the read is refused by name within the bound, and made again
/// until the database answers. Before, that one refusal ended the reader
/// (PR 275's `ha` upgrade run, 2026-12-28).
#[test]
fn a_readers_first_heads_of_a_database_gone_silent_are_read_once_it_answers() {
    let schema = scratch_schema("silent_heads");
    let own = url_for(schema.name(), None);
    let silence = Silence::before(&own);
    let store = PostgresStore::connect(&silence.through(&own), 2)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock).map(|_| store))
        .expect("could not migrate");
    let (_tell, told) = tokio::sync::watch::channel(false);
    let (asked, refused) = (Cell::new(0), Cell::new(String::new()));
    silence.falls();
    let heads = meridian_member::starting::first_heads("the lake's heads", &told, || {
        asked.set(asked.get() + 1);
        let heads = store.heads().map_err(|failed| match failed {
            StoreError::Unavailable(_) => Wait::NotYet(failed.to_string()),
            failed => Wait::Refused(failed.to_string()),
        });
        if let Err(Wait::NotYet(failed)) = &heads {
            refused.set(failed.clone());
            silence.ends();
        }
        heads
    });
    let refused = refused.take();
    assert!(refused.contains("does not answer"), "{refused}");
    assert_eq!(heads.map(|heads| heads.is_some()), Ok(true), "{refused}");
    assert!(asked.get() >= 2, "{}", asked.get());
}
