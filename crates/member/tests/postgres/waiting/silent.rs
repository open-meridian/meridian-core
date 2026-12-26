//! A database gone silent under its migrate, as one restarting behind a
//! cut network is: waited for, and the step made again once it answers.

use std::cell::Cell;

use meridian_changes::scratch::silence::Silence;
use meridian_lake::postgres::PostgresStore;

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
