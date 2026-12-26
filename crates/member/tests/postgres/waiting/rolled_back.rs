//! The instrument store on a schema a later release migrated (M2 2.5), and
//! on one its own migrate has not finished: the real binary.

use std::time::Duration;

use super::{scratch_schema, url_for, Running};

/// A database of the store's own, its migrate run, and `by` added to the
/// version it left.
fn migrated(tag: &str, by: i32) -> (meridian_changes::scratch::Scratch, String) {
    let schema = scratch_schema(tag);
    let url = url_for(schema.name(), None);
    let (exited, said) = migrates(&url);
    assert!(exited, "{said}");
    versioned(
        &url,
        &format!("UPDATE instrument_schema_version SET version = version + {by}"),
    );
    (schema, url)
}

fn versioned(url: &str, sql: &str) {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .batch_execute(sql)
        .unwrap();
}

/// Its migrate on `url`: whether it succeeded, and what it said.
fn migrates(url: &str) -> (bool, String) {
    let mut migration = Running::start_with(
        &crate::binary("meridian-instrument"),
        &["migrate"],
        &[("MERIDIAN_DATABASE_URL", url.to_string())],
    );
    let exited = migration.exited(Duration::from_secs(60));
    (exited.success(), migration.said())
}

/// The writer, the reader by its primary and the reader by its replica each
/// exit at once, saying the schema is newer, rather than wait for a migrate
/// that never comes or serve; and its `migrate` fails by the same words.
#[test]
fn a_store_whose_schema_a_later_release_migrated_exits_naming_it() {
    let (_own, own) = migrated("own", 0);
    let (_ahead, ahead) = migrated("ahead", 1);
    let reader = |url: &str, replica: &str| {
        vec![
            ("MERIDIAN_DATABASE_URL", url.to_string()),
            ("MERIDIAN_MEMBER_MODE", "reader".to_string()),
            ("MERIDIAN_INSTRUMENT_READ_DATABASE_URL", replica.to_string()),
        ]
    };
    for (case, environment) in [
        ("a writer", vec![("MERIDIAN_DATABASE_URL", ahead.clone())]),
        ("a reader's primary", reader(&ahead, &own)),
        ("a reader's replica", reader(&own, &ahead)),
    ] {
        let mut store = Running::start(&crate::binary("meridian-instrument"), &environment);
        let exited = store.exited(Duration::from_secs(30));
        let said = store.said();
        assert!(
            !exited.success() && said.contains("newer than this binary understands"),
            "{case}: {said}"
        );
    }
    let (exited, said) = migrates(&ahead);
    assert!(
        !exited && said.contains("newer than this binary understands"),
        "migrate: {said}"
    );
}

/// With no version yet, its migrate still to finish, the store waits, and
/// goes past the wait once the migrate has set it.
#[test]
fn a_store_whose_schema_has_no_version_yet_waits_for_the_migrate() {
    let (_schema, url) = migrated("no_version", 0);
    versioned(&url, "DROP TABLE instrument_schema_version");
    let mut store = Running::start(
        &crate::binary("meridian-instrument"),
        &[("MERIDIAN_DATABASE_URL", url.clone())],
    );
    store.until_said("meridian-instrument migrate", Duration::from_secs(30));
    assert!(store.running(), "it waits: {}", store.said());
    let (exited, said) = migrates(&url);
    assert!(exited, "{said}");
    store.until_said("hot layer is bounded", Duration::from_secs(60));
}
