//! A database a later release migrated (M2 2.5; the CTO's ruling of
//! 2026-12-25 on the instrument store after a rollback): told by the
//! schema's one-row version, and refused before anything is applied.

use super::*;
use meridian_instrument::store::StoreError;

/// The version the store's `migrate` left, and `by` added to it.
fn versioned(admin: &mut postgres::Client, by: i32) -> i32 {
    admin
        .query_one(
            "UPDATE instrument_schema_version SET version = version + $1 RETURNING version",
            &[&by],
        )
        .unwrap()
        .get(0)
}

/// The capture function's body and its fingerprint.
fn capture(admin: &mut postgres::Client) -> (String, Option<String>) {
    let row = admin
        .query_one(
            "SELECT prosrc, obj_description(oid, 'pg_proc') FROM pg_proc
              WHERE oid = 'instrument_capture()'::regprocedure",
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

/// One above this release's version: `verify` says it is ahead, naming both,
/// and `migrate` refuses with the same words, the later release's capture
/// function left as it is. Back at this release's version both pass, and
/// this release's capture function is installed. Before, an older release's
/// `migrate` put its own function over the later one's and its store served.
#[test]
fn a_schema_a_later_release_migrated_is_refused_and_its_capture_function_kept() {
    let (url, store) = change_log::isolated();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    store.verify().expect("its own version");
    let own = capture(&mut admin);
    admin
        .batch_execute(
            "CREATE OR REPLACE FUNCTION instrument_capture() RETURNS trigger
                 LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             COMMENT ON FUNCTION instrument_capture() IS 'a later release''s';",
        )
        .unwrap();
    let later = capture(&mut admin);
    let ahead = versioned(&mut admin, 1);
    for (asked, answered) in [
        ("verify", store.verify()),
        ("migrate", store.migrate(&meridian_clock::SystemClock)),
    ] {
        match answered {
            Err(StoreError::SchemaAhead(words)) => assert!(
                words.contains(&format!("schema version {ahead}"))
                    && words.contains(&format!("({})", ahead - 1)),
                "{asked}: {words}"
            ),
            other => panic!("{asked} of a later release's schema: {other:?}"),
        }
    }
    assert_eq!(capture(&mut admin), later, "nothing applied");
    assert_eq!(versioned(&mut admin, 0), ahead, "never lowered");

    versioned(&mut admin, -1);
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("its own version, migrated again");
    store.verify().unwrap();
    assert_eq!(capture(&mut admin), own);
    assert_eq!(versioned(&mut admin, 0), ahead - 1);
}

/// Below its own version, or with none -- an older release's schema, or a
/// migrate not finished -- the store is waited for, never refused; `migrate`
/// sets its own.
#[test]
fn a_schema_at_an_older_version_or_none_is_not_ahead() {
    let (url, store) = change_log::isolated();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let own = versioned(&mut admin, 0);
    for older in [
        "UPDATE instrument_schema_version SET version = version - 1",
        "DELETE FROM instrument_schema_version",
        "DROP TABLE instrument_schema_version",
    ] {
        admin.batch_execute(older).unwrap();
        match store.verify() {
            Err(StoreError::Unavailable(words)) => {
                assert!(words.contains("migrate"), "{older}: {words}")
            }
            other => panic!("{older}: {other:?}"),
        }
        store.migrate(&meridian_clock::SystemClock).unwrap();
        store.verify().unwrap();
        assert_eq!(versioned(&mut admin, 0), own, "{older}");
    }
}
