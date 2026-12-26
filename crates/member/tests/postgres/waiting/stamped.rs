//! A store's migrate stamps its heads before its seed passes (M2 2.5): the
//! real binaries.

use std::time::Duration;

use super::{scratch_schema, url_for, Running};

/// An ownership record of its own, its schema applied.
fn record(tag: &str) -> (meridian_changes::scratch::Scratch, String) {
    let schema = scratch_schema(tag);
    let url = url_for(schema.name(), None);
    meridian_config::PostgresStore::connect(&url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate the record");
    (schema, url)
}

/// M2 2.5 rule 2 (DL 2026-12-23, item A; review-upgrade-seed F2): a store's
/// seed passes only once the heads of the database its last container
/// applied are stamped. The real binary's `migrate`, its stamp refused by a
/// planted trigger: it fails naming the stamp, and the record says no pass,
/// so no take is let through over heads at generation 0. The trigger gone,
/// it stamps them and passes. Before, the pass was recorded first, and
/// stood whatever became of the stamp.
fn passes_only_once_its_heads_are_stamped(store: &str, url_var: &str, head: &str) {
    let (_record_schema, record_url) = record(&format!("pass_{store}_record"));
    let schema = scratch_schema(&format!("pass_{store}"));
    let url = url_for(schema.name(), None);
    let migrate = |more: &[(&str, String)]| {
        let mut told = vec![(url_var, url.clone())];
        told.extend(more.iter().cloned());
        let mut migration = Running::start_with(
            &crate::binary(&format!("meridian-{store}")),
            &["migrate"],
            &told,
        );
        let exited = migration.exited(Duration::from_secs(120));
        (exited.success(), migration.said())
    };
    let (applied, said) = migrate(&[]);
    assert!(applied, "{store}'s schema was not applied:\n{said}");
    let mut heads = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    heads
        .batch_execute(&format!(
            "CREATE FUNCTION no_stamp() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'planted: no stamp'; END $$;
             CREATE TRIGGER no_stamp BEFORE UPDATE OF generation ON {head}
                 FOR EACH STATEMENT EXECUTE FUNCTION no_stamp();"
        ))
        .unwrap();
    let mut record = postgres::Client::connect(&record_url, postgres::NoTls).unwrap();
    let mut passed = || -> bool {
        record
            .query_one(
                "SELECT count(*) = 1 FROM ownership_shape
                  WHERE store = $1 AND seed_passed IS NOT NULL",
                &[&store],
            )
            .unwrap()
            .get(0)
    };
    let named = [
        (meridian_member::record::URL_VAR, record_url.clone()),
        (meridian_member::record::SEED_CHECK_VAR, "true".to_string()),
    ];
    // A captured store has one container, told nothing to check.
    let named = if store == "street" {
        &named[..1]
    } else {
        &named[..]
    };
    let (ended, said) = migrate(named);
    assert!(
        !ended && said.contains("planted: no stamp"),
        "{store}'s migrate did not fail of its stamp:\n{said}"
    );
    assert!(
        !passed(),
        "{store}'s seed has passed, its heads at generation 0:\n{said}"
    );
    heads
        .batch_execute(&format!("DROP TRIGGER no_stamp ON {head}"))
        .unwrap();
    let (ended, said) = migrate(named);
    assert!(ended && passed(), "{store}'s seed has not passed:\n{said}");
    let at_none: i64 = heads
        .query_one(
            &format!("SELECT count(*) FROM {head} WHERE generation = 0"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(at_none, 0, "{store} has heads at generation 0:\n{said}");
}

#[test]
fn the_books_seed_passes_only_once_its_heads_are_stamped() {
    let url = meridian_changes::databases::url_var("bor", 0);
    passes_only_once_its_heads_are_stamped("bor", &url, "book_partition_head");
}

#[test]
fn the_lakes_seed_passes_only_once_its_heads_are_stamped() {
    let url = meridian_changes::databases::url_var("lake", 0);
    passes_only_once_its_heads_are_stamped("lake", &url, "lake_change_head");
}

#[test]
fn a_captured_stores_seed_passes_only_once_its_heads_are_stamped() {
    let head = meridian_street::postgres::CHANGES.head;
    passes_only_once_its_heads_are_stamped("street", "MERIDIAN_STREET_DATABASE_URL", head);
}

/// A stamp Postgres ends as a deadlock's victim: a session holds a head the
/// stamp waits for, then asks for the control head the stamp holds. The
/// migrate fails once, naming the store's database and what to do, with
/// nothing stamped; run again it stamps.
fn a_deadlocked_stamp_is_refused_by_name(store: &str, table: &str, held: &str, made: &str) {
    let (_record_schema, record_url) = record(&format!("deadlock_{store}_record"));
    let database = meridian_changes::scratch::Scratch::database(
        &super::base_url(),
        &format!("deadlock_{store}_{}", std::process::id()),
    );
    let told = [
        (
            meridian_changes::databases::url_var(store, 0),
            database.to_string(),
        ),
        (
            meridian_member::record::URL_VAR.to_string(),
            record_url.clone(),
        ),
        (
            meridian_member::record::SEED_CHECK_VAR.to_string(),
            "true".to_string(),
        ),
    ];
    let told: Vec<(&str, String)> = told.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
    let start = |told: &[(&str, String)]| {
        Running::start_with(
            &crate::binary(&format!("meridian-{store}")),
            &["migrate"],
            told,
        )
    };
    let mut applied = start(&told[..1]);
    assert!(applied.exited(Duration::from_secs(120)).success());
    let connect = || postgres::Client::connect(&database, postgres::NoTls).unwrap();
    let (mut other, mut looks) = (connect(), connect());
    // The stamp is the one ended: it looks for a deadlock first.
    other
        .batch_execute(&format!(
            "{made};
             DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET deadlock_timeout = %L',
                                        current_database(), '3s'); END $$;
             SET deadlock_timeout = '60s'"
        ))
        .unwrap();
    let mut tx = other.transaction().unwrap();
    let (key, name) = held.split_once(' ').unwrap();
    let locked = tx
        .query(
            &format!("SELECT FROM {table} WHERE {key} = '{name}' FOR UPDATE"),
            &[],
        )
        .unwrap();
    assert_eq!(locked.len(), 1);
    let mut migration = start(&told);
    let waited = (0..600).any(|_| {
        std::thread::sleep(Duration::from_millis(50));
        looks
            .query_one(
                "SELECT EXISTS (SELECT FROM pg_stat_activity
                                 WHERE datname = current_database() AND wait_event_type = 'Lock')",
                &[],
            )
            .unwrap()
            .get(0)
    });
    assert!(waited, "the stamp did not wait:\n{}", migration.said());
    let head = if store == "bor" {
        "book_partition_head"
    } else {
        "lake_change_head"
    };
    tx.query(
        &format!("SELECT FROM {head} WHERE partition = 'control' FOR UPDATE"),
        &[],
    )
    .expect("the stamp was the one ended");
    let ended = migration.exited(Duration::from_secs(60));
    tx.rollback().unwrap();
    let said = migration.said();
    let words = format!(
        "the stamp of {store}'s database 0 was ended by a deadlock with another writer's \
         transaction. Nothing was stamped. Run migrate again."
    );
    assert!(!ended.success() && said.contains(&words), "{said}");
    let mut unstamped = || -> i64 {
        looks
            .query_one(
                &format!("SELECT count(*) FROM {head} WHERE generation = 0"),
                &[],
            )
            .unwrap()
            .get(0)
    };
    assert!(unstamped() > 0, "nothing stamped");
    let mut again = start(&told);
    assert!(
        again.exited(Duration::from_secs(120)).success(),
        "{}",
        again.said()
    );
    assert_eq!(unstamped(), 0);
}

#[test]
fn a_book_stamp_ended_by_a_deadlock_is_refused_by_name_and_stamps_nothing() {
    a_deadlocked_stamp_is_refused_by_name("bor", "book_partition_head", "partition P0", "SELECT");
}

#[test]
fn a_lake_stamp_ended_by_a_deadlock_is_refused_by_name_and_stamps_nothing() {
    a_deadlocked_stamp_is_refused_by_name(
        "lake",
        "lake_partition",
        "dataset a:first",
        "INSERT INTO lake_partition (dataset, head, epoch, writer_group, state)
         VALUES ('a:first', 7, 0, 0, 'open')",
    );
}
