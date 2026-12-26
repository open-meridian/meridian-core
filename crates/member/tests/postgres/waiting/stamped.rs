//! A store's migrate stamps its heads before its seed passes (M2 2.5): the
//! real binaries.

use std::time::Duration;

use super::{scratch_schema, url_for, Running};

/// M2 2.5 rule 2 (DL 2026-12-23, item A; review-upgrade-seed F2): a store's
/// seed passes only once the heads of the database its last container
/// applied are stamped. The real binary's `migrate`, its stamp refused by a
/// planted trigger: it fails naming the stamp, and the record says no pass,
/// so no take is let through over heads at generation 0. The trigger gone,
/// it stamps them and passes. Before, the pass was recorded first, and
/// stood whatever became of the stamp.
fn passes_only_once_its_heads_are_stamped(store: &str, url_var: &str, head: &str) {
    let record_schema = scratch_schema(&format!("pass_{store}_record"));
    let record_url = url_for(record_schema.name(), None);
    meridian_config::PostgresStore::connect(&record_url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate the record");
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
