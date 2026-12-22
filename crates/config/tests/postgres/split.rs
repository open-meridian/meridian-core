//! Rows PR 1b: the ownership record's migration 0045.

use super::ownership::client;
use super::*;

/// Each function of the ownership record in the store at `url`, as the
/// server writes it out, its schema's own name left out, with its rights.
fn functions(url: &Scratch) -> Vec<(String, String)> {
    client(url)
        .query(
            "SELECT p.oid::regprocedure::text,
                    replace(pg_get_functiondef(p.oid), current_schema(), 'here')
                    || coalesce(p.proacl::text, 'PUBLIC')
               FROM pg_proc p
              WHERE p.pronamespace = current_schema()::regnamespace
                AND p.proname LIKE 'ownership%'
              ORDER BY 1",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// A store left at migration 44 by the release that made it, 44's
/// `ownership_seat_cause` asked by a seat's holder and epoch, ends at the
/// newest migration as a store made new does: 45 puts its own in that one's
/// place and leaves none of it. 44 is never edited (DL 2026-12-22): a store
/// that ran it would keep the old function, and every seat's holder that
/// asks the new one be answered that there is none.
#[test]
fn a_store_at_migration_44_and_a_new_one_end_the_same() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let url = Scratch::schema(&base_url(), &format!("own_split_at_44_{nanos}"));
    let mut at_44 = postgres::Client::connect(&url, postgres::NoTls).expect("connects");
    at_44
        .batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .take_while(|migration| migration.version <= 44)
    {
        let mut tx = at_44.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_config::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    let causes = |url: &Scratch| -> Vec<String> {
        functions(url)
            .into_iter()
            .map(|(name, _)| name)
            .filter(|name| name.contains("ownership_seat_cause"))
            .collect()
    };
    assert_eq!(
        causes(&url),
        ["ownership_seat_cause(text,integer,text,bigint)"],
        "44 as it was released"
    );
    let store = PostgresStore::connect(&url, 2).expect("connects");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    assert_eq!(
        causes(&url),
        ["ownership_seat_cause(text,integer,bigint,bigint)"],
        "45's alone"
    );
    let (new, _kept) = store_at("own_split_new");
    assert_eq!(functions(&url), functions(&new));
}
