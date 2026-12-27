//! What a reader starting beside one silent database of the lake's reads of
//! the two (M2 6.2; the CTO's ruling 1225x, 1): the one that answers whole,
//! and nothing of the other until it is there, at this release's schema and
//! seeded.

use super::*;
use meridian_changes::answering::NOT_ANSWERING;
use meridian_changes::as_read::ANSWERS_WITHIN;
use meridian_changes::scratch::silence::Silence;
use std::time::Instant;

#[test]
fn a_database_is_read_by_a_starting_reader_once_it_answers_verified_and_seeded() {
    let lake = Lake::new();
    let near = lake.standing_in(0, "start-near").0;
    let far = lake.standing_in(1, "start-far").0;
    let writers = [0, 1].map(|d: usize| PostgresStore::connect(&lake.urls[d], 1).unwrap());
    writers[0].stamp_generation(3).unwrap();
    let silence = Silence::before(&lake.urls[1]);
    silence.falls();

    let since = Instant::now();
    let reached = [lake.urls[0].to_string(), silence.through(&lake.urls[1])];
    let stores = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect_without_waiting(&reached[d], 2).unwrap();
        Arc::new(store.with_databases(2).in_database(d as u32))
    });
    // Never dropped: a session with a server that never answers waits for
    // it as it ends.
    std::mem::forget(stores.clone());
    assert!(since.elapsed() < ANSWERS_WITHIN, "it waited to be made");

    let named: BTreeMap<String, Option<u32>> =
        [(near.clone(), Some(0)), (far.clone(), Some(1))].into();
    let read = || PostgresStore::heads_to_begin(&stores, &named).unwrap();
    let left = |because: &str| {
        let answered = read();
        assert!(answered.heads.contains_key(&near), "{answered:?}");
        assert!(!answered.heads.contains_key(&far), "{answered:?}");
        assert!(!answered.silent.contains_key(&near), "{answered:?}");
        let silent = &answered.silent[&far];
        assert_eq!(silent.database, 1);
        assert!(silent.why.contains(because), "{}", silent.why);
    };
    // What a silent one costs each look and each reconcile: its first ask,
    // and each after it.
    for ask in ["first", "next"] {
        let since = Instant::now();
        left(NOT_ANSWERING);
        let took = since.elapsed();
        println!("the {ask} ask beside a silent database took {took:?}");
        assert!(took < 2 * ANSWERS_WITHIN, "{took:?}");
    }

    // There, and its migrate has not stamped it: its items may be missing
    // from the record, so it is not read as holding what it says.
    silence.ends();
    left("not seeded");
    let mut far_admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    writers[1].stamp_generation(3).unwrap();
    let mut version = |by: i64| {
        let moved = "UPDATE lake_schema_migration SET version = version + $1
                      WHERE version = (SELECT max(version) FROM lake_schema_migration)";
        far_admin.execute(moved, &[&by]).unwrap();
    };
    version(1);
    left("newer than this binary");
    // A reader already running reads it as before (M2 2.5).
    let running = PostgresStore::heads_to_reconcile(&stores, &named).unwrap();
    assert!(running.silent.is_empty(), "{running:?}");
    assert!(running.heads.contains_key(&near) && running.heads[&far].sequence > 0);
    version(-1);
    let head = "UPDATE lake_change_head SET sequence = $1 WHERE partition = 'control'";
    for (d, at) in [(0, 7i64), (1, 9)] {
        let mut admin = postgres::Client::connect(&lake.urls[d], postgres::NoTls).unwrap();
        assert_eq!(admin.execute(head, &[&at]).unwrap(), 1);
    }
    let answered = read();
    assert!(answered.silent.is_empty(), "{answered:?}");
    assert!(answered.heads[&near].sequence > 0 && answered.heads[&far].sequence > 0);
    assert_eq!(answered.control, Some(7.into()), "database 0's");
    assert!(!answered.heads.contains_key("control"), "{answered:?}");
}

/// A database not migrated to this release yet answers: it is refused, not
/// taken for one that did not answer, or a running reader that finds an item
/// new there waits, unready, for the migrate.
#[test]
fn a_database_behind_this_release_is_refused_to_a_starting_reader_not_unheard() {
    let lake = Lake::new();
    lake.standing_in(0, "behind-near");
    let far = lake.standing_in(1, "behind-far").0;
    let stores = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect(&lake.urls[d], 2).unwrap();
        store.stamp_generation(3).unwrap();
        Arc::new(store.with_databases(2).in_database(d as u32))
    });
    let mut admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    let behind = "UPDATE lake_schema_migration SET version = -version
                   WHERE version = (SELECT max(version) FROM lake_schema_migration)";
    assert_eq!(admin.execute(behind, &[]).unwrap(), 1);

    let named = [(far.clone(), Some(1))].into();
    let start = PostgresStore::heads_to_begin(&stores, &named).unwrap();
    let why = &start.silent[&far].why;
    assert!(why.contains("this binary expects"), "{why}");
    assert!(start.unheard.is_empty(), "{start:?}");
}

/// A replica silent on one database: each read of the record's past is the
/// primary's, after what the failed ask of the replica waits.
#[test]
fn a_read_beside_a_replica_silent_on_one_database_waits_for_its_ask_and_no_more() {
    let lake = Lake::new();
    let (near, subject) = lake.standing_in(0, "replica-near");
    let silence = Silence::before(&lake.urls[1]);
    silence.falls();
    let groups = Groups::new(0, 2).unwrap();
    let reached = [lake.urls[0].to_string(), silence.through(&lake.urls[1])];
    let replicas = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect_without_waiting(&reached[d], 4).unwrap();
        let store = store.with_groups(groups).with_databases(2);
        Arc::new(store.in_database(d as u32))
    });
    std::mem::forget(replicas.clone());
    let primary: Arc<dyn Store> = lake.fresh().0[0].clone();
    let hot =
        meridian_lake::hot::HotStore::new(primary.clone(), meridian_lake::hot::Bounds::DEFAULT);
    let replica: Arc<dyn Store> = Arc::new(Spread::new(replicas.to_vec(), groups));
    let applied = Arc::new(BTreeMap::new);
    let reader = meridian_lake::reader::ReaderStore::new(hot, primary, Some(replica), applied);
    for read in ["first", "next", "third"] {
        let since = Instant::now();
        let asked = Query {
            as_of_ns: i64::MAX - 1,
            ..latest_query(&near, &subject, false)
        };
        reader.read(&asked).unwrap();
        let took = since.elapsed();
        println!("the {read} read beside a silent replica took {took:?}");
        assert!(took < 2 * ANSWERS_WITHIN, "{took:?}");
    }
}
