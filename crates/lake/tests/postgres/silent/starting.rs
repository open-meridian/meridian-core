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
    let read = || PostgresStore::heads_answering(&stores, &named).unwrap();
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
    version(-1);
    let head = "UPDATE lake_change_head SET sequence = $1 WHERE partition = 'control'";
    for (d, at) in [(0, 7i64), (1, 9)] {
        let mut admin = postgres::Client::connect(&lake.urls[d], postgres::NoTls).unwrap();
        assert_eq!(admin.execute(head, &[&at]).unwrap(), 1);
    }
    let answered = read();
    assert!(answered.silent.is_empty(), "{answered:?}");
    assert!(answered.heads[&near] > 0 && answered.heads[&far] > 0);
    assert_eq!(answered.control, Some(7), "database 0's");
    assert!(!answered.heads.contains_key("control"), "{answered:?}");
}
