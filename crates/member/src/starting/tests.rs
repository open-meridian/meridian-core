use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;

use meridian_changes::answering::ends;

use super::*;

/// A database that passes its check and never answers the statement after it
/// is given up on: with no end of its own, that ask held the start for as long
/// as the freeze lasted.
#[test]
fn each_ask_of_a_database_as_a_reader_starts_has_an_end() {
    let asked = AtomicU32::new(0);
    one_answers("each database that answers", 2, |database| {
        asked.fetch_add(1, Ordering::SeqCst);
        assert!(ends(), "database {database} is waited for without an end");
        Stands::Seeded
    })
    .unwrap();
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    assert!(!ends(), "the start's own thread is given none");
}

/// Nothing else follows the record until a reader has started, so each
/// attempt at the start follows it first: an item that moved while no database
/// answered is asked for where it is now. One attempt whose record can't be
/// followed asks nothing. Before, every attempt went by the map the first had.
#[tokio::test(flavor = "multi_thread")]
async fn each_attempt_at_a_readers_start_follows_the_record_first() {
    // Where the record places A, as last followed: in 0, and since in 1.
    let at = |database| BTreeMap::from([("A".to_string(), Some(database))]);
    let map = Arc::new(Mutex::new(Some(at(0))));
    let (known, looks) = (Arc::clone(&map), AtomicU32::new(0));
    let follow = move || {
        let database = match looks.fetch_add(1, Ordering::SeqCst) {
            0 => 0,
            1 => return Err("the record is silent".into()),
            _ => 1,
        };
        *known.lock().unwrap() = Some(at(database));
        Ok(())
    };
    let asked = Arc::new(Mutex::new(Vec::new()));
    let begins = Arc::clone(&asked);
    let to_begin = move |named: &BTreeMap<String, Option<u32>>| {
        let mut asked = begins.lock().unwrap();
        asked.push(named["A"]);
        match asked.len() {
            1 => Err("none answers".into()),
            _ => Ok(Answered::default()),
        }
    };
    let named = move || map.lock().unwrap().clone();
    let left = Arc::new(NotBegun::new("lake"));
    followed(
        "the heads",
        follow,
        named,
        to_begin.clone(),
        to_begin,
        &left,
    )
    .await;
    assert_eq!(*asked.lock().unwrap(), [Some(0), Some(1)]);
}
