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

/// A reader of one database read its heads once as it started, and ended
/// where that read failed: a database silent for the 750 ms a leader change
/// takes ended it, to be started again by Kubernetes, read as a restart by
/// the roll that started it (PR 275's `ha` upgrade run, 2026-12-28). Its
/// writer waits for the same database, and so does it now.
#[test]
fn a_readers_first_heads_of_a_database_that_does_not_answer_yet_are_waited_for() {
    let asked = AtomicU32::new(0);
    let (_tell, told) = tokio::sync::watch::channel(false);
    let every = Duration::from_millis(1);
    let heads = first_heads_every("the lake's heads", every, &told, || {
        match asked.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => Err(Wait::NotYet(
                "the lake's database does not answer: ask again".into(),
            )),
            _ => Ok(7),
        }
    });
    assert_eq!(heads, Ok(Some(7)));
    assert_eq!(asked.load(Ordering::SeqCst), 3);
}

/// Told to stop while its database does not answer, it stops: a wait made
/// after the process listens for its signals is ended by them here, or by
/// nothing until Kubernetes kills the pod.
#[test]
fn a_reader_told_to_stop_while_its_first_heads_are_waited_for_stops() {
    let asked = AtomicU32::new(0);
    let (tell, told) = tokio::sync::watch::channel(false);
    let every = Duration::from_secs(3600);
    let heads: Result<Option<u32>, String> =
        first_heads_every("the lake's heads", every, &told, || {
            asked.fetch_add(1, Ordering::SeqCst);
            tell.send(true).unwrap();
            Err(Wait::NotYet("the lake's database does not answer".into()))
        });
    assert_eq!(heads, Ok(None));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

/// What time does not mend is not waited for: said at once, in the words a
/// reader's start always ended with.
#[test]
fn a_readers_first_heads_refused_for_what_waiting_does_not_mend_end_its_start() {
    let asked = AtomicU32::new(0);
    let (_tell, told) = tokio::sync::watch::channel(false);
    let every = Duration::from_secs(3600);
    let heads: Result<Option<u32>, String> =
        first_heads_every("the lake's heads", every, &told, || {
            asked.fetch_add(1, Ordering::SeqCst);
            Err(Wait::Refused("a stored record could not be read".into()))
        });
    let said = "the lake's heads could not be read: a stored record could not be read";
    assert_eq!(heads, Err(said.to_string()));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}
