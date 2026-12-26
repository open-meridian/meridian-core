//! M2 4.6: the look is never made under a caller's time.

use super::*;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// `store` asked for a connection in the 750 ms a caller's ask has, on a
/// thread of its own, and answered in 5 s at most, whatever it waits for.
fn asked_in_time(store: &Arc<PostgresStore>) -> Result<u64, String> {
    let (said, answer) = std::sync::mpsc::channel();
    let store = Arc::clone(store);
    std::thread::spawn(move || {
        let end = meridian_clock::Deadline::after(Duration::from_millis(750));
        let asked = meridian_changes::answering::until(end, || store.head_epoch());
        let _ = said.send(asked.map_err(|failed| failed.to_string()));
    });
    let waited = answer.recv_timeout(Duration::from_secs(5));
    waited.expect("answered, and no look waited for")
}

/// A caller's ask that meets a moved watch neither takes the seat again nor
/// raises, nor waits for a look under way: refused, to be asked again, by
/// its database's name. The timer's look then raises once, one held for
/// longer than a caller's time included. Before, the ask made the look.
#[test]
fn an_ask_with_an_end_makes_no_look_and_the_timers_raises_once() {
    let component = "bor-timed-test";
    let s = serving("bor_timed_look", component);
    let (store, url) = (Arc::clone(&s.store), s.url.to_string());
    let retakes = super::own::counted_retakes(component, &s.record);
    let was = store.epoch();
    store.known_by("another/00000001");
    store.timeline_watch().unsettled();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let refused = asked_in_time(&store).expect_err("looked under a caller's time");
    assert!(refused.contains("book database 0"), "{refused}");
    assert!(refused.contains("ask again"), "{refused}");
    let looking = store.timeline_watch().alone();
    asked_in_time(&store).expect_err("a look is under way");
    drop(looking);
    assert_eq!(retakes.load(Ordering::SeqCst), 0, "the seat taken again");
    assert_eq!(store.epoch(), was);
    let timer = std::thread::spawn({
        let store = Arc::clone(&store);
        move || store.follow_timeline()
    });
    std::thread::sleep(Duration::from_secs(1));
    admin.batch_execute("ROLLBACK").unwrap();
    let looked = timer.join().unwrap();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    assert_eq!(retakes.load(Ordering::SeqCst), 1, "taken again once");
    assert_eq!(super::own::raised_above(&url, was), [store.epoch()]);
    assert_eq!(asked_in_time(&store), Ok(store.epoch()), "looked at since");
}

/// A store that writes under no token has no look to make: an ask with an
/// end goes on.
#[test]
fn an_ask_with_an_end_of_a_store_that_writes_nothing_goes_on() {
    let s = serving("bor_timed_reader", "bor-timed-test-reader");
    let (store, url) = (Arc::clone(&s.store), s.url.to_string());
    let reader = Arc::new(
        PostgresStore::connect(&url, 2)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8),
    );
    reader.timeline_watch().unsettled();
    let _looking = reader.timeline_watch().alone();
    assert_eq!(asked_in_time(&reader), Ok(store.epoch()));
}
