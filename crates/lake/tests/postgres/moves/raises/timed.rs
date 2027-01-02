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
    let component = "lake-timed-test";
    let (a, record, _, store, _) = serving("lake_timed_look", component);
    let url = a.urls[1].to_string();
    let retakes = super::own::counted_retakes(component, &record);
    let was = store.epoch();
    store.known_by("another/00000001");
    store.timeline_watch().unsettled();
    let mut admin = session(&url);
    admin
        .batch_execute("BEGIN; LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let refused = asked_in_time(&store).expect_err("looked under a caller's time");
    assert!(refused.contains("lake database 1"), "{refused}");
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
    let (a, _record, _, store, _) = serving("lake_timed_reader", "lake-timed-test-reader");
    let url = a.urls[1].to_string();
    let reader = Arc::new(
        PostgresStore::connect(&url, 2)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_databases(2)
            .in_database(1),
    );
    reader.timeline_watch().unsettled();
    let _looking = reader.timeline_watch().alone();
    assert_eq!(asked_in_time(&reader), Ok(store.epoch()));
}

/// A request of 600 ms makes the look that raises a take held here, two
/// ranges opened since under tokens of their own, each learnt from a record
/// 300 ms slow: once begun, the raise is made past the request's deadline.
/// Before, the second range's read ended with the request, and nothing was
/// raised.
#[test]
fn a_take_held_is_raised_past_the_deadline_of_the_request_that_looks() {
    const SLOW: Duration = Duration::from_millis(300);
    let (a, record, _, store, own) = serving("lake_timed_late", "lake-timed-test-late");
    let other = (0..)
        .map(|n| unique(&format!("coinbase-1:other{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 1)
        .unwrap();
    written(&*store, &other, "first").expect("written");
    drop(store);
    let held = take_items_of(&record, 1, "lake-1");
    let since = [own, other];
    let opened = session(&record)
        .query(
            "UPDATE ownership_assignment SET epoch = epoch + 100
              WHERE store = 'lake' AND item = ANY($1) RETURNING item, epoch",
            &[&since.as_slice()],
        )
        .unwrap();
    assert_eq!(opened.len(), 2);
    for row in &opened {
        let (range, epoch): (String, i64) = (row.get(0), row.get(1));
        let set = "UPDATE lake_partition SET epoch = $2 WHERE dataset = $1";
        session(&a.urls[1]).execute(set, &[&range, &epoch]).unwrap();
    }
    let late = PostgresStore::connect(&a.urls[1], 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_databases(2)
        .in_database(1);
    let (answers, seat) = (opener(&record), held.token.expect("a token"));
    let slow = move || {
        std::thread::sleep(SLOW);
        answers()
    };
    let seated = assignment::Mover {
        holder: held.member.clone(),
        seat,
    };
    late.places_through_record(Arc::new(slow), Arc::new(move || Some(seated.clone())));
    late.hold_taken(&held);
    late.timeline_watch().unsettled();
    let ends = std::time::Instant::now() + 2 * SLOW;
    let asked = meridian_bus::read_after::within_deadline(Some(ends), || late.head_epoch());
    let raised = session(&a.urls[1])
        .query_one(
            "SELECT epoch FROM lake_writer_group WHERE writer_group = 1",
            &[],
        )
        .unwrap();
    assert_eq!(raised.get::<_, i64>(0), seat.epoch as i64, "{asked:?}");
    assert!(!late.timeline_watch().moved(), "settled: {asked:?}");
}
