//! What an attempt at the book's seat that did not come through leaves in
//! its member's stores (the take-over's rule A, CTO 2026-12-24): no store
//! holding a token or an identity, whichever database's raise committed, of
//! one database or several. A failed raise keeps its take in the store; the
//! attempt, given up, has the store forget it (`seated_and_raised`,
//! crates/member/src/member/taking.rs), as each test here does.

use super::seats::{epoch_in, two_book_databases_as, with_items_in};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn seat() -> meridian_changes::seat::Seat {
    meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    }
}

/// Two book databases whose member's raise at seat epoch 45 failed at home
/// (silent past its sessions' bound) and committed in database 1, which is
/// then on a new timeline, its head still at 45; home answers again. Each
/// store re-takes as `component`.
fn left_by_a_raise_that_failed_at_home(
    component: &'static str,
) -> (Vec<Scratch>, meridian_bor::spread::Spread, Scratch) {
    let (urls, spread, record) = two_book_databases_as(component, 2, Some((0, 1000)));
    let mut home = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
    home.batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 45)]);
    let failed = Store::take_over(&spread, &by).expect_err("home is silent");
    assert!(
        matches!(failed, meridian_bor::store::StoreError::Unavailable(_)),
        "{failed:?}"
    );
    Store::forget_taken(&spread);
    home.batch_execute("ROLLBACK").unwrap();
    assert_eq!(epoch_in(&urls[1], "P1"), 45, "database 1's raise committed");
    postgres::Client::connect(&urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'",
            &[],
        )
        .unwrap();
    spread
        .database(1)
        .timeline_watch()
        .opened("another/00000002");
    (urls, spread, record)
}

/// What a URL is joined with to bound its sessions' statements at 1 s.
fn bounded(url: &str) -> String {
    let joined = if url.contains('?') { '&' } else { '?' };
    format!("{joined}options=-c%20statement_timeout%3D1000")
}

/// What the next attempt does before its seat take, on every database: the
/// reach, and the calls its naming makes on a store's connection.
fn reach_and_name(spread: &meridian_bor::spread::Spread) -> Result<(), String> {
    Store::head_epoch(spread).map_err(|failed| failed.to_string())?;
    for d in 0..2 {
        spread
            .database(d)
            .pin_owners()
            .map_err(|failed| failed.to_string())?;
    }
    Ok(())
}

/// Rule A, the ruling's first test (review 2's finding 1): home's raise
/// failed once and database 1's committed; database 1 is then on a new
/// timeline and a standby holds the seat at the next epoch. The next
/// attempt's reach and naming, made with the Lease perhaps let go, send the
/// record no re-take: it still names the standby. Before, database 1's
/// store kept the token its raise adopted, and its next connection re-took
/// the seat through the record, no Lease read, deposing the standby.
#[test]
fn a_raise_that_failed_at_home_leaves_no_store_re_taking_the_seat_from_a_reach() {
    let component = "bor-attempt-no-re-take";
    let (urls, spread, record) = left_by_a_raise_that_failed_at_home(component);
    let open = super::placing::opener(&record);
    let standby = meridian_changes::seat::take_items(&*open, &seat(), "bor-standby", "a standby")
        .expect("the standby is seated");
    let re_takes = Arc::new(AtomicUsize::new(0));
    let (counted, again) = (Arc::clone(&re_takes), Arc::clone(&open));
    meridian_changes::seat::retake_through(
        component,
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            counted.fetch_add(1, Ordering::SeqCst);
            // What a re-take with no Lease read does to the record.
            meridian_changes::seat::take_items(&*again, &seat(), "bor-0", "a re-take")
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    reach_and_name(&spread).expect("every database answers");
    assert_eq!(
        re_takes.load(Ordering::SeqCst),
        0,
        "a re-take under the reach or the naming"
    );
    let now = meridian_changes::seat::now(&mut open().unwrap(), &seat()).unwrap();
    assert_eq!(
        (now.holder.as_deref(), now.epoch),
        (Some("bor-standby"), standby.token.epoch),
        "the record names the standby still"
    );
    assert_eq!(epoch_in(&urls[1], "P1"), 45, "nothing raised with no seat");
    for d in 0..2 {
        assert_eq!(
            Store::token(spread.database(d).as_ref()).epoch,
            0,
            "database {d}'s store holds no token"
        );
    }
}

/// Rule A, the ruling's second test (review 2's finding 2): the same
/// leftover; another member was seated at the next epoch and stopped, so
/// the record refuses a re-take held at 45. The member, on a new grant, is
/// seated within one attempt: its reach and naming answer and its raise
/// commits in both databases. Before, database 1's store, holding 45 on a
/// new timeline, handed out no connection ("not taken again") at every
/// attempt, so the member never asked for the seat.
#[test]
fn a_raise_that_failed_at_home_holds_up_no_later_attempt_on_a_new_timeline() {
    let component = "bor-attempt-seated-again";
    let (urls, spread, _record) = left_by_a_raise_that_failed_at_home(component);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    reach_and_name(&spread).expect("the attempt's reach and naming answer");
    let by = with_items_in(47, &[("P0", 0, 47), ("P1", 1, 47)]);
    assert_eq!(
        Store::take_over(&spread, &by).expect("seated within one attempt"),
        47
    );
    assert_eq!(epoch_in(&urls[0], "P0"), 47);
    assert_eq!(epoch_in(&urls[1], "P1"), 47);
}

/// Rule A for the book of one database (DL 2026-12-25, the sync of PR 1b,
/// point 1): its raise at 45 sent and not answered, the store keeps the
/// take. The attempt given up, the store holds nothing, so its next reach,
/// on a new timeline and with a standby seated since, raises and re-takes
/// nothing, and the next seat's raise commits. Kept, that reach's connection
/// raised the heads to 45 under the standby, no Lease read.
#[test]
fn a_book_of_one_database_raises_nothing_from_a_reach_after_a_failed_raise() {
    let component = "bor-attempt-one-database";
    let (url, migrated) = isolated();
    migrated.make_partitions(2).unwrap();
    let store = PostgresStore::connect(&format!("{url}{}", bounded(&url)), 2)
        .unwrap()
        .with_partitions(2)
        .retaking_as(component);
    let record = super::placing::taken_book_record("bor_attempt_one", 1, 1);
    let open = super::placing::opener(&record);
    let mut home = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    home.batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let items = |epoch| with_items_in(epoch, &[("P0", 0, epoch), ("P1", 0, epoch)]);
    Store::take_over(&store, &items(45)).expect_err("its database is silent");
    assert_eq!(
        Store::token(&store).epoch,
        45,
        "kept, its answer perhaps lost"
    );
    Store::forget_taken(&store);
    home.batch_execute("ROLLBACK").unwrap();
    store.timeline_watch().opened("another/00000002");
    let standby = meridian_changes::seat::take_items(&*open, &seat(), "bor-standby", "a standby")
        .expect("the standby is seated");
    let re_takes = Arc::new(AtomicUsize::new(0));
    let (counted, again) = (Arc::clone(&re_takes), Arc::clone(&open));
    meridian_changes::seat::retake_through(
        component,
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            counted.fetch_add(1, Ordering::SeqCst);
            meridian_changes::seat::take_items(&*again, &seat(), "bor-0", "a re-take")
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    let before = (epoch_in(&url, "control"), epoch_in(&url, "P0"));
    Store::head_epoch(&store).expect("its reach");
    store.pin_owners().expect("its naming");
    let after = (epoch_in(&url, "control"), epoch_in(&url, "P0"));
    assert_eq!(after, before, "a raise from a reach");
    assert_eq!(Store::token(&store).epoch, 0, "it holds no token");
    assert_eq!(re_takes.load(Ordering::SeqCst), 0, "a re-take from a reach");
    let now = meridian_changes::seat::now(&mut open().unwrap(), &seat()).unwrap();
    assert_eq!(
        (now.holder.as_deref(), now.epoch),
        (Some("bor-standby"), standby.token.epoch),
        "the record names the standby still"
    );
    assert_eq!(Store::take_over(&store, &items(47)).expect("raised"), 47);
    assert_eq!((epoch_in(&url, "P0"), epoch_in(&url, "P1")), (47, 47));
}

/// The forgetting beside a look in flight (DL 2026-12-25, the sync of PR
/// 1b, point 5): database 1's look has asked the record for the seat again
/// as the attempt is given up. Every store's looks are waited for before
/// any forgets, so the seat it took again is in none after. Before, each
/// store forgot by itself, database 0's first, and the look then put its
/// take into that one, with no attempt to raise it.
#[test]
fn a_look_in_flight_puts_no_take_back_into_a_store_that_forgot() {
    let component = "bor-attempt-look-in-flight";
    let (_urls, spread, _record) = two_book_databases_as(component, 2, None);
    let items = |epoch| with_items_in(epoch, &[("P0", 0, epoch), ("P1", 1, epoch)]);
    assert_eq!(Store::take_over(&spread, &items(45)).unwrap(), 45);
    let (asked, is_asked) = std::sync::mpsc::channel();
    let (answer, answered) = std::sync::mpsc::channel::<()>();
    let answered = std::sync::Mutex::new(answered);
    let taken = items(46);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            asked.send(()).unwrap();
            answered.lock().unwrap().recv().unwrap();
            Ok(meridian_changes::seat::Taken {
                token: taken.token.unwrap(),
                items: taken.items.clone(),
            })
        }),
    );
    spread.database(1).known_by("another/00000001");
    let token = |d: u32| Store::token(spread.database(d).as_ref()).epoch;
    std::thread::scope(|on| {
        let look = on.spawn(|| Store::follow_timeline(spread.database(1).as_ref()));
        is_asked.recv().unwrap();
        let forgets = on.spawn(|| Store::forget_taken(&spread));
        // Time for one that waits for no look to forget database 0's.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
        while token(0) != 0 && std::time::Instant::now() < until {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        answer.send(()).unwrap();
        look.join().unwrap().expect("the look ends");
        forgets.join().unwrap();
    });
    assert_eq!((token(0), token(1)), (0, 0), "what each store holds");
}
