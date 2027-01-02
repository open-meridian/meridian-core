//! The ownership record silent as a frozen server is, and what asks it
//! outside a read's look for its datasets: a member's start, a writer's
//! take, a move and its let-go. Each is refused or left in time, and holds
//! nothing behind it (M2 6.1; T12).

use super::super::moves::mover_of;
use super::super::reads::{moved_away, reader};
use super::super::split::seeded;
use super::record::{in_time, Record};
use super::*;
use meridian_changes::moves::points;
use meridian_changes::seat::CONTROL_SILENT;
use meridian_lake::partition_moves::{Asked, Ended};
use std::sync::atomic::{AtomicUsize, Ordering};

/// One ask of a store, refused in its words.
type Ask = Box<dyn FnOnce(&PostgresStore) -> Result<(), String> + Send>;

/// `said` refuses by the record's silence, to be asked again.
fn by_the_record<T: std::fmt::Debug, E: std::fmt::Display>(what: &str, said: Result<T, E>) {
    let refused = said.map_err(|failed| failed.to_string());
    let refused = refused.expect_err(what);
    assert!(refused.contains(CONTROL_SILENT), "{what}: {refused}");
}

/// What a member asks as it starts: what it does not reach, on its timer
/// too, and at the first read where that has not been answered; the group
/// of each range nobody named; and, at its take, the rows its take did not
/// answer.
#[test]
fn a_members_start_waits_in_time_for_a_record_that_never_answers() {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(0, "start");
    let kept = seeded("lake_record_start", 2, &[]);
    let record = Record::behind(&kept);
    let (stores, _member) = lake.fresh();
    let store = stores[0].clone();
    store.places_through_record(record.open.clone(), mover_of(&kept));
    record.hangs_after(0);
    let asks: [(&str, Ask); 4] = [
        ("the look", Box::new(|store| store.look_out_of_reach())),
        (
            "the first read",
            Box::new(move |store| {
                let read = store.read(&first_day(&dataset, &subject));
                read.map(|_| ()).map_err(|failed| failed.to_string())
            }),
        ),
        (
            "the pin",
            Box::new(|store| {
                let pinned = store.pin_owners().map(|_| ());
                pinned.map_err(|failed| failed.to_string())
            }),
        ),
        (
            "the take",
            Box::new(|store| {
                let took = store.take_over(&meridian_changes::TookOver {
                    member: "lake-0".into(),
                    token: Some(meridian_changes::token::Token {
                        generation: 1,
                        epoch: 9,
                    }),
                    ..meridian_changes::TookOver::unnamed("a test's take")
                });
                took.map(|_| ()).map_err(|failed| failed.to_string())
            }),
        ),
    ];
    for (what, ask) in asks {
        let (store, before) = (store.clone(), record.opened());
        by_the_record(what, in_time(move || ask(&store)));
        assert_eq!(record.opened() - before, 1, "{what} asks once");
    }
    record.answers();
    store.look_out_of_reach().expect("the record answers");
}

/// A read delivered to a member that has not heard yet where the lake's
/// ranges are: refused UNAVAILABLE with a retry-after, the control database
/// named. Before, in words alone, with no status.
#[test]
fn a_read_delivered_before_the_record_says_what_is_in_reach_is_told_to_be_asked_again() {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(0, "reach");
    let kept = seeded("lake_record_reach", 2, &[]);
    let record = Record::behind(&kept);
    let (stores, _member) = lake.fresh();
    let store = stores[0].clone();
    store.places_through_record(record.open.clone(), mover_of(&kept));
    record.hangs_after(0);
    let refused = in_time(move || {
        meridian_bus::routing::asked::within_any(|| {
            let read = store.read(&first_day(&dataset, &subject)).map(drop);
            read.map_err(|failed| failed.on_the_bus())
        })
    });
    let refused = refused.expect_err("a read before the record answers");
    let status = meridian_bus::read_refusal_status(&refused).map(|(status, _, _)| status);
    let unavailable = Some(meridian_bus::RefusalStatus::Unavailable);
    assert_eq!(status, unavailable, "{refused}");
    let after = meridian_bus::refusal_retry_after(&refused);
    assert_eq!(after, Some(1), "{refused}");
    assert!(refused.contains(CONTROL_SILENT), "{refused}");
}

/// A move by hand reads its range's row before it is intended, under the
/// lock every move takes: refused in time, nothing intended, and the next
/// is made.
#[test]
fn a_move_refused_by_a_record_that_never_answers_holds_no_other() {
    let (a, record, _mover, seated) = moved_away("lake-record-intent");
    let record = Record::behind(&record);
    let mover = Arc::new(a.mover().through_record(record.open.clone(), seated));
    let run = || {
        let (mover, dataset) = (mover.clone(), a.dataset.clone());
        in_time(move || mover.run(&dataset, 0, &Asked::default()))
    };
    // Which database the range is in, then its row.
    for answered in 0..3 {
        record.hangs_after(answered);
        by_the_record("the move", run());
        record.answers();
    }
    let home = run();
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
}

/// The let-go of what a move left of its latest versions reads the range's
/// row after the switch: not answered, the move is made all the same, in
/// time, and the let-go is the sweep's.
#[test]
fn a_move_whose_let_go_the_record_never_answers_is_made_in_time() {
    let (a, record, _mover, seated) = moved_away("lake-record-let-go");
    let record = Arc::new(Record::behind(&record));
    let mover = Arc::new(
        a.mover()
            .through_record(record.open.clone(), seated.clone()),
    );
    let (hangs, asked) = (record.clone(), Arc::<AtomicUsize>::default());
    let from = asked.clone();
    let as_it_lets_go = Arc::new(move |_: &str| {
        from.store(hangs.opened(), Ordering::SeqCst);
        hangs.hangs_after(0);
        Ok(())
    });
    points::arm("lake.copies.let-go", &a.dataset, as_it_lets_go);
    let (moves, dataset) = (mover.clone(), a.dataset.clone());
    let home = in_time(move || moves.run(&dataset, 0, &Asked::default()));
    points::disarm("lake.copies.let-go", &a.dataset);
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
    assert_eq!(record.opened() - asked.load(Ordering::SeqCst), 1);
    record.answers();
    in_time(move || mover.sweep());
    let reader = reader(&a, record.open.clone(), &seated);
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
}

/// What `ask` refuses with, made for a request whose caller waits 700 ms
/// more: before its caller is gone, and sooner than a silent database or
/// record is given up on.
fn refused_to_a_request(what: &str, ask: impl FnOnce() -> Result<(), StoreError>) -> String {
    const LEFT: Duration = Duration::from_millis(700);
    let began = std::time::Instant::now();
    let refused = meridian_bus::read_after::within_deadline(Some(began + LEFT), ask);
    let refused = refused.expect_err(what).to_string();
    let took = began.elapsed();
    assert!(took < LEFT, "{what}: {took:?}, {refused}");
    refused
}

/// A write and a read whose database is silent are refused before their
/// caller is gone, however little it waits, and mark it: the next ask is
/// refused by its name, at once.
#[test]
fn a_request_to_a_silent_database_is_refused_before_its_caller_is_gone() {
    let mut lake = Lake::new();
    let (dataset, subject) = lake.standing_in(0, "late");
    let silence = meridian_changes::scratch::silence::Silence::before(&lake.urls[0]);
    lake.reached[0] = silence.through(&lake.urls[0]);
    // Never dropped: a session with a server that never answers.
    let (stores, member) = lake.fresh();
    let (store, _member) = (stores[0].clone(), std::mem::ManuallyDrop::new(member));
    write(&_member, &dataset, &subject, 2).unwrap();
    silence.falls();
    refused_to_a_request("a write", || write(&_member, &dataset, &subject, 3));
    std::thread::sleep(meridian_changes::as_read::ANSWERS_WITHIN);
    let named = refused_to_a_request("a read", || {
        store.read(&first_day(&dataset, &subject)).map(drop)
    });
    assert!(
        named.contains(meridian_changes::answering::NOT_ANSWERING),
        "{named}"
    );
}

/// A dataset's first write reads its row in the record: one that never
/// answers refuses it before its caller is gone, and the same write is made
/// once the record answers.
#[test]
fn a_first_write_beside_a_silent_record_is_refused_before_its_caller_is_gone() {
    let lake = Lake::new();
    let kept = seeded("lake_record_late", 2, &[]);
    let record = Record::behind(&kept);
    let (stores, _member) = lake.fresh();
    let store = stores[0].clone();
    store.places_through_record(record.open.clone(), mover_of(&kept));
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:late{n}")))
        .find(|dataset| owner(dataset, 2) == 0)
        .unwrap();
    let begins = || {
        let rows = vec![day(&dataset, "LCL-LATE", 1)];
        store.record(&dataset, rows, 1_001).map(drop)
    };
    record.hangs_after(0);
    // Its caller's time ends before the record is taken for silent, and the
    // refusal says that.
    let refused = refused_to_a_request("a first write", begins);
    let ended = refused.contains(meridian_changes::seat::CALLERS_TIME_ENDED);
    assert!(ended && !refused.contains(CONTROL_SILENT), "{refused}");
    assert_eq!(lake.heads(0, &dataset), 0);
    record.answers();
    begins().unwrap();
    assert_eq!(lake.rows(0, &dataset), 1);
}

/// `act` done while every session of `store`, a pool of two in the database
/// at `url`, is held by a read that waits, its database answering.
fn with_every_session_held<T>(url: &str, store: &PostgresStore, act: impl FnOnce() -> T) -> T {
    let mut locks = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let mut locked = locks.transaction().unwrap();
    locked
        .batch_execute("LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    std::thread::scope(|threads| {
        for _ in 0..2 {
            threads.spawn(|| store.head_epoch());
        }
        let waits = "SELECT count(*) FROM pg_locks
                      WHERE NOT granted AND relation = 'lake_change_head'::regclass";
        let began = std::time::Instant::now();
        while locked.query_one(waits, &[]).unwrap().get::<_, i64>(0) < 2 {
            let waited = began.elapsed();
            assert!(waited < std::time::Duration::from_secs(4), "never held");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let done = act();
        locked.rollback().unwrap();
        done
    })
}

/// `refused`, as the bus carries it, is for load and says when to ask again.
fn is_for_load(refused: &str) {
    let reason = meridian_bus::read_refusal(refused).map(|(reason, ..)| reason);
    let overloaded = meridian_pb::v1::RefusalReason::Overloaded as i32;
    assert_eq!(reason, Some(overloaded), "{refused}");
    let after = meridian_bus::refusal_retry_after(refused);
    assert_eq!(after, Some(1), "{refused}");
}

/// Every session held by reads that wait, their database answering: an ask
/// by a request is refused for load as its own time ends, with a retry-after
/// (M3 4.5, check 3), and not as a database that does not answer.
#[test]
fn a_request_that_no_session_is_free_for_is_refused_for_load() {
    let (url, store) = isolated("no_session");
    let refused = with_every_session_held(&url, &store, || {
        let ends = std::time::Instant::now() + std::time::Duration::from_millis(800);
        let asked = || store.head_epoch().map(drop);
        meridian_bus::read_after::within_deadline(Some(ends), asked)
    });
    is_for_load(&refused.expect_err("no session is free").on_the_bus());
}

/// So is a write, as its one wait for a session ends: half of what its
/// caller waits, never asked again in the other half, as a write a move
/// holds is (M3 4.5, check 3). Nothing of it is recorded.
#[test]
fn a_write_that_no_session_is_free_for_is_refused_as_its_wait_ends() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (url, store) = isolated("no_session_write");
    let (store, dataset) = (Arc::new(store), unique("coinbase-1:full"));
    let (bus, _lake) = ha_lake_and_bus(store.clone(), store.groups(), "coinbase-1", &dataset);
    let sent = |key: &str| {
        let write = a_callers_write(&dataset, key, "LCL-FULL", 1, 0).envelope;
        let stamp = meridian_bus::Stamp {
            account_scope: Some(vec![]),
            ..Default::default()
        };
        let asked = bus.call_stamped(
            meridian_lake::service::RECORD_TRADES,
            "meridian.v1.RecordTradesRequest",
            write.payload,
            None,
            // Half of it may end within one of the wait's looks at a quiet
            // database, which is cut short then and changes nothing.
            Some(Duration::from_secs(5)),
            &stamp,
        );
        runtime
            .block_on(asked)
            .map_err(|refused| refused.to_string())
    };
    sent("before").expect("recorded");
    let (refused, took) = with_every_session_held(&url, &store, || {
        let began = std::time::Instant::now();
        (sent("held"), began.elapsed())
    });
    let refused = refused.expect_err("no session is free");
    // After the bus's own words, which name the handler.
    is_for_load(refused.split_once("failed: ").expect("refused").1);
    // Its half, a look within it or not, and the way back.
    assert!(took < Duration::from_secs(3), "{took:?}: {refused}");
    assert_eq!(versions(&url, &dataset, "held"), 0, "{refused}");
}

/// A write past its member's share of its server's locks asks the server for
/// room first, and waits for a session for that no longer than the store's
/// own time, sooner than its request's: refused for load all the same,
/// nothing said of a record of it.
#[test]
fn a_write_whose_look_for_room_finds_no_session_is_refused_for_load() {
    let (url, store) = isolated("no_session_room");
    let store = store.among(200).with_lock_budget(10_000);
    let store = store.with_waits(Duration::from_millis(300));
    let dataset = unique("coinbase-1:room-full");
    let record = |key: &str, at| {
        store
            .record(&dataset, vec![trade(&dataset, key, "INS-1", at)], at)
            .map(drop)
    };
    record("before", 1).expect("recorded");
    let (share, ..) = store.locks_in_flight();
    assert!(share.is_some_and(|share| share < 144), "{share:?}");
    let refused = with_every_session_held(&url, &store, || {
        let ends = std::time::Instant::now() + Duration::from_secs(20);
        meridian_bus::read_after::within_deadline(Some(ends), || record("held", 2))
    });
    let refused = refused.expect_err("no session is free");
    assert!(matches!(refused, StoreError::NoneFree(_)), "{refused:?}");
    let refused = refused.on_the_bus();
    is_for_load(&refused);
    assert!(!refused.contains("may be recorded"), "{refused}");
    assert_eq!(versions(&url, &dataset, "held"), 0, "{refused}");
}
