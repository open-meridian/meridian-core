//! How a read made in runs counts its waits (`postgres/room.rs`, `Waits`):
//! the time its request may wait in all, its reading left out of it, and
//! its caller's own deadline. The count is the request's, over every read of
//! the store it makes.

use std::time::Instant;

use meridian_budget::{Class, Process, WAIT};
use meridian_bus::read_after::within_deadline;
use meridian_changes::groups::Groups;
use meridian_lake::spread::Spread;

use super::runs::{asks_again, named, of_all, one_waits, store_of};
use super::*;

/// `ask` made for a request that came now, as a member answers it.
fn requested<T>(ask: impl FnOnce() -> T) -> T {
    let process = Process::unbounded(1);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let admitted = process.admit(Class::Rest, "a caller", 0, "a read");
    runtime.block_on(admitted).unwrap().within(ask)
}

/// A read by another thread, begun once what is in flight is done and before
/// the next run of a read asked already, that holds the share `for_`.
fn next_held(store: &Arc<PostgresStore>, lake: &Lake, for_: Duration) -> JoinHandle<()> {
    let (reads, query) = (
        Arc::clone(store),
        latest_query(&lake.datasets[0], "INS-1", true),
    );
    let held = std::thread::spawn(move || {
        let read = reads.read_each(&query, &mut |_| {
            std::thread::sleep(for_);
            Ok(())
        });
        read.unwrap();
    });
    assert!(one_waits(store), "it never asked");
    held
}

/// Its reading is no wait: a run past the member's share, asked for once the
/// first was handed on for longer than a request waits, is begun.
#[test]
fn a_run_past_the_share_is_begun_after_a_slow_one() {
    let lake = named();
    lake.made(&lake.datasets[1], MONTHS..3 * MONTHS);
    // A share of one dataset's read, and a budget of many.
    let store = lake.member(1).among(1_000);
    let store = store.with_lock_budget(1_000 * A_READ);
    let mut handed = 0;
    let read = requested(|| {
        store.read_each(&of_all(&lake, true), &mut |_| {
            if handed == 0 {
                std::thread::sleep(WAIT + Duration::from_millis(100));
            }
            handed += 1;
            Ok(())
        })
    });
    read.unwrap();
    assert_eq!(handed, 4);
}

/// Such a run waits for room what is left of the time its request may.
#[test]
fn a_run_after_a_slow_one_waits_for_room_that_comes() {
    let lake = named();
    lake.made(&lake.datasets[1], MONTHS..3 * MONTHS);
    let member = Narrowed::at(&lake, 3 * A_READ);
    let (store, query) = (Arc::clone(&member.store), of_all(&lake, true));
    let reading = std::thread::spawn(move || {
        let mut handed = 0;
        let read = requested(|| {
            store.read_each(&query, &mut |_| {
                if handed == 0 {
                    std::thread::sleep(WAIT + Duration::from_millis(100));
                }
                handed += 1;
                Ok(())
            })
        });
        read.map(|()| handed)
    });
    assert!(soon(|| member.waiting() == 1), "it never waited");
    std::thread::sleep(WAIT / 3);
    assert_eq!(member.waiting(), 1, "it had no room");
    let _beside = member.widened(&lake);
    assert_eq!(reading.join().unwrap().unwrap(), 4);
}

/// Every run's wait is of the one time: two that pass it together are
/// refused for load as it ends, and not before for what was spent reading.
#[test]
fn the_waits_of_two_runs_are_counted_together() {
    let lake = named();
    let store = Arc::new(lake.member(2).with_lock_budget(A_READ));
    let (mut handed, mut others) = (0, Vec::new());
    let mut done = Instant::now();
    let refused = requested(|| {
        store.read_each(&of_all(&lake, true), &mut |_| {
            if handed == 1 {
                std::thread::sleep(WAIT / 2);
            }
            let held = [WAIT * 2 / 3, WAIT * 2][handed];
            others.push(next_held(&store, &lake, held));
            handed += 1;
            done = Instant::now();
            Ok(())
        })
    });
    let waited = done.elapsed();
    let said = asks_again(refused);
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert_eq!(handed, 2);
    assert!(waited > WAIT / 6, "its reading was counted: {waited:?}");
    assert!(waited < WAIT / 2, "it waited anew: {waited:?}");
    for other in others {
        other.join().unwrap();
    }
}

/// A run waits no longer than its caller does, less the answer's way back.
#[test]
fn a_run_is_not_waited_for_past_its_callers_deadline() {
    let lake = named();
    let store = Arc::new(lake.member(2).with_lock_budget(A_READ));
    let by = Instant::now() + Duration::from_secs(1);
    let mut other = None;
    let refused = within_deadline(Some(by), || {
        store.read_each(&of_all(&lake, true), &mut |_| {
            assert!(other.is_none(), "a second run");
            other = Some(next_held(&store, &lake, Duration::from_secs(2)));
            Ok(())
        })
    });
    assert!(Instant::now() < by, "its caller had gone");
    asks_again(refused);
    other.unwrap().join().unwrap();
}

/// The pool's time for a session is each run's own: a read longer than it
/// begins its later runs.
#[test]
fn a_read_longer_than_the_pools_wait_begins_its_later_runs() {
    let lake = named();
    let waits = Duration::from_millis(500);
    let store = store_of(&lake, A_READ).with_waits(waits);
    let mut handed = 0;
    let read = store.read_each(&of_all(&lake, true), &mut |_| {
        std::thread::sleep(waits * 2 / 3);
        handed += 1;
        Ok(())
    });
    read.unwrap();
    assert_eq!(handed, 4);
}

/// Longer than a request waits.
const SLOW: Duration = Duration::from_millis(1_600);

/// `query`'s rows, the first of them handed on for `for_`.
fn read_for(store: &dyn Store, query: &Query, for_: Duration) -> Vec<Observation> {
    let mut rows = Vec::new();
    let read = store.read_each(query, &mut |row| {
        if rows.is_empty() {
            std::thread::sleep(for_);
        }
        rows.push(row);
        Ok(())
    });
    read.unwrap();
    rows
}

/// A page chooses its rows and then reads them, two reads of the store: a
/// choosing longer than a request waits leaves the rows' read its room,
/// whether the choosing asked for any or named its few months.
#[test]
fn a_pages_rows_past_the_share_are_read_after_a_slow_choosing() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    lake.made(dataset, MONTHS..3 * MONTHS);
    // A share of a third of the dataset's read, and a budget of many.
    let store = lake.member(1).among(1_000);
    let store = store.with_lock_budget(1_000 * A_READ);
    let of_its_months = Query {
        when: When::Range {
            from_ns: FROM_NS,
            until_ns: FROM_NS + 1,
        },
        latest_only: false,
        ..latest_query(dataset, "INS-1", false)
    };
    for choosing in [latest_query(dataset, "INS-1", true), of_its_months] {
        let rows = requested(|| {
            let chosen = read_for(&store, &choosing, SLOW);
            let places: Vec<_> = chosen.iter().map(place_of).collect();
            store.rows_at(DataType::Trade, &places, 0)
        });
        assert_eq!(keys_of(&rows.unwrap()), ["m0"], "{:?}", choosing.when);
    }
}

/// A read over two databases is one read of the store in each: the first's
/// slow rows leave the second its room.
#[test]
fn a_read_past_the_share_in_a_second_database_is_made_after_a_slow_first() {
    let of_its_group = |(group, url): (u32, Scratch)| {
        let mut lake = Lake::on(url, 0);
        let dataset = owned_by(group);
        let row = trade(&dataset, "m0", "INS-1", FROM_NS);
        lake.member(1).record(&dataset, vec![row], 1).unwrap();
        lake.made(&dataset, 1..3 * MONTHS);
        lake.datasets.push(dataset);
        lake
    };
    let lakes: Vec<Lake> = (0..).zip(databases(2)).map(of_its_group).collect();
    let groups = Groups::new(0, 2).unwrap();
    let tables = LockTables::default();
    let stores = lakes.iter().enumerate().map(|(d, lake)| {
        let store = lake.member(1).with_groups(groups).with_databases(2);
        let store = store.in_database(d as u32).among(1_000).sharing(&tables);
        Arc::new(store.with_lock_budget(1_000 * A_READ))
    });
    let lake = Spread::new(stores.collect(), groups);
    lake.adopt().unwrap();
    let mut query = latest_query(&lakes[0].datasets[0], "INS-1", true);
    query.datasets.extend(lakes[1].datasets.iter().cloned());
    let rows = requested(|| read_for(&lake, &query, SLOW));
    let of: Vec<_> = rows.iter().map(|row| row.dataset().to_string()).collect();
    assert_eq!(of, query.datasets);
}

/// Two reads of one request, each answered where another holds the share:
/// their waits are of the one time, and what is done between them is not.
#[test]
fn the_waits_of_two_reads_of_one_request_are_counted_together() {
    let lake = Lake::of(2);
    let store = Arc::new(lake.member(3).with_lock_budget(A_READ));
    let (go, first) = held(&store, &lake.datasets[0]);
    let lets_go = std::thread::spawn(move || {
        std::thread::sleep(WAIT * 2 / 3);
        go.send(()).unwrap();
        first.join().unwrap();
    });
    let (refused, waited, (go, second)) = requested(|| {
        read(&store, &lake.datasets[1]).unwrap();
        let other = held(&store, &lake.datasets[0]);
        std::thread::sleep(WAIT / 2);
        let asked = Instant::now();
        let refused = read(&store, &lake.datasets[1]);
        (refused.map(drop), asked.elapsed(), other)
    });
    let said = asks_again(refused);
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert!(waited > WAIT / 6, "the work was counted: {waited:?}");
    assert!(waited < WAIT / 2, "it waited anew: {waited:?}");
    go.send(()).unwrap();
    second.join().unwrap();
    lets_go.join().unwrap();
}

/// A request's later read waits no longer than its caller does, less the
/// answer's way back.
#[test]
fn a_later_read_is_not_waited_for_past_its_callers_deadline() {
    let lake = Lake::of(2);
    let store = Arc::new(lake.member(3).with_lock_budget(A_READ));
    let (refused, by, (go, other)) = requested(|| {
        let by = Instant::now() + Duration::from_secs(1);
        within_deadline(Some(by), || {
            read(&store, &lake.datasets[1]).unwrap();
            let other = held(&store, &lake.datasets[0]);
            let refused = read(&store, &lake.datasets[1]);
            (refused.map(drop), by, other)
        })
    });
    assert!(Instant::now() < by, "its caller had gone");
    asks_again(refused);
    go.send(()).unwrap();
    other.join().unwrap();
}

/// A write past the share whose request worked its whole wait before it
/// first asked for room is recorded all the same, where it is alone; not
/// where its caller's own deadline is past.
#[test]
fn a_write_past_the_share_is_recorded_after_its_requests_slow_work() {
    let lake = Lake::of(1);
    let (store, dataset) = (lake.member_of(A_WRITE - 1), &lake.datasets[0]);
    let asked = |key: &str, by: Duration| {
        let row = vec![trade(dataset, key, "INS-1", FROM_NS + 1)];
        within_deadline(Some(Instant::now() + by), || {
            requested(|| {
                std::thread::sleep(WAIT + Duration::from_millis(100));
                store.record(dataset, row, 2)
            })
        })
    };
    assert_eq!(asked("m1", 20 * WAIT).unwrap().recorded, 1);
    let refused = asked("m2", WAIT).unwrap_err();
    assert!(matches!(refused, StoreError::Overloaded(_)), "{refused:?}");
}
