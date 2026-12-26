//! How a read made in runs counts its waits (`postgres/room.rs`, `Waits`):
//! the time its request may wait in all, its reading left out of it, and
//! its caller's own deadline.

use std::time::Instant;

use meridian_budget::{Class, Process, WAIT};
use meridian_bus::read_after::within_deadline;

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
