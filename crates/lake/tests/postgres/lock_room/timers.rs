//! What the lake's own timers send, which no caller waits on: they take
//! their turn at the gate as a read does, so no write waits behind them.

use super::*;

/// Each round locks every month of its dataset's ranges: it waits its turn
/// before it holds a head, is refused by its time with nothing removed, and
/// the next round removes them.
#[test]
fn retention_past_the_share_waits_its_turn_and_the_next_round_removes() {
    let lake = Lake::of(2);
    let [dataset, other] = &lake.datasets[..] else {
        panic!("two")
    };
    let its_own = 16 * MONTHS;
    let store = lake.member(4).with_waits(Duration::from_millis(300));
    let store = Arc::new(store.with_lock_budget(its_own));
    let round = || store.remove_before(dataset, 2, "a test's", 3);
    let (go, reading) = held(&store, other);
    let waits = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        std::thread::spawn(move || store.remove_before(&dataset, 2, "a test's", 3))
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    assert_eq!(lake.begun(), 1, "the read's alone: it holds nothing");
    let said = waits.join().unwrap().unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    go.send(()).unwrap();
    reading.join().unwrap();
    assert_eq!(round().unwrap(), 1, "the next round's");
    assert_eq!(store.locks_in_flight().1, 0);
}

/// No wait makes room for one past the whole budget, and what its dataset's
/// licence says is not kept is removed all the same: it goes alone.
#[test]
fn retention_past_the_whole_budget_goes_alone() {
    let lake = Lake::of(2);
    let store = lake.member(2).with_lock_budget(A_READ);
    let removed = store.remove_before(&lake.datasets[0], 2, "a test's", 3);
    assert_eq!(removed.unwrap(), 1);
}

/// The scrub reads and writes every month the lake keeps, on a store of its
/// own beside its member's: it waits its turn at the member's gate, holding
/// nothing. Refused room by its time, the round ends in the words of a full
/// lock table, which are no finding, and the next does it.
#[test]
fn a_scrub_past_the_share_waits_its_turn_and_the_next_round_scrubs() {
    let lake = Lake::of(2);
    let tables = LockTables::default();
    let store = lake.member(4).sharing(&tables);
    let store = Arc::new(store.with_lock_budget(16 * 2 * MONTHS));
    let scrubs = lake.member(1).with_waits(Duration::from_millis(300));
    let scrubs = Arc::new(scrubs.sharing(&tables));
    let (go, reading) = held(&store, &lake.datasets[0]);
    let waits = {
        let scrubs = Arc::clone(&scrubs);
        std::thread::spawn(move || scrubs.scrub())
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    assert_eq!(lake.begun(), 1, "the read's alone: it holds nothing");
    let said = waits.join().unwrap().unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    go.send(()).unwrap();
    reading.join().unwrap();
    let scrubbed = scrubs.scrub().unwrap();
    assert_eq!((scrubbed.checked, scrubbed.findings.len()), (2, 0));
    assert_eq!(store.locks_in_flight().1, 0);
}

/// A scrub's place is each statement's, given back before the next is asked
/// for: a read asked meanwhile goes between two of them, not after them all.
#[test]
fn a_scrub_gives_its_place_back_between_its_statements() {
    let lake = Lake::of(2);
    let dataset = lake.datasets[0].clone();
    let every_month_written = 16 * 2 * MONTHS;
    let tables = LockTables::default();
    let store = lake.member(4).sharing(&tables);
    let store = Arc::new(store.with_waits(Duration::from_secs(20)));
    let scrubs = lake.member(1).with_waits(Duration::from_secs(20));
    let scrubs = scrubs
        .sharing(&tables)
        .with_lock_budget(every_month_written);
    // A row with no digest, held: the scrub's first statement stops at it.
    let mut raw = lake.raw();
    raw.execute("UPDATE lake_row SET digest = NULL", &[])
        .unwrap();
    let mut row = raw.transaction().unwrap();
    row.execute("SELECT 1 FROM lake_row FOR UPDATE", &[])
        .unwrap();
    let scrubbing = std::thread::spawn(move || scrubs.scrub());
    let in_flight = || store.locks_in_flight().1;
    assert!(
        soon(|| in_flight() == every_month_written),
        "{} counted",
        in_flight()
    );
    let reading = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || held(&store, &dataset))
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    row.rollback().unwrap();
    let (go, reading) = reading.join().unwrap();
    // Stopped at its row: the scrub's next statement waits for it.
    assert!(soon(|| store.locks_in_flight().2 == 1), "the scrub is done");
    assert_eq!(in_flight(), A_READ);
    assert!(!scrubbing.is_finished());
    go.send(()).unwrap();
    reading.join().unwrap();
    let scrubbed = scrubbing.join().unwrap().unwrap();
    assert_eq!((scrubbed.filled, scrubbed.checked), (2, 2));
}
