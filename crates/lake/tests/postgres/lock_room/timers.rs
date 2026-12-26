//! What the lake's own timers send, which no caller waits on: they take
//! their turn at the gate as a read does, so no write waits behind them.

use super::*;

/// Retention names no range, so each round locks every month the lake keeps:
/// it waits its turn before it holds a head, is refused by its time with
/// nothing removed, and the next round removes them.
#[test]
fn retention_past_the_share_waits_its_turn_and_the_next_round_removes() {
    let lake = Lake::of(2);
    let [dataset, other] = &lake.datasets[..] else {
        panic!("two")
    };
    let every = 2 * 16 * MONTHS;
    let mut raw = lake.raw();
    let mut tx = raw.transaction().unwrap();
    let sql = "DELETE FROM lake_row WHERE dataset = $1 AND recorded_at_ns < 2";
    tx.execute(sql, &[dataset]).unwrap();
    let locks: i64 = tx
        .query_one(
            "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND relation IS NOT NULL",
            &[],
        )
        .unwrap()
        .get(0);
    tx.rollback().unwrap();
    assert!(locks > 14 * 2 * MONTHS as i64, "every month's: {locks}");

    let store = lake.member(4).with_waits(Duration::from_millis(300));
    let store = Arc::new(store.with_lock_budget(every));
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
