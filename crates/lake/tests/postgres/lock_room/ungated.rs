//! What the gate is for: a read of a long history with nothing held back, as
//! every one was before v32, fails another session's write.

use super::*;

/// The locks `on`'s server holds in its table for sessions named `name`, the
/// few a session keeps to itself left out.
fn in_the_table(on: &mut postgres::Client, name: &str) -> i64 {
    on.query_one(
        "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
          WHERE a.application_name = $1 AND NOT l.fastpath",
        &[&name],
    )
    .unwrap()
    .get(0)
}

/// The server's lock table is full but for what one deep read takes and 40
/// more. With no gate, another member's write is recorded before the read,
/// refused as the server's table is full (SQLSTATE 53200) while the read is
/// open, and recorded once it is over: the read took the room, and the write
/// of another dataset was what failed.
#[test]
fn with_no_gate_a_deep_read_fails_another_sessions_write() {
    let lake = Lake::of(2);
    let [deep, other] = &lake.datasets[..] else {
        panic!("two")
    };
    lake.made(deep, MONTHS..4 * MONTHS);
    let reader = Arc::new(lake.member(2).with_lock_budget(0));
    let writer = lake.member(1).with_lock_budget(0);
    let write = |key: &str| writer.record(other, vec![trade(other, key, "INS-1", FROM_NS)], 2);

    let mut looks = lake.raw();
    let (go, reading) = held(&reader, deep);
    let its = in_the_table(&mut looks, "lake_room");
    go.send(()).unwrap();
    reading.join().unwrap();
    assert!(its > 14 * 3 * MONTHS as i64, "the read took {its}");

    // Locks a session keeps past its transaction, until there is room for
    // no other; then room again for the read and 40.
    let mut rest = lake.raw();
    let filled = rest.batch_execute(
        "DO $$ BEGIN
           FOR one IN 1..100000000 LOOP PERFORM pg_advisory_lock(32, one); END LOOP;
         END $$",
    );
    let full = filled.expect_err("the table has an end");
    assert_eq!(
        full.code(),
        Some(&postgres::error::SqlState::OUT_OF_MEMORY),
        "{full}"
    );
    let let_go = "SELECT count(*) FROM generate_series(1, $1::int) one
                   WHERE pg_advisory_unlock(32, one)";
    let room = i32::try_from(its).unwrap() + 40;
    let gone: i64 = rest.query_one(let_go, &[&room]).unwrap().get(0);
    assert_eq!(gone, i64::from(room));

    write("before").expect("there is room for the write alone");
    let (go, reading) = held(&reader, deep);
    let beside = write("beside");
    go.send(()).unwrap();
    reading.join().unwrap();
    let after = write("after");
    drop(rest);
    let said = beside.expect_err("the read has the room").to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    after.expect("the read is over");
}
