//! The captured stores' raise against a raise still committing (debug-234,
//! 2026-12-12), on the configuration store's database.

use super::*;

/// Polls `query` (one row, one bool) until it answers true, for at most ten
/// seconds.
fn until(
    client: &mut postgres::Client,
    query: &str,
    params: &[&(dyn postgres::types::ToSql + Sync)],
) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !client.query_one(query, params).unwrap().get::<_, bool>(0) {
        assert!(std::time::Instant::now() < deadline, "never: {query}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// debug-234 (2026-12-12): a raise not yet committed -- its COMMIT waiting
/// on a synchronous standby, or simply not sent yet -- holds the head rows
/// it raised, and nobody sees its epoch. A second raise begun meanwhile
/// (another taker's, past its ending of deposed writers before the first
/// took its rows) must not compute its epoch from what it saw before the
/// first committed: once the first commits, the second's epoch is past the
/// first's, never the same. Before the raise took its head rows first, the
/// second raised to the first's epoch again, and its takeover was refused on
/// the takeover table's key (23505): the second taker failed. (Where nothing
/// keyed the epoch, it would have been two takeovers at one epoch.)
///
/// The first is held uncommitted by the test itself: no server-wide setting
/// is changed, so nothing outlives a test killed mid-way (review-b1-pr1 F4).
#[test]
fn a_raise_begun_while_another_is_uncommitted_takes_the_epoch_past_it() {
    let (url, store) = store_at("raise");
    assert_eq!(store.adopt().unwrap(), 1);
    let mut watch = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut first = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut first = first.transaction().unwrap();
    assert_eq!(
        meridian_config::postgres::CHANGES
            .raise(
                &mut first,
                &meridian_changes::TookOver::unnamed("the first")
            )
            .unwrap()
            .0
            .epoch,
        2,
        "the first raise, not yet committed"
    );
    let (pid_sent, pid) = std::sync::mpsc::channel();
    let second = {
        let url = url.clone();
        std::thread::spawn(move || {
            let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            let mut tx = client.transaction().unwrap();
            let own: i32 = tx.query_one("SELECT pg_backend_pid()", &[]).unwrap().get(0);
            pid_sent.send(own).unwrap();
            let raised = meridian_config::postgres::CHANGES
                .raise(&mut tx, &meridian_changes::TookOver::unnamed("the second"))
                .and_then(|(token, _)| tx.commit().map(|()| token.epoch));
            // The database's own words where it refused.
            raised.map_err(|refused| format!("{:?}", refused.as_db_error()))
        })
    };
    let second_pid: i32 = pid.recv().unwrap();
    // The second raise is waiting on the first's rows.
    until(
        &mut watch,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE pid = $1 AND wait_event_type = 'Lock')",
        &[&second_pid],
    );
    first.commit().unwrap();
    let second = second.join().unwrap();
    assert_eq!(
        second,
        Ok(3),
        "the second raise is past the first's epoch, and its takeover recorded"
    );
    let raised: Vec<(i64, i64)> = watch
        .query(
            &format!(
                "SELECT epoch, count(*) FROM {}.config_writer_took_over GROUP BY epoch ORDER BY epoch",
                url.name()
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(raised, vec![(2, 1), (3, 1)], "one takeover row per epoch");
}
