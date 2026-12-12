//! The captured stores' raise against a raise still committing (debug-234,
//! 2026-12-12), on the configuration store's database.

use super::*;

/// The server's synchronous standby named, and none there, while the test
/// holds it; named no more as it ends, however it ends: every commit that
/// waits for a standby waits until then. The test database's sessions commit
/// locally (e2e/postgres-for-tests.yaml), so only a session that asks to
/// wait does.
struct NoStandby(String);

impl NoStandby {
    fn named(url: &str) -> NoStandby {
        let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
        admin
            .batch_execute("ALTER SYSTEM SET synchronous_standby_names = 'nobody'")
            .unwrap();
        admin.batch_execute("SELECT pg_reload_conf()").unwrap();
        NoStandby(url.to_string())
    }
}

impl Drop for NoStandby {
    fn drop(&mut self) {
        if let Ok(mut admin) = postgres::Client::connect(&self.0, postgres::NoTls) {
            let _ = admin.batch_execute("ALTER SYSTEM RESET synchronous_standby_names");
            let _ = admin.batch_execute("SELECT pg_reload_conf()");
        }
    }
}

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

/// debug-234 (2026-12-12): a raise whose COMMIT waits on a synchronous
/// standby that is not there holds the head rows it raised, and nobody sees
/// its epoch. A second raise begun meanwhile -- another taker's, past its
/// ending of deposed writers before the first took its rows -- must not
/// compute its epoch from what it saw before the first ended: once the
/// first is ended (the next taker's `pg_terminate_backend`, which leaves it
/// committed locally) the second's epoch is past the first's, never the
/// same. Before the raise took its head rows first, the second raised to
/// the first's epoch again, and its takeover was refused on the takeover
/// table's key (23505): the second taker failed. (Where nothing keyed the
/// epoch, it would have been two takeovers at one epoch.)
#[test]
fn a_raise_begun_while_another_waits_on_its_standby_takes_the_epoch_past_it() {
    let (url, store) = store_at("raise");
    assert_eq!(store.adopt().unwrap(), 1);
    // The first taker's connection commits on the standby, and is named.
    let held = format!(
        "{url}%20-csynchronous_commit%3Don%20-capplication_name%3D{}",
        url.name()
    );
    let first = PostgresStore::connect(&held, 1).unwrap();
    let mut watch = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let standby = NoStandby::named(&url);
    let waiting = std::thread::spawn(move || {
        first.take_over(&meridian_changes::TookOver::unnamed("the first"))
    });
    until(
        &mut watch,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE application_name = $1 AND wait_event = 'SyncRep')",
        &[&url.name()],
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
                .and_then(|epoch| tx.commit().map(|()| epoch));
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
    // The next taker ends the first: committed locally, and seen.
    let ended: bool = watch
        .query_one(
            "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
              WHERE application_name = $1",
            &[&url.name()],
        )
        .unwrap()
        .get(0);
    assert!(ended);
    drop(standby);
    assert!(
        waiting.join().unwrap().is_err(),
        "the first taker never heard its COMMIT answered"
    );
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
