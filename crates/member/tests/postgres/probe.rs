//! The probe's reads of a member's database, against Postgres.

use std::time::{Duration, Instant};

fn client() -> postgres::Client {
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    );
    postgres::Client::connect(&url, postgres::NoTls).unwrap()
}

/// Review finding 13: the partitions are read inside the database path's
/// bound, so a slow read of them -- a count over a large book -- must not
/// use that bound up and have a healthy database reported as not
/// answering. It is given a second of its own; past it the probe says no
/// partitions, and the session answers what is asked next.
#[test]
fn a_slow_read_of_the_partitions_is_given_up_and_the_session_answers_on() {
    let mut client = client();
    // The lake's partitions, as slow to read as a count over a large book:
    // this session's own, in place of the table.
    client
        .batch_execute(
            "CREATE TEMP VIEW lake_partition AS \
             SELECT 'feed:prices'::text AS dataset, 0 AS writer_group FROM pg_sleep(4)",
        )
        .unwrap();
    let began = Instant::now();
    let read = meridian_member::probe::partitions_read(&mut client, "lake");
    assert_eq!(read, None, "a read past its bound says no partitions");
    assert!(
        began.elapsed() < Duration::from_secs(2),
        "the read was waited for {:?}",
        began.elapsed()
    );
    // The bound was the read's alone: the session's own is as it was.
    let bound: String = client
        .query_one("SHOW statement_timeout", &[])
        .unwrap()
        .get(0);
    assert_eq!(bound, "0");
    let one: i32 = client.query_one("SELECT 1", &[]).unwrap().get(0);
    assert_eq!(one, 1);
}

/// Review finding F7 (batch n): a store over several databases (step 3d)
/// scrubs each, each run kept in its own database; the probe reads every
/// one and says the oldest "not complete since", naming its database. It
/// read database 0's alone, so a scrub that stopped completing in another
/// was never said.
#[test]
fn a_late_scrub_in_any_of_a_stores_databases_is_said_naming_its_database() {
    use meridian_clock::Clock as _;
    const DAY: i64 = 86_400_000_000_000;
    let base = std::env::var("MERIDIAN_TEST_DATABASE_URL").unwrap();
    let tag = format!(
        "probe_scrubs_{}_{}",
        std::process::id(),
        meridian_clock::SystemClock.now_ns() % 1_000_000_007
    );
    let databases: Vec<meridian_changes::scratch::Scratch> = (0..2)
        .map(|d| meridian_changes::scratch::Scratch::schema(&base, &format!("{tag}_{d}")))
        .collect();
    let now_ns = meridian_clock::SystemClock.now_ns();
    // Database 0 scrubbed a day ago; database 1 not since nine days ago
    // (the interval is seven).
    for (database, finished) in databases.iter().zip([now_ns - DAY, now_ns - 9 * DAY]) {
        let mut client = postgres::Client::connect(database, postgres::NoTls).unwrap();
        client
            .batch_execute(&meridian_changes::integrity::tables_sql("lake"))
            .unwrap();
        client
            .execute(
                "INSERT INTO lake_scrub
                     (started_at_ns, finished_at_ns, checked, filled, findings, member)
                 VALUES ($1, $2, 0, 0, 0, 'test')",
                &[&(finished - 1), &finished],
            )
            .unwrap();
    }
    let urls: Vec<String> = databases.iter().map(|d| d.to_string()).collect();
    let said = meridian_member::probe::integrity_across(&urls, "lake").expect("read");
    assert_eq!(
        said["not_complete_since_ns"],
        serde_json::json!(now_ns - 9 * DAY),
        "{said}"
    );
    assert_eq!(
        said["not_complete_database"],
        serde_json::json!(1),
        "{said}"
    );
    assert_eq!(
        said["last_scrub_at_ns"],
        serde_json::json!(now_ns - DAY),
        "database 0's own"
    );
}

/// Review finding F7, folded in: a database past the first that does not
/// answer a session is said, as the database path says it of the first --
/// its address and why, never its credentials. It was passed over, and the
/// oldest "not complete since" was taken from the others alone.
#[test]
fn a_database_past_the_first_that_does_not_answer_is_said() {
    use meridian_clock::Clock as _;
    let base = std::env::var("MERIDIAN_TEST_DATABASE_URL").unwrap();
    let tag = format!(
        "probe_unread_{}_{}",
        std::process::id(),
        meridian_clock::SystemClock.now_ns() % 1_000_000_007
    );
    let first = meridian_changes::scratch::Scratch::schema(&base, &tag);
    let mut client = postgres::Client::connect(&first, postgres::NoTls).unwrap();
    client
        .batch_execute(&meridian_changes::integrity::tables_sql("lake"))
        .unwrap();
    // Nothing listens on port 1.
    let urls = vec![
        first.to_string(),
        "postgres://meridian:not-to-be-said@127.0.0.1:1/meridian".to_string(),
    ];
    let (said, unread) = meridian_member::probe::integrity_and_unread(&urls, "lake");
    assert!(said.is_some(), "database 0's own is said");
    assert_eq!(unread.len(), 1, "{unread:?}");
    assert!(
        unread[0].starts_with("database 1: 127.0.0.1:1 "),
        "{unread:?}"
    );
    assert!(!unread[0].contains("not-to-be-said"), "{unread:?}");
}
