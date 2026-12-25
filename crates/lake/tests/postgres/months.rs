//! A month of valid time ends where the next begins, in UTC, whatever zone
//! the session that makes it is in: `starts + interval '1 month'` is
//! reckoned in the session's zone, where a month's first instant is the
//! evening before it (found 2026-12-23).

use super::*;

const YEAR: std::ops::RangeInclusive<u32> = 1..=12;

/// `url`, each of its sessions in `zone`.
fn in_zone(url: &str, zone: &str) -> String {
    let url = format!("{url}%20-c%20TimeZone%3D{zone}");
    let shown: String = postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .query_one("SHOW TimeZone", &[])
        .unwrap()
        .get(0);
    assert_eq!(shown, zone);
    url
}

fn starts(year: u16, month: u32) -> i64 {
    let first = Date::from_ymd(year, month as u8, 1).unwrap();
    first.days_since_epoch() * 86_400_000_000_000
}

/// Each month's bounds, and which table holds them, in the order of their
/// names.
fn bounds(url: &str) -> Vec<(String, u32, String)> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT right(m.relname, 6), m.oid, pg_get_expr(m.relpartbound, m.oid)
               FROM pg_class m JOIN pg_inherits i ON i.inhrelid = m.oid
               JOIN pg_inherits r ON r.inhrelid = i.inhparent
              WHERE r.inhparent = 'lake_row'::regclass ORDER BY m.relname",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// `months` of 2026 as each is to be bounded.
fn right(months: impl Iterator<Item = u32>) -> Vec<(String, String)> {
    months
        .map(|month| {
            let (year, next) = if month == 12 {
                (2027, 1)
            } else {
                (2026, month + 1)
            };
            let (from, to) = (starts(2026, month), starts(year, next));
            let bound = format!("FOR VALUES FROM ('{from}') TO ('{to}')");
            (format!("2026{month:02}"), bound)
        })
        .collect()
}

fn bounded(url: &str) -> Vec<(String, String)> {
    let held = bounds(url).into_iter();
    held.map(|(month, _, bound)| (month, bound)).collect()
}

/// A lake migrated to just before the months were mended, over sessions in
/// `zone`, and `x-1:daily`'s tables of `months` made there.
fn kept_before(name: &str, zone: &str, months: &[u32]) -> (Scratch, String) {
    let scratch = own_schema(&unique(name).replace([':', '-'], "_"));
    let url = in_zone(&scratch, zone);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    client
        .batch_execute(meridian_lake::migrations::HISTORY)
        .unwrap();
    let before = meridian_lake::migrations::MIGRATIONS
        .iter()
        .take_while(|m| m.name != "month_ends");
    for migration in before {
        let mut tx = client.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_lake::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    client
        .execute("SELECT lake_make_range('x-1:daily')", &[])
        .unwrap();
    for month in months {
        let month = format!("2026-{month:02}");
        client
            .execute("SELECT lake_make_month('x-1:daily', $1)", &[&month])
            .unwrap();
    }
    (scratch, url)
}

fn migrated(url: &str) -> PostgresStore {
    let store = PostgresStore::connect(url, 2).unwrap();
    store.migrate(&SystemClock).expect("migrates");
    store.verify().expect("recognised after migrating");
    store
}

/// One row on the last nanosecond of each month of 2026 and one on its
/// first is recorded and read back, over a session in New York.
#[test]
fn a_months_last_instant_is_recorded_from_a_session_in_new_york() {
    clocked();
    let scratch = own_schema(&unique("lake_months_new_york").replace([':', '-'], "_"));
    let store = migrated(&in_zone(&scratch, "America/New_York"));
    let mut rows = Vec::new();
    for month in YEAR {
        let first = starts(2026, month);
        rows.push(trade("x-1:daily", &format!("first-{month}"), "S", first));
        rows.push(trade(
            "x-1:daily",
            &format!("before-{month}"),
            "S",
            first - 1,
        ));
    }
    let recorded = rows.len();
    store.record("x-1:daily", rows, 1_000).expect("recorded");
    let held = store.read(&Query {
        when: When::Range {
            from_ns: starts(2025, 12),
            until_ns: starts(2027, 1),
        },
        ..latest_query("x-1:daily", "S", false)
    });
    assert_eq!(held.unwrap().len(), recorded);
    let held = bounded(&scratch);
    assert_eq!(held[1..], right(YEAR), "after December 2025's");
}

/// The same months made over a session in UTC: as they were.
#[test]
fn a_month_made_from_a_session_in_utc_ends_where_the_next_begins() {
    let (scratch, url) = kept_before("lake_months_utc", "UTC", &[]);
    migrated(&url);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    for month in YEAR {
        let month = format!("2026-{month:02}");
        client
            .execute("SELECT lake_make_month('x-1:daily', $1)", &[&month])
            .unwrap();
    }
    assert_eq!(bounded(&scratch), right(YEAR));
}

/// Months a session in New York made short, or an hour long, are mended by
/// migrating, whichever zone migrates; each keeps its table and its rows,
/// and takes the rows its last day refused.
fn mended(name: &str, migrating: &str) {
    clocked();
    let made: Vec<u32> = YEAR.filter(|month| *month != 12).collect();
    let (scratch, url) = kept_before(name, "America/New_York", &made);
    let before = bounds(&scratch);
    assert_ne!(bounded(&scratch), right(made.iter().copied()), "made wrong");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    client
        .batch_execute(&format!(
            "INSERT INTO lake_partition (dataset, head) VALUES ('x-1:daily', 1);
             INSERT INTO lake_row (dataset, sequence, data_type, row_key, version, subject,
                                   subjects, kind, interval_ns, venue_id, valid_from_ns,
                                   valid_until_ns, recorded_at_ns, previous_sequence,
                                   unconverted, body, latest_key, quality, partition)
             VALUES ('x-1:daily', 1, 1, 'kept', 1, 'S', '{{S}}', 1, 0, '', {}, 2, 10, 0,
                     false, '', '', 1, 'x-1:daily')",
            starts(2026, 10)
        ))
        .unwrap();
    let store = migrated(&in_zone(&scratch, migrating));
    let after = bounds(&scratch);
    assert_eq!(bounded(&scratch), right(made.iter().copied()));
    let tables = |held: &[(String, u32, String)]| -> Vec<u32> {
        held.iter().map(|(_, table, _)| *table).collect()
    };
    assert_eq!(tables(&after), tables(&before), "the same tables");
    let kept: i64 = client
        .query_one("SELECT count(*) FROM lake_row WHERE row_key = 'kept'", &[])
        .unwrap()
        .get(0);
    assert_eq!(kept, 1);
    let rows = vec![
        trade("x-1:daily", "october's last", "S", starts(2026, 11) - 1),
        trade("x-1:daily", "december's first", "S", starts(2026, 12)),
    ];
    store.record("x-1:daily", rows, 1_000).expect("recorded");
}

#[test]
fn migrating_mends_the_months_a_session_in_new_york_made() {
    mended("lake_months_mended", "America/New_York");
}

#[test]
fn migrating_from_a_session_in_utc_mends_the_months_new_york_made() {
    mended("lake_months_mended_utc", "UTC");
}

/// The transaction that migrates holds no lock on a month that is right, nor
/// on its range: nothing of it is touched.
#[test]
fn migrating_leaves_a_lake_of_right_months_untouched() {
    let made: Vec<u32> = YEAR.collect();
    let (scratch, url) = kept_before("lake_months_right", "UTC", &made);
    let before = bounds(&scratch);
    let xmins = |client: &mut postgres::Client| -> Vec<String> {
        client
            .query(
                "SELECT c.oid::text || ':' || c.xmin::text FROM pg_class c
                  WHERE c.relname LIKE 'lake\\_row%' AND c.relnamespace = current_schema()::regnamespace
                  ORDER BY c.oid",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    };
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let written = xmins(&mut client);
    let mend = meridian_lake::migrations::MIGRATIONS
        .iter()
        .find(|m| m.name == "month_ends")
        .expect("the migration that mends them");
    let mut tx = client.transaction().unwrap();
    tx.batch_execute(mend.sql).unwrap();
    let locked: i64 = tx
        .query_one(
            "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
              WHERE l.pid = pg_backend_pid() AND c.relname LIKE 'lake\\_row\\_%'
                AND l.mode <> 'AccessShareLock'",
            &[],
        )
        .unwrap()
        .get(0);
    tx.commit().unwrap();
    assert_eq!(locked, 0);
    assert_eq!(
        xmins(&mut client),
        written,
        "no table rewritten in the catalog"
    );
    assert_eq!(bounds(&scratch), before);
    assert_eq!(bounded(&scratch), right(YEAR));
}
