//! The upgrade preflight against Postgres (H1, ruling 586): a deployment
//! whose every store is at this release's schema is ready to upgrade to it;
//! one whose store is newer than the release is blocked, a downgrade; and
//! nothing the check does writes; a database that answers only after the
//! hook has started is waited for, and one that never answers blocks. Run by
//! `make test-store`; fails loudly without a database.

use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use meridian_changes::scratch::Scratch;

use meridian_clock::SystemClock;
use meridian_conductor_bin::preflight::{overall, run, Inputs, Verdict};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// A schema of this test's own, every store migrated into it, and the URL
/// that reaches it: dropped with the URL's last clone (PO 65).
fn migrated(tag: &str) -> Scratch {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    // A database of its own (B12): the test database's other schemas hold
    // other tests' books and lakes, which the preflight blocks on.
    let schema = format!("preflight_{tag}_{nanos}_{}_{seq}", std::process::id());
    let url = Scratch::database(&base_url(), &schema);
    meridian_config::PostgresStore::connect(&url, 1)
        .unwrap()
        .migrate(&SystemClock)
        .unwrap();
    meridian_street::PostgresStore::connect(&url, 1)
        .unwrap()
        .migrate(&SystemClock)
        .unwrap();
    meridian_bor::PostgresStore::connect(&url, 1)
        .unwrap()
        .migrate(&SystemClock)
        .unwrap();
    meridian_lake::PostgresStore::connect(&url, 1)
        .unwrap()
        .migrate(&SystemClock)
        .unwrap();
    meridian_dashboard_sign_in::database::Database::connect(&url, 1)
        .unwrap()
        .migrate(&SystemClock)
        .unwrap();
    url
}

fn inputs(url: &str) -> Inputs {
    Inputs {
        stores: vec![
            ("configuration store", url.to_string()),
            ("street store", url.to_string()),
            ("book of record", url.to_string()),
            ("lake", url.to_string()),
            ("dashboard", url.to_string()),
        ],
        // The database this chart brings, as its volume says too.
        brought_host: url.parse::<postgres::Config>().ok().and_then(|config| {
            match config.get_hosts().first() {
                Some(postgres::config::Host::Tcp(host)) => Some(host.clone()),
                _ => None,
            }
        }),
        volume: Some(64 * 1024 * 1024 * 1024),
        filesystem: None,
        memory_limit: None,
        max_connections: None,
        max_locks: None,
        lakes_not_read: 0,
        max_payload: 1024 * 1024,
        backups: None,
        backup_configured: false,
        sidecars: None,
        broker_logins: Vec::new(),
        now_ns: 1_792_800_000_000_000_000,
        database_waits_at_most: Duration::from_secs(30),
    }
}

#[test]
fn a_deployment_at_this_releases_schema_is_ready_to_upgrade() {
    let url = migrated("ready");
    let findings = run(&inputs(&url));
    for f in &findings {
        eprintln!("{} {} {}", f.verdict.word(), f.check, f.why);
    }
    let schemas: Vec<_> = findings.iter().filter(|f| f.check == "schema").collect();
    assert_eq!(schemas.len(), 5, "{findings:?}");
    assert!(
        schemas.iter().all(|f| f.verdict == Verdict::Ready),
        "{schemas:?}"
    );
    let answers = findings.iter().find(|f| f.check == "bus_answers").unwrap();
    assert_eq!(answers.verdict, Verdict::Ready, "{answers:?}");
    let additive = findings
        .iter()
        .find(|f| f.check == "migrations_additive")
        .unwrap();
    assert_eq!(additive.why, "no migration pending");
    // No backup configured is said, as a warning: the whole is a warning,
    // never blocked.
    assert_eq!(overall(&findings), Verdict::Warning);
    // It wrote nothing: each history is as the migrations left it.
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let lake: i64 = client
        .query_one("SELECT count(*) FROM lake_schema_migration", &[])
        .unwrap()
        .get(0);
    // Each migration's row, and the one that says the schema was begun here.
    assert_eq!(
        lake as usize,
        meridian_lake::migrations::MIGRATIONS.len() + 1
    );
}

#[test]
fn the_memory_is_judged_by_the_connections_the_upgrade_allows() {
    // The chart counts the brought database's max_connections from what it
    // deploys (ruled 2026-11-08), and the upgrade that changes it is judged
    // by the new count, not by the server's before it.
    let url = migrated("connections");
    let mut asked = inputs(&url);
    asked.memory_limit = Some(1024 * 1024 * 1024);
    asked.max_connections = Some(213);
    asked.max_locks = Some(777);
    let findings = run(&asked);
    let memory = findings
        .iter()
        .find(|f| f.check == "database_memory")
        .unwrap();
    assert!(memory.why.contains("each of 213 connections"), "{memory:?}");
    // And by the lock table the upgrade gives it.
    assert!(memory.why.contains("(777 a transaction)"), "{memory:?}");
}

/// Counted in the lake's own database, against the lock table the upgrade
/// gives the database this chart brings, and another's own.
#[test]
fn the_lakes_months_are_counted_before_the_migration_locks_them() {
    let url = migrated("months");
    let judged = |inputs: &Inputs| {
        let found = run(inputs).into_iter();
        let of: Vec<_> = found.filter(|f| f.check == "lake_months").collect();
        assert_eq!(of.len(), 1, "{of:?}");
        (of[0].verdict, of[0].why.clone())
    };
    let mut given = inputs(&url);
    (given.max_connections, given.max_locks) = (Some(10), Some(67));
    assert_eq!(judged(&given).0, Verdict::Ready, "no month yet");
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    raw.execute("SELECT lake_make_range('room')", &[]).unwrap();
    for month in ["2026-10", "2026-11"] {
        raw.execute("SELECT lake_make_month('room', $1)", &[&month])
            .unwrap();
    }
    let (verdict, why) = judged(&given);
    assert_eq!(verdict, Verdict::Warning, "{why}");
    assert!(why.contains("2 months"), "{why}");
    // The server's own 22 processes have their places too: 23, for the 28
    // the two months take to be read.
    (given.max_connections, given.max_locks) = (Some(1), Some(1));
    assert_eq!(judged(&given).0, Verdict::Blocked, "past the whole table");
    (given.max_connections, given.max_locks) = (Some(10), Some(68));
    assert_eq!(judged(&given).0, Verdict::Ready);
    // Another's own: what the chart gives its own database says nothing.
    given.max_locks = Some(64);
    assert_eq!(judged(&given).0, Verdict::Warning);
    given.brought_host = None;
    let of: i64 = raw
        .query_one(
            "SELECT setting::bigint FROM pg_settings WHERE name = 'max_locks_per_transaction'",
            &[],
        )
        .unwrap()
        .get(0);
    let own = if of > 64 {
        Verdict::Ready
    } else {
        Verdict::Warning
    };
    assert_eq!(judged(&given).0, own);
    given.lakes_not_read = 1;
    let found = run(&given).into_iter();
    let of: Vec<_> = found.filter(|f| f.check == "lake_months").collect();
    assert_eq!(of.len(), 2, "its other database is said: {of:?}");
}

#[test]
fn a_store_newer_than_the_release_blocks_the_upgrade() {
    let url = migrated("newer");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    client
        .execute(
            "INSERT INTO lake_schema_migration (version, name, applied_at_ns) VALUES ($1, 'from_a_later_release', 1)",
            &[&(meridian_lake::migrations::latest() + 1)],
        )
        .unwrap();
    let findings = run(&inputs(&url));
    let lake = findings
        .iter()
        .find(|f| f.check == "schema" && f.why.starts_with("lake:"))
        .unwrap();
    assert_eq!(lake.verdict, Verdict::Blocked, "{lake:?}");
    assert!(lake.why.contains("downgrade"), "{lake:?}");
    assert_eq!(overall(&findings), Verdict::Blocked);
}

#[test]
fn a_database_that_does_not_answer_blocks_rather_than_passes() {
    let mut asked = inputs("postgres://nobody:nothing@127.0.0.1:1/none");
    asked.stores.truncate(1);
    asked.database_waits_at_most = Duration::from_secs(3);
    let findings = run(&asked);
    let database = findings.iter().find(|f| f.check == "database").unwrap();
    assert_eq!(database.verdict, Verdict::Blocked, "{database:?}");
    assert!(database.why.contains("does not answer"), "{database:?}");
    assert!(
        database.why.to_lowercase().contains("refused"),
        "the cause is said, not only the kind: {database:?}"
    );
}

/// The test database, reached through a port that refuses every connection
/// until `after` and then forwards each to the database: what the hook's new
/// pod met on CI's k3d cluster (CI run 40423226625), a database running and
/// the pod's first connections refused until the network policy admitted it.
fn answering_late(url: &str, after: Duration) -> String {
    let (head, rest) = url.split_once('@').expect("a URL with credentials");
    let slash = rest.find('/').unwrap_or(rest.len());
    let target = &rest[..slash];
    let target = if target.contains(':') {
        target.to_string()
    } else {
        format!("{target}:5432")
    };
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    std::thread::spawn(move || {
        std::thread::sleep(after);
        let listener = TcpListener::bind(("127.0.0.1", port)).expect("the late port is taken");
        for client in listener.incoming().flatten() {
            let server = TcpStream::connect(&target).expect("the test database");
            let (mut c_in, mut s_out) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            let (mut s_in, mut c_out) = (server, client);
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut c_in, &mut s_out);
                let _ = s_out.shutdown(std::net::Shutdown::Write);
            });
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut s_in, &mut c_out);
                let _ = c_out.shutdown(std::net::Shutdown::Write);
            });
        }
    });
    format!("{head}@127.0.0.1:{port}{}", &rest[slash..])
}

#[test]
fn a_database_that_answers_after_the_hook_starts_is_waited_for() {
    let schema = migrated("late");
    let url = answering_late(&schema, Duration::from_secs(3));
    let findings = run(&inputs(&url));
    for f in &findings {
        eprintln!("{} {} {}", f.verdict.word(), f.check, f.why);
    }
    assert!(
        findings.iter().all(|f| f.check != "database"),
        "every store answered, once it could: {findings:?}"
    );
    let schemas: Vec<_> = findings.iter().filter(|f| f.check == "schema").collect();
    assert_eq!(schemas.len(), 5, "{findings:?}");
    assert_eq!(overall(&findings), Verdict::Warning, "{findings:?}");
}

/// B12: a store database holding another book's tables in another schema is
/// blocked by name; the stated limit is one book and one lake to a database.
#[test]
fn a_database_holding_another_books_tables_in_another_schema_is_blocked() {
    let url = migrated("twice");
    let other = Scratch::schema(&url, "another_book");
    meridian_bor::PostgresStore::connect(&other, 1)
        .unwrap()
        .migrate(&SystemClock)
        .unwrap();
    let findings = run(&inputs(&url));
    let book = findings
        .iter()
        .find(|f| f.check == "store_schemas" && f.why.contains("book of record"))
        .unwrap();
    assert_eq!(book.verdict, Verdict::Blocked, "{book:?}");
    assert!(book.why.contains("another_book"), "{book:?}");
    let lake = findings
        .iter()
        .find(|f| f.check == "store_schemas" && f.why.contains("lake"))
        .unwrap();
    assert_eq!(lake.verdict, Verdict::Ready, "{lake:?}");
    assert_eq!(overall(&findings), Verdict::Blocked);
}

/// debug-245-r7's second fault (PR CI 49184770063; the coordinator and the
/// CTO, 2026-12-13), in this module for its database: the conductor wrote
/// the administrator the wizard named, and the time zone beside it, once
/// at its start and never again, so a store that refused that one write
/// left the deployment with neither. As it was refused there
/// (review-245-r6 F2): the writer had adopted at generation 0, its
/// migrate's stamp moved its heads to the record's generation under it,
/// and its first commit was refused as fenced by its own head. Once the
/// store accepts -- its heads at its writer's token again -- both are
/// written: tried again in the background until they are, never fatal.
#[test]
fn what_the_wizard_named_is_written_once_a_store_that_refused_it_accepts() {
    use meridian_conductor_bin::named::{write_at_start, Named};
    meridian_changes::set_clock(std::sync::Arc::new(SystemClock));
    let url = migrated("named");
    let admins = |client: &mut postgres::Client| -> i64 {
        client
            .query_one("SELECT count(*) FROM config_user_group", &[])
            .unwrap()
            .get(0)
    };
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let postgres = std::sync::Arc::new(meridian_config::PostgresStore::connect(&url, 2).unwrap());
    postgres.adopt().unwrap();
    let store: std::sync::Arc<dyn meridian_config::Store> = postgres.clone();
    // The migrate's stamp, landing under a writer that adopted before it.
    assert!(
        meridian_config::postgres::CHANGES
            .stamp_generation(&mut admin, 1)
            .unwrap()
            > 0
    );
    let named = Named {
        login: "local|ada".into(),
        time_zone: Some("America/Toronto".into()),
        ..Named::default()
    };
    let refused = named
        .write(store.as_ref())
        .expect_err("a writer at generation 0 wrote under heads at generation 1");
    assert!(
        refused.contains(meridian_changes::FENCED),
        "the first write was refused, and not as fenced: {refused}"
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    {
        let _on = runtime.enter();
        write_at_start(&store, named);
    }
    assert_eq!(admins(&mut admin), 0, "the first write was refused");
    assert!(
        store.deployment_time_zone().unwrap().is_none(),
        "the first write of the time zone was refused"
    );
    // And then accepts: its heads at its writer's token again.
    admin
        .batch_execute(&format!(
            "UPDATE {} SET generation = 0",
            meridian_config::postgres::CHANGES.head
        ))
        .unwrap();
    let started = std::time::Instant::now();
    while admins(&mut admin) == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the administrator the wizard named was never written, though the store accepts it now"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(admins(&mut admin), 1, "written once");
    // The zone beside it: by the same try, or by the next where the store
    // came to accept between that try's two writes.
    let zone = loop {
        if let Some(zone) = store.deployment_time_zone().unwrap() {
            break zone;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the time zone the wizard named was never written, though the store accepts it now"
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(zone.zone, "America/Toronto");
    assert_eq!(admins(&mut admin), 1, "written once");
    // The store outlives the runtime (meridian_member::on_runtime).
    drop(runtime);
    drop(store);
    drop(postgres);
}
