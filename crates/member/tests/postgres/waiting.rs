//! Components started before what they need, against Postgres.
//!
//! An upgrade starts every component beside the Job that migrates for it and
//! the broker that restarts under it. Upgrading a development deployment on
//! 2026-09-28 met the stores exiting on a schema the Job had not reached yet,
//! and the dashboard, started before its database answered, aborting in a
//! destructor (task kernel/upgrading-a-deployment-in-place, faults 3 to 5).
//! These start the real binaries in those states and watch them wait, serve
//! once they can, and stop when asked without a panic. And the migration
//! itself, which on 2026-09-29 met the database restarting under it: it waits
//! for a database that does not answer yet, and fails at once on one that
//! answers and refuses the migration. Run by `make test-store`; fails loudly
//! without a database.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use meridian_changes::scratch::Scratch;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// A schema of this test's own, dropped with the value (PO 65).
fn scratch_schema(tag: &str) -> Scratch {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let schema = format!("waiting_{tag}_{nanos}_{seq}");
    Scratch::schema(&base_url(), &schema)
}

/// The test database's URL, reaching `schema`, at `address` in place of its
/// own when one is given.
fn url_for(schema: &str, address: Option<&str>) -> String {
    let base = base_url();
    let (scheme, rest) = base.split_once("://").expect("a postgres url");
    let (credential, at) = rest.rsplit_once('@').expect("a url with a login");
    let (own, path) = at.split_once('/').unwrap_or((at, ""));
    let separator = if path.contains('?') { "&" } else { "?" };
    format!(
        "{scheme}://{credential}@{}/{path}{separator}options=-c%20search_path%3D{schema}",
        address.unwrap_or(own)
    )
}

/// Where the test database is, as `host:port`.
fn database_address() -> String {
    let config: postgres::Config = base_url().parse().expect("a postgres url");
    let host = match &config.get_hosts()[0] {
        postgres::config::Host::Tcp(host) => host.clone(),
        #[cfg(unix)]
        other => panic!("the test database is not on TCP: {other:?}"),
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    format!("{host}:{port}")
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("no port")
        .local_addr()
        .unwrap()
        .port()
}

/// From now on, carry every connection to `port` on to `upstream`. Until
/// this is called nothing listens there, which is a database that does not
/// answer.
fn forward(port: u16, upstream: String) {
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("the forwarder's port");
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(server) = TcpStream::connect(&upstream) else {
                continue;
            };
            for (mut from, mut to) in [
                (client.try_clone().unwrap(), server.try_clone().unwrap()),
                (server, client),
            ] {
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(Shutdown::Write);
                });
            }
        }
    });
}

/// A component, started with only the environment it is given, and what it
/// has said so far.
struct Running {
    child: Child,
    said: Arc<Mutex<String>>,
}

impl Running {
    fn start(binary: &str, environment: &[(&str, String)]) -> Self {
        Self::start_with(binary, &[], environment)
    }

    /// Started as `binary args...`: `migrate` is the Job's command.
    fn start_with(binary: &str, args: &[&str], environment: &[(&str, String)]) -> Self {
        let mut child = Command::new(binary)
            .args(args)
            .env_clear()
            .env("RUST_LOG", "info")
            .envs(environment.iter().map(|(name, value)| (*name, value)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("could not start the component");
        let said = Arc::new(Mutex::new(String::new()));
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        for mut stream in [
            Box::new(stdout) as Box<dyn Read + Send>,
            Box::new(stderr) as Box<dyn Read + Send>,
        ] {
            let said = Arc::clone(&said);
            std::thread::spawn(move || {
                let mut chunk = [0u8; 4096];
                while let Ok(read) = stream.read(&mut chunk) {
                    if read == 0 {
                        break;
                    }
                    said.lock()
                        .unwrap()
                        .push_str(&String::from_utf8_lossy(&chunk[..read]));
                }
            });
        }
        Self { child, said }
    }

    fn said(&self) -> String {
        self.said.lock().unwrap().clone()
    }

    /// Until it has said `line`, or fail saying what it said instead.
    fn until_said(&mut self, line: &str, within: Duration) {
        let started = Instant::now();
        while started.elapsed() < within {
            if self.said().contains(line) {
                return;
            }
            if let Some(exited) = self.child.try_wait().unwrap() {
                panic!(
                    "it exited ({exited}) before saying {line:?}:\n{}",
                    self.said()
                );
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        panic!("it never said {line:?}:\n{}", self.said());
    }

    fn running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    /// How it exited, which it must within `within`.
    fn exited(&mut self, within: Duration) -> std::process::ExitStatus {
        let started = Instant::now();
        let exited = loop {
            if let Some(exited) = self.child.try_wait().unwrap() {
                break exited;
            }
            assert!(
                started.elapsed() < within,
                "it was still running after {within:?}:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(200));
        };
        // The readers may still be draining the last lines.
        std::thread::sleep(Duration::from_millis(300));
        exited
    }

    /// Asked to stop, as Kubernetes asks: it exits cleanly, not by a panic
    /// or an abort. A store dropped inside the runtime aborted every
    /// dashboard holding one, on every shutdown.
    fn stopped(mut self) {
        let pid = self.child.id() as libc::pid_t;
        // SAFETY: a signal to a child this test started and still holds.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        let started = Instant::now();
        let exited = loop {
            if let Some(exited) = self.child.try_wait().unwrap() {
                break exited;
            }
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "it did not stop:\n{}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(100));
        };
        // The readers may still be draining the last lines.
        std::thread::sleep(Duration::from_millis(300));
        let said = self.said();
        assert!(!said.contains("panicked"), "it panicked:\n{said}");
        assert!(exited.success(), "it exited {exited}:\n{said}");
    }
}

/// A component a failed test leaves running is ended with it, not left
/// holding its database's connections.
impl Drop for Running {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// The first line of an answer at `port`, if anything answers there.
fn answer(port: u16, path: &str) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut answered = String::new();
    stream.read_to_string(&mut answered).ok()?;
    answered.lines().next().map(str::to_string)
}

#[test]
fn a_dashboard_started_before_its_database_waits_for_it_and_serves() {
    // The dashboard's tables made where it will find them, and the
    // dashboard pointed at a port where nothing answers yet.
    let schema = scratch_schema("dashboard");
    meridian_dashboard_sign_in::database::Database::connect(&url_for(schema.name(), None), 1)
        .and_then(|database| database.migrate(&meridian_clock::SystemClock))
        .expect("could not make the dashboard's tables");
    let database = free_port();
    let through = url_for(schema.name(), Some(&format!("127.0.0.1:{database}")));
    let listen = free_port();

    let mut dashboard = Running::start(
        &crate::binary("meridian-dashboard"),
        &[
            ("MERIDIAN_LOCAL_ACCOUNTS", "on".into()),
            ("MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL", through),
            ("MERIDIAN_DASHBOARD_LISTEN", format!("127.0.0.1:{listen}")),
        ],
    );

    dashboard.until_said(
        "waiting for the dashboard's database",
        Duration::from_secs(30),
    );
    // Long enough to have looked again, and still waiting, not serving.
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        dashboard.running(),
        "it exited while waiting:\n{}",
        dashboard.said()
    );
    assert!(
        answer(listen, "/healthz").is_none(),
        "it served before it had its database:\n{}",
        dashboard.said()
    );

    forward(database, database_address());

    dashboard.until_said("the dashboard's database is there", Duration::from_secs(30));
    dashboard.until_said("the dashboard is listening", Duration::from_secs(30));
    let first = answer(listen, "/healthz");
    assert!(
        first
            .as_deref()
            .is_some_and(|line| line.starts_with("HTTP/1.1 ")),
        "it does not answer: {first:?}\n{}",
        dashboard.said()
    );
    dashboard.stopped();
}

#[test]
fn a_store_started_before_its_migration_waits_for_it_and_is_ready_after() {
    let schema = scratch_schema("street");
    let url = url_for(schema.name(), None);
    let ready = std::env::temp_dir().join(format!(
        "meridian-street-ready-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    // Left by an earlier container of the same pod, which this one must not
    // inherit: it is not ready until it serves.
    std::fs::write(&ready, b"serving\n").unwrap();

    let mut street = Running::start(
        &crate::binary("meridian-street"),
        &[
            ("MERIDIAN_STREET_DATABASE_URL", url.clone()),
            ("MERIDIAN_READY_FILE", ready.display().to_string()),
        ],
    );

    street.until_said(
        "waiting for the street store's database",
        Duration::from_secs(30),
    );
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        street.running(),
        "it exited on a schema the migration had not reached:\n{}",
        street.said()
    );
    assert!(
        !ready.exists(),
        "it said it was ready before it could serve:\n{}",
        street.said()
    );

    // The migration Job, arriving.
    meridian_street::PostgresStore::connect(&url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate");

    street.until_said("the street store is serving", Duration::from_secs(30));
    assert!(
        ready.exists(),
        "it serves and its readiness probe would not see it:\n{}",
        street.said()
    );
    street.stopped();
    assert!(!ready.exists(), "it stopped and still says it is ready");
}

#[test]
fn a_store_whose_schema_is_newer_than_it_refuses_rather_than_waits() {
    // Waiting never fixes a database a newer release migrated, so this one
    // exits, saying so, where the one above waits.
    let schema = scratch_schema("ahead");
    let url = url_for(schema.name(), None);
    meridian_street::PostgresStore::connect(&url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate");
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO schema_migration (version, name, applied_at_ns) VALUES (999, 'later', 1)",
            &[],
        )
        .expect("could not pretend to be ahead");

    let mut street = Running::start(
        &crate::binary("meridian-street"),
        &[("MERIDIAN_STREET_DATABASE_URL", url)],
    );
    let started = Instant::now();
    let exited = loop {
        if let Some(exited) = street.child.try_wait().unwrap() {
            break exited;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "it waited on a schema newer than it:\n{}",
            street.said()
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    std::thread::sleep(Duration::from_millis(300));
    let said = street.said();
    assert!(!exited.success(), "it started anyway:\n{said}");
    assert!(
        said.contains("newer than this binary understands"),
        "it did not say why:\n{said}"
    );
    assert!(!said.contains("panicked"), "it panicked:\n{said}");
}

#[test]
fn a_migration_started_before_its_database_waits_for_it_and_applies() {
    // An upgrade that restarts the database starts the migration Job beside
    // it. The Job runs with no retries, so a migration that made one attempt
    // while the database was not there failed the release, and every
    // component waited for a schema that never came (CI run 36631603926).
    let schema = scratch_schema("migrate");
    let database = free_port();
    let through = url_for(schema.name(), Some(&format!("127.0.0.1:{database}")));

    let mut migration = Running::start_with(
        &crate::binary("meridian-conductor"),
        &["migrate"],
        &[("MERIDIAN_CONFIG_DATABASE_URL", through)],
    );

    migration.until_said(
        "waiting for the configuration store's database",
        Duration::from_secs(30),
    );
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        migration.running(),
        "it gave up on a database that was not there yet:\n{}",
        migration.said()
    );

    forward(database, database_address());

    let exited = migration.exited(Duration::from_secs(60));
    let said = migration.said();
    assert!(exited.success(), "it exited {exited}:\n{said}");
    assert!(
        said.contains("the configuration store's schema is applied"),
        "it did not say it migrated:\n{said}"
    );
    meridian_config::PostgresStore::connect(&url_for(schema.name(), None), 1)
        .and_then(|store| store.verify())
        .expect("it said it migrated and the schema is not there");
}

#[test]
fn a_migration_that_fails_once_connected_fails_at_once() {
    // Only the connection is waited for. A migration that fails against a
    // database that answers stops the release, which is why the Job does not
    // retry, so it must not wait here either.
    let schema = scratch_schema("broken");
    let url = url_for(schema.name(), None);
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .batch_execute("CREATE VIEW schema_migration AS SELECT 1 AS not_a_version")
        .expect("could not break the schema");

    let mut migration = Running::start_with(
        &crate::binary("meridian-street"),
        &["migrate"],
        &[("MERIDIAN_STREET_DATABASE_URL", url)],
    );
    let exited = migration.exited(Duration::from_secs(20));
    let said = migration.said();
    assert!(
        !exited.success(),
        "it said a broken migration applied:\n{said}"
    );
    assert!(
        said.contains("the street store's schema could not be applied"),
        "it did not say why:\n{said}"
    );
    assert!(
        !said.contains("waiting for"),
        "it waited on a failed migration:\n{said}"
    );
    assert!(!said.contains("panicked"), "it panicked:\n{said}");
}

/// A sole writer of `component`, told the record, started as its binary
/// starts it ([`meridian_member::member::Holding::epoch`]) on a database its
/// migrate has not stamped yet; `stamp`, the migrate's last step, arriving
/// a moment later. Whether it had adopted before the stamp, and the epoch
/// it writes under.
fn started_before_the_stamp(
    component: &'static str,
    stamped: impl FnMut() -> Result<bool, String> + Send,
    adopt: impl FnOnce() -> Result<u64, String> + Send,
    stamp: impl FnOnce(),
) -> (bool, u64) {
    std::thread::scope(|scope| {
        let starting = scope.spawn(move || {
            // Never told to stop.
            let (_never, told) = tokio::sync::watch::channel(false);
            meridian_member::member::Holding::sole(component, true).epoch(
                &told,
                stamped,
                adopt,
                || Ok(()),
                |_| Err("a sole member takes nothing over".to_string()),
            )
        });
        std::thread::sleep(Duration::from_millis(700));
        let adopted_before = starting.is_finished();
        stamp();
        let epoch = starting
            .join()
            .unwrap()
            .expect("it adopts once its heads are stamped")
            .expect("it was not told to stop");
        (adopted_before, epoch)
    })
}

/// debug-245-r7 (PR CI 49184770063, the oidc arm): the conductor, a sole
/// member told the record, started between its migrate's seed and its
/// stamp. It adopted its head's token at generation 0, the stamp moved the
/// head to the record's generation under it, and its next write -- the
/// administrator the wizard named -- was refused as fenced by its own head.
/// It waits for the stamp as it waits for its schema, and commits.
#[test]
fn a_writer_started_before_its_migrations_stamp_adopts_after_it_and_commits() {
    use meridian_config::Store as _;
    meridian_changes::set_clock(Arc::new(meridian_clock::SystemClock));
    let schema = scratch_schema("stamp_config");
    let url = url_for(schema.name(), None);
    let store = meridian_config::PostgresStore::connect(&url, 2).expect("connects");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("could not migrate");
    // The migrate's seed, which the stamp follows.
    let mut record = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let seat = meridian_changes::seat::Seat {
        store: "conductor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let from = meridian_config::postgres::CHANGES
        .seed_epoch(&mut record)
        .unwrap();
    meridian_changes::seat::seed(&mut record, &seat, from).unwrap();
    let generation = meridian_changes::seat::now(&mut record, &seat)
        .unwrap()
        .generation;
    assert!(generation > 0, "the record's generation");

    let (adopted_before, _) = started_before_the_stamp(
        "conductor",
        || store.stamped().map_err(|failed| failed.to_string()),
        || store.adopt().map_err(|failed| failed.to_string()),
        || {
            meridian_config::postgres::CHANGES
                .stamp_generation(&mut record, generation)
                .unwrap();
        },
    );
    store
        .put_account(&meridian_domain::v1::AccountRecord {
            account_id: "ACC-STAMP".into(),
            name: "ACC-STAMP".into(),
            state: meridian_domain::v1::AccountState::Open as i32,
            created_at_ns: 7,
            ..Default::default()
        })
        .expect("its commit after the stamp is refused by its own head");
    assert!(
        !adopted_before,
        "it adopted its epoch before its heads were stamped"
    );
}

/// debug-245-r7 (the tolerant failover arm): the lake's writer of a group
/// past the first, a sole member told the record, started on a database
/// its migrate had not stamped. With several groups it raises by itself at
/// the greatest generation its rows hold, 0 before the stamp; the stamp
/// then moved its group's row to the record's generation, and its next
/// batch on a new range was refused as fenced. It raises only once the
/// control head is stamped, and its batch commits.
#[test]
fn a_lake_writer_of_a_second_group_raises_by_itself_only_after_the_stamp_and_commits() {
    use meridian_lake::store::Store as _;
    meridian_changes::set_clock(Arc::new(meridian_clock::SystemClock));
    let schema = scratch_schema("stamp_lake");
    let url = url_for(schema.name(), None);
    let writer = meridian_lake::PostgresStore::connect(&url, 2)
        .expect("connects")
        .with_groups(meridian_changes::groups::Groups::new(1, 2).unwrap());
    writer
        .migrate(&meridian_clock::SystemClock)
        .expect("could not migrate");

    let (adopted_before, epoch) = started_before_the_stamp(
        "lake",
        || writer.stamped().map_err(|failed| failed.to_string()),
        || writer.adopt().map_err(|failed| failed.to_string()),
        || {
            writer.stamp_generation(3).unwrap();
        },
    );
    let dataset = (0..)
        .map(|n| format!("coinbase-1:stamp-{}-{n}", schema.name()))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 1)
        .unwrap();
    writer
        .record(
            &dataset,
            vec![meridian_lake::row::Observation::Price(Box::new(
                meridian_domain::v1::Price {
                    meta: Some(meridian_domain::v1::ObservationMeta {
                        row_key: "a".into(),
                        subjects: vec![meridian_domain::v1::SubjectRef {
                            entity_id: "LCL-BTC".into(),
                            ..Default::default()
                        }],
                        source: Some(meridian_domain::v1::Source {
                            instance_id: "coinbase-1".into(),
                            dataset: dataset.clone(),
                            ..Default::default()
                        }),
                        valid_from_ns: 100,
                        valid_until_ns: 200,
                        business_date: "2026-10-01".into(),
                        ..Default::default()
                    }),
                    kind: 1,
                    price: Some(meridian_domain::v1::Money {
                        amount: Some(meridian_pb::v1::Decimal {
                            high: 0,
                            low: 1,
                            scale: 0,
                        }),
                        currency_code: "USD".into(),
                        instrument_id: "LCL-USD".into(),
                    }),
                    basis: 1,
                    ..Default::default()
                },
            ))],
            10,
        )
        .expect("its batch after the stamp is refused by its own group's row");
    assert!(
        !adopted_before,
        "it raised by itself before its rows were stamped"
    );
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let row = admin
        .query_one(
            "SELECT generation, epoch FROM lake_writer_group WHERE writer_group = 1",
            &[],
        )
        .unwrap();
    assert_eq!(
        (row.get::<_, i32>(0), row.get::<_, i64>(1)),
        (3, epoch as i64),
        "its group's row is at the token it raised to, the stamp's generation"
    );
}

/// The upgrade's shape (debug-245-r7, inferred there; the CTO's condition
/// 4): a database a release before the generation left, its schema now at
/// head, its login there all along, its heads at a live epoch and
/// generation 0, and the migrate's stamp late. The real binary, told the
/// record, waits and says what for; it adopts nothing and is not ready
/// until the stamp, and serves after it.
#[test]
fn a_store_told_the_record_waits_for_its_migrations_stamp_and_serves_after() {
    let record_schema = scratch_schema("stamp_record");
    let record_url = url_for(record_schema.name(), None);
    meridian_config::PostgresStore::connect(&record_url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate the record");
    let schema = scratch_schema("stamp_street");
    let url = url_for(schema.name(), None);
    meridian_street::PostgresStore::connect(&url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate");
    let changes = meridian_street::postgres::CHANGES;
    let mut heads = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    heads
        .execute(&format!("UPDATE {} SET epoch = 7", changes.head), &[])
        .unwrap();
    // The migrate's seed, which the stamp follows.
    let mut record = postgres::Client::connect(&record_url, postgres::NoTls).unwrap();
    let seat = meridian_changes::seat::Seat {
        store: "street".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    meridian_changes::seat::seed(&mut record, &seat, changes.seed_epoch(&mut heads).unwrap())
        .unwrap();
    let generation = meridian_changes::seat::now(&mut record, &seat)
        .unwrap()
        .generation;
    let ready = std::env::temp_dir().join(format!(
        "meridian-street-stamp-ready-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));

    let mut street = Running::start(
        &crate::binary("meridian-street"),
        &[
            ("MERIDIAN_STREET_DATABASE_URL", url.clone()),
            (meridian_member::record::URL_VAR, record_url.clone()),
            ("MERIDIAN_READY_FILE", ready.display().to_string()),
        ],
    );
    street.until_said(
        "waiting for the ownership record's generation on street's heads",
        Duration::from_secs(30),
    );
    std::thread::sleep(Duration::from_secs(5));
    assert!(street.running(), "it exited:\n{}", street.said());
    assert!(
        !street.said().contains("writes under its epoch"),
        "it adopted its epoch before its heads were stamped:\n{}",
        street.said()
    );
    assert!(
        !ready.exists(),
        "it said it was ready before it could write:\n{}",
        street.said()
    );

    // The migrate's stamp, arriving.
    assert_eq!(changes.stamp_generation(&mut heads, generation).unwrap(), 2);
    street.until_said(
        "the street store writes under its epoch",
        Duration::from_secs(30),
    );
    street.until_said("the street store is serving", Duration::from_secs(30));
    assert!(
        street
            .said()
            .contains("the ownership record's generation on street's heads is there"),
        "it never said its wait was over:\n{}",
        street.said()
    );
    street.stopped();
}

/// A spread store's real binary -- the lake's or the book's -- at two
/// writer groups and two databases, told the record: each database's schema
/// applied by the binary's own `migrate` with no record named, so nothing
/// is seeded and nothing stamped, as a migrate Job that has reached a
/// store's schemas and not yet its stamps leaves them.
struct Unstamped {
    store: &'static str,
    binary: String,
    record_url: String,
    urls: [String; 2],
    _schemas: Vec<Scratch>,
}

impl Unstamped {
    fn two_databases(store: &'static str) -> Self {
        let binary = crate::binary(&format!("meridian-{store}"));
        let record = scratch_schema(&format!("unstamped_{store}_record"));
        let record_url = url_for(record.name(), None);
        meridian_config::PostgresStore::connect(&record_url, 1)
            .and_then(|store| store.migrate(&meridian_clock::SystemClock))
            .expect("could not migrate the record");
        let mut schemas = vec![record];
        let urls = [0, 1].map(|d| {
            let schema = scratch_schema(&format!("unstamped_{store}_{d}"));
            let url = url_for(schema.name(), None);
            schemas.push(schema);
            let mut migration = Running::start_with(
                &binary,
                &["migrate"],
                &[(
                    meridian_changes::databases::url_var(store, 0).as_str(),
                    url.clone(),
                )],
            );
            let exited = migration.exited(Duration::from_secs(120));
            assert!(
                exited.success(),
                "database {d}'s schema was not applied ({exited}):\n{}",
                migration.said()
            );
            url
        });
        Self {
            store,
            binary,
            record_url,
            urls,
            _schemas: schemas,
        }
    }

    /// The store's writer of `group`, started as the chart starts it: no
    /// lease, a sole member of its group.
    fn started(&self, group: u32) -> Running {
        Running::start(
            &self.binary,
            &[
                (
                    meridian_changes::databases::url_var(self.store, 0).as_str(),
                    self.urls[0].clone(),
                ),
                (
                    meridian_changes::databases::url_var(self.store, 1).as_str(),
                    self.urls[1].clone(),
                ),
                (
                    meridian_changes::databases::count_var(self.store).as_str(),
                    "2".into(),
                ),
                (meridian_changes::groups::GROUP_VAR, group.to_string()),
                (meridian_changes::groups::COUNT_VAR, "2".into()),
                (meridian_member::record::URL_VAR, self.record_url.clone()),
                ("MERIDIAN_INSTANCE_ID", format!("{}-{group}", self.store)),
            ],
        )
    }

    /// Database `d`'s migrate container, with the record named: its seats
    /// seeded and its rows stamped with the record's generation.
    fn stamp(&self, d: usize) {
        let mut migration = Running::start_with(
            &self.binary,
            &["migrate"],
            &[
                (
                    meridian_changes::databases::url_var(self.store, 0).as_str(),
                    self.urls[d].clone(),
                ),
                (meridian_changes::groups::COUNT_VAR, "2".into()),
                (meridian_member::record::URL_VAR, self.record_url.clone()),
            ],
        );
        let exited = migration.exited(Duration::from_secs(120));
        assert!(
            exited.success(),
            "database {d} was not stamped ({exited}):\n{}",
            migration.said()
        );
        let generation: i32 = postgres::Client::connect(&self.urls[d], postgres::NoTls)
            .unwrap()
            .query_one(
                &format!(
                    "SELECT generation FROM {} WHERE partition = 'control'",
                    self.head()
                ),
                &[],
            )
            .unwrap()
            .get(0);
        assert!(
            generation > 0,
            "database {d}'s migrate, told the record, stamped nothing:\n{}",
            migration.said()
        );
    }

    fn head(&self) -> &'static str {
        match self.store {
            "lake" => "lake_change_head",
            _ => "book_partition_head",
        }
    }

    /// The takeovers either database holds: a sole member's raise by
    /// itself writes one.
    fn takeovers(&self) -> i64 {
        let table = match self.store {
            "lake" => "lake_writer_took_over",
            _ => "book_writer_took_over",
        };
        self.urls
            .iter()
            .map(|url| {
                postgres::Client::connect(url, postgres::NoTls)
                    .unwrap()
                    .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                    .unwrap()
                    .get::<_, i64>(0)
            })
            .sum()
    }
}

/// Asked to stop as Kubernetes asks while it waits for its migrate's
/// stamp: it exits cleanly within 5 s, having adopted nothing.
fn stops_while_it_waits_for_its_stamp(mut waiting: Running, component: &str) {
    waiting.until_said(
        &format!("waiting for the ownership record's generation on {component}'s heads"),
        Duration::from_secs(60),
    );
    let pid = waiting.child.id() as libc::pid_t;
    // SAFETY: a signal to a child this test started and still holds.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    let exited = waiting.exited(Duration::from_secs(5));
    let said = waiting.said();
    assert!(!said.contains("panicked"), "it panicked:\n{said}");
    assert!(
        exited.success(),
        "told to stop while it waited for its stamp, it exited {exited}:\n{said}"
    );
    assert!(
        !said.contains("writes under its epoch"),
        "it adopted its epoch on its way out:\n{said}"
    );
}

/// review-245-r6 F1: a sole writer waiting for its migrate's stamp holds
/// nothing, and told to stop stops at once (ruled 2026-11-15 for a
/// standby). The lake's and the book's listened for the signal and never
/// looked while they waited: Kubernetes killed them 30 s later, and a
/// stamp landing meanwhile let a member already told to stop raise by
/// itself and fence its replacement. The lake's writer of group 1, which
/// raises by itself once stamped: stopped, then stamped, no takeover.
#[test]
fn a_lake_writer_told_to_stop_while_it_waits_for_its_stamp_stops_and_raises_nothing() {
    let lake = Unstamped::two_databases("lake");
    stops_while_it_waits_for_its_stamp(lake.started(1), "lake");
    lake.stamp(0);
    lake.stamp(1);
    assert_eq!(lake.takeovers(), 0, "a member told to stop took over");
}

/// The same for the book's writer of group 1 (review-245-r6 F1).
#[test]
fn a_book_writer_told_to_stop_while_it_waits_for_its_stamp_stops_and_raises_nothing() {
    let book = Unstamped::two_databases("bor");
    stops_while_it_waits_for_its_stamp(book.started(1), "bor");
    book.stamp(0);
    book.stamp(1);
    assert_eq!(book.takeovers(), 0, "a member told to stop took over");
}

/// And a store that listened for no signal before the wait -- the street
/// store, as the instrument store and the conductor -- was killed by it
/// where it stood: no clean exit (review-245-r6 F1). Stopped, then
/// stamped: its heads' epoch is as its migrate left it.
#[test]
fn a_street_store_told_to_stop_while_it_waits_for_its_stamp_stops_and_adopts_nothing() {
    let record_schema = scratch_schema("stop_record");
    let record_url = url_for(record_schema.name(), None);
    meridian_config::PostgresStore::connect(&record_url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate the record");
    let schema = scratch_schema("stop_street");
    let url = url_for(schema.name(), None);
    meridian_street::PostgresStore::connect(&url, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate");
    let changes = meridian_street::postgres::CHANGES;
    let mut heads = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    heads
        .execute(&format!("UPDATE {} SET epoch = 7", changes.head), &[])
        .unwrap();
    let street = Running::start(
        &crate::binary("meridian-street"),
        &[
            ("MERIDIAN_STREET_DATABASE_URL", url.clone()),
            (meridian_member::record::URL_VAR, record_url),
        ],
    );
    stops_while_it_waits_for_its_stamp(street, "street");
    assert_eq!(changes.stamp_generation(&mut heads, 1).unwrap(), 2);
    let epochs: Vec<i64> = heads
        .query(&format!("SELECT epoch FROM {}", changes.head), &[])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(epochs, vec![7, 7], "a store told to stop raised its heads");
}

/// review-245-r6 F2: the binary's own wiring of the look, which the
/// store-level reds never reached -- the record's name read from its
/// environment, and every database asked, not its own alone. `store`'s
/// writer of group 0 of 2 over two databases: with database 0 stamped,
/// its own, and database 1 not, it still waits and adopts nothing; with
/// both, it writes under its epoch.
fn waits_for_every_databases_stamp(store: &'static str, writes: &str) {
    let spread = Unstamped::two_databases(store);
    let mut writer = spread.started(0);
    let waiting = format!("waiting for the ownership record's generation on {store}'s heads");
    writer.until_said(&waiting, Duration::from_secs(60));
    spread.stamp(0);
    // Past its next looks, every 2 s.
    std::thread::sleep(Duration::from_secs(6));
    assert!(writer.running(), "it exited:\n{}", writer.said());
    assert!(
        !writer.said().contains(writes),
        "it adopted its epoch with database 1 not stamped:\n{}",
        writer.said()
    );
    assert_eq!(
        spread.takeovers(),
        0,
        "it raised by itself with database 1 not stamped"
    );
    spread.stamp(1);
    writer.until_said(writes, Duration::from_secs(30));
    assert!(
        writer.said().contains(&format!(
            "the ownership record's generation on {store}'s heads is there"
        )),
        "it never said its wait was over:\n{}",
        writer.said()
    );
    writer.stopped();
}

#[test]
fn a_lake_writer_over_two_databases_waits_for_the_stamp_of_each() {
    waits_for_every_databases_stamp("lake", "the lake writes under its epoch");
}

#[test]
fn a_book_writer_over_two_databases_waits_for_the_stamp_of_each() {
    waits_for_every_databases_stamp("bor", "the book writes under its epoch");
}
