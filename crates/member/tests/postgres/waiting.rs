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

mod before_the_record;
mod broker;
mod readers;
mod rolled_back;
mod silent;
mod stamped;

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
    let schema = format!("waiting_{tag}_{nanos}_{}_{seq}", std::process::id());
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

/// [`forward`], but a session whose start `refuse` says yes to is answered
/// as a Postgres stopping answers one -- FATAL 57P03, "the database system
/// is shutting down" -- and closed, carried nowhere.
fn forward_unless(port: u16, upstream: String, refuse: impl Fn() -> bool + Send + 'static) {
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("the forwarder's port");
    std::thread::spawn(move || {
        for mut client in listener.incoming().flatten() {
            // The startup message: its length, itself included, then the
            // rest. A request for TLS before it is answered no.
            let mut startup = Vec::new();
            loop {
                let mut length = [0u8; 4];
                if client.read_exact(&mut length).is_err() {
                    break;
                }
                let mut rest = vec![0u8; (u32::from_be_bytes(length) as usize).saturating_sub(4)];
                if client.read_exact(&mut rest).is_err() {
                    break;
                }
                if rest.len() == 4 && rest[..2] == [0x04, 0xd2] {
                    if client.write_all(b"N").is_err() {
                        break;
                    }
                    continue;
                }
                startup.extend_from_slice(&length);
                startup.extend_from_slice(&rest);
                break;
            }
            if startup.is_empty() {
                continue;
            }
            if refuse() {
                let fields = b"SFATAL\0VFATAL\0C57P03\0Mthe database system is shutting down\0\0";
                let mut said = vec![b'E'];
                said.extend_from_slice(&(fields.len() as u32 + 4).to_be_bytes());
                said.extend_from_slice(fields);
                std::thread::spawn(move || {
                    // Heard to its end, so the close does not reset what
                    // was just said.
                    if client.write_all(&said).is_ok() {
                        let mut heard = [0u8; 512];
                        while matches!(client.read(&mut heard), Ok(1..)) {}
                    }
                });
                continue;
            }
            let Ok(mut server) = TcpStream::connect(&upstream) else {
                continue;
            };
            if server.write_all(&startup).is_err() {
                continue;
            }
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

/// A forwarder to `upstream` on `port` that ends the first session to send
/// `needle`, before the server hears it, having run `first`: a session cut
/// at a call it names, as a primary handed on under it is.
fn forward_cut_at(
    port: u16,
    upstream: String,
    needle: &'static str,
    first: impl FnOnce() + Send + 'static,
) {
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("the forwarder's port");
    let first = Arc::new(Mutex::new(Some(first)));
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(server) = TcpStream::connect(&upstream) else {
                continue;
            };
            let (mut back, mut to_client) =
                (server.try_clone().unwrap(), client.try_clone().unwrap());
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut back, &mut to_client);
                let _ = to_client.shutdown(Shutdown::Write);
            });
            let first = Arc::clone(&first);
            let (mut from, mut to) = (client, server);
            std::thread::spawn(move || {
                let mut chunk = [0u8; 8192];
                while let Ok(read @ 1..) = from.read(&mut chunk) {
                    let sent = &chunk[..read];
                    let named = sent
                        .windows(needle.len())
                        .any(|window| window == needle.as_bytes());
                    if let Some(first) = named.then(|| first.lock().unwrap().take()).flatten() {
                        first();
                        let _ = from.shutdown(Shutdown::Both);
                        let _ = to.shutdown(Shutdown::Both);
                        return;
                    }
                    if to.write_all(sent).is_err() {
                        break;
                    }
                }
                let _ = to.shutdown(Shutdown::Write);
            });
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

/// PR CI 51298530781's ha upgrade: the second upgrade's roll stopped the
/// database's primary as the conductor's migrate container, its schema
/// applied and its grant made, opened the session its seed of the ownership
/// record reads its heads on. That connect had one attempt -- "the connect
/// to the record: db error" -- and the Job, which runs with no retries,
/// failed. The real binary's `migrate`, its store's database refusing the
/// first session after its schema is applied and the third as one shutting
/// down does (57P03): the seed is waited for and made again, as the
/// migration and its grant are, the refusal said with the server's words
/// and its SQLSTATE, and the seat is seeded and the heads stamped.
#[test]
fn a_migrations_seed_whose_database_is_shutting_down_waits_for_it_and_seeds() {
    let schema = scratch_schema("seed_cut");
    let direct = url_for(schema.name(), None);
    let database = free_port();
    let through = url_for(schema.name(), Some(&format!("127.0.0.1:{database}")));

    // Whether the schema is applied, asked beside the migration, never
    // through the forwarder.
    let applied = meridian_config::PostgresStore::connect(&direct, 1).expect("connects");
    let after = AtomicU64::new(0);
    forward_unless(database, database_address(), move || {
        if applied.verify().is_err() {
            return false;
        }
        matches!(after.fetch_add(1, Ordering::SeqCst), 0 | 2)
    });

    let mut migration = Running::start_with(
        &crate::binary("meridian-conductor"),
        &["migrate"],
        &[
            ("MERIDIAN_CONFIG_DATABASE_URL", through),
            (meridian_member::record::URL_VAR, direct.clone()),
        ],
    );
    let exited = migration.exited(Duration::from_secs(90));
    let said = migration.said();
    assert!(
        exited.success(),
        "a seed whose database was shutting down failed the migration ({exited}):\n{said}"
    );
    assert!(!said.contains("panicked"), "it panicked:\n{said}");
    assert!(
        said.contains("the database system is shutting down") && said.contains("[sqlstate 57P03]"),
        "it did not say why it waited, in the server's words and its SQLSTATE:\n{said}"
    );
    assert!(
        said.contains("the ownership record's seed was cut off by its database restarting"),
        "a session refused after the wait's answer was not made again:\n{said}"
    );
    let mut record = postgres::Client::connect(&direct, postgres::NoTls).unwrap();
    let passed: bool = record
        .query_one(
            "SELECT count(*) = 1 FROM ownership_change WHERE what = 'seed:conductor'",
            &[],
        )
        .map(|row| row.get(0))
        .unwrap_or(false);
    let (holder, _, generation) = seat_held(&mut record, "conductor");
    assert!(
        passed && holder.is_none(),
        "the conductor's seed has not passed once, its seat seeded and untaken:\n{said}"
    );
    let head = meridian_config::postgres::CHANGES
        .head_token(&mut record)
        .unwrap();
    assert!(
        head.generation == generation
            && said.contains("the heads at no generation are stamped with the record's"),
        "its heads are not stamped with the record's generation {generation}:\n{said}"
    );
}

/// A seed of the book cut after its read of the heads reads them again.
/// The real binary's `migrate`, its heads at epoch 5: the record's session
/// is ended at the seed's first call, and the heads are raised to 6
/// meanwhile, as a writer of the release before raises itself when the
/// primary is handed on -- the handover that cuts the seed. Made again
/// from what it had read, the seed left the seat and the record's sequence
/// at 5, an epoch below a live head's, and its pass stood on that.
#[test]
fn a_book_seed_cut_after_its_read_reads_the_heads_again() {
    let record = scratch_schema("seed_again_record");
    let record_direct = url_for(record.name(), None);
    meridian_config::PostgresStore::connect(&record_direct, 1)
        .and_then(|store| store.migrate(&meridian_clock::SystemClock))
        .expect("could not migrate the record");
    let schema = scratch_schema("seed_again_bor");
    let url = url_for(schema.name(), None);
    let binary = crate::binary("meridian-bor");
    let store_var = meridian_changes::databases::url_var("bor", 0);
    let mut applied = Running::start_with(&binary, &["migrate"], &[(&store_var, url.clone())]);
    let exited = applied.exited(Duration::from_secs(120));
    assert!(
        exited.success(),
        "the book's schema was not applied ({exited}):\n{}",
        applied.said()
    );
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .batch_execute("UPDATE book_partition_head SET epoch = 5")
        .unwrap();

    let through = free_port();
    let raised = url.clone();
    forward_cut_at(
        through,
        database_address(),
        "ownership_seed_seat",
        move || {
            postgres::Client::connect(&raised, postgres::NoTls)
                .unwrap()
                .batch_execute("UPDATE book_partition_head SET epoch = 6")
                .unwrap();
        },
    );
    let mut migration = Running::start_with(
        &binary,
        &["migrate"],
        &[
            (&store_var, url.clone()),
            (
                meridian_member::record::URL_VAR,
                url_for(record.name(), Some(&format!("127.0.0.1:{through}"))),
            ),
        ],
    );
    let exited = migration.exited(Duration::from_secs(120));
    let said = migration.said();
    assert!(
        exited.success(),
        "a seed cut after its read failed the migration ({exited}):\n{said}"
    );
    assert!(
        said.contains("the ownership record's seed was cut off by its database restarting"),
        "the seed was not cut and made again:\n{said}"
    );
    let mut record = postgres::Client::connect(&record_direct, postgres::NoTls).unwrap();
    let (_, seat, _) = seat_held(&mut record, "bor");
    let sequence: i64 = record
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0);
    assert!(
        seat == 6 && sequence >= 6,
        "the seat is at {seat} and the sequence at {sequence}, below the heads' 6: the seed \
         made again was made from the read before the cut:\n{said}"
    );
}

/// A seed's wait covers its store's database and the record's, and a login
/// one of them refuses names which, with its SQLSTATE: where one role
/// serves both, "the server refused the login" told nobody which URL to
/// correct. The store's database here answers; the record's refuses.
#[test]
fn a_seeds_wait_names_the_database_that_refused_its_login() {
    let schema = scratch_schema("seed_refused");
    let answers = url_for(schema.name(), None);
    let port = meridian_member::reach::fakes::refusing(
        "28P01",
        "password authentication failed for user \"meridian_app\"",
    );
    let refuses = format!("postgres://meridian_app:wrong@127.0.0.1:{port}/m?sslmode=disable");
    let began = Instant::now();
    let done: Result<(), String> = meridian_member::seed_once_it_answers(
        "the databases of bor's seed",
        &[
            ("bor's database", answers.as_str()),
            ("the ownership record's database", refuses.as_str()),
        ],
        || panic!("a seed was made on a login the server refuses"),
    );
    let failed = done.expect_err("a login refused was seeded");
    assert!(
        failed.starts_with("the ownership record's database refused the login: ")
            && failed.contains("password authentication failed")
            && failed.ends_with("[sqlstate 28P01]"),
        "it does not name the record's database and the SQLSTATE: {failed}"
    );
    assert!(
        began.elapsed() < Duration::from_secs(30),
        "a login refused was waited on for {:?}",
        began.elapsed()
    );
}

/// DL 2026-12-21, condition 4 (the CTO's reds 1, 2 and 8): a store with no
/// lease told the record and no floor -- the tolerant profile's -- on a
/// control database the record names no raise for. The real binary waits
/// in place, not ready, saying who raises; it takes nothing and adopts
/// nothing. The conductor's raise lands (the record names the identity),
/// and it takes its seat in place, no restart, and serves. Before, it
/// adopted once its heads were stamped, taking no seat.
#[test]
fn a_store_with_no_lease_waits_in_place_for_the_raise_takes_its_seat_and_serves() {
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
    meridian_changes::seat::pass_seed(&mut record, "street").unwrap();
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
        "waiting for street's seat in the ownership record",
        Duration::from_secs(30),
    );
    std::thread::sleep(Duration::from_secs(5));
    assert!(street.running(), "it exited:\n{}", street.said());
    assert!(
        street
            .said()
            .contains("the member told the floor (the conductor) raises for it"),
        "its wait names who raises:\n{}",
        street.said()
    );
    assert!(
        !street.said().contains("writes under its epoch"),
        "it wrote before the record named a raise for its control database:\n{}",
        street.said()
    );
    assert!(
        !ready.exists(),
        "it said it was ready before it could write:\n{}",
        street.said()
    );

    // The migrate's stamp, arriving.
    // The conductor's raise, landed: the record names the identity.
    meridian_changes::scratch::answered_here(&mut record);
    street.until_said(
        "the street store writes under its epoch",
        Duration::from_secs(30),
    );
    street.until_said("the street store is serving", Duration::from_secs(30));
    assert!(
        street
            .said()
            .contains("street's seat in the ownership record is there"),
        "it never said its wait was over:\n{}",
        street.said()
    );
    let (holder, epoch, generation_held) = seat_held(&mut record, "street");
    assert!(
        holder.is_some_and(|holder| holder.contains('_')),
        "taken by this process at its start"
    );
    assert_eq!(generation_held, generation, "at the record's generation");
    let head = changes.head_token(&mut heads).unwrap();
    assert_eq!(
        (head.generation, head.epoch),
        (generation, u64::try_from(epoch).unwrap()),
        "its heads raised to the seat's token"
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
        self.started_with(group, &[])
    }

    /// [`Self::started`], with `more` in its environment.
    fn started_with(&self, group: u32, more: &[(&str, String)]) -> Running {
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
            ]
            .iter()
            .chain(more)
            .cloned()
            .collect::<Vec<_>>(),
        )
    }

    /// Database `d`'s migrate container, with the record named: its seats
    /// seeded and its rows stamped with the record's generation.
    fn stamp(&self, d: usize) {
        self.stamp_with(d, &[]);
    }

    /// [`Self::stamp`], with `more` in its environment.
    fn stamp_with(&self, d: usize, more: &[(&str, &str)]) {
        let more = more.iter().map(|(name, value)| (*name, value.to_string()));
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
            ]
            .into_iter()
            .chain(more)
            .collect::<Vec<_>>(),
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
/// stamp, said as waiting for `what`: it exits cleanly within 5 s, having
/// adopted nothing.
fn stops_while_it_waits_for_its_stamp(mut waiting: Running, what: &str) {
    waiting.until_said(&format!("waiting for {what}"), Duration::from_secs(60));
    let pid = waiting.child.id() as libc::pid_t;
    // SAFETY: a signal to a child this test started and still holds.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    let exited = waiting.exited(Duration::from_secs(5));
    let said = waiting.said();
    assert!(!said.contains("panicked"), "it panicked:\n{said}");
    assert!(
        exited.success(),
        "told to stop while it waited for its seat, it exited {exited}:\n{said}"
    );
    assert!(
        !said.contains("writes under its epoch"),
        "it adopted its epoch on its way out:\n{said}"
    );
}

/// review-245-r6 F1: a writer with no lease waiting for its seat holds
/// nothing, and told to stop stops at once (ruled 2026-11-15 for a
/// standby). The lake's and the book's listened for the signal and never
/// looked while they waited: Kubernetes killed them 30 s later, and a seed
/// landing meanwhile let a member already told to stop take over and
/// fence its replacement. The lake's writer of group 1, its seat not yet
/// seeded (DL 2026-12-21, condition 4: it waits in place): stopped, then
/// seeded and stamped, no takeover. The lake's waits first for where its
/// ranges are, which it asks of the same record (CTO 2026-12-24, batch m,
/// 5): one that answered no raise ended it, status 1.
#[test]
fn a_lake_writer_told_to_stop_while_it_waits_for_its_stamp_stops_and_raises_nothing() {
    let lake = Unstamped::two_databases("lake");
    stops_while_it_waits_for_its_stamp(lake.started(1), RANGES_TO_BE_READ);
    lake.stamp(0);
    lake.stamp(1);
    assert_eq!(lake.takeovers(), 0, "a member told to stop took over");
}

/// What the lake's writer of a group past control's waits for first while
/// the record names no raise.
const RANGES_TO_BE_READ: &str = "where the lake's ranges are to be read";

/// And not told to stop, it goes on once the record is seeded and its raise
/// lands: its ranges read, its seat taken, its epoch raised (batch m, 5).
#[test]
fn a_lake_writer_started_before_its_record_names_a_raise_takes_its_seat_once_it_does() {
    let lake = Unstamped::two_databases("lake");
    let mut waiting = lake.started(1);
    waiting.until_said(
        &format!("waiting for {RANGES_TO_BE_READ}"),
        Duration::from_secs(60),
    );
    lake.stamp(0);
    lake.stamp(1);
    // The last migrate container's check of the seed, and the conductor's
    // raise, landed: the record names the identity.
    let mut record = postgres::Client::connect(&lake.record_url, postgres::NoTls).unwrap();
    meridian_changes::seat::pass_seed(&mut record, "lake").unwrap();
    meridian_changes::scratch::answered_here(&mut record);
    waiting.until_said("the lake writes under its epoch", Duration::from_secs(60));
}

/// The same for the book's writer of group 1 (review-245-r6 F1).
#[test]
fn a_book_writer_told_to_stop_while_it_waits_for_its_stamp_stops_and_raises_nothing() {
    let book = Unstamped::two_databases("bor");
    stops_while_it_waits_for_its_stamp(book.started(1), "bor's seat in the ownership record");
    book.stamp(0);
    book.stamp(1);
    assert_eq!(book.takeovers(), 0, "a member told to stop took over");
}

/// A book reader reads where its partitions are from the record, over the
/// database's own replicas too, taking no seat. On a control timeline no
/// raise has answered it waits, as every session on the record does (M2
/// 6.4), and serves once one has (decisions 2026-12-25 00:32).
#[test]
fn a_book_reader_reads_the_record_once_its_timeline_is_answered_and_takes_no_seat() {
    let book = Unstamped::two_databases("bor");
    book.stamp(0);
    book.stamp(1);
    let replica = meridian_changes::databases::read_url_var("bor", 0);
    let mut reader = book.started_with(
        0,
        &[
            ("MERIDIAN_MEMBER_MODE", "reader".into()),
            (replica.as_str(), book.urls[0].clone()),
        ],
    );
    let serves = "the book is serving reads, as a reader";
    reader.until_said("raises for it", Duration::from_secs(60));
    std::thread::sleep(Duration::from_secs(2));
    assert!(reader.running(), "it exited:\n{}", reader.said());
    assert!(!reader.said().contains(serves), "{}", reader.said());
    let mut record = postgres::Client::connect(&book.record_url, postgres::NoTls).unwrap();
    meridian_changes::scratch::answered_here(&mut record);
    reader.until_said(serves, Duration::from_secs(30));
    assert_eq!(
        seat_held(&mut record, "bor").0,
        None,
        "a reader took a seat"
    );
    assert_eq!(book.takeovers(), 0, "a reader took over");
    reader.stopped();
}

/// The lake's reader too, its count of databases lowered while the record
/// places a dataset past it: it waits for the record, takes no seat, and
/// each store it reads by, its replica's too, knows the dataset out of its
/// reach before it serves, so refuses it by name.
#[test]
fn a_lake_reader_and_its_replica_read_the_record_before_they_serve_and_take_no_seat() {
    let lake = Unstamped::two_databases("lake");
    lake.stamp(0);
    lake.stamp(1);
    let mut record = postgres::Client::connect(&lake.record_url, postgres::NoTls).unwrap();
    record
        .execute(
            "INSERT INTO ownership_assignment (store, item, writer_group, database, epoch)
             VALUES ('lake', 'coinbase-1:far', 1, 1, 1)",
            &[],
        )
        .unwrap();
    let replica = meridian_changes::databases::read_url_var("lake", 0);
    let count = meridian_changes::databases::count_var("lake");
    let mut reader = lake.started_with(
        0,
        &[
            ("MERIDIAN_MEMBER_MODE", "reader".into()),
            (count.as_str(), "1".into()),
            (replica.as_str(), lake.urls[0].clone()),
        ],
    );
    let serves = "the lake is serving reads, as a reader";
    reader.until_said("raises for it", Duration::from_secs(60));
    std::thread::sleep(Duration::from_secs(2));
    assert!(reader.running(), "it exited:\n{}", reader.said());
    assert!(!reader.said().contains(serves), "{}", reader.said());
    meridian_changes::scratch::answered_here(&mut record);
    reader.until_said(serves, Duration::from_secs(30));
    let said = reader.said();
    let before = &said[..said.find(serves).unwrap()];
    assert_eq!(
        before
            .matches("items are in a database this member does not run")
            .count(),
        2,
        "the primary's store and the replica's:\n{said}"
    );
    assert_eq!(
        seat_held(&mut record, "lake").0,
        None,
        "a reader took a seat"
    );
    assert_eq!(lake.takeovers(), 0, "a reader took over");
    reader.stopped();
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
    stops_while_it_waits_for_its_stamp(street, "street's seat in the ownership record");
    assert_eq!(changes.stamp_generation(&mut heads, 1).unwrap(), 2);
    let epochs: Vec<i64> = heads
        .query(&format!("SELECT epoch FROM {}", changes.head), &[])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(epochs, vec![7, 7], "a store told to stop raised its heads");
}

/// `store`'s seat 0 in the record reached by `client`: its holder, its
/// epoch, and the record's generation.
fn seat_held(client: &mut postgres::Client, store: &str) -> (Option<String>, i64, u32) {
    let row = client
        .query_one(
            "SELECT s.holder, s.epoch, g.generation
               FROM ownership_seat s, ownership_generation g
              WHERE s.store = $1 AND s.writer_group = 0",
            &[&store],
        )
        .unwrap();
    let generation: i32 = row.get(2);
    (row.get(0), row.get(1), u32::try_from(generation).unwrap())
}
