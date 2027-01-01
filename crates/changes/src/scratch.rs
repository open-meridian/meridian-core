//! What a store's test makes beside the test database's own -- a schema, or
//! a database -- dropped with the last clone of the URL that reaches it, a
//! failed test's too, as its stack unwinds (PO 65, 2026-11-17: runs left
//! `bor_fence_*` and `lake_*` schemas and `lake2_*` databases behind, and a
//! development database that outlives its runs kept every one). `make
//! test-store` fails a run that leaves any. Tests only: behind the
//! `scratch` feature, which the stores' tests turn on.

use std::sync::Arc;

pub mod kept;
pub(crate) mod read_only;
pub mod refusing;
pub mod silence;
pub mod unanswered;

/// A schema or a database a test made, by the URL that reaches it.
#[derive(Clone)]
pub struct Scratch(Arc<Made>);

/// What was made, its name, the database it was made from, and how it is
/// dropped.
struct Made {
    url: String,
    name: String,
    from: String,
    drop: String,
}

impl Scratch {
    /// Schema `name` made in the database at `url`, reached by a URL whose
    /// search path is it.
    pub fn schema(url: &str, name: &str) -> Scratch {
        made(url, &format!("CREATE SCHEMA {name}"));
        let joined = if url.contains('?') { "&" } else { "?" };
        Scratch(Arc::new(Made {
            url: format!("{url}{joined}options=-csearch_path%3D{name}"),
            name: name.to_string(),
            from: url.to_string(),
            drop: format!("DROP SCHEMA IF EXISTS {name} CASCADE"),
        }))
    }

    /// Database `name` made on the server of the database at `url`, and
    /// reached there.
    pub fn database(url: &str, name: &str) -> Scratch {
        let (server, _) = url
            .rsplit_once('/')
            .expect("a database URL names its database");
        made(url, &format!("CREATE DATABASE {name}"));
        Scratch(Arc::new(Made {
            url: format!("{server}/{name}"),
            name: name.to_string(),
            from: url.to_string(),
            // FORCE ends the connections a store's pool still holds there.
            drop: format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
        }))
    }

    /// The schema's or the database's name.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// Schema `name` made in the database at `url`, holding the ownership
    /// record as the configuration store's migrate makes it: its
    /// [`OWNERSHIP_RECORD`] migrations applied, in order. Then
    /// [`answered_here`]: as a deployment's first raise leaves the record,
    /// which every seat take compares with.
    pub fn ownership_record(url: &str, name: &str) -> Scratch {
        let record = Scratch::schema(url, name);
        let mut client = postgres::Client::connect(&record, postgres::NoTls)
            .expect("could not reach the test database");
        for (version, sql) in OWNERSHIP_RECORD {
            client
                .batch_execute(sql)
                .unwrap_or_else(|failed| panic!("the record's migration {version}: {failed:?}"));
        }
        answered_here(&mut client);
        record
    }
}

/// The record reached by `client` naming its server's identity as the one
/// its newest 6.4 raise answered, the generation kept: what a deployment's
/// first raise leaves (`control-first-identity`, M2 6.4; DL 2026-12-21),
/// without raising the generation a test's tokens are read at. A seat
/// take on a record that names no identity, or another, is refused
/// (condition 1); a test of that clears or plants it after this.
pub fn answered_here(client: &mut postgres::Client) {
    client
        .batch_execute(
            "UPDATE ownership_generation SET last_answered_identity = ownership_database_identity()",
        )
        .unwrap_or_else(|failed| panic!("the record's answered identity: {failed:?}"));
}

/// The configuration store's migrations that make the ownership record, by
/// version, in order: the append-only rule its change feed is kept by, then
/// the record. A store's test that takes a seat makes the record from these
/// files rather than through the configuration store, as no store depends on
/// another (tools/check_test_targets.py). The configuration store's tests
/// hold this list to every one of its migrations that names the record.
pub const OWNERSHIP_RECORD: &[(i64, &str)] = &[
    (
        30,
        include_str!("../../config/migrations/0030_append_only_records.sql"),
    ),
    (
        36,
        include_str!("../../config/migrations/0036_ownership.sql"),
    ),
    (
        38,
        include_str!("../../config/migrations/0038_ownership_read_back.sql"),
    ),
    (
        39,
        include_str!("../../config/migrations/0039_ownership_seats.sql"),
    ),
    (
        41,
        include_str!("../../config/migrations/0041_ownership_items_and_accounts.sql"),
    ),
    (
        42,
        include_str!("../../config/migrations/0042_ownership_item_tokens.sql"),
    ),
    (
        43,
        include_str!("../../config/migrations/0043_ownership_moves.sql"),
    ),
    (
        44,
        include_str!("../../config/migrations/0044_ownership_answered_identity.sql"),
    ),
    (
        45,
        include_str!("../../config/migrations/0045_ownership_closed_sequence.sql"),
    ),
    (
        46,
        include_str!("../../config/migrations/0046_ownership_item_epoch.sql"),
    ),
    (
        47,
        include_str!("../../config/migrations/0047_ownership_split.sql"),
    ),
    (
        48,
        include_str!("../../config/migrations/0048_ownership_last_switch.sql"),
    ),
    (
        49,
        include_str!("../../config/migrations/0049_ownership_map.sql"),
    ),
    (
        51,
        include_str!("../../config/migrations/0051_ownership_map_placed.sql"),
    ),
];

/// The record's two reads of an item as they stand before configuration
/// migration 0046, with no `item_epoch`: what a store that starts before it
/// meets.
pub const BEFORE_ITEM_EPOCH: &str =
    "ALTER FUNCTION ownership_item_now(text, text) RENAME TO item_now_46;
    ALTER FUNCTION ownership_list_items(text, integer) RENAME TO list_items_46;
    CREATE FUNCTION ownership_item_now(store text, item text, OUT writer_group integer,
    OUT database integer, OUT state text, OUT target_group integer,
    OUT target_database integer, OUT generation integer, OUT epoch bigint,
    OUT closed_sequence bigint) LANGUAGE sql AS $$
    SELECT writer_group, database, state, target_group, target_database, generation,
    epoch, closed_sequence FROM item_now_46($1, $2) $$;
    CREATE FUNCTION ownership_list_items(s text, g integer)
    RETURNS TABLE (watermark bigint, seat_epoch bigint, item text, writer_group integer,
    database integer, state text, target_group integer, target_database integer,
    generation integer, epoch bigint, closed_sequence bigint) LANGUAGE sql AS $$
    SELECT watermark, seat_epoch, item, writer_group, database, state, target_group,
    target_database, generation, epoch, closed_sequence
    FROM list_items_46($1, $2) $$;";

fn made(url: &str, statement: &str) {
    postgres::Client::connect(url, postgres::NoTls)
        .expect("could not reach the test database")
        .batch_execute(statement)
        // The whole error: its Display is only "db error", never the
        // database's own words.
        .unwrap_or_else(|failed| panic!("{statement}: {failed:?}"));
}

impl std::ops::Deref for Scratch {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0.url
    }
}

impl std::fmt::Display for Scratch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.url)
    }
}

impl Scratch {
    /// What was made dropped now, whoever still holds a clone of this: for
    /// a test whose stores are never dropped, so the last clone never is
    /// (one holding sessions that never answer; PO 65). The last clone's
    /// drop then finds nothing to drop.
    pub fn drop_now(&self) {
        self.0.dropped();
    }
}

impl Drop for Made {
    fn drop(&mut self) {
        self.dropped();
    }
}

impl Made {
    fn dropped(&self) {
        let (from, statement) = (self.from.clone(), self.drop.clone());
        // On a thread of its own, so a sync client is never dropped inside
        // a runtime. A store still in a transaction there holds a lock the
        // drop waits on: it waits so long, then tries again, and says so.
        let _ = std::thread::spawn(move || {
            for _ in 0..5 {
                // Each on its own: a database is never dropped inside the
                // transaction a query of several statements is.
                let dropped =
                    postgres::Client::connect(&from, postgres::NoTls).and_then(|mut admin| {
                        admin.batch_execute("SET lock_timeout = '10s'")?;
                        admin.batch_execute(&statement)
                    });
                match dropped {
                    Ok(()) => return,
                    Err(failed) => eprintln!("{statement}: {failed}; trying again"),
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "a test's scratch drop trying again, its failed connection gone"
                )]
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        })
        .join();
    }
}

/// `migrate`, run once in a run of `suite`'s tests on the database at `url`,
/// however many of them ask. nextest runs each test in a process of its own,
/// so once is held across them: a lock on a file named for the suite and the
/// database (as the book's `rebuilding` is), and in it the run that migrated
/// (`NEXTEST_RUN_ID`; the process, under `cargo test`, which runs a binary's
/// tests in one). A migration in every test applied the schema's DDL while
/// another test wrote, each holding the table the other waited on, and
/// Postgres ended one of them (40P01). Not run again when it fails, so a
/// failed migration is tried by the next test.
pub fn migrate_once<E>(
    suite: &str,
    url: &str,
    migrate: impl FnOnce() -> Result<(), E>,
) -> Result<(), E> {
    use std::io::{Read, Seek, Write};

    let run = std::env::var("NEXTEST_RUN_ID")
        .unwrap_or_else(|_| format!("process-{}", std::process::id()));
    let database: String = url
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let path = std::env::temp_dir().join(format!("meridian-{suite}-migrated-{database}"));
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap_or_else(|failed| panic!("{}: {failed}", path.display()));
    file.lock()
        .unwrap_or_else(|failed| panic!("{}: {failed}", path.display()));
    let mut migrated = String::new();
    file.read_to_string(&mut migrated)
        .unwrap_or_else(|failed| panic!("{}: {failed}", path.display()));
    if migrated == run {
        return Ok(());
    }
    migrate()?;
    file.set_len(0)
        .and_then(|()| file.rewind())
        .and_then(|()| file.write_all(run.as_bytes()))
        .unwrap_or_else(|failed| panic!("{}: {failed}", path.display()));
    Ok(())
}

/// What an async test holds over a store -- the store, a writer, a lake, a
/// mover, the databases under them -- dropped off the runtime wherever its
/// test ends, a failed one's too. A store's pool closes sync clients, and a
/// sync client closed on a runtime's thread panics: in a test already
/// unwinding that is a panic in a destructor, which ends the process before
/// any [`Scratch`] drops what it made (merge-queue run 44594070565: one
/// failed attempt of a lake test left its two `lake2_*` databases, and the
/// run failed on them after the test's retry passed). Reads as what it
/// holds.
pub struct OffRuntime<T: Send>(Option<T>);

impl<T: Send> OffRuntime<T> {
    /// `held`, dropped off the runtime when this goes.
    pub fn new(held: T) -> OffRuntime<T> {
        OffRuntime(Some(held))
    }
}

impl<T: Send> std::ops::Deref for OffRuntime<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.0.as_ref().expect("held until dropped")
    }
}

impl<T: Send> std::ops::DerefMut for OffRuntime<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.0.as_mut().expect("held until dropped")
    }
}

impl<T: Send> Drop for OffRuntime<T> {
    fn drop(&mut self) {
        let held = self.0.take();
        // On a thread of its own, as a `Scratch` drops what it made: never
        // on the runtime's, whatever kind of runtime its test runs on.
        std::thread::scope(|scope| {
            scope.spawn(move || drop(held));
        });
    }
}
