//! T-D: each database login's rights, on a database set up the way a
//! deployment's is, equal the contract's table of them
//! (deploy/chart/files/database-logins.json, generated from the bundle).
//!
//! Set up by the product's own path, never by a fixture: first run's
//! provisioning makes the database, the serving and migrating roles and
//! each component's login (`connect_and_provision`), then the migrate Job's
//! six containers run as the Job runs them -- each binary's `migrate`, as
//! the migrating role, granting the serving role what it made -- in the
//! Job's order. What is compared is each login's effective rights, as
//! Postgres's `has_*_privilege` answers them: a component's login holds the
//! serving role's by membership, and every login holds what PUBLIC holds.
//!
//! Run by `make test-store`; fails loudly without a database. Its two
//! `#[ignore]`d tests are F14's half, a known gap until v32.8.

use std::collections::{BTreeMap, BTreeSet};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use meridian_domain::v1::DatabaseLogin;
use meridian_first_run::{NewRole, Provision};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// The contract's table, as core vendors it.
const LOGINS: &str = include_str!("../../../../deploy/chart/files/database-logins.json");

const SERVING: &str = "meridian_app";
const MIGRATING: &str = "meridian_migrate";
// The serving role's password is the one the runtime's other Postgres tests
// give it (serving.rs): roles are the server's, not a database's, and each
// component's login takes the serving role's password.
const SERVING_PASSWORD: &str = "serving-test";
const MIGRATING_PASSWORD: &str = "migrating-test";
// The schema the migrating role writes into: its URL names none.
const SCHEMA: &str = "public";

/// The migrate Job's containers, in its order (deploy/chart/templates/
/// migrate-job.yaml): each binary, and the variable naming its database.
const JOB: [(&str, &str); 6] = [
    ("meridian-conductor", "MERIDIAN_CONFIG_DATABASE_URL"),
    ("meridian-street", "MERIDIAN_STREET_DATABASE_URL"),
    ("meridian-bor", "MERIDIAN_BOR_DATABASE_URL"),
    ("meridian-lake", "MERIDIAN_LAKE_DATABASE_URL"),
    ("meridian-dashboard", "MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL"),
    ("meridian-instrument", "MERIDIAN_DATABASE_URL"),
];

/// A privilege Postgres has for a kind of object, and the table's word for it
/// (none where the table has no word).
type Privilege = (&'static str, Option<&'static str>);

/// Each kind of object the table names, and the privileges Postgres has for it.
const KINDS: [(&str, &[Privilege]); 5] = [
    (
        "database",
        &[
            ("CONNECT", Some("connect")),
            ("CREATE", Some("create")),
            ("TEMPORARY", None),
        ],
    ),
    (
        "schema",
        &[("USAGE", Some("usage")), ("CREATE", Some("create"))],
    ),
    (
        "tables:*",
        &[
            ("SELECT", Some("select")),
            ("INSERT", Some("insert")),
            ("UPDATE", Some("update")),
            ("DELETE", Some("delete")),
            ("TRUNCATE", None),
            ("REFERENCES", None),
            ("TRIGGER", None),
        ],
    ),
    (
        "sequences:*",
        &[
            ("USAGE", Some("usage")),
            ("SELECT", Some("select")),
            ("UPDATE", Some("update")),
        ],
    ),
    ("functions:*", &[("EXECUTE", Some("execute"))]),
];

/// Every object of each kind in the schema, with its owner, the database
/// and the schema themselves included.
const OBJECTS: &str = "
    SELECT 'database', current_database()::text, pg_get_userbyid(d.datdba)::text
      FROM pg_database d WHERE d.datname = current_database()
    UNION ALL SELECT 'schema', n.nspname::text, pg_get_userbyid(n.nspowner)::text
      FROM pg_namespace n WHERE n.nspname = $1
    UNION ALL SELECT 'tables:*', c.oid::regclass::text, pg_get_userbyid(c.relowner)::text
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = $1 AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
    UNION ALL SELECT 'sequences:*', c.oid::regclass::text, pg_get_userbyid(c.relowner)::text
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = $1 AND c.relkind = 'S'
    UNION ALL SELECT 'functions:*', p.oid::regprocedure::text, pg_get_userbyid(p.proowner)::text
      FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = $1";

/// What a login holds on every object of each kind, privilege by privilege.
const HELD: &str = "
    SELECT 'database', current_database()::text, p
      FROM unnest(ARRAY['CONNECT', 'CREATE', 'TEMPORARY']) p
     WHERE has_database_privilege($1::name, current_database()::text, p)
    UNION ALL SELECT 'schema', $2::text, p FROM unnest(ARRAY['USAGE', 'CREATE']) p
     WHERE has_schema_privilege($1::name, $2::text, p)
    UNION ALL SELECT 'tables:*', c.oid::regclass::text, p
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace,
           unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER']) p
     WHERE n.nspname = $2 AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
       AND has_table_privilege($1::name, c.oid, p)
    UNION ALL SELECT 'sequences:*', c.oid::regclass::text, p
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace,
           unnest(ARRAY['USAGE', 'SELECT', 'UPDATE']) p
     WHERE n.nspname = $2 AND c.relkind = 'S' AND has_sequence_privilege($1::name, c.oid, p)
    UNION ALL SELECT 'functions:*', p.oid::regprocedure::text, 'EXECUTE'
      FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = $2 AND has_function_privilege($1::name, p.oid, 'EXECUTE')";

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// A database this test's provisioning made, dropped with the value, a
/// failed test's too (PO 65).
struct Made {
    name: String,
}

impl Drop for Made {
    fn drop(&mut self) {
        let statement = format!("DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)", self.name);
        for _ in 0..5 {
            let dropped = postgres::Client::connect(&base_url(), postgres::NoTls)
                .and_then(|mut admin| admin.batch_execute(&statement));
            match dropped {
                Ok(()) => return,
                Err(failed) => eprintln!("{statement}: {failed}; trying again"),
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }
}

/// A deployment's database, as first run and the migrate Job leave it.
struct Deployed {
    made: Made,
    /// The serving role's URL and the migrating role's, on it.
    serving: String,
    migrating: String,
    /// What each of the Job's binaries made, by its file name.
    made_by: BTreeMap<String, Vec<(String, String)>>,
}

impl Deployed {
    fn admin(&self) -> postgres::Client {
        postgres::Client::connect(&self.on(&base_url()), postgres::NoTls)
            .expect("could not reach the provisioned database as the test's superuser")
    }

    /// `url`, naming this database in place of its own.
    fn on(&self, url: &str) -> String {
        let (server, _) = url
            .rsplit_once('/')
            .expect("a database URL names its database");
        format!("{server}/{}", self.made.name)
    }

    fn url(&self, login: &str, password: &str) -> String {
        let url = self.serving.replacen(SERVING, login, 1);
        url.replacen(SERVING_PASSWORD, password, 1)
    }

    fn login(&self, login: &str, password: &str) -> postgres::Client {
        postgres::Client::connect(&self.url(login, password), postgres::NoTls)
            .unwrap_or_else(|failed| panic!("{login} could not connect: {failed}"))
    }
}

/// The database made and migrated by the product's own path.
fn deployed(tag: &str) -> Deployed {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let made = Made {
        name: format!("rights_{tag}_{nanos}_{}_{seq}", std::process::id()),
    };
    let base: postgres::Config = base_url().parse().expect("a postgres url");
    let host = match &base.get_hosts()[0] {
        postgres::config::Host::Tcp(host) => host.clone(),
        #[cfg(unix)]
        other => panic!("the test database is not on TCP: {other:?}"),
    };
    let port = base.get_ports().first().copied().unwrap_or(5432);
    let superuser = base.get_user().expect("a login in the test database's URL");
    let password = base
        .get_password()
        .expect("a password in the test database's URL");
    let privileged = DatabaseLogin {
        host: host.clone(),
        port: port as u32,
        database: base.get_dbname().unwrap_or("postgres").to_string(),
        role: superuser.to_string(),
        password: None,
        ssl_mode: "disable".into(),
    };
    let plan = Provision {
        database: made.name.clone(),
        roles: vec![
            NewRole {
                name: SERVING.into(),
                password: SERVING_PASSWORD.into(),
                may_create: false,
            },
            NewRole {
                name: MIGRATING.into(),
                password: MIGRATING_PASSWORD.into(),
                may_create: true,
            },
        ],
    };
    // Roles are the server's: another test making the same ones at the same
    // moment is answered "tuple concurrently updated", and the provisioning's
    // error may not carry those words. So each test's provisioning holds a
    // server-wide advisory lock, across the test processes the runner starts
    // in parallel, released when `serial` drops. Provisioning is idempotent,
    // which is how first run completes a partial apply too.
    let mut serial = postgres::Client::connect(&base_url(), postgres::NoTls)
        .expect("could not reach the test database to provision");
    serial
        .execute("SELECT pg_advisory_lock(7351042)", &[])
        .expect("the provisioning lock");
    let mut tries = 0;
    while let Err(failed) =
        meridian_member::provision::connect_and_provision(&privileged, password, &plan)
    {
        tries += 1;
        let concurrent = failed.contains("concurrently") || failed.contains("duplicate key");
        assert!(concurrent && tries < 5, "provisioning failed: {failed}");
        std::thread::sleep(Duration::from_millis(500));
    }
    drop(serial);

    let url = |role: &str, secret: &str| {
        format!("postgres://{role}:{secret}@{host}:{port}/{}", made.name)
    };
    let serving = url(SERVING, SERVING_PASSWORD);
    let migrating = url(MIGRATING, MIGRATING_PASSWORD);
    let mut deployed = Deployed {
        made,
        serving,
        migrating,
        made_by: BTreeMap::new(),
    };

    for (name, variable) in JOB {
        let before = objects(&mut deployed.admin());
        let binary = crate::binary(name);
        migrate(&binary, variable, &deployed.migrating, &deployed.serving);
        let after = objects(&mut deployed.admin());
        let name = name.to_string();
        let new = after.into_iter().filter(|o| !before.contains(o));
        deployed
            .made_by
            .insert(name, new.map(|(kind, object, _)| (kind, object)).collect());
    }
    deployed
}

/// One of the Job's containers: `binary migrate`, with only what the Job
/// gives it.
fn migrate(binary: &str, variable: &str, migrating: &str, serving: &str) {
    migrate_saying(binary, variable, migrating, serving, &[]);
}

/// `binary migrate`, with what the Job gives it and `more`: what it said.
fn migrate_saying(
    binary: &str,
    variable: &str,
    migrating: &str,
    serving: &str,
    more: &[(&str, &str)],
) -> String {
    let (exited, said) = migrate_ending(binary, variable, migrating, serving, more);
    assert!(
        exited.success(),
        "{binary} migrate exited {exited}:\n{said}"
    );
    said
}

/// `binary migrate`, as [`migrate_saying`] runs it: how it exited, and what
/// it said.
fn migrate_ending(
    binary: &str,
    variable: &str,
    migrating: &str,
    serving: &str,
    more: &[(&str, &str)],
) -> (std::process::ExitStatus, String) {
    let log = std::env::temp_dir().join(format!(
        "rights-{}-{}.log",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    let file = std::fs::File::create(&log).expect("a log file");
    let mut child = Command::new(binary)
        .arg("migrate")
        .env_clear()
        .env("RUST_LOG", "info")
        .env(variable, migrating)
        .env("MERIDIAN_SERVING_DATABASE_URL", serving)
        .envs(more.iter().copied())
        .stdout(Stdio::from(file.try_clone().unwrap()))
        .stderr(Stdio::from(file))
        .spawn()
        .unwrap_or_else(|failed| panic!("{binary} did not start: {failed}"));
    let started = Instant::now();
    let exited = loop {
        if let Some(exited) = child.try_wait().unwrap() {
            break exited;
        }
        if started.elapsed() > Duration::from_secs(180) {
            let _ = child.kill();
            panic!("{binary} migrate ran past 180 s");
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    let said = std::fs::read_to_string(&log).unwrap_or_default();
    let _ = std::fs::remove_file(&log);
    (exited, said)
}

/// (kind, object, owner) for every object the table's kinds name.
fn objects(client: &mut postgres::Client) -> BTreeSet<(String, String, String)> {
    client
        .query(OBJECTS, &[&SCHEMA])
        .expect("the objects could not be listed")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// (kind, object) -> the privileges `login` holds there.
type Held = BTreeMap<(String, String), BTreeSet<String>>;

fn held(client: &mut postgres::Client, login: &str) -> Held {
    let mut held = Held::new();
    for row in client
        .query(HELD, &[&login, &SCHEMA])
        .unwrap_or_else(|failed| panic!("{login}'s rights could not be read: {failed}"))
    {
        held.entry((row.get(0), row.get(1)))
            .or_default()
            .insert(row.get(2));
    }
    held
}

/// Each login's grants in the table, by its object (`database`, `schema`,
/// `tables:*`, ...): the table's words.
fn table(json: &serde_json::Value) -> BTreeMap<String, BTreeMap<String, BTreeSet<String>>> {
    let mut logins = BTreeMap::new();
    for login in json["logins"].as_array().expect("the table's logins") {
        let name = login["login"].as_str().expect("a login's name").to_string();
        let mut grants = BTreeMap::new();
        for grant in login["grants"].as_array().expect("a login's grants") {
            let object = grant["object"].as_str().expect("a grant's object");
            assert!(
                KINDS.iter().any(|(kind, _)| *kind == object),
                "{name}: a grant on {object}, which this test does not read"
            );
            let rights = grant["rights"].as_array().expect("a grant's rights");
            let rights = rights.iter().map(|r| r.as_str().unwrap().to_string());
            grants.insert(object.to_string(), rights.collect());
        }
        logins.insert(name, grants);
    }
    logins
}

/// Where the logins' effective rights and the table differ, said by login,
/// object kind and right, with how many objects and the first of them.
/// An object's owner is left out on it: an owner's rights are not grants.
fn differences(
    json: &serde_json::Value,
    objects: &BTreeSet<(String, String, String)>,
    rights: &BTreeMap<String, Held>,
) -> Vec<String> {
    let mut said: BTreeMap<(String, String, String, &str), Vec<String>> = BTreeMap::new();
    for (login, grants) in table(json) {
        let held = rights
            .get(&login)
            .unwrap_or_else(|| panic!("{login}'s rights were not read"));
        for (kind, object, owner) in objects {
            if *owner == login {
                continue;
            }
            // INTERIM(v32): the ownership record's tables, sequence and functions are narrowed to its functions for the seat holders (B1 PR 2), which the contract's table does not say yet; compared again once contract 32's rights row is vendored
            if of_the_ownership_record(object) {
                continue;
            }
            let privileges = KINDS.iter().find(|(k, _)| k == kind).unwrap().1;
            let given = grants.get(kind.as_str()).cloned().unwrap_or_default();
            let holds = held.get(&(kind.clone(), object.clone()));
            for (privilege, word) in privileges {
                let has = holds.is_some_and(|h| h.contains(*privilege));
                let named = word.map_or_else(|| privilege.to_lowercase(), str::to_string);
                let wanted = word.is_some_and(|w| given.contains(w));
                // TEMPORARY, held by every login through PUBLIC, which the
                // table has no word or row for (G8's PUBLIC gap).
                if kind == "database" && *privilege == "TEMPORARY" {
                    continue;
                }
                let direction = match (has, wanted) {
                    (true, false) => "held and not in the table",
                    (false, true) => "in the table and not held",
                    _ => continue,
                };
                said.entry((login.clone(), kind.clone(), named, direction))
                    .or_default()
                    .push(object.clone());
            }
        }
    }
    said.into_iter()
        .map(|((login, kind, right, direction), on)| {
            format!(
                "{login} {kind} {right}: {direction}, on {} (first {})",
                on.len(),
                on[0]
            )
        })
        .collect()
}

/// Whether `object` (a table, sequence or function, as `objects` names it)
/// is the ownership record's: named `ownership_`, in any schema.
fn of_the_ownership_record(object: &str) -> bool {
    let name = object.split('(').next().unwrap_or(object);
    let name = name.rsplit('.').next().unwrap_or(name);
    name.starts_with("ownership_")
}

/// The table and the provisioned database agree: every login's effective
/// rights on every object the migrations made equal its rows, both ways;
/// the migrating login owns every one of them; default privileges hold for
/// an object made after the grants; and a row planted wrong in a copy of the
/// table, a right too many and one too few, is each found.
#[test]
fn each_logins_rights_on_a_provisioned_database_are_the_contracts() {
    let deployed = deployed("equal");
    let json: serde_json::Value = serde_json::from_str(LOGINS).expect("the table is JSON");
    let logins: Vec<String> = table(&json).into_keys().collect();
    assert!(
        logins.iter().any(|l| l == SERVING) && logins.iter().any(|l| l == MIGRATING),
        "the table has no serving or migrating login: {logins:?}"
    );

    // Each of the Job's six migrations made something.
    for (binary, made) in &deployed.made_by {
        assert!(!made.is_empty(), "{binary} migrate made nothing");
    }

    // An object made after the grants, by the migrating login, as the next
    // release's migration makes one: a table and the sequence it owns.
    deployed
        .login(MIGRATING, MIGRATING_PASSWORD)
        .batch_execute(
            "CREATE TABLE rights_made_after (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY)",
        )
        .expect("the migrating login creates a table");

    let mut admin = deployed.admin();
    let objects = objects(&mut admin);
    for (kind, _) in KINDS {
        let count = objects.iter().filter(|(k, _, _)| k == kind).count();
        eprintln!("T-D compares {count} of {kind}");
    }
    for (binary, made) in &deployed.made_by {
        eprintln!("T-D: {binary} migrate made {}", made.len());
    }

    // The migrating login owns every table, sequence and function, and
    // grants on them as their owner; the database and the schema are the
    // privileged login's, which made the database.
    let not_owned: Vec<_> = objects
        .iter()
        .filter(|(kind, _, owner)| kind.ends_with(":*") && owner != MIGRATING)
        .collect();
    assert!(
        not_owned.is_empty(),
        "objects the migrating login does not own: {not_owned:?}"
    );
    for kind in ["tables:*", "sequences:*", "functions:*"] {
        assert!(
            objects.iter().any(|(k, _, _)| k == kind),
            "the migrations made no {kind}, so nothing of them was compared"
        );
    }

    let rights: BTreeMap<String, Held> = logins
        .iter()
        .map(|login| (login.clone(), held(&mut admin, login)))
        .collect();
    let found = differences(&json, &objects, &rights);
    assert!(
        found.is_empty(),
        "the provisioned database's rights are not the table's:\n  {}",
        found.join("\n  ")
    );

    // default_privileges: true rows hold for what was made after the grants.
    for login in table(&json) {
        for (kind, made) in [
            ("tables:*", "rights_made_after"),
            ("sequences:*", "rights_made_after_id_seq"),
        ] {
            let grants = &json["logins"]
                .as_array()
                .unwrap()
                .iter()
                .find(|l| l["login"] == login.0.as_str())
                .unwrap()["grants"];
            let row = grants
                .as_array()
                .unwrap()
                .iter()
                .find(|g| g["object"] == kind);
            let Some(row) = row.filter(|g| g["default_privileges"] == true) else {
                continue;
            };
            let given: BTreeSet<String> = row["rights"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_str().unwrap().to_uppercase())
                .collect();
            let holds = rights[&login.0]
                .get(&(kind.to_string(), made.to_string()))
                .cloned()
                .unwrap_or_default();
            assert_eq!(
                holds, given,
                "{}: {made}, made after the grants, does not carry {kind}'s rights",
                login.0
            );
        }
    }

    // Planted: a right too many in a copy of the table, and one too few.
    let mut too_many = json.clone();
    plant(&mut too_many, "meridian_bor", "schema", |rights| {
        rights.push("create".into())
    });
    assert_eq!(
        differences(&too_many, &objects, &rights),
        ["meridian_bor schema create: in the table and not held, on 1 (first public)"],
        "a right too many planted in the table was not found"
    );
    let mut too_few = json.clone();
    plant(&mut too_few, "meridian_lake", "tables:*", |rights| {
        rights.retain(|r| r != "delete")
    });
    let found = differences(&too_few, &objects, &rights);
    assert!(
        found.len() == 1
            && found[0]
                .starts_with("meridian_lake tables:* delete: held and not in the table, on "),
        "a right too few planted in the table was not found: {found:?}"
    );

    // Outside the table's rights, refused: no serving login creates in the
    // schema (only the migrating login may).
    for login in logins.iter().filter(|l| *l != MIGRATING) {
        let refused = deployed
            .login(login, SERVING_PASSWORD)
            .batch_execute("CREATE TABLE rights_not_mine (id int)");
        assert!(refused.is_err(), "{login} created a table in the schema");
    }
}

/// Change `login`'s rights on `object` in a copy of the table.
fn plant(
    json: &mut serde_json::Value,
    login: &str,
    object: &str,
    change: impl FnOnce(&mut Vec<serde_json::Value>),
) {
    let logins = json["logins"].as_array_mut().unwrap();
    let grants = logins.iter_mut().find(|l| l["login"] == login).unwrap()["grants"]
        .as_array_mut()
        .unwrap();
    let grant = grants.iter_mut().find(|g| g["object"] == object).unwrap();
    change(grant["rights"].as_array_mut().unwrap());
}

/// F14, a known gap: a statement outside a login's own rights is refused.
/// Today every component's login holds the serving role's rights on every
/// table, so the lake's login may write the book's tables.
#[test]
#[ignore = "INTERIM(v32): F14, per-login database rights in place of the serving role's land at v32.8"]
fn a_logins_statement_on_another_stores_tables_is_refused() {
    let deployed = deployed("f14");
    let book = &deployed.made_by["meridian-bor"];
    let (_, table) = book
        .iter()
        .find(|(kind, _)| kind == "tables:*")
        .expect("the book's migration made no table");
    let mut lake = deployed.login("meridian_lake", SERVING_PASSWORD);
    let mut transaction = lake.transaction().unwrap();
    let wrote = transaction.batch_execute(&format!("DELETE FROM {table}"));
    let _ = transaction.rollback();
    assert!(
        wrote.is_err(),
        "the lake's login deleted from the book's table {table}"
    );
}

/// F14, a known gap: each component's login is held to its connections,
/// table J's row, by a connection limit of its own.
#[test]
#[ignore = "INTERIM(v32): F14, each login's connection limit from its connections row lands at v32.8"]
fn each_components_login_has_a_connection_limit() {
    let deployed = deployed("limit");
    let json: serde_json::Value = serde_json::from_str(LOGINS).expect("the table is JSON");
    let mut admin = deployed.admin();
    for login in json["logins"].as_array().unwrap() {
        if login["connections"].is_null() {
            continue;
        }
        let name = login["login"].as_str().unwrap();
        let limit: i32 = admin
            .query_one(
                "SELECT rolconnlimit FROM pg_roles WHERE rolname = $1",
                &[&name],
            )
            .unwrap()
            .get(0);
        assert!(limit >= 0, "{name} has no connection limit ({limit})");
    }
}

/// review-b1-pr1 F1: a component's login changes the ownership record only
/// through its functions, and only a seat holder's login may call them
/// (M2 2.1, decision 18; the restore orchestrator 5.1: "no table grants").
/// The serving role holds no right on the record either: a component that
/// connects as it, its own login not made yet, cannot set the generation
/// back and have a later raise issue it twice.
#[test]
fn a_components_login_cannot_write_the_ownership_record() {
    let deployed = deployed("own");
    let json: serde_json::Value = serde_json::from_str(LOGINS).expect("the table is JSON");
    for login in json["logins"].as_array().unwrap() {
        let name = login["login"].as_str().unwrap();
        if name == MIGRATING {
            continue;
        }
        let mut client = deployed.login(name, SERVING_PASSWORD);
        let mut transaction = client.transaction().unwrap();
        let wrote = transaction.batch_execute("UPDATE ownership_generation SET generation = 1");
        let _ = transaction.rollback();
        let refused = wrote
            .as_ref()
            .err()
            .and_then(|failed| failed.code())
            .cloned();
        assert_eq!(
            refused,
            Some(postgres::error::SqlState::INSUFFICIENT_PRIVILEGE),
            "{name} wrote the record's generation: {wrote:?}"
        );
    }
    let mut dashboard = deployed.login("meridian_dashboard", SERVING_PASSWORD);
    let mut transaction = dashboard.transaction().unwrap();
    let called = transaction.query_one(
        "SELECT ownership_raise_generation('control-timeline', NULL, 1, 2)",
        &[],
    );
    let _ = transaction.rollback();
    assert_eq!(
        called.err().and_then(|failed| failed.code().cloned()),
        Some(postgres::error::SqlState::INSUFFICIENT_PRIVILEGE),
        "the dashboard, no seat holder, called the raise"
    );
}

/// review-b1-pr1 F1, ruled (B1 PR 2): no component's login holds a right on
/// the ownership record's tables or its epoch sequence; a seat holder's
/// login reads and raises it through its functions only, and the
/// dashboard's, no seat holder, cannot call them.
#[test]
fn a_seat_holders_login_reaches_the_record_only_through_its_functions() {
    use meridian_changes::generation::{generation, landed};
    let deployed = deployed("seat");
    let refused = |said: Result<u64, postgres::Error>| {
        said.err().and_then(|failed| failed.code().cloned())
            == Some(postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
    };
    for holder in meridian_changes::serving::SEAT_HOLDERS {
        let name = meridian_changes::serving::login_of(holder);
        let mut client = deployed.login(&name, SERVING_PASSWORD);
        assert_eq!(
            generation(&mut client).ok(),
            Some(1),
            "{name} reads the generation"
        );
        assert_eq!(landed(&mut client, 2, None), Ok(false), "{name} reads back");
        assert!(
            refused(client.execute("SELECT generation FROM ownership_generation", &[])),
            "{name} read the record's table"
        );
        assert!(
            refused(client.execute("SELECT nextval('ownership_epoch')", &[])),
            "{name} minted an epoch outside the record's functions"
        );
    }
    let mut dashboard = deployed.login("meridian_dashboard", SERVING_PASSWORD);
    assert!(
        refused(dashboard.execute("SELECT ownership_generation_read()", &[])),
        "the dashboard, no seat holder, read the record"
    );
}

/// review-b1-pr2-4a F5: the raise checks the caller's login against the
/// cause (M2 2.1): a seat holder's login raises for a new control timeline
/// and never for a restore, which sets the newest restore's generation and
/// ID the stores read.
#[test]
fn a_seat_holders_login_cannot_raise_for_a_restore() {
    use meridian_changes::generation::{call, generation, Raise};
    let deployed = deployed("restore");
    for holder in meridian_changes::serving::SEAT_HOLDERS {
        let name = meridian_changes::serving::login_of(holder);
        let mut client = deployed.login(&name, SERVING_PASSWORD);
        match call(&mut client, "restore", Some("RST-forged"), 1, 2) {
            Raise::Refused(words) => assert!(
                words.contains("seat holder"),
                "{name}'s restore raise refused by name: {words}"
            ),
            other => panic!("{name} raised for a restore: {other:?}"),
        }
        assert_eq!(generation(&mut client).ok(), Some(1), "nothing written");
    }
}

/// M2 2.1 ("functions that check the login"): a seat holder's login seeds
/// and takes its own store's seats only. The instrument store's login
/// cannot take the book's seat, nor seed it; the book's takes its own.
#[test]
fn a_seat_holders_login_takes_its_own_stores_seats_only() {
    use meridian_changes::seat::{now, seed, take, Seat, REFUSED, SEED_REFUSED};
    let deployed = deployed("seats");
    // As the deployment's first raise leaves the record: every seat take
    // compares the server's identity with the one it names (DL 2026-12-21).
    meridian_changes::scratch::answered_here(&mut deployed.admin());
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let instrument = || -> Result<postgres::Client, String> {
        Ok(deployed.login("meridian_instrument", SERVING_PASSWORD))
    };
    let book = || -> Result<postgres::Client, String> {
        Ok(deployed.login("meridian_bor", SERVING_PASSWORD))
    };
    let refused = seed(&mut instrument().unwrap(), &seat, 3).expect_err("another store's seed");
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains("meridian_instrument"),
        "{refused}"
    );
    seed(&mut book().unwrap(), &seat, 3).expect("the book seeds its own seat");
    meridian_changes::seat::pass_seed(&mut book().unwrap(), "bor").expect("its own store's");
    let refused = take(
        &instrument,
        &seat,
        "instrument-a_1",
        "no member held the lease",
    )
    .expect_err("another store's seat");
    assert!(refused.refused(), "{refused:?}");
    let refused = refused.to_string();
    assert!(
        refused.starts_with(REFUSED) && refused.contains("meridian_instrument"),
        "{refused}"
    );
    assert_eq!(
        now(&mut book().unwrap(), &seat).unwrap().holder,
        None,
        "nothing taken"
    );
    let token = take(&book, &seat, "bor-a_1", "no member held the lease").expect("its own");
    assert!(token.epoch > 3, "{token:?}");
}

/// M2 2.1 ("functions that check the login"), 2.5: a seat holder's login
/// seeds its own store's items only. The instrument store's login cannot
/// seed the book's partition; the book's seeds it.
#[test]
fn a_seat_holders_login_seeds_its_own_stores_items_only() {
    use meridian_changes::assignment::{now, seed, Item, SEED_REFUSED};
    let deployed = deployed("items");
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let mut book = deployed.login("meridian_bor", SERVING_PASSWORD);
    meridian_changes::seat::seed(&mut book, &seat, 3).expect("the book seeds its own seat");
    meridian_changes::seat::pass_seed(&mut book, "bor").expect("its own store's");
    let p0 = Item {
        store: "bor".into(),
        item: "P0".into(),
    };
    let mut instrument = deployed.login("meridian_instrument", SERVING_PASSWORD);
    let refused = seed(&mut instrument, &p0, 0, 0, 4).expect_err("another store's item");
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains("meridian_instrument"),
        "{refused}"
    );
    assert_eq!(now(&mut book, &p0).unwrap(), None, "nothing seeded");
    assert_eq!(seed(&mut book, &p0, 0, 0, 4).expect("its own"), 4);
}

/// M5 5.1, 2.1: the book and the instrument store read the owner map in the
/// control database under their own logins, through the reader each process
/// has, and hold the entries of the stores their requests are routed to: the
/// lake's, and the book's own for the book. The dashboard, no seat holder,
/// can't: it asks the conductor.
#[test]
fn a_seat_holders_login_reads_the_owner_map() {
    use meridian_bus::routing::OwnerMap;
    use meridian_changes::assignment::{seed, Item};
    use meridian_changes::generation::Unread;
    use meridian_changes::seat::{pass_seed, seed as seed_seat, Seat};
    use std::sync::Arc;
    let deployed = deployed("owner_map");
    meridian_changes::scratch::answered_here(&mut deployed.admin());
    let seat = |store: &str| Seat {
        store: store.into(),
        writer_group: 0,
        writer_groups: 1,
    };
    for (store, item) in [("lake", "control"), ("bor", "P0")] {
        let mut own = deployed.login(&format!("meridian_{store}"), SERVING_PASSWORD);
        seed_seat(&mut own, &seat(store), 3).unwrap();
        let item = Item {
            store: store.into(),
            item: item.into(),
        };
        seed(&mut own, &item, 0, 0, 3).unwrap();
        pass_seed(&mut own, store).unwrap();
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let read = |component: &str| {
        let login = deployed
            .serving
            .replacen(SERVING, &format!("meridian_{component}"), 1);
        let open = move || {
            postgres::Client::connect(&login, postgres::NoTls)
                .map_err(|failed| Unread::Failed(meridian_changes::serving::described(&failed)))
        };
        let map = Arc::new(OwnerMap::new());
        let map_read = Arc::clone(&map);
        let reader = meridian_member::owner_map::on_the_record(component, Arc::new(open), map_read);
        let read = runtime.block_on(reader.read());
        read.map(|()| map).map_err(|unread| unread.to_string())
    };
    for component in ["bor", "instrument"] {
        let map = read(component).unwrap_or_else(|unread| panic!("{component}: {unread}"));
        let owner = map.item("lake", "control").expect("the lake's");
        assert_eq!(owner.segment, "g0", "{component}");
        assert!(map.shape("lake").is_some() && map.read_position().is_some());
        // The book asks another of its writers for an account's open.
        let books = map.item("bor", "P0").is_some();
        assert_eq!(books, component == "bor", "{component}");
    }
    let refused = read("dashboard").err().expect("no seat holder's login");
    assert!(refused.contains("permission denied"), "{refused}");
}

/// M2 2.1 (A12: "only the book's login writes account rows"), 4.5: the
/// lake's login can neither place an account, seed accounts' rows nor move
/// one (DL 2026-12-20, 4e option B); the book's places it.
#[test]
fn only_the_books_login_writes_account_rows() {
    use meridian_changes::account::{
        move_to, now, place, seed, MOVE_REFUSED, PLACEMENT_REFUSED, SEED_REFUSED,
    };
    let deployed = deployed("accounts");
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let mut book = deployed.login("meridian_bor", SERVING_PASSWORD);
    meridian_changes::seat::seed(&mut book, &seat, 3).expect("the book seeds its own seat");
    meridian_changes::seat::pass_seed(&mut book, "bor").expect("its own store's");
    let p0 = meridian_changes::assignment::Item {
        store: "bor".into(),
        item: "P0".into(),
    };
    meridian_changes::assignment::seed(&mut book, &p0, 0, 0, 3).expect("its own partition");
    let mut lake = deployed.login("meridian_lake", SERVING_PASSWORD);
    let refused = place(&mut lake, "ACC-1", "P0").expect_err("the lake's login");
    assert!(
        refused.starts_with(PLACEMENT_REFUSED) && refused.contains("meridian_lake"),
        "{refused}"
    );
    let refused = seed(&mut lake, &[("ACC-1".into(), "P0".into())]).expect_err("the lake's login");
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains("meridian_lake"),
        "{refused}"
    );
    assert_eq!(now(&mut book, "ACC-1").unwrap(), None, "nothing placed");
    assert_eq!(place(&mut book, "ACC-1", "P0").expect("the book's"), "P0");
    let lake = deployed.url("meridian_lake", SERVING_PASSWORD);
    let as_lake: std::sync::Arc<meridian_changes::as_read::OpenRecord> =
        std::sync::Arc::new(move || {
            postgres::Client::connect(&lake, postgres::NoTls).map_err(|e| e.to_string())
        });
    let anyone = meridian_changes::assignment::Mover {
        holder: "lake-0".into(),
        seat: meridian_changes::token::Token {
            generation: 1,
            epoch: 3,
        },
    };
    let read = meridian_changes::account::last_change(&mut book, "ACC-1").unwrap();
    match move_to(
        &Default::default(),
        &as_lake,
        "ACC-1",
        "P0",
        "P1",
        &anyone,
        read,
    ) {
        Err(meridian_changes::assignment::NotSet::Refused(words)) => assert!(
            words.starts_with(MOVE_REFUSED) && words.contains("meridian_lake"),
            "{words}"
        ),
        other => panic!("the lake's login moved an account: {other:?}"),
    }
    assert_eq!(now(&mut book, "ACC-1").unwrap().as_deref(), Some("P0"));
}

/// The rights every login and PUBLIC hold on the ownership record's
/// objects (`kind`, `object`, the right), where they are not the expected
/// row's: no grantee but the owner holds a right on its tables or its
/// sequence, and only the seat holders hold EXECUTE on its functions.
fn ownership_differences(
    admin: &mut postgres::Client,
    objects: &BTreeSet<(String, String, String)>,
    grantees: &[String],
) -> Vec<String> {
    let holders: Vec<String> = meridian_changes::serving::SEAT_HOLDERS
        .iter()
        .map(|holder| meridian_changes::serving::login_of(holder))
        .collect();
    let mut said = Vec::new();
    for grantee in grantees {
        let held = held(admin, grantee);
        for (kind, object, owner) in objects {
            if owner == grantee || !of_the_ownership_record(object) {
                continue;
            }
            let wanted: BTreeSet<String> = if kind == "functions:*" && holders.contains(grantee) {
                ["EXECUTE".to_string()].into()
            } else {
                BTreeSet::new()
            };
            let holds = held
                .get(&(kind.clone(), object.clone()))
                .cloned()
                .unwrap_or_default();
            if holds != wanted {
                said.push(format!(
                    "{grantee} on {object}: holds {holds:?}, wanted {wanted:?}"
                ));
            }
        }
    }
    said
}

/// review-b1-pr2-4a F8 (and F7's check): the ownership record's objects,
/// which the comparison with the contract's table skips (its INTERIM
/// exception), against a row of their own -- every login of the table and
/// PUBLIC: no right on a table or the sequence but the owner's, and EXECUTE
/// on the functions for the seat holders only -- and a right planted
/// wrong, a table's for a seat holder and a function's for the dashboard,
/// is each found.
#[test]
fn the_ownership_records_rights_are_its_own_row() {
    let deployed = deployed("record");
    let json: serde_json::Value = serde_json::from_str(LOGINS).expect("the table is JSON");
    let mut grantees: Vec<String> = table(&json).into_keys().collect();
    grantees.push("public".into());
    let mut admin = deployed.admin();
    let objects = objects(&mut admin);
    for kind in ["tables:*", "sequences:*", "functions:*"] {
        assert!(
            objects
                .iter()
                .any(|(k, object, _)| k == kind && of_the_ownership_record(object)),
            "the record has no {kind}, so none was compared"
        );
    }
    let found = ownership_differences(&mut admin, &objects, &grantees);
    assert!(
        found.is_empty(),
        "the record's rights are not its row:\n  {}",
        found.join("\n  ")
    );

    admin
        .batch_execute(
            "GRANT SELECT ON ownership_seat TO meridian_bor;
             GRANT EXECUTE ON FUNCTION ownership_generation_read() TO meridian_dashboard;",
        )
        .unwrap();
    let mut found = ownership_differences(&mut admin, &objects, &grantees);
    found.sort();
    assert_eq!(
        found.len(),
        2,
        "the planted rights were not each found: {found:?}"
    );
    assert!(
        found[0].starts_with("meridian_bor on ownership_seat"),
        "{found:?}"
    );
    assert!(
        found[1].starts_with("meridian_dashboard on ownership_generation_read()"),
        "{found:?}"
    );
}

/// review-b1-pr2-4a F4 (a): the conductor's migrate makes the components'
/// logins on the database this chart brings before it narrows the record,
/// so a seat holder's login made by that migrate is granted the record's
/// functions by the same migrate, not the next. (A login missing from the
/// server cannot be shown here: the server's logins are every test's.)
#[test]
fn the_conductors_migrate_makes_the_logins_before_it_narrows_the_record() {
    let deployed = deployed("order");
    let base: postgres::Config = base_url().parse().expect("a postgres url");
    let host = match &base.get_hosts()[0] {
        postgres::config::Host::Tcp(host) => host.clone(),
        #[cfg(unix)]
        other => panic!("the test database is not on TCP: {other:?}"),
    };
    let superuser = base.get_user().unwrap().to_string();
    let password = String::from_utf8(base.get_password().unwrap().to_vec()).unwrap();
    // Roles are the server's: made or kept under the provisioning lock.
    let mut serial = postgres::Client::connect(&base_url(), postgres::NoTls).unwrap();
    serial
        .execute("SELECT pg_advisory_lock(7351042)", &[])
        .expect("the provisioning lock");
    let said = migrate_saying(
        &crate::binary("meridian-conductor"),
        "MERIDIAN_CONFIG_DATABASE_URL",
        &deployed.migrating,
        &deployed.serving,
        &[
            ("MERIDIAN_FIRST_RUN_BROUGHT_HOST", &host),
            ("MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER", &superuser),
            ("MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER_PASSWORD", &password),
            (
                "MERIDIAN_FIRST_RUN_BROUGHT_SERVING_PASSWORD",
                SERVING_PASSWORD,
            ),
        ],
    );
    drop(serial);
    let made = said.find("each component's own database login is made or kept");
    let narrowed = said.find("the serving role may read and write what was migrated");
    assert!(
        made.is_some() && narrowed.is_some() && made < narrowed,
        "the logins made ({made:?}) before the record narrowed ({narrowed:?}):\n{said}"
    );
}

/// A serving role of this test's own on a deployed database, as a database
/// somebody else runs has one: a login that may not create, a member of
/// `meridian_app` (so it is granted what the migrations made), with a
/// password no component's login has -- so each component's own login is
/// refused there, as one its administrator has not made is. Dropped with
/// what it holds.
struct Elsewhere {
    name: String,
    database: String,
}

impl Elsewhere {
    const PASSWORD: &'static str = "elsewhere-test";

    fn made(deployed: &Deployed) -> Self {
        let name = format!("rights_elsewhere_{}", std::process::id());
        let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls).unwrap();
        admin
            .execute("SELECT pg_advisory_lock(7351042)", &[])
            .expect("the provisioning lock");
        admin
            .batch_execute(&format!(
                "CREATE ROLE {name} LOGIN PASSWORD '{}' NOSUPERUSER IN ROLE {SERVING}",
                Self::PASSWORD
            ))
            .unwrap();
        admin
            .execute("SELECT pg_advisory_unlock(7351042)", &[])
            .expect("the provisioning lock let go");
        Self {
            name,
            database: deployed.made.name.clone(),
        }
    }

    /// The deployed database's URL, as this role.
    fn url(&self, deployed: &Deployed) -> String {
        deployed.serving.replacen(SERVING, &self.name, 1).replacen(
            SERVING_PASSWORD,
            Self::PASSWORD,
            1,
        )
    }
}

impl Drop for Elsewhere {
    fn drop(&mut self) {
        let on = |database: &str| {
            let (server, _) = base_url()
                .rsplit_once('/')
                .map(|(s, d)| (s.to_string(), d.to_string()))
                .unwrap();
            postgres::Client::connect(&format!("{server}/{database}"), postgres::NoTls)
        };
        if let Ok(mut there) = on(&self.database) {
            let _ = there.batch_execute(&format!("DROP OWNED BY {}", self.name));
        }
        if let Ok(mut admin) = postgres::Client::connect(&base_url(), postgres::NoTls) {
            let _ = admin.execute("SELECT pg_advisory_lock(7351042)", &[]);
            let _ = admin.batch_execute(&format!("DROP ROLE IF EXISTS {}", self.name));
            let _ = admin.execute("SELECT pg_advisory_unlock(7351042)", &[]);
        }
    }
}

/// The external database's migrate (debug-245-r2 cause 4; the coordinator
/// and the CTO, 2026-12-13): on a database somebody else runs, where the
/// conductor's own login is not made, its migrate's seed runs as the
/// serving role, which holds no seat; it stops, and says by name which
/// login is missing and the SQL its administrator runs, naming the serving
/// role it was given -- not a bare permission error after a silent minute.
#[test]
fn a_seat_holders_seed_without_its_own_login_stops_by_name() {
    let deployed = deployed("elsewhere");
    let elsewhere = Elsewhere::made(&deployed);
    let serving = elsewhere.url(&deployed);
    let (exited, said) = migrate_ending(
        &crate::binary("meridian-conductor"),
        "MERIDIAN_CONFIG_DATABASE_URL",
        &deployed.migrating,
        &serving,
        &[("MERIDIAN_CONTROL_DATABASE_URL", &serving)],
    );
    assert!(
        !exited.success(),
        "the seed as the serving role took a seat:\n{said}"
    );
    assert!(
        said.contains("meridian_conductor")
            && said.contains("CREATE ROLE meridian_conductor LOGIN")
            && said.contains(&format!("IN ROLE {}", elsewhere.name)),
        "the migrate names the conductor's login and the SQL that makes it, as a member of \
         the serving role it was given:\n{said}"
    );
}
