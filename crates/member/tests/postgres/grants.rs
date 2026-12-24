//! What the migration grants the serving role, against Postgres.
//!
//! The gap this closes was found on a cluster: the wizard makes two roles, the
//! migration makes tables owned by the migrating one, and every component then
//! reports an empty schema because the serving role can read none of them.
//! Run by `make test-store`; fails loudly without a database.

use std::sync::atomic::{AtomicU64, Ordering};

use meridian_changes::scratch::Scratch;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// Two roles and a schema of this test's own, as a wizard would leave them:
/// one that may create, one that may not. The schema is dropped with the
/// value answered first (PO 65).
fn two_roles(tag: &str) -> (Scratch, String, String) {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let schema = format!("grants_{tag}_{nanos}_{}_{seq}", std::process::id());
    let serving = format!("{schema}_app");
    let migrating = format!("{schema}_migrate");

    let scratch = Scratch::schema(&base_url(), &schema);
    let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls)
        .expect("could not reach the test database");
    admin
        .batch_execute(&format!(
            "create role {serving} login password 'serving-test';
             create role {migrating} login password 'migrating-test';
             grant usage on schema {schema} to {migrating};
             grant create on schema {schema} to {migrating};
             -- Usage on the schema is the schema owner's to grant, which here
             -- is whoever made the database. The wizard checks for it and the
             -- migration cannot supply it.
             grant usage on schema {schema} to {serving};"
        ))
        .expect("could not make the roles");

    let schema_for_url = schema.clone();
    let url = |role: &str, password: &str| {
        let schema = &schema_for_url;
        let base = base_url();
        let (scheme, rest) = base.split_once("://").expect("a postgres url");
        let host = rest.rsplit_once('@').map(|(_, host)| host).unwrap_or(rest);
        // The schema in the URL, as a deployment's own connection carries it.
        let separator = if host.contains('?') { "&" } else { "?" };
        format!("{scheme}://{role}:{password}@{host}{separator}options=-c%20search_path%3D{schema}")
    };
    (
        scratch,
        url(&serving, "serving-test"),
        url(&migrating, "migrating-test"),
    )
}

#[test]
fn the_migrating_role_works_in_the_schema_its_url_names() {
    // The serving role's own `current_schema()` is null until it has usage,
    // which is the very thing this grants: only the migrating role's is asked.
    let (scratch, _serving, migrating) = two_roles("where");
    let schema = scratch.name();
    let seen: String = postgres::Client::connect(&migrating, postgres::NoTls)
        .expect("connects")
        .query_one("select current_schema()::text", &[])
        .expect("asks")
        .get(0);
    assert_eq!(seen, schema);
}

#[test]
fn the_serving_role_can_read_what_the_migrating_role_made() {
    let (scratch, serving, migrating) = two_roles("read");
    let schema = scratch.name();

    let mut migrator = postgres::Client::connect(&migrating, postgres::NoTls).expect("connects");
    migrator
        .batch_execute(&format!(
            "create table {schema}.holding (id text primary key)"
        ))
        .expect("the migrating role may create");

    // Before: the table exists and the serving role cannot see into it, which
    // every component reports as a database with no schema.
    let mut server = postgres::Client::connect(&serving, postgres::NoTls).expect("connects");
    assert!(
        server
            .query_one(&format!("select count(*) from {schema}.holding"), &[])
            .is_err(),
        "a table its owner has not shared is not readable"
    );

    meridian_member::grant_serving(&migrating, &serving).expect("grants");

    let mut server = postgres::Client::connect(&serving, postgres::NoTls).expect("connects");
    server
        .execute(
            &format!("insert into {schema}.holding (id) values ($1)"),
            &[&"H-1"],
        )
        .expect("and may write");
    let count: i64 = server
        .query_one(&format!("select count(*) from {schema}.holding"), &[])
        .expect("and may read")
        .get(0);
    assert_eq!(count, 1);
}

#[test]
fn a_table_made_after_the_grant_is_readable_too() {
    // Default privileges, so the next release's migration needs no second
    // grant to be readable.
    let (scratch, serving, migrating) = two_roles("later");
    let schema = scratch.name();
    meridian_member::grant_serving(&migrating, &serving).expect("grants");

    postgres::Client::connect(&migrating, postgres::NoTls)
        .expect("connects")
        .batch_execute(&format!(
            "create table {schema}.later (id text primary key)"
        ))
        .expect("creates");

    let count: i64 = postgres::Client::connect(&serving, postgres::NoTls)
        .expect("connects")
        .query_one(&format!("select count(*) from {schema}.later"), &[])
        .expect("reads a table made after the grant")
        .get(0);
    assert_eq!(count, 0);
}

#[test]
fn one_connection_for_both_is_left_alone() {
    let (_scratch, _serving, migrating) = two_roles("same");

    // An administrator who supplied a single URL has one role, and there is
    // nothing to grant: the tables are already theirs.
    meridian_member::grant_serving(&migrating, &migrating).expect("a no-op");
}

#[test]
fn a_role_name_that_is_not_one_is_refused() {
    let refusal = meridian_member::grant_serving(
        "postgres://migrate:p@db:5432/meridian",
        "postgres://robert%22%3B%20drop%20table%20holding%3B%20--:p@db:5432/meridian",
    )
    .expect_err("a name that is not a name");

    assert!(refusal.contains("is not a role name"), "{refusal}");
}

/// Step 3d (section 6.2): the lake, migrated by one role and serving as
/// another that may not create in the schema, still makes each range's and
/// month's table as its writer first needs them -- through the functions
/// migration 23 made, run as `lake_row`'s owner -- and records there, a
/// split's children's too.
#[test]
fn the_lake_serving_role_makes_its_partitions_through_the_owners_functions() {
    use meridian_domain::v1::{Money, ObservationMeta, Source, SubjectRef, Trade};
    use meridian_lake::row::Observation;
    use meridian_lake::store::Store as _;
    let trade = |row_key: &str, subject: &str, valid_from_ns: i64| {
        Observation::Trade(Box::new(Trade {
            meta: Some(ObservationMeta {
                row_key: row_key.into(),
                subjects: vec![SubjectRef {
                    entity_id: subject.into(),
                    ..Default::default()
                }],
                source: Some(Source {
                    instance_id: "coinbase-1".into(),
                    dataset: "live".into(),
                    ..Default::default()
                }),
                valid_from_ns,
                ..Default::default()
            }),
            price: Some(Money {
                amount: Some(meridian_pb::v1::Decimal {
                    high: 0,
                    low: 62_000,
                    scale: 0,
                }),
                currency_code: "USD".into(),
                instrument_id: "LCL-USD".into(),
            }),
            quantity: Some(meridian_pb::v1::Decimal {
                high: 0,
                low: 5,
                scale: 1,
            }),
            ..Default::default()
        }))
    };
    let (scratch, serving, migrating) = two_roles("lake");
    let schema = scratch.name();
    let migrator = meridian_lake::PostgresStore::connect(&migrating, 2).expect("connects");
    migrator
        .migrate(&meridian_clock::SystemClock)
        .expect("the migrating role migrates");
    drop(migrator);
    meridian_member::grant_serving(&migrating, &serving).expect("grants");

    // The serving role may not create a table of its own.
    let mut server = postgres::Client::connect(&serving, postgres::NoTls).expect("connects");
    assert!(
        server
            .batch_execute(&format!("create table {schema}.mine (id text)"))
            .is_err(),
        "the serving role creates nothing itself"
    );
    let leaves = |server: &mut postgres::Client| -> i64 {
        server
            .query_one(
                "SELECT count(*) FROM pg_class WHERE relname LIKE 'lake\\_row\\_%' \
                 AND relkind IN ('r', 'p') AND relnamespace = current_schema()::regnamespace",
                &[],
            )
            .expect("reads")
            .get(0)
    };
    let before = leaves(&mut server);

    let lake = meridian_lake::PostgresStore::connect(&serving, 2).expect("connects");
    let dataset = "coinbase-1:live";
    let month = 1_790_380_800_000_000_000;
    let next_month = month + 31 * 86_400 * 1_000_000_000;
    let recorded = lake
        .record(dataset, vec![trade("T-1", "INS-BTC", month)], month)
        .expect("the serving role records into a range and a month it makes");
    assert_eq!(recorded.recorded, 1);
    lake.record(
        dataset,
        vec![trade("T-2", "INS-BTC", next_month)],
        next_month,
    )
    .expect("and into the next month's");
    let after = leaves(&mut server);
    assert_eq!(after - before, 3, "the range's table and two months'");

    // A split's children's tables, made the same way.
    lake.split_partition(
        dataset,
        "local|grants",
        "a split as the serving role",
        month,
    )
    .expect("the serving role splits");
    lake.record(dataset, vec![trade("T-3", "INS-BTC", month)], month)
        .expect("and records in a child");
    assert!(
        leaves(&mut server) >= after + 3,
        "two children's tables and a month"
    );

    // Only that narrow job: a crafted argument -- a quote, a `;`, another
    // table's name, a range or a month out of its shape -- is refused, and
    // nothing is made or dropped.
    let held = leaves(&mut server);
    let tables = |server: &mut postgres::Client| -> i64 {
        server
            .query_one(
                "SELECT count(*) FROM pg_class WHERE relkind IN ('r', 'p') \
                 AND relnamespace = current_schema()::regnamespace",
                &[],
            )
            .expect("reads")
            .get(0)
    };
    let every = tables(&mut server);
    for partition in [
        "x'); DROP TABLE lake_row; --",
        "live; DROP TABLE lake_latest",
        "lake_latest\"",
        "public.lake_row x",
        "coinbase-1:live/8000-7fff",
        "coinbase-1:live/0000-FFFF",
        "coinbase-1:live/../x",
        "",
        "a b",
    ] {
        assert!(
            server
                .query_one("SELECT lake_make_range($1)", &[&partition])
                .is_err(),
            "refused: {partition:?}"
        );
        assert!(
            server
                .query_one("SELECT lake_make_month($1, $2)", &[&partition, &"2026-10"])
                .is_err(),
            "refused: {partition:?}"
        );
    }
    for month in [
        "2026-13",
        "2026-1",
        "202610",
        "2026-10'; DROP TABLE lake_row; --",
        "1600-01",
        "9999-12",
    ] {
        assert!(
            server
                .query_one("SELECT lake_make_month($1, $2)", &[&dataset, &month])
                .is_err(),
            "refused: {month:?}"
        );
    }
    // A range with no table of lake_row's yet: no month made under it.
    assert!(server
        .query_one(
            "SELECT lake_make_month($1, $2)",
            &[&"coinbase-1:unseen", &"2026-10"]
        )
        .is_err());
    assert_eq!(
        (leaves(&mut server), tables(&mut server)),
        (held, every),
        "nothing made or dropped"
    );
    let present: bool = server
        .query_one(
            "SELECT to_regclass('lake_row') IS NOT NULL AND to_regclass('lake_latest') IS NOT NULL",
            &[],
        )
        .expect("reads")
        .get(0);
    assert!(present);
    // A whole valid call still works, and says so once.
    let made: bool = server
        .query_one("SELECT lake_make_month($1, $2)", &[&dataset, &"2026-12"])
        .expect("a valid month")
        .get(0);
    let again: bool = server
        .query_one("SELECT lake_make_month($1, $2)", &[&dataset, &"2026-12"])
        .expect("a valid month again")
        .get(0);
    assert_eq!((made, again), (true, false));
    // Its bounds computed there: December 2026, UTC, in nanoseconds.
    let bound: String = server
        .query_one(
            "SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class c \
             WHERE c.relname LIKE 'lake\\_row\\_%\\_202612' AND c.relkind = 'r' \
             AND c.relnamespace = current_schema()::regnamespace",
            &[],
        )
        .expect("reads")
        .get(0);
    assert_eq!(
        bound,
        "FOR VALUES FROM ('1796083200000000000') TO ('1798761600000000000')"
    );
    // Migration 24: a month's table analysed by its owner, as the serving
    // role asks -- only a month of lake_row's that holds rows and was never
    // analysed, once; every malformed argument refused, nothing named by it.
    for (partition, month) in [
        ("x'); DROP TABLE lake_row; --", "2026-12"),
        ("coinbase-1:live/0000-FFFF", "2026-12"),
        (dataset, "2026-13"),
        (dataset, "2026-12'; ANALYZE; --"),
    ] {
        assert!(
            server
                .query_one("SELECT lake_analyze_month($1, $2)", &[&partition, &month])
                .is_err(),
            "refused: {partition:?} {month:?}"
        );
    }
    let analysed = |server: &mut postgres::Client, month: &str| -> bool {
        server
            .query_one("SELECT lake_analyze_month($1, $2)", &[&dataset, &month])
            .expect("a valid month")
            .get(0)
    };
    assert!(
        !analysed(&mut server, "2026-12"),
        "empty: nothing to analyse"
    );
    assert!(!analysed(&mut server, "2031-01"), "a month not made");
}

/// review-b1-pr2-4a F1: the serving role is never granted the ownership
/// record's tables, its sequence or its functions, not even between the
/// migration's grants and its narrowing: a migrate Job that stops there --
/// here the narrowing's first statement waits past the session's
/// `lock_timeout` on a session holding the record's sequence -- leaves no
/// component's login holding a right on the record.
#[test]
fn the_record_is_never_granted_to_the_serving_role_not_even_before_the_narrowing() {
    let (scratch, serving, migrating) = two_roles("record");
    let schema = scratch.name();
    let serving_role = format!("{schema}_app");
    let mut migrator = postgres::Client::connect(&migrating, postgres::NoTls).expect("connects");
    migrator
        .batch_execute(&format!(
            "create table {schema}.holding (id text primary key);
             create table {schema}.ownership_held (id int);
             create sequence {schema}.ownership_minted;"
        ))
        .expect("the migrating role may create");

    // Another session holds the record's sequence's catalog row, in a
    // transaction left open.
    let mut holder = postgres::Client::connect(&base_url(), postgres::NoTls).expect("connects");
    holder
        .batch_execute(&format!(
            "BEGIN; GRANT SELECT ON SEQUENCE {schema}.ownership_minted TO {schema}_migrate"
        ))
        .expect("the catalog row held");
    let bounded = format!("{migrating}%20-c%20lock_timeout%3D1000");
    let granted = meridian_member::grant_serving(&bounded, &serving);
    holder.batch_execute("ROLLBACK").expect("let go");
    assert!(
        granted.is_err(),
        "the narrowing waited past its lock_timeout"
    );

    let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls).expect("connects");
    let holds = |admin: &mut postgres::Client, table: &str, right: &str| -> bool {
        admin
            .query_one(
                "SELECT has_table_privilege($1::text, $2::text, $3::text)",
                &[&serving_role, &format!("{schema}.{table}"), &right],
            )
            .unwrap()
            .get(0)
    };
    assert!(
        holds(&mut admin, "holding", "INSERT"),
        "the schema's other tables were granted"
    );
    for right in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
        assert!(
            !holds(&mut admin, "ownership_held", right),
            "the serving role holds {right} on the record's table"
        );
    }
}

/// A record in a schema of this test's own, as the configuration store's
/// migrations leave its functions -- PUBLIC's EXECUTE revoked -- with the
/// serving and migrating roles of [`two_roles`] and seat holders' logins of
/// its own, `held` of the `named` made. Its roles are dropped with it.
struct Narrowed {
    // Dropped in this order: the roles' rights and what they own, then the schema.
    roles: Roles,
    _scratch: Scratch,
    schema: String,
    serving: String,
    logins: Vec<String>,
    migrator: postgres::Client,
    admin: postgres::Client,
}

struct Roles(Vec<String>);

impl Drop for Roles {
    fn drop(&mut self) {
        let Ok(mut admin) = postgres::Client::connect(&base_url(), postgres::NoTls) else {
            return;
        };
        for role in &self.0 {
            let _ = admin.batch_execute(&format!("DROP OWNED BY {role}; DROP ROLE {role}"));
        }
    }
}

impl Narrowed {
    fn new(tag: &str, named: usize, held: usize) -> Narrowed {
        let (scratch, _, migrating) = two_roles(tag);
        let schema = scratch.name().to_string();
        let serving = format!("{schema}_app");
        let logins: Vec<String> = (1..=named).map(|n| format!("{schema}_holder{n}")).collect();
        let mut roles = Roles(vec![serving.clone(), format!("{schema}_migrate")]);
        let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls).expect("connects");
        for login in &logins[..held] {
            admin
                .batch_execute(&format!("create role {login} login password 'holder-test'"))
                .expect("a seat holder's login made");
            roles.0.push(login.clone());
        }
        let mut migrator =
            postgres::Client::connect(&migrating, postgres::NoTls).expect("connects");
        migrator
            .batch_execute(
                "create table ownership_seat (id int);
                 create sequence ownership_minted;
                 create function ownership_seat_now(integer) returns integer
                     language sql as 'select $1';
                 create function ownership_take_seat(text, integer) returns text
                     language sql as 'select $1';
                 create function another() returns integer language sql as 'select 1';
                 revoke all on function ownership_seat_now(integer) from public;
                 revoke all on function ownership_take_seat(text, integer) from public;",
            )
            .expect("the migrating role makes the record");
        Narrowed {
            roles,
            _scratch: scratch,
            schema,
            serving,
            logins,
            migrator,
            admin,
        }
    }

    /// What every migrate ends with: the record's rights narrowed.
    fn narrow(&mut self) {
        meridian_changes::serving::narrow_the_record_among(
            &mut self.migrator,
            &self.serving,
            &self.logins,
        )
        .expect("the record's rights are narrowed");
    }

    /// One more seat holder's login made, the next of those named.
    fn make_login(&mut self) {
        let login = self.logins[self.roles.0.len() - 2].clone();
        self.admin
            .batch_execute(&format!("create role {login} login password 'holder-test'"))
            .expect("a seat holder's login made");
        self.roles.0.push(login);
    }

    /// Each record function with every entry of its ACL, sorted: who
    /// holds what, from whom, and whether to grant on. `None` is no ACL.
    fn rights(&mut self) -> Vec<(String, Option<Vec<String>>)> {
        self.admin
            .query(
                "SELECT p.proname::text,
                        (SELECT array_agg(a.grantee::regrole::text || ' ' || a.privilege_type
                                          || ' from ' || a.grantor::regrole::text
                                          || CASE WHEN a.is_grantable THEN ' to grant' ELSE '' END)
                           FROM aclexplode(p.proacl) a)
                   FROM pg_proc p
                  WHERE p.pronamespace = $1::text::regnamespace AND p.proname LIKE 'ownership\\_%'
                  ORDER BY 1",
                &[&self.schema],
            )
            .expect("the record's rights read")
            .iter()
            .map(|row| {
                let mut entries: Option<Vec<String>> = row.get(1);
                if let Some(entries) = entries.as_mut() {
                    entries.sort();
                }
                (row.get(0), entries)
            })
            .collect()
    }

    /// The narrowed ACL of every record function, with `held` logins made:
    /// the owner's EXECUTE and each login's, from the owner, and no other.
    fn narrowed(&self, held: usize) -> Vec<(String, Option<Vec<String>>)> {
        let owner = format!("{}_migrate", self.schema);
        let mut entries: Vec<String> = std::iter::once(&owner)
            .chain(&self.logins[..held])
            .map(|role| format!("{role} EXECUTE from {owner}"))
            .collect();
        entries.sort();
        ["ownership_seat_now", "ownership_take_seat"]
            .iter()
            .map(|name| (name.to_string(), Some(entries.clone())))
            .collect()
    }

    /// Each record function's catalog row's version: who wrote it last.
    fn written(&mut self) -> Vec<(String, String)> {
        self.admin
            .query(
                "SELECT proname::text, xmin::text FROM pg_proc
                  WHERE pronamespace = $1::text::regnamespace AND proname LIKE 'ownership\\_%'
                  ORDER BY 1",
                &[&self.schema],
            )
            .expect("the record's functions read")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    }

    fn by_the_owner(&mut self, statement: &str) {
        self.migrator.batch_execute(statement).expect(statement);
    }
}

#[test]
fn a_second_narrowing_writes_no_record_function_again() {
    let mut record = Narrowed::new("again", 3, 3);
    record.narrow();
    assert_eq!(record.rights(), record.narrowed(3));
    let first = record.written();
    record.narrow();
    assert_eq!(
        record.written(),
        first,
        "a narrowing that changed no right wrote a record function's catalog row again"
    );
    assert_eq!(record.rights(), record.narrowed(3));
}

#[test]
fn a_right_given_to_the_serving_role_by_hand_is_taken_at_the_next_narrowing() {
    let mut record = Narrowed::new("byhand", 2, 2);
    record.narrow();
    let serving = record.serving.clone();
    record.by_the_owner(&format!(
        "grant execute on function ownership_take_seat(text, integer) to {serving}"
    ));
    assert_ne!(record.rights(), record.narrowed(2), "the right was given");
    record.narrow();
    assert_eq!(record.rights(), record.narrowed(2));
    // And one it may grant on, on the record's table and sequence too.
    record.by_the_owner(&format!(
        "grant execute on function ownership_seat_now(integer) to {serving} with grant option;
         grant select on ownership_seat to {serving};
         grant usage on sequence ownership_minted to {serving}"
    ));
    record.narrow();
    assert_eq!(record.rights(), record.narrowed(2));
    let holds: bool = record
        .admin
        .query_one(
            "SELECT has_table_privilege($1::text, $2::text, 'SELECT')
                 OR has_sequence_privilege($1::text, $3::text, 'USAGE')",
            &[
                &serving,
                &format!("{}.ownership_seat", record.schema),
                &format!("{}.ownership_minted", record.schema),
            ],
        )
        .unwrap()
        .get(0);
    assert!(
        !holds,
        "the serving role kept a right on the record's table or sequence"
    );
}

#[test]
fn a_logins_missing_execute_is_given_back_at_the_next_narrowing() {
    let mut record = Narrowed::new("missing", 3, 3);
    record.narrow();
    let login = record.logins[1].clone();
    record.by_the_owner(&format!(
        "revoke execute on function ownership_take_seat(text, integer) from {login}"
    ));
    assert_ne!(record.rights(), record.narrowed(3), "the right was taken");
    record.narrow();
    assert_eq!(record.rights(), record.narrowed(3));
}

#[test]
fn a_login_made_after_the_first_narrowing_is_granted_at_the_next() {
    let mut record = Narrowed::new("later", 3, 2);
    record.narrow();
    assert_eq!(record.rights(), record.narrowed(2));
    record.make_login();
    record.narrow();
    assert_eq!(record.rights(), record.narrowed(3));
}

#[test]
fn an_acl_that_is_not_the_narrowed_one_whole_is_narrowed_as_before() {
    let mut record = Narrowed::new("whole", 2, 2);
    // Postgres's default, no ACL at all, which gives PUBLIC: never taken as
    // narrowed. Each login is granted, and PUBLIC's is the migration's to
    // revoke, as it was.
    record.by_the_owner(
        "create function ownership_item_now(text) returns text language sql as 'select $1'",
    );
    assert!(
        record
            .rights()
            .iter()
            .any(|(name, acl)| name == "ownership_item_now" && acl.is_none()),
        "a function just made has no ACL"
    );
    record.narrow();
    let owner = format!("{}_migrate", record.schema);
    let mut default: Vec<String> = [owner.as_str(), "-", &record.logins[0], &record.logins[1]]
        .iter()
        .map(|role| format!("{role} EXECUTE from {owner}"))
        .collect();
    default.sort();
    let of = |rights: Vec<(String, Option<Vec<String>>)>, function: &str| {
        rights
            .into_iter()
            .find(|(name, _)| name == function)
            .unwrap()
            .1
    };
    assert_eq!(
        of(record.rights(), "ownership_item_now"),
        Some(default.clone())
    );
    // An entry past the narrowed set -- PUBLIC's here, another role's below --
    // is not narrowed either: both statements are made every time, as before.
    let first = record.written();
    record.narrow();
    let second = record.written();
    assert_ne!(
        first[0], second[0],
        "ownership_item_now, with PUBLIC's entry, was passed over"
    );
    assert_eq!(
        first[1..],
        second[1..],
        "the narrowed functions were written again"
    );
    assert_eq!(of(record.rights(), "ownership_item_now"), Some(default));

    let serving = record.serving.clone();
    record.by_the_owner(&format!(
        "revoke all on function ownership_item_now(text) from public;
         grant execute on function ownership_item_now(text) to {serving};
         revoke execute on function ownership_item_now(text) from {}",
        record.logins[0]
    ));
    // As many entries as the narrowed ACL has, and not its set.
    record.narrow();
    let mut narrowed: Vec<String> = [owner.as_str(), &record.logins[0], &record.logins[1]]
        .iter()
        .map(|role| format!("{role} EXECUTE from {owner}"))
        .collect();
    narrowed.sort();
    assert_eq!(of(record.rights(), "ownership_item_now"), Some(narrowed));
}
