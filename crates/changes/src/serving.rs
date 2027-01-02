//! Each component's own login on the database, and its session's bounds
//! (the resilience spec's section 10a, "The database"; ruled 2026-11-11).
//!
//! Each component connects as its own login with its own pool, so one
//! component's query spills or is cancelled with its own refusal and never
//! exhausts the database's memory or connections for the rest:
//!
//! - **Its login**, `meridian_<component>` (lake, bor, instrument, street,
//!   conductor, dashboard): a member of the serving role, `meridian_app`,
//!   whose grants it inherits, with the serving role's password. A serving
//!   process given the serving role's URL connects as its own login in its
//!   place ([`serve_as`]). The database this chart brings is given the
//!   logins by first run and by every migration after it; on a database
//!   somebody else runs, its administrator makes them ([`logins_sql`]),
//!   and first run and the upgrade's preflight refuse to go on while a seat
//!   holder's is missing ([`logins_refused`]; the coordinator and the CTO,
//!   2026-12-13). Where its own is refused -- not made yet -- it connects as
//!   the serving role and says so: the dashboard's still works that way; a
//!   seat holder's cannot, since the serving role holds no seat in the
//!   ownership record, and its seed or take stops by name
//!   ([`seat_holder_refused`]).
//! - **`statement_timeout`**, 5 s for every serving session ([`STATEMENT_TIMEOUT`];
//!   on its login by `ALTER ROLE ... SET` too): a query past it is cancelled
//!   (SQLSTATE 57014), and the component answers its request with its own
//!   refusal for load, `REFUSAL_REASON_OVERLOADED` with a retry-after
//!   ([`described`], [`CANCELLED`]). Work longer than a request -- a rebuild,
//!   a backfill -- sets its own in its transaction ([`unbounded`]).
//!   Migrations run on their own login, without it.
//! - **`work_mem`**, sized from the component's budget ([`work_mem_kib`]):
//!   a sort or a hash past it spills to disk rather than growing.
//! - **`jit` off** (on its login by `ALTER ROLE ... SET` too): no serving
//!   statement is compiled. A compile is not interrupted, so a plan priced
//!   past the database's `jit_above_cost` ran as long as its compile took,
//!   whatever its `statement_timeout`: on the development deployment
//!   (2026-11-28) a count over the lake's every month table compiled 18,356
//!   functions for 25 to 35 s under the 5 s bound, each time it was asked,
//!   where the count itself took 0.2 s. A statement bounded at 5 s has
//!   nothing to gain from one.

use std::sync::OnceLock;
use std::time::Duration;

/// The serving role every component's login is a member of.
pub const SERVING_ROLE: &str = "meridian_app";

/// The components that connect as their own login, by the name each
/// installs its budget under.
pub const COMPONENTS: [&str; 6] = [
    "lake",
    "bor",
    "instrument",
    "street",
    "conductor",
    "dashboard",
];

/// The components whose logins hold a seat in the ownership record (M2 2.1,
/// decision 18): each may call the record's functions, and none holds a
/// right on its tables. The dashboard holds no seat.
pub const SEAT_HOLDERS: [&str; 5] = ["lake", "bor", "instrument", "street", "conductor"];

/// How long a serving session's statement runs before it is cancelled.
pub const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

/// What a cancelled query's error carries in its words, so the bus answers
/// it with the component's own refusal for load.
pub const CANCELLED: &str = meridian_bus::CANCELLED_QUERY;

/// What [`described`] says of a failure the server gave no SQLSTATE for,
/// by the standard's own: its connection lost ...
const LOST: &str = "08006";

/// ... and one not made, a pool's that gave no session in time among them.
const NOT_MADE: &str = "08001";

/// Whether a refusal's words are a database's silence, by the SQLSTATE they
/// carry ([`described`]): its connection lost or not made (class 08), or
/// its server stopping, crashed or starting (57P01 to 57P03); or the
/// ownership record's, by its own words. Never a query cancelled
/// ([`CANCELLED`]), nor any other answer of the server's, a right lacked
/// among them ([`lacks_a_right`]): those stand.
pub fn is_silence(words: &str) -> bool {
    let silent = ["08", "57P01]", "57P02]", "57P03]"]
        .iter()
        .any(|state| words.contains(&format!("[sqlstate {state}")))
        || words.contains(crate::seat::CONTROL_SILENT);
    silent && !lacks_a_right(words)
}

/// Whether a refusal's words are of a right its login lacks, by their
/// SQLSTATE ([`described`]) or as this crate says it ([`NO_EXECUTE`],
/// [`LACKS_A_RIGHT`]): an answer, which asking again does not change (CTO
/// 1228e, 4). It holds while every function that read calls was granted by
/// an earlier release. To a move under way it is no answer about its row
/// ([`crate::as_read::AsRead::not_changed`]).
pub fn lacks_a_right(words: &str) -> bool {
    ["[sqlstate 42501]", NO_EXECUTE, LACKS_A_RIGHT]
        .iter()
        .any(|said| words.contains(said))
}

// INTERIM(v33): any other read of the record that failed is told to ask again, a function its schema lacks among them, which asking again does not mend, so its asker asks until its caller's time ends; until a refusal of the record's carries its SQLSTATE's kind and not words alone
/// Whether a request refused since the record was not read, in `words`, is
/// told when to ask again: one the broker delivered, but where its login
/// lacks a right ([`lacks_a_right`]), which is told in words alone.
pub fn retries(words: &str) -> bool {
    meridian_bus::routing::asked::delivered() && !lacks_a_right(words)
}

/// `words`, a read of the record's that failed, its asker told to ask again:
/// but not where its login lacks a right ([`lacks_a_right`]).
pub fn to_ask_again(words: String) -> String {
    match lacks_a_right(&words) {
        true => words,
        false => format!("{words}: ask again"),
    }
}

/// Whether a refusal's words say nothing was answered: a silence
/// ([`is_silence`]), or the asker's own time ended first
/// ([`crate::seat::CALLERS_TIME_ENDED`]). Either is asked again whole.
pub fn is_unanswered(words: &str) -> bool {
    is_silence(words) || words.contains(crate::seat::CALLERS_TIME_ENDED)
}

/// `words` of a database given up on unanswered, marked so
/// ([`is_silence`]); by its caller's time, in that one's words and unmarked.
pub fn unanswered(words: &str) -> String {
    use crate::seat::{CALLERS_TIME_ENDED, CALLERS_TIME_SPENT};
    match words {
        ended if ended.contains(CALLERS_TIME_ENDED) => ended.to_string(),
        spent if spent.contains(CALLERS_TIME_SPENT) => format!("{CALLERS_TIME_ENDED}: {spent}"),
        words => format!("{words} [sqlstate {LOST}]"),
    }
}

/// The SQLSTATE of `failed` where it is a connection lost or not made: the
/// client types neither but by its words.
fn silence_of(failed: &(dyn std::error::Error + 'static)) -> Option<&'static str> {
    if let Some(none) = failed.downcast_ref::<crate::answering::NoSession>() {
        use crate::answering::NoSession::{Busy, NoneFree, NotAnswering, TimeEnded};
        return match none {
            NotAnswering(_) | Busy(_) => Some(NOT_MADE),
            NoneFree(_) | TimeEnded(_) => None,
        };
    }
    let failed = failed.downcast_ref::<postgres::Error>()?;
    match failed.to_string().as_str() {
        _ if failed.is_closed() => Some(LOST),
        "error communicating with the server" => Some(LOST),
        "error connecting to server" => Some(NOT_MADE),
        _ => None,
    }
}

/// The least and the most `work_mem` a component's session is given.
const WORK_MEM_LEAST_KIB: u64 = 1024;
const WORK_MEM_MOST_KIB: u64 = 4 * 1024;

/// A component's own login.
pub fn login_of(component: &str) -> String {
    format!("meridian_{component}")
}

/// A component's `work_mem`, from its working budget: a sixty-fourth of it
/// (its pool's connections, each sorting or hashing at once, stay within a
/// fraction of what the component itself may hold), at least 1 MiB and at
/// most the database's own 4 MiB -- so the database's memory, judged as its
/// shared buffers and 4 MiB for every connection it allows, still bounds
/// every component's pools together. No limit known: the database's 4 MiB.
pub fn work_mem_kib(working_bytes: Option<u64>) -> u64 {
    match working_bytes {
        None => WORK_MEM_MOST_KIB,
        Some(working) => (working / 64 / 1024).clamp(WORK_MEM_LEAST_KIB, WORK_MEM_MOST_KIB),
    }
}

/// What a serving process's sessions are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Serving {
    pub component: String,
    pub login: String,
    pub work_mem_kib: u64,
}

static SERVING: OnceLock<Serving> = OnceLock::new();
/// Whether its own login stands in for the serving role, and the role it
/// was decided for: decided at its first connection.
static OWN_LOGIN: OnceLock<(String, bool)> = OnceLock::new();

/// This process serves as `component`, its working budget `working_bytes`:
/// its connections to the serving role's URL are its own login's, bounded
/// as above. Called once, by a serving binary, before it connects; and by
/// a store's migrate for its seat's seed alone, the component's own act,
/// after its schema and grants (4175baff); never by the rest of a
/// migration, a scrub or a test, whose sessions are as their URL says.
pub fn serve_as(component: &str, working_bytes: Option<u64>) {
    let _ = SERVING.set(Serving {
        component: component.to_string(),
        login: login_of(component),
        work_mem_kib: work_mem_kib(working_bytes),
    });
}

/// This process's serving, where it serves.
pub fn serving() -> Option<&'static Serving> {
    SERVING.get()
}

/// The startup options a serving session carries, beside any the URL names.
pub fn options(serving: &Serving, named: Option<&str>) -> String {
    let ours = format!(
        "-c statement_timeout={} -c work_mem={}kB -c jit=off",
        STATEMENT_TIMEOUT.as_millis(),
        serving.work_mem_kib
    );
    match named {
        Some(named) if !named.trim().is_empty() => format!("{named} {ours}"),
        _ => ours,
    }
}

/// `config` as this process serves: its own login in the place of the
/// serving role, where it answers, and its session's bounds. Nothing where
/// this process does not serve. The serving role is the one the URL names,
/// whatever it is named (first run lets the wizard name it; review-b1-pr2-4a
/// F4): `own_login_answers` tells it from a role that is no serving role.
pub fn applied(config: &mut postgres::Config) {
    let Some(serving) = serving() else {
        return;
    };
    let options = options(serving, config.get_options());
    config.options(&options);
    let Some(role) = config.get_user().map(str::to_string) else {
        return;
    };
    if COMPONENTS
        .iter()
        .any(|component| login_of(component) == role)
    {
        return;
    }
    if own_login_answers(config, serving, &role) {
        config.user(&serving.login);
    }
}

/// How long a serving process waits for its own login to be made -- on the
/// database the chart brings, by the migration starting beside it -- before
/// it connects as the serving role.
const OWN_LOGIN_WAIT: Duration = Duration::from_secs(60);

/// What a try of a component's own login found.
enum Probe {
    /// Let in, and a member of the role the URL names: its serving role.
    Member,
    /// Let in, and no member of it: that role is no serving role.
    NotMember,
    /// Refused for its name or its password: not made yet, or not here.
    Refused,
    /// No answer about the login: the database not answering yet.
    NoAnswer,
}

/// Whether `serving`'s own login stands in for `role`, the role `config`
/// names, decided once a process (a process serves as one role). Let in
/// and a member of `role`, it does. Refused for its name or its password --
/// not made yet -- it is tried again every 2 s for [`OWN_LOGIN_WAIT`], then
/// `role` stands in, said loudly; but only where `role` is a serving role:
/// `meridian_app`, or a role that may not create in its schema, as first
/// run's serving role may not. A role that may -- the record's owner, one
/// login a deployment was given for both -- is used as it is, at once.
/// No answer from the database -- no session made, or its membership
/// question cut before the answer -- is no answer about the login: for
/// `meridian_app` its own is used, as before; for a role named otherwise it
/// is tried again.
fn own_login_answers(config: &postgres::Config, serving: &Serving, role: &str) -> bool {
    let (decided_for, answers) = OWN_LOGIN.get_or_init(|| {
        let answers = std::thread::scope(|threads| {
            threads
                .spawn(|| own_login_decided(config, serving, role))
                .join()
                .unwrap_or(false)
        });
        (role.to_string(), answers)
    });
    decided_for == role && *answers
}

/// [`own_login_answers`]'s decision, on a thread of its own: off any async
/// runtime's workers, where the blocking client cannot run.
fn own_login_decided(config: &postgres::Config, serving: &Serving, role: &str) -> bool {
    let named = role == SERVING_ROLE;
    let mut probe = config.clone();
    probe.user(&serving.login);
    if probe.get_connect_timeout().is_none() {
        probe.connect_timeout(Duration::from_secs(5));
    }
    // Whether `role` is a serving role, once known.
    let mut a_serving_role = named.then_some(true);
    let until = std::time::Instant::now() + OWN_LOGIN_WAIT;
    loop {
        match probed(&probe, role) {
            Probe::Member => return true,
            Probe::NotMember => return false,
            Probe::NoAnswer if named => return true,
            Probe::Refused if a_serving_role.is_none() => {
                a_serving_role = may_not_create(config);
                if a_serving_role == Some(false) {
                    return false;
                }
            }
            Probe::Refused | Probe::NoAnswer => {}
        }
        if std::time::Instant::now() >= until {
            tracing::warn!(
                login = serving.login,
                role,
                "this component's own database login is refused (not made yet) or not \
                 answered: it connects as the serving role, {role}, until it restarts with \
                 its login made, as the upgrade's preflight says"
            );
            return false;
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "waiting at start for the component's own login, before any connection is held"
        )]
        std::thread::sleep(Duration::from_secs(2));
    }
}

/// A connection's refusal for its login's name or its password.
fn refused(failed: &postgres::Error) -> bool {
    failed.code().is_some_and(|code| {
        *code == postgres::error::SqlState::INVALID_PASSWORD
            || *code == postgres::error::SqlState::INVALID_AUTHORIZATION_SPECIFICATION
    })
}

/// The component's own login tried where `probe` points, and asked whether
/// it is a member of `role`.
fn probed(probe: &postgres::Config, role: &str) -> Probe {
    // Its TLS mode is the URL's, as database_config held it.
    let Ok(tls) = crate::tls::database_tls() else {
        return Probe::NoAnswer;
    };
    match probe.connect(tls) {
        Ok(mut client) => match client.query_one(
            "SELECT pg_has_role(current_user, $1::text::name, 'MEMBER')",
            &[&role],
        ) {
            Ok(row) if row.get::<_, bool>(0) => Probe::Member,
            Ok(_) => Probe::NotMember,
            // Let in, and the question cut before its answer, as by the
            // database stopping: no answer about the login, never "no".
            Err(_) => Probe::NoAnswer,
        },
        Err(failed) if refused(&failed) => Probe::Refused,
        Err(_) => Probe::NoAnswer,
    }
}

/// Whether the role `config` names may not create in its schema and is no
/// superuser, as first run's serving role: asked as that role. None where
/// the database does not answer, the question cut before its answer
/// included: never "it may".
fn may_not_create(config: &postgres::Config) -> Option<bool> {
    let tls = crate::tls::database_tls().ok()?;
    let mut asked = config.clone();
    if asked.get_connect_timeout().is_none() {
        asked.connect_timeout(Duration::from_secs(5));
    }
    match asked.connect(tls) {
        Ok(mut client) => client
            .query_one(
                "SELECT NOT r.rolsuper
                        AND NOT coalesce(has_schema_privilege(current_schema(), 'CREATE'), true)
                   FROM pg_roles r WHERE r.rolname = current_user",
                &[],
            )
            .ok()
            .map(|row| row.get(0)),
        Err(failed) if refused(&failed) => Some(false),
        Err(_) => None,
    }
}

/// A database error's words, with each cause's, and its SQLSTATE: the
/// server's where it gave one, so a cancelled query's carries [`CANCELLED`];
/// else the standard's for a connection lost or not made ([`is_silence`]).
pub fn described(failed: &(dyn std::error::Error + 'static)) -> String {
    let mut detail = failed.to_string();
    let mut code = None;
    let mut silence = None;
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(failed);
    let mut first = true;
    while let Some(next) = cause {
        if let Some(db) = next.downcast_ref::<postgres::error::DbError>() {
            code.get_or_insert_with(|| db.code().code().to_string());
        }
        if let Some(pg) = next.downcast_ref::<postgres::Error>() {
            if let Some(said) = pg.code() {
                code.get_or_insert_with(|| said.code().to_string());
            }
        }
        silence = silence.or_else(|| silence_of(next));
        if !first {
            detail.push_str(": ");
            detail.push_str(&next.to_string());
        }
        first = false;
        cause = next.source();
    }
    if let Some(code) = code.or_else(|| silence.map(str::to_string)) {
        detail.push_str(&format!(" [sqlstate {code}]"));
    }
    detail
}

/// Work longer than a request -- a rebuild, a backfill, a snapshot -- on a
/// serving login: its transaction's statements run without the serving
/// session's `statement_timeout`.
pub fn unbounded(transaction: &mut postgres::Transaction<'_>) -> Result<(), postgres::Error> {
    transaction.batch_execute("SET LOCAL statement_timeout = 0")
}

/// Make or keep every component's login on a database this deployment
/// brings, as its superuser on `client`: each a login with the serving
/// role's password, a member of the serving role (whose grants it
/// inherits), let into `database`, and the serving session's
/// `statement_timeout` and `jit` off set on it. Idempotent: a login already
/// there has its password and its settings set again, so one made before a
/// setting was is given it by the next migration. `serving_role` and
/// `database` are identifiers the caller has checked.
pub fn ensure_logins(
    client: &mut postgres::Client,
    serving_role: &str,
    serving_password: &str,
    database: &str,
) -> Result<(), String> {
    // INTERIM(v32): this Job write waits unbounded on a strict quorum with both standbys down
    // (R4's standing notice) until v32 item 2's check refuses it by name before it starts.
    let password = format!("'{}'", serving_password.replace('\'', "''"));
    for component in COMPONENTS {
        let login = login_of(component);
        let held: bool = client
            .query_one(
                "SELECT exists(SELECT 1 FROM pg_roles WHERE rolname = $1)",
                &[&login],
            )
            .map_err(|failed| format!("{login} could not be looked for: {}", described(&failed)))?
            .get(0);
        let made = if held {
            format!("ALTER ROLE {login} WITH LOGIN PASSWORD {password}")
        } else {
            format!("CREATE ROLE {login} WITH LOGIN PASSWORD {password}")
        };
        client
            .batch_execute(&format!(
                "{made}; GRANT {serving_role} TO {login}; \
                 GRANT CONNECT ON DATABASE {database} TO {login}; \
                 ALTER ROLE {login} SET statement_timeout = '{}s'; \
                 ALTER ROLE {login} SET jit = off",
                STATEMENT_TIMEOUT.as_secs()
            ))
            .map_err(|failed| format!("{login} could not be made: {}", described(&failed)))?;
    }
    Ok(())
}

/// The serving role granted the tables, sequences and functions of
/// `client`'s current schema by name, the ownership record's (`ownership_*`)
/// left out (review-b1-pr2-4a F1): a blanket grant would give the record
/// to every component's login until the narrowing took it back, and a Job
/// stopped between the two would leave it given. Tables are read and
/// written, sequences used and read, and functions executed -- what the
/// stores' own functions do in the owner's stead (the lake's partitions,
/// step 3d). Run by the owner, the migrating role; `serving_role` is an
/// identifier the caller quoted.
pub fn grant_all_but_the_record(
    client: &mut postgres::Client,
    serving_role: &str,
) -> Result<(), String> {
    let grants = [
        (
            "the schema's tables",
            "SELECT string_agg(format('%I.%I', n.nspname, c.relname), ', ' ORDER BY c.relname)
               FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
                AND c.relname NOT LIKE 'ownership\\_%'",
            "SELECT, INSERT, UPDATE, DELETE ON TABLE",
        ),
        (
            "the schema's sequences",
            "SELECT string_agg(format('%I.%I', n.nspname, c.relname), ', ' ORDER BY c.relname)
               FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema() AND c.relkind = 'S'
                AND c.relname NOT LIKE 'ownership\\_%'",
            "USAGE, SELECT ON SEQUENCE",
        ),
        (
            "the schema's functions",
            "SELECT string_agg(format('%I.%I(%s)', n.nspname, p.proname,
                                      pg_get_function_identity_arguments(p.oid)), ', '
                               ORDER BY p.proname, p.oid)
               FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
              WHERE n.nspname = current_schema() AND p.prokind <> 'p'
                AND p.proname NOT LIKE 'ownership\\_%'",
            "EXECUTE ON FUNCTION",
        ),
    ];
    for (what, listed, rights) in grants {
        let named: Option<String> = client
            .query_one(listed, &[])
            .and_then(|row| row.try_get(0))
            .map_err(|failed| format!("{what} could not be listed: {}", described(&failed)))?;
        let Some(named) = named else {
            continue;
        };
        client
            .batch_execute(&format!("GRANT {rights} {named} TO {serving_role}"))
            .map_err(|failed| {
                format!(
                    "{what} could not be granted to {serving_role}: {}",
                    described(&failed)
                )
            })?;
    }
    Ok(())
}

/// The ownership record's rights narrowed (review-b1-pr1 F1, ruled for B1
/// PR 2; M2 2.1; the restore orchestrator 5.1): the serving role, granted
/// the rest of `client`'s current schema without them
/// ([`grant_all_but_the_record`]), holds no right on the record's tables
/// and sequence (`ownership_*`) or EXECUTE on its functions -- any an
/// earlier migrate gave is taken from `serving_role` -- and EXECUTE on
/// the functions is granted to each seat holder's login the database holds
/// (one somebody else's administrator has not made yet raises nothing here,
/// and is granted at the next migrate after it is made; until then first
/// run and the preflight refuse, and its seed or take stops by name). Run
/// by the record's owner,
/// the migrating role; `serving_role` is an identifier the caller quoted.
/// Idempotent, and a no-op where the schema holds no record. A function
/// whose ACL is already the narrowed one, whole, is not written again; the
/// record's tables and sequence are revoked every time.
pub fn narrow_the_record(client: &mut postgres::Client, serving_role: &str) -> Result<(), String> {
    let holders: Vec<String> = SEAT_HOLDERS.iter().map(|c| login_of(c)).collect();
    narrow_the_record_among(client, serving_role, &holders)
}

/// [`narrow_the_record`] with the seat holders' logins named: `logins`,
/// of which those the database holds are granted.
pub fn narrow_the_record_among(
    client: &mut postgres::Client,
    serving_role: &str,
    logins: &[String],
) -> Result<(), String> {
    let unread = |failed: postgres::Error| {
        format!(
            "the ownership record's objects could not be read: {}",
            described(&failed)
        )
    };
    let relations: Vec<String> = client
        .query(
            "SELECT CASE c.relkind WHEN 'S' THEN 'SEQUENCE ' ELSE 'TABLE ' END
                    || format('%I.%I', n.nspname, c.relname)
               FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema() AND c.relname LIKE 'ownership\\_%'
                AND c.relkind IN ('r', 'p', 'S')
              ORDER BY 1",
            &[],
        )
        .map(|rows| rows.iter().map(|row| row.get(0)).collect())
        .map_err(unread)?;
    let held: Vec<(postgres::types::Oid, String)> = client
        .query(
            "SELECT oid, quote_ident(rolname) FROM pg_roles WHERE rolname = ANY($1) ORDER BY 2",
            &[&logins],
        )
        .map(|rows| rows.iter().map(|row| (row.get(0), row.get(1))).collect())
        .map_err(|failed| {
            format!(
                "the seat holders' logins could not be looked for: {}",
                described(&failed)
            )
        })?;
    let held_ids: Vec<postgres::types::Oid> = held.iter().map(|(id, _)| *id).collect();
    // A function whose own ACL is already the narrowed one is left as it
    // is: a GRANT or a REVOKE writes the function's catalog row again
    // whether or not it changes a right, its body with it, and six migrates
    // of a first install each wrote every function's 6 times. "Already"
    // is the whole ACL and nothing less: its owner's EXECUTE and each held
    // login's, each granted by the owner without the grant option, and no
    // other entry -- none for the serving role, none for PUBLIC (which
    // every migration that makes one revokes), none for anyone else. A
    // null ACL is Postgres's default, which gives PUBLIC, and is never
    // that. Any other ACL is narrowed in full, as before.
    let functions: Vec<String> = client
        .query(
            "SELECT format('%I.%I(%s)', n.nspname, p.proname,
                           pg_get_function_identity_arguments(p.oid))
               FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
              WHERE n.nspname = current_schema() AND p.proname LIKE 'ownership\\_%'
                AND NOT (p.proacl IS NOT NULL
                         AND (SELECT coalesce(
                                         count(*) = 1 + cardinality($1::oid[])
                                         AND bool_and(a.privilege_type = 'EXECUTE'
                                                      AND a.grantor = p.proowner
                                                      AND NOT a.is_grantable
                                                      AND (a.grantee = p.proowner
                                                           OR a.grantee = ANY($1::oid[]))),
                                         false)
                                FROM aclexplode(p.proacl) a))
              ORDER BY 1",
            &[&held_ids],
        )
        .map(|rows| rows.iter().map(|row| row.get(0)).collect())
        .map_err(unread)?;
    let mut statements: Vec<String> = relations
        .iter()
        .map(|relation| format!("REVOKE ALL ON {relation} FROM {serving_role}"))
        .collect();
    // One statement for every function, and one for every login: each
    // writes a function's row once, where one a function and a login wrote
    // it once for each.
    if !functions.is_empty() {
        let named = functions.join(", ");
        statements.push(format!(
            "REVOKE ALL ON FUNCTION {named} FROM {serving_role}"
        ));
        if !held.is_empty() {
            let to = held
                .iter()
                .map(|(_, login)| login.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            statements.push(format!("GRANT EXECUTE ON FUNCTION {named} TO {to}"));
        }
    }
    for statement in statements {
        client
            .batch_execute(&statement)
            .map_err(|failed| format!("{statement}: {}", described(&failed)))?;
    }
    Ok(())
}

/// Each component's login that does not serve in `role`'s place where
/// `serving` points -- the serving role's connection, its password with it
/// -- tried as a serving process tries its own ([`own_login_answers`]):
/// refused (not made, or its password not the serving role's), let in and
/// no member of `role`, or not answered. None where `role` is no serving
/// role -- it may create, as the record's owner or a deployment's one login
/// for both may -- whose components connect as it and need no login of
/// their own. Blocking, on a thread of its own.
pub fn logins_not_serving(serving: &postgres::Config, role: &str) -> Option<Vec<String>> {
    std::thread::scope(|threads| {
        threads
            .spawn(|| {
                if may_not_create(serving) == Some(false) {
                    return None;
                }
                let mut probe = serving.clone();
                if probe.get_connect_timeout().is_none() {
                    probe.connect_timeout(Duration::from_secs(5));
                }
                Some(
                    COMPONENTS
                        .iter()
                        .map(|component| login_of(component))
                        .filter(|login| {
                            probe.user(login);
                            !matches!(probed(&probe, role), Probe::Member)
                        })
                        .collect(),
                )
            })
            .join()
            .unwrap_or_else(|_| Some(COMPONENTS.iter().map(|c| login_of(c)).collect()))
    })
}

/// `name` as SQL names a role: as it is where Postgres would read it so,
/// quoted otherwise (a wizard's serving role may hold a hyphen).
fn role_named(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// The SQL that makes the `missing` components' logins on a database
/// somebody else runs, for its administrator: each a login with the
/// serving role's password, a member of `serving_role` -- the role the
/// deployment was given, whatever it is named -- and the serving session's
/// bounds on it. Nothing on the ownership record: each store's migrate
/// grants a seat holder's login EXECUTE on its functions as their owner
/// (the coordinator and the CTO, 2026-12-13), which a managed database's
/// administrator often may not.
pub fn logins_sql(missing: &[String], serving_role: &str) -> String {
    missing
        .iter()
        .map(|login| {
            format!(
                "CREATE ROLE {login} LOGIN PASSWORD '<the serving role''s password>' IN ROLE {}; \
                 ALTER ROLE {login} SET statement_timeout = '{}s'; \
                 ALTER ROLE {login} SET jit = off;",
                role_named(serving_role),
                STATEMENT_TIMEOUT.as_secs()
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The seat holders' logins among `missing`.
pub fn seat_holders_among(missing: &[String]) -> Vec<String> {
    SEAT_HOLDERS
        .iter()
        .map(|holder| login_of(holder))
        .filter(|login| missing.contains(login))
        .collect()
}

/// Why a deployment cannot go on while a seat holder's login is among
/// `missing` on a database somebody else runs (M2 2.1; the coordinator and
/// the CTO, 2026-12-13), with the SQL that makes every one missing; None
/// where no seat holder's is. The dashboard's alone is no refusal: it holds
/// no seat, and connects as the serving role until it is made.
pub fn logins_refused(missing: &[String], serving_role: &str) -> Option<String> {
    let holders = seat_holders_among(missing);
    if holders.is_empty() {
        return None;
    }
    Some(format!(
        "{} not made, or not let in with the serving role's password as members of {serving_role}: \
         {} each hold a seat in the ownership record, which the serving role cannot take in their \
         place, so the migrate would stop at its seed. The database's administrator makes them, \
         and grants nothing on the record (each migrate grants it): {}",
        missing.join(", "),
        holders.join(", "),
        logins_sql(missing, serving_role)
    ))
}

/// How a call on the ownership record says it was refused for the right its
/// session's login lacks (SQLSTATE 42501, whatever the server's words): the
/// one failure [`seat_holder_refused`] can name, so a caller asks it of
/// that failure alone.
pub const NO_EXECUTE: &str = "this login holds no EXECUTE on";

/// What a store's read of the ownership record, refused for a right its
/// login lacks, says of it.
pub const LACKS_A_RIGHT: &str = "this login lacks a right the read needs";

/// Why `client`'s session can take no seat for `component`, by name, where
/// it may not call the ownership record's functions: the component's own
/// login not made, so the serving role stands in (on a database somebody
/// else runs, until its administrator makes it); or made after the last
/// migrate, which grants each seat holder's login it finds. None where it
/// may, or where the record holds no function here.
pub fn seat_holder_refused(client: &mut postgres::Client, component: &str) -> Option<String> {
    let row = client
        .query_one(
            "SELECT current_user::text,
                    coalesce(bool_and(has_function_privilege(p.oid, 'EXECUTE')), true)
               FROM pg_proc p
              WHERE p.pronamespace = current_schema()::regnamespace
                AND p.proname LIKE 'ownership\\_%'",
            &[],
        )
        .ok()?;
    let (user, may): (String, bool) = (row.get(0), row.get(1));
    if may {
        return None;
    }
    let login = login_of(component);
    if user == login {
        return Some(format!(
            "{login} may not call the ownership record's functions: it was made after this \
             database's last migrate, which grants them to each seat holder's login it finds; \
             the next migrate grants it"
        ));
    }
    Some(format!(
        "the {component}'s own login {login} is not made, or not let in with the serving \
         role's password as a member of {user}: this session is {user}'s, which holds no seat in \
         the ownership record. The database's administrator makes it, and grants nothing on the \
         record (each migrate grants it): {}",
        logins_sql(std::slice::from_ref(&login), &user)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A connection refused, and one its server closed under a question,
    /// carry the standard's own states, for the server gave none; a pool
    /// that gave no session does too, and all three are a silence.
    #[test]
    fn a_connection_not_made_or_lost_says_the_standards_own_state() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = taken.local_addr().unwrap().port();
        let to = |port| format!("postgres://m:m@127.0.0.1:{port}/m?sslmode=disable");
        let served = std::thread::spawn(move || {
            use std::io::{Read, Write};
            let (mut session, _) = taken.accept().unwrap();
            let mut said = [0; 1024];
            assert!(session.read(&mut said).unwrap() > 0, "its startup message");
            // AuthenticationOk, ReadyForQuery.
            session
                .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .unwrap();
            assert!(session.read(&mut said).unwrap() > 0, "its question");
        });
        let mut client = postgres::Client::connect(&to(port), postgres::NoTls).unwrap();
        let lost = described(&client.simple_query("SELECT 1").unwrap_err());
        served.join().unwrap();
        assert!(lost.ends_with(" [sqlstate 08006]"), "{lost}");
        // Its listener gone with the thread: refused.
        let refused = postgres::Client::connect(&to(port), postgres::NoTls);
        let refused = described(&refused.err().expect("nothing listens"));
        assert!(refused.ends_with(" [sqlstate 08001]"), "{refused}");
        let none = crate::answering::NoSession::Busy("the book: timed out".into());
        let none = described(&none);
        assert_eq!(none, "the book: timed out [sqlstate 08001]");
        for words in [lost, refused, none, unanswered("no answer")] {
            assert!(is_silence(&words), "{words}");
        }
    }

    /// Only a silence is one: not a query cancelled, a full lock table, a
    /// relation missing, a right lacked, nor a record that does not decode.
    #[test]
    fn an_answer_of_the_servers_is_no_silence() {
        for state in ["57P01", "57P02", "57P03", "08006", "08P01"] {
            assert!(is_silence(&format!("db error [sqlstate {state}]")));
        }
        for state in ["57014", "53200", "42P01", "42501", "28P01", "40P01"] {
            assert!(!is_silence(&format!("db error [sqlstate {state}]")));
        }
        assert!(!is_silence("a record of the book did not read: 08006"));
        assert!(is_silence(&crate::seat::silent("no route to host")));
    }

    /// A right lacked is told as such however it is said, by nobody as a
    /// silence, and its asker is not told to ask again; a silence's is.
    #[test]
    fn a_right_lacked_is_not_told_to_ask_again() {
        for said in ["denied [sqlstate 42501]", NO_EXECUTE, LACKS_A_RIGHT] {
            assert!(lacks_a_right(said), "{said}");
            assert!(!is_silence(&crate::seat::silent(said)), "{said}");
            assert_eq!(to_ask_again(said.into()), said);
        }
        let silent = crate::seat::silent("no route to host");
        assert!(!lacks_a_right(&silent));
        assert_eq!(to_ask_again(silent.clone()), format!("{silent}: ask again"));
    }

    /// A server that lets a session in and ends before it answers its first
    /// question says nothing of the role: not that it may create, which
    /// would make a component serve as the serving role for good.
    #[test]
    fn a_question_cut_before_its_answer_says_nothing_of_the_role() {
        use std::io::{Read, Write};
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = server.local_addr().unwrap().port();
        let served = std::thread::spawn(move || {
            let (mut session, _) = server.accept().unwrap();
            let mut said = [0; 1024];
            assert!(session.read(&mut said).unwrap() > 0, "its startup message");
            // AuthenticationOk, ReadyForQuery.
            session
                .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .unwrap();
            assert!(session.read(&mut said).unwrap() > 0, "its question");
        });
        let config = format!("postgres://served@127.0.0.1:{port}/d?sslmode=disable")
            .parse()
            .unwrap();
        assert_eq!(may_not_create(&config), None);
        served.join().unwrap();
    }

    #[test]
    fn work_mem_is_a_sixty_fourth_of_the_budget_between_one_and_four_mib() {
        let mib = 1024 * 1024;
        assert_eq!(work_mem_kib(None), 4096);
        assert_eq!(work_mem_kib(Some(204 * mib)), 3264);
        assert_eq!(work_mem_kib(Some(1536 * mib)), 4096);
        assert_eq!(work_mem_kib(Some(8 * mib)), 1024);
    }

    #[test]
    fn a_serving_session_carries_its_bounds_beside_the_urls_options() {
        let serving = Serving {
            component: "lake".into(),
            login: login_of("lake"),
            work_mem_kib: 2048,
        };
        assert_eq!(serving.login, "meridian_lake");
        assert_eq!(
            options(&serving, None),
            "-c statement_timeout=5000 -c work_mem=2048kB -c jit=off"
        );
        assert_eq!(
            options(&serving, Some("-c synchronous_commit=local")),
            "-c synchronous_commit=local -c statement_timeout=5000 -c work_mem=2048kB -c jit=off"
        );
    }

    #[test]
    fn the_sql_for_a_missing_login_makes_it_a_member_with_its_bounds() {
        let said = logins_sql(&["meridian_lake".into()], "meridian_app");
        assert!(said.contains("CREATE ROLE meridian_lake LOGIN"));
        assert!(said.contains("IN ROLE meridian_app"));
        assert!(said.contains("ALTER ROLE meridian_lake SET statement_timeout = '5s'"));
        assert!(said.contains("ALTER ROLE meridian_lake SET jit = off"));
    }

    /// The coordinator and the CTO, 2026-12-13 (A3): the SQL names the
    /// serving role the deployment was given -- first run lets it be named
    /// -- quoted where SQL would not read it as it is; and it grants
    /// nothing on the ownership record, which each migrate grants as its
    /// owner and a managed database's administrator often may not.
    #[test]
    fn the_sql_names_the_serving_role_given_and_grants_nothing_on_the_record() {
        let said = logins_sql(
            &["meridian_bor".into(), "meridian_dashboard".into()],
            "firm_app",
        );
        assert!(said.contains("CREATE ROLE meridian_bor LOGIN"), "{said}");
        assert!(said.contains("IN ROLE firm_app;"), "{said}");
        assert!(!said.contains("meridian_app"), "{said}");
        assert!(
            !said.contains("GRANT") && !said.contains("ownership") && !said.contains("DO "),
            "{said}"
        );
        let quoted = logins_sql(&["meridian_bor".into()], "firm-app");
        assert!(quoted.contains("IN ROLE \"firm-app\";"), "{quoted}");
    }

    /// A seat holder's login missing refuses, naming every one missing
    /// with the SQL; the dashboard's alone does not.
    #[test]
    fn a_seat_holders_login_missing_refuses_and_the_dashboards_alone_does_not() {
        assert_eq!(
            logins_refused(&["meridian_dashboard".into()], "meridian_app"),
            None
        );
        let said = logins_refused(
            &["meridian_street".into(), "meridian_dashboard".into()],
            "meridian_app",
        )
        .expect("a seat holder's login missing refuses");
        assert!(
            said.contains("meridian_street, meridian_dashboard not made"),
            "{said}"
        );
        assert!(said.contains("CREATE ROLE meridian_street LOGIN"), "{said}");
        assert!(
            said.contains("CREATE ROLE meridian_dashboard LOGIN"),
            "{said}"
        );
    }

    /// A server that lets every session start, whatever its login, and
    /// ends it at the first thing asked of it: what a database stopping
    /// does to a session between its start and its first answer.
    fn starts_and_answers_nothing() -> u16 {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for accepted in listener.incoming() {
                std::thread::spawn(move || {
                    let mut stream = accepted.unwrap();
                    let mut length = [0u8; 4];
                    if stream.read_exact(&mut length).is_err() {
                        return;
                    }
                    let mut rest =
                        vec![0u8; (u32::from_be_bytes(length) as usize).saturating_sub(4)];
                    if stream.read_exact(&mut rest).is_err() {
                        return;
                    }
                    // AuthenticationOk, then ReadyForQuery, idle.
                    if stream
                        .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                        .is_err()
                    {
                        return;
                    }
                    // Asked its first thing, it ends the session.
                    let mut asked = [0u8; 1];
                    let _ = stream.read(&mut asked);
                });
            }
        });
        port
    }

    /// A component's own login let in and its membership question cut
    /// before the answer -- the database stopping between the two -- is no
    /// answer about the login. It read as "no member": a migrate's seed
    /// kept that for the process, was made again as the serving role, which
    /// holds no seat, and said the component's login was not made.
    #[test]
    fn a_membership_question_cut_before_its_answer_is_no_answer_about_the_login() {
        let port = starts_and_answers_nothing();
        let probe: postgres::Config =
            format!("postgres://meridian_lake:m@127.0.0.1:{port}/m?sslmode=disable")
                .parse()
                .unwrap();
        let found = match probed(&probe, SERVING_ROLE) {
            Probe::Member => "a member",
            Probe::NotMember => "no member",
            Probe::Refused => "refused",
            Probe::NoAnswer => "no answer",
        };
        assert_eq!(found, "no answer");
    }
}
