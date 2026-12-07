//! The dashboard's own tables, in the database the deployment already has.
//!
//! Prefixed `dashboard_`, beside the conductor's `config_` ones: two
//! components keeping their own tables in one database is the arrangement
//! this deployment already runs, and two components sharing a table is not
//! supported. Kept here:
//!
//! - the accounts this deployment holds itself ([`crate::accounts`]), used
//!   only where the firm has no directory of its own;
//! - clients, the delegations people make to them, their tokens by
//!   fingerprint, and each delegation change's record ([`crate::delegation`],
//!   decisions/029, decision 47), for the same reason;
//! - tickets, their references and notes, notices and each reader's place
//!   in a person's inbox ([`crate::tickets`], contract v13);
//! - prepared changes, the admins' levels and a person's own settings
//!   ([`crate::prepared`], contract v20);
//! - service accounts, each role's "runs as" and their records
//!   ([`crate::service_accounts`], contract v21);
//! - a person's answer to the professional test and who could use each
//!   dataset each month ([`crate::data_use`], contract v28);
//! - browsers' sessions, by their tokens' hashes ([`crate::session`],
//!   ruling 811), and plugin pages' sessions beside them, each ending with
//!   the session it came from ([`crate::plugins`], ruling 855).
//!
//! The schema is applied by `meridian-dashboard migrate`, once per release,
//! as the migrating role, and a starting dashboard only verifies it: the
//! other stores' rule, for the same reason -- the role the dashboard serves
//! as may not create a table.
//!
//! A migration's record it owes the past (its `then`) is either SQL and
//! constants kept here beside the runner, or a call to logic at or below the
//! sign-in modules (as migration 16's is to the delegations' backfill). One
//! that needs logic above them is a design question, never a new upward use.

type Pool =
    r2d2::Pool<r2d2_postgres::PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;
pub(crate) type Connection = r2d2::PooledConnection<
    r2d2_postgres::PostgresConnectionManager<meridian_changes::tls::DatabaseTls>,
>;

/// Names this store's schema lock, distinct from every other component's, so
/// a deployment migrating them together does not have one wait on another.
const SCHEMA_LOCK: i64 = 0x6461_7368_626f_6172_u64 as i64;

/// A migration's record it owes the past, written at the moment it ran, in
/// the migration's try: its error the database's own, so a try that met
/// the release before's writers is told from one that failed
/// (review-core-3d F4).
type Then = fn(&mut postgres::Transaction<'_>, i64) -> Result<(), postgres::Error>;

struct Migration {
    version: i64,
    name: &'static str,
    sql: &'static str,
    /// What it writes that needs the deployment's time (decisions/024): a
    /// record it owes the past, at the moment it ran, in its transaction.
    then: Option<Then>,
}

/// In order, and never reordered or edited after release: the record of what
/// ran names a version, and editing one makes that record a lie.
///
/// The first predates the history table, which is why it -- and every one
/// after it -- is written to be run again harmlessly: a database made by a
/// release before the history existed has the accounts table and no record
/// of it, and is brought up to date by running everything once.
const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "local_account",
        sql: include_str!("../migrations/0001_local_account.sql"),
        then: None,
    },
    Migration {
        version: 2,
        name: "terminal_session",
        sql: include_str!("../migrations/0002_terminal_session.sql"),
        then: None,
    },
    Migration {
        version: 3,
        name: "delegation",
        sql: include_str!("../migrations/0003_delegation.sql"),
        then: None,
    },
    Migration {
        version: 4,
        name: "tool_call",
        sql: include_str!("../migrations/0004_tool_call.sql"),
        then: None,
    },
    Migration {
        version: 5,
        name: "ticket",
        sql: include_str!("../migrations/0005_ticket.sql"),
        then: None,
    },
    Migration {
        version: 6,
        name: "terminal_sessions_retired",
        sql: include_str!("../migrations/0006_terminal_sessions_retired.sql"),
        then: None,
    },
    Migration {
        version: 7,
        name: "a_new_tool_asks_again",
        sql: include_str!("../migrations/0007_a_new_tool_asks_again.sql"),
        then: None,
    },
    Migration {
        version: 8,
        name: "an_agents_prepared_change",
        sql: include_str!("../migrations/0008_an_agents_prepared_change.sql"),
        then: Some(levels_at_the_upgrade),
    },
    Migration {
        version: 9,
        name: "a_service_account",
        sql: include_str!("../migrations/0009_a_service_account.sql"),
        then: None,
    },
    Migration {
        version: 10,
        name: "a_latency_episode",
        sql: include_str!("../migrations/0010_a_latency_episode.sql"),
        then: None,
    },
    Migration {
        version: 11,
        name: "data_use",
        sql: include_str!("../migrations/0011_data_use.sql"),
        then: None,
    },
    Migration {
        version: 12,
        name: "a_browser_session",
        sql: include_str!("../migrations/0012_a_browser_session.sql"),
        then: None,
    },
    Migration {
        version: 13,
        name: "a_plugin_page_session",
        sql: include_str!("../migrations/0013_a_plugin_page_session.sql"),
        then: None,
    },
    Migration {
        version: 14,
        name: "in_flight",
        sql: include_str!("../migrations/0014_in_flight.sql"),
        then: None,
    },
    Migration {
        version: 15,
        name: "the_inbox_in_commit_order",
        sql: include_str!("../migrations/0015_the_inbox_in_commit_order.sql"),
        then: None,
    },
    Migration {
        version: 16,
        name: "each_delegation_change_its_own_record",
        sql: include_str!("../migrations/0016_each_delegation_change_its_own_record.sql"),
        then: Some(crate::delegation::held_when_records_began),
    },
    Migration {
        version: 17,
        name: "append_only_records",
        sql: include_str!("../migrations/0017_append_only_records.sql"),
        then: None,
    },
];

/// The upgrade's record (decisions/031).
pub const AT_THE_UPGRADE_SAID: &str = "may make, second pair of eyes off";
pub const AT_THE_UPGRADE_NOTE: &str = "at the upgrade to contract v20, for no person: every act \
     at may make and every second pair of eyes off, which is what the deployment allowed before";

/// Migration 8's record (W6.29, decisions/031): every act at may make and
/// every gate off at the upgrade to contract v20, which is what the
/// deployment allowed before, said once, at the moment it ran.
fn levels_at_the_upgrade(
    tx: &mut postgres::Transaction<'_>,
    at_ns: i64,
) -> Result<(), postgres::Error> {
    tx.execute(
        "INSERT INTO dashboard_agents_may_change (act, scope, from_said, to_said, changed_at_ns, note)
         SELECT '*', 'deployment', '', $1, $2, $3
          WHERE NOT EXISTS (SELECT 1 FROM dashboard_agents_may_change WHERE act = '*')",
        &[
            &AT_THE_UPGRADE_SAID,
            &at_ns,
            &AT_THE_UPGRADE_NOTE,
        ],
    )?;
    Ok(())
}

const HISTORY: &str = "\
CREATE TABLE IF NOT EXISTS dashboard_schema_migration (
    version       bigint PRIMARY KEY,
    name          text   NOT NULL,
    applied_at_ns bigint NOT NULL
)";

/// Each migration this release carries, as the upgrade preflight reads
/// them (H1): its version, name and SQL.
pub fn migrations() -> Vec<(i64, &'static str, &'static str)> {
    MIGRATIONS
        .iter()
        .map(|m| (m.version, m.name, m.sql))
        .collect()
}

fn latest() -> i64 {
    MIGRATIONS.last().map(|m| m.version).unwrap_or(0)
}

/// Why a starting dashboard will not use its database yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unverified {
    /// Behind this binary, or unreachable: the migration Job fixes the first
    /// and time the second, so both are waited for.
    NotYet(String),
    /// Ahead of this binary, which is a rollback: only the release that
    /// migrated it, or a restore, fixes it.
    Ahead(String),
}

impl std::fmt::Display for Unverified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unverified::NotYet(said) | Unverified::Ahead(said) => f.write_str(said),
        }
    }
}

/// A pool on the dashboard's tables, shared by everything kept in them.
#[derive(Clone)]
pub struct Database {
    pool: Pool,
}

impl Database {
    pub fn connect(url: &str, pool_size: u32) -> Result<Self, String> {
        let mut config: postgres::Config = url.parse().map_err(|failed| format!("{failed}"))?;
        // A database failed over (step 3b): a connection to a primary that
        // is gone is given up within seconds, not the kernel's minutes, so
        // the pool's next one reaches the promoted primary.
        let give_up = std::time::Duration::from_secs(5);
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(give_up);
        }
        if config.get_tcp_user_timeout().is_none() {
            config.tcp_user_timeout(give_up);
        }
        // TLS where the deployment's internal TLS is on (ruling 1084).
        let (mut config, tls) =
            meridian_changes::tls::secured(config, meridian_changes::tls::names_ssl_mode(url))
                .map_err(|failed| failed.to_string())?;
        // Its own login in the serving role's place, and its sessions'
        // bounds (the resilience spec's section 10a).
        meridian_changes::serving::applied(&mut config);
        let manager = r2d2_postgres::PostgresConnectionManager::new(config, tls);
        let pool = meridian_changes::pool(pool_size)
            .build(manager)
            .map_err(|failed| format!("{failed}"))?;
        Ok(Self { pool })
    }

    /// Apply every migration not yet recorded, under an advisory lock, each
    /// in one transaction with the row recording it, at the deployment's time
    /// from `clock`.
    pub fn migrate(&self, clock: &dyn crate::Clock) -> Result<(), String> {
        self.migrate_within(clock, meridian_changes::SCHEMA_LOCK_WAITS_AT_MOST)
    }

    /// [`Self::migrate`], its schema lock waited for at most `lock_waits`:
    /// what is left of the migration's bound when it is applied again
    /// (meridian_member::migrate_once_it_answers; review c5s L3).
    pub fn migrate_within(
        &self,
        clock: &dyn crate::Clock,
        lock_waits: std::time::Duration,
    ) -> Result<(), String> {
        let mut conn = self.conn()?;
        meridian_changes::take_schema_lock(&mut *conn, SCHEMA_LOCK, lock_waits).map_err(said)?;
        let outcome = apply(&mut conn, clock);
        let _ = conn.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK]);
        outcome.map_err(|failed| format!("the dashboard's tables could not be made: {failed}"))
    }

    /// What a start does instead: read where the schema is, and refuse to
    /// serve unless this binary recognises it. One read, no lock.
    pub fn verify(&self) -> Result<(), Unverified> {
        let mut conn = self.conn().map_err(Unverified::NotYet)?;
        let there: bool = conn
            .query_one(
                "SELECT to_regclass('dashboard_schema_migration') IS NOT NULL",
                &[],
            )
            .map_err(|failed| Unverified::NotYet(said(failed)))?
            .get(0);
        let applied = if there {
            applied(&mut conn).map_err(Unverified::NotYet)?
        } else {
            None
        };
        let latest = latest();
        match applied {
            None => Err(Unverified::NotYet(format!(
                "the dashboard's database has none of its tables; this binary expects schema \
                 version {latest}. Run `meridian-dashboard migrate` before starting."
            ))),
            Some(at) if at < latest => Err(Unverified::NotYet(format!(
                "the dashboard's tables are at schema version {at} and this binary expects \
                 {latest}. Run `meridian-dashboard migrate` before starting."
            ))),
            Some(at) if at > latest => Err(Unverified::Ahead(format!(
                "the dashboard's tables are at schema version {at}, which is newer than this \
                 binary understands ({latest}). Run the release that migrated them, or restore \
                 a database at {latest}."
            ))),
            Some(_) => Ok(()),
        }
    }

    pub(crate) fn conn(&self) -> Result<Connection, String> {
        self.pool
            .get()
            .map_err(|failed| format!("no connection to the dashboard's database: {failed}"))
    }
}

fn apply(conn: &mut Connection, clock: &dyn crate::Clock) -> Result<(), String> {
    conn.batch_execute(HISTORY).map_err(said)?;
    let at = applied(conn)?;
    for migration in MIGRATIONS {
        if at.is_some_and(|at| at >= migration.version) {
            continue;
        }
        // Where the release before still serves, each try -- its SQL and
        // the records it owes the past -- waits at most a few seconds for a
        // table's or a row's lock, and is rolled back and tried again, as the
        // change log's install does: a deadlock with its writers, or their
        // writes queued behind this one's wait, lasts no longer than that
        // (review-core-3c N1, review-core-3d F4).
        let mut tries = 0u32;
        loop {
            let mut tx = conn.transaction().map_err(said)?;
            match tried(&mut tx, migration, clock.now_ns()) {
                Ok(()) => {}
                Err(failed) if tries < TRIES && contended(&failed) => {
                    drop(tx);
                    tries += 1;
                    std::thread::sleep(std::time::Duration::from_millis(100 * u64::from(tries)));
                    continue;
                }
                Err(failed) => return Err(said(failed)),
            }
            tx.execute(
                "INSERT INTO dashboard_schema_migration (version, name, applied_at_ns)
                 VALUES ($1, $2, $3)",
                &[&migration.version, &migration.name, &clock.now_ns()],
            )
            .map_err(said)?;
            tx.commit().map_err(said)?;
            break;
        }
    }
    Ok(())
}

/// One try of `migration` in `tx`: its SQL, then the records it owes the past
/// at `at_ns`, each under the try's lock wait, the error the database's own.
fn tried(
    tx: &mut postgres::Transaction<'_>,
    migration: &Migration,
    at_ns: i64,
) -> Result<(), postgres::Error> {
    tx.batch_execute(&format!("SET LOCAL lock_timeout = '{LOCK_WAITS_AT_MOST}'"))?;
    tx.batch_execute(migration.sql)?;
    if let Some(then) = migration.then {
        then(tx, at_ns)?;
    }
    tx.batch_execute("SET LOCAL lock_timeout TO DEFAULT")
}

/// How long a migration's statements wait for a table's lock before the try
/// is rolled back, and how many times it is tried: as the change log's
/// install (meridian_changes::captured::Spec::install).
const LOCK_WAITS_AT_MOST: &str = "3s";
const TRIES: u32 = 30;

/// A try that met its writers: a deadlock, or a lock not had in time.
fn contended(failed: &postgres::Error) -> bool {
    failed.code().is_some_and(|code| {
        *code == postgres::error::SqlState::T_R_DEADLOCK_DETECTED
            || *code == postgres::error::SqlState::LOCK_NOT_AVAILABLE
    })
}

fn applied(conn: &mut Connection) -> Result<Option<i64>, String> {
    let row = conn
        .query_one("SELECT max(version) FROM dashboard_schema_migration", &[])
        .map_err(said)?;
    Ok(row.get::<_, Option<i64>>(0))
}

/// A failure with its causes, because this driver's own word for most of
/// them is "db error" and everything useful is one level down.
pub(crate) fn said(failed: impl std::error::Error) -> String {
    let mut detail = failed.to_string();
    let mut cause = failed.source();
    while let Some(next) = cause {
        detail.push_str(": ");
        detail.push_str(&next.to_string());
        cause = next.source();
    }
    detail
}
