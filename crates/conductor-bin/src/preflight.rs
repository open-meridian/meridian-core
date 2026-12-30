//! What an upgrade is checked against before it changes anything (H1,
//! ruling 586; kernel/an-upgrade-is-checked-before-it-is-applied):
//! `meridian-conductor preflight`, run from the release being installed --
//! as the chart's pre-upgrade hook, so a blocked check stops `helm upgrade`
//! (and `meridian upgrade-deployment`) before any resource changes, or by
//! hand with the same image.
//!
//! **It changes nothing.** Every database session it opens is read-only
//! (`default_transaction_read_only`), it holds no Kubernetes right, it calls
//! nothing on the bus, what it reads of backups is a directory listing, and
//! of the database's volume, where the chart mounts it, the size and free
//! space of its filesystem.
//! Its report holds no deployment data: counts, sizes, versions and the
//! names of stores and templates, never an account or a person.
//!
//! Each check answers **ready**, **warning** or **blocked**, with its reason,
//! or **not checked** with why; the whole answers the worst of them.
//!
//! - **Headroom:** the database's size against its volume (or, where its
//!   storage does not hold it to that size, against the free space of the
//!   filesystem it is on), its memory as
//!   configured against the container's limit, its connections in use
//!   against `max_connections`; the largest bus answer core builds from
//!   stored records -- the dashboard's AccessRecords -- against the broker's
//!   `max_payload`.
//! - **Mixed versions:** each store's schema against this release's (a
//!   database newer than the release is blocked: that is a downgrade); and
//!   the stored records this release would read differently -- a template
//!   carrying fields this release does not know, or naming a model its
//!   engine does not have.
//! - **Migrations:** each pending migration additive (`CREATE`, `ADD`), or
//!   named as not, and the stores they migrate: an earlier release does not
//!   start on a store once it is migrated, additive or not, so after a
//!   rollback the way out is upgrading again or restoring a backup taken
//!   before the upgrade.
//! - **Plugins:** the launched instances, each keeping the sidecar it runs
//!   until relaunched: one launched before per-credential inboxes is
//!   blocked, since this release's broker refuses its inboxes (INTERIM(v33)).
//! - **Broker logins:** where the broker is the administrator's own, that each
//!   store's key in its Secret holds that store's own login.
//! - **Backups:** the newest backup's age.

use std::path::Path;
use std::time::{Duration, Instant};

use meridian_member::quantity;
use meridian_member::reach::with_causes;
use prost::Message;
use serde_json::{json, Value};

mod broker_logins;
use broker_logins::{judge_broker_logins, BrokerLogin};

/// A check's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Verdict {
    Ready,
    NotChecked,
    Warning,
    Blocked,
}

impl Verdict {
    pub fn word(self) -> &'static str {
        match self {
            Verdict::Ready => "ready",
            Verdict::NotChecked => "not_checked",
            Verdict::Warning => "warning",
            Verdict::Blocked => "blocked",
        }
    }
}

/// One check, its answer and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    pub check: &'static str,
    pub verdict: Verdict,
    pub why: String,
}

fn finding(check: &'static str, verdict: Verdict, why: impl Into<String>) -> Finding {
    Finding {
        check,
        verdict,
        why: why.into(),
    }
}

/// The whole: the worst answer, a check not made never counting as passing
/// nor as failing.
pub fn overall(findings: &[Finding]) -> Verdict {
    let worst = findings
        .iter()
        .map(|f| f.verdict)
        .filter(|v| *v != Verdict::NotChecked)
        .max()
        .unwrap_or(Verdict::Ready);
    worst.max(Verdict::Ready)
}

/// The report as it is printed, one JSON object on stdout.
pub fn report_json(release: &str, findings: &[Finding]) -> Value {
    json!({
        "preflight": overall(findings).word(),
        "release": release,
        "checks": findings.iter().map(|f| json!({
            "check": f.check,
            "verdict": f.verdict.word(),
            "why": f.why,
        })).collect::<Vec<_>>(),
    })
}

// ── Judging, apart from reading ────────────────────────────────────────────

/// A share past which a limit warns, and past which it blocks.
pub const WARN_AT: f64 = 0.75;
pub const BLOCK_AT: f64 = 0.90;

fn share(used: u64, limit: u64) -> f64 {
    if limit == 0 {
        0.0
    } else {
        used as f64 / limit as f64
    }
}

fn percent(used: u64, limit: u64) -> String {
    format!("{:.0}%", share(used, limit) * 100.0)
}

/// A size in words: `812 MiB`.
pub fn bytes_said(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// The filesystem the database's volume is on, as the check's own pod reads
/// it where the chart mounts that volume for it: its size, and what of it is
/// free to the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filesystem {
    pub total: u64,
    pub free: u64,
}

/// How far past its volume's declared size a filesystem may be and still be
/// the volume's own: a filesystem made for a volume is its size or a little
/// under, never well over.
const OWN_FILESYSTEM_AT_MOST: f64 = 1.05;

impl Filesystem {
    /// Read where `path` is mounted; none where it cannot be read.
    pub fn at(path: &str) -> Option<Filesystem> {
        let path = std::ffi::CString::new(path).ok()?;
        let mut read = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        // SAFETY: `path` is a NUL-terminated string that outlives the call,
        // and statvfs writes one whole `statvfs` where it answers 0, which
        // is the only case it is read in.
        let read = unsafe {
            if libc::statvfs(path.as_ptr(), read.as_mut_ptr()) != 0 {
                return None;
            }
            read.assume_init()
        };
        let block = read.f_frsize as u64;
        Some(Filesystem {
            total: (read.f_blocks as u64).saturating_mul(block),
            // What one who is not root may still write, as Postgres is not.
            free: (read.f_bavail as u64).saturating_mul(block),
        })
    }

    /// Whether the storage holds the database to its volume's declared
    /// size: the filesystem is the volume's own. A node's directory (a
    /// `local-path` volume and the like) is on the node's disk, larger than
    /// the volume and shared, and nothing stops the database growing past
    /// what was declared.
    fn holds_to(&self, volume: u64) -> bool {
        self.total as f64 <= volume as f64 * OWN_FILESYSTEM_AT_MOST
    }
}

/// The share of a node's filesystem left to the node: the kubelet evicts
/// pods as its filesystem's free space nears a tenth (`nodefs.available`,
/// 10% by default), so a database on a node's disk is never promised it.
const LEFT_TO_THE_NODE: u64 = 10;

/// The database's size against its volume.
///
/// Where the filesystem was not read, the volume's declared size. Where it
/// was and the storage holds the database to its volume, the stricter of
/// the declared size and what the database could reach on its filesystem --
/// what it holds and what is free there -- since a volume also holds the
/// server's WAL and other databases. Where the storage does not hold it to
/// its volume (item 211), what it could reach on the node's filesystem
/// alone, less the tenth of that filesystem left to the node. The same
/// shares throughout.
pub fn judge_disk(used: u64, volume: Option<u64>, filesystem: Option<Filesystem>) -> Finding {
    let Some(volume) = volume else {
        return finding(
            "database_disk",
            Verdict::NotChecked,
            format!(
                "the database holds {}; its volume is not the chart's, so its operator watches its disk",
                bytes_said(used)
            ),
        );
    };
    let unheld = filesystem.filter(|filesystem| !filesystem.holds_to(volume));
    // What is free to the database, where the filesystem binds: on a node's
    // disk, past what is left to the node; on its own volume, all of it,
    // and only where that is stricter than the declared size.
    let free = match (unheld, filesystem) {
        (Some(node), _) => Some(node.free.saturating_sub(node.total / LEFT_TO_THE_NODE)),
        (None, Some(own)) if used.saturating_add(own.free) < volume => Some(own.free),
        _ => None,
    };
    let limit = free.map_or(volume, |free| used.saturating_add(free));
    let s = share(used, limit);
    let why = match (unheld, free) {
        (Some(node), Some(free)) => format!(
            "the database holds {}, and the filesystem it is on has {} free, {} of it past the \
             tenth left to its node ({} of what it holds and that); its storage does not hold it \
             to its {} volume",
            bytes_said(used),
            bytes_said(node.free),
            bytes_said(free),
            percent(used, limit),
            bytes_said(volume)
        ),
        (None, Some(free)) => format!(
            "the database holds {}, and its {} volume has {} free ({} of the two)",
            bytes_said(used),
            bytes_said(volume),
            bytes_said(free),
            percent(used, limit)
        ),
        _ => format!(
            "the database holds {} of its {} volume ({})",
            bytes_said(used),
            bytes_said(volume),
            percent(used, volume)
        ),
    };
    let verdict = if s >= BLOCK_AT {
        Verdict::Blocked
    } else if s >= WARN_AT {
        Verdict::Warning
    } else {
        Verdict::Ready
    };
    let grow = if unheld.is_some() {
        "free space on that filesystem"
    } else {
        "grow the volume"
    };
    let why = match verdict {
        Verdict::Blocked => format!("{why}: a migration may not fit; {grow} first"),
        Verdict::Warning => format!("{why}: {grow} soon"),
        _ => why,
    };
    finding("database_disk", verdict, why)
}

/// What Postgres 16 keeps for one lock in the table its sessions share: the
/// lock, its holders and their places in the index, with the tenth it adds.
/// 403 to 414 bytes measured; counted as 416.
const BYTES_A_LOCK: u64 = 416;

/// The server's own processes that may hold locks, beside its connections,
/// at Postgres's defaults: 4 for autovacuum, 8 workers and 10 WAL senders.
const OWN_PROCESSES: u64 = 22;

/// The lock table's size: the locks a transaction is allowed, for each
/// connection and each process of the server's own, at [`BYTES_A_LOCK`].
/// Postgres takes all of it as it starts, and touches about half until the
/// locks are held. The chart counts it the same (databaseMemoryLimit).
pub fn lock_table(max_locks: u64, max_connections: u64) -> u64 {
    max_locks * (max_connections + OWN_PROCESSES) * BYTES_A_LOCK
}

/// The database's memory as configured -- shared buffers, its lock table,
/// and work memory for every connection it allows -- against the
/// container's limit.
pub fn judge_memory(
    shared_buffers: u64,
    work_mem: u64,
    max_connections: u64,
    max_locks: u64,
    limit: Option<u64>,
) -> Finding {
    let locks = lock_table(max_locks, max_connections);
    let configured = shared_buffers + locks + work_mem * max_connections;
    let Some(limit) = limit else {
        return finding(
            "database_memory",
            Verdict::NotChecked,
            format!(
                "the database may use {} as configured; its memory limit is not the chart's",
                bytes_said(configured)
            ),
        );
    };
    let why = format!(
        "shared buffers {}, a lock table of {} ({} a transaction) and {} work memory for each of \
         {} connections: {} of its {} limit ({})",
        bytes_said(shared_buffers),
        bytes_said(locks),
        max_locks,
        bytes_said(work_mem),
        max_connections,
        bytes_said(configured),
        bytes_said(limit),
        percent(configured, limit)
    );
    // Work memory is a ceiling every connection rarely reaches at once: past
    // the limit warns, never blocks.
    if configured > limit {
        finding(
            "database_memory",
            Verdict::Warning,
            format!("{why}: under load it can exceed its limit"),
        )
    } else {
        finding("database_memory", Verdict::Ready, why)
    }
}

/// The locks a statement that writes takes on a month's table of the lake:
/// the table's, its indexes', and its TOAST table's.
const LOCKS_A_MONTH: u64 = 16;

/// The locks one that only reads takes on it: all but the TOAST table's.
const LOCKS_A_MONTH_READ: u64 = 14;

/// What each connection's other statements are left of the lock table:
/// `max_locks_per_transaction` as Postgres ships it.
const LOCKS_A_CONNECTION: u64 = 64;

/// The setting the chart gives its own database under the ha profile
/// (`databaseMaxLocks`).
const LOCKS_UNDER_HA: u64 = 512;

/// The lake's `months`, every one of which the migration's backfills lock in
/// one statement, against what the server's lock table is sure to hold
/// beside what each connection is left: past it the migration may be refused
/// part of the way, or another session's statement. Only what is refused
/// whatever the others hold blocks: the months as read alone, which is all a
/// migration with nothing left to fill in does, past the whole table, the
/// places of [`OWN_PROCESSES`] with it. A server at the setting Postgres
/// ships has nothing beside, and room for many months.
pub fn judge_lake_months(
    months: Result<u64, String>,
    max_connections: u64,
    max_locks: u64,
) -> Finding {
    let months = match months {
        Ok(months) => months,
        Err(failed) => {
            return finding(
                "lake_months",
                Verdict::Warning,
                format!(
                    "the lake's months could not be counted ({failed}): the migration locks each \
                     at once, and is refused where the database's lock table has no room for them"
                ),
            )
        }
    };
    let needed = months * LOCKS_A_MONTH;
    let read = months * LOCKS_A_MONTH_READ;
    let table = max_locks * (max_connections + OWN_PROCESSES);
    let room = max_locks.saturating_sub(LOCKS_A_CONNECTION) * max_connections;
    let why = format!(
        "the migration locks the lake's {months} months at once, {read} locks to read them and \
         {needed} where it writes; the database's lock table holds {table}, {room} of them beside \
         its {max_connections} connections' own"
    );
    if needed <= room {
        return finding("lake_months", Verdict::Ready, why);
    }
    let raised = LOCKS_A_CONNECTION + needed.div_ceil(max_connections.max(1));
    let or_ha = if max_locks < LOCKS_UNDER_HA {
        format!(", or the ha profile, which gives it {LOCKS_UNDER_HA}")
    } else {
        String::new()
    };
    let raise = format!(
        "Raise max_locks_per_transaction to {raised} or more \
         (database.brought.maxLocksPerTransaction where the chart brings the database{or_ha}; \
         another's is started again for it)"
    );
    if read <= table {
        return finding(
            "lake_months",
            Verdict::Warning,
            format!(
                "{why}: while its other sessions hold many, the migration or one of theirs may \
                 be refused. {raise}."
            ),
        );
    }
    finding(
        "lake_months",
        Verdict::Blocked,
        format!("{why}. {raise}, then upgrade again."),
    )
}

/// Of the lake's databases past its first, which this check does not connect
/// to: the chart gives it no address of theirs.
fn lakes_not_counted(others: u32) -> Option<Finding> {
    (others > 0).then(|| {
        finding(
            "lake_months",
            Verdict::Warning,
            format!(
                "the months of the lake's {others} other database(s) were not counted: this check \
                 reads its first alone. The migration locks each one's at once, {LOCKS_A_MONTH} \
                 locks a month where it writes, and may be refused where they pass its server's \
                 max_locks_per_transaction x max_connections (one this upgrade adds has none yet)"
            ),
        )
    })
}

/// The lake's months in `client`'s database, judged by the figures its server
/// will migrate under: `given`, the chart's own, or as the server says.
fn lake_months_at(client: &mut postgres::Client, given: (Option<u64>, Option<u64>)) -> Finding {
    let connections = given.0.or_else(|| setting_bytes(client, "max_connections"));
    let locks = given
        .1
        .or_else(|| setting_bytes(client, "max_locks_per_transaction"));
    let (Some(connections), Some(locks)) = (connections, locks) else {
        let unread = "the lock table's settings were not read";
        return judge_lake_months(Err(unread.to_string()), 0, 0);
    };
    let months = client
        .query_one(
            "SELECT count(*) FROM pg_inherits m
               JOIN pg_inherits r ON r.inhrelid = m.inhparent
              WHERE r.inhparent = to_regclass('lake_row')",
            &[],
        )
        .map(|row| row.get::<_, i64>(0).max(0) as u64)
        .map_err(|failed| failed.to_string());
    judge_lake_months(months, connections, locks)
}

/// Each component's own login (the resilience spec's section 10a), tried
/// with the serving role's password and asked its membership, as each
/// component tries its own: one that does not serve, `missing`, is named
/// with the SQL that makes it as a member of `serving_role`. On a database
/// somebody else runs, a seat holder's blocks (the coordinator and the CTO,
/// 2026-12-13): the serving role holds no seat in the ownership record, so
/// this upgrade's migrate would stop at its seed, past migrations whose
/// rollback is itself an interim; here nothing has changed yet. The
/// dashboard's alone warns: it holds no seat, and connects as the serving
/// role until it is made. On the database this chart brings (`brought`,
/// decided for each database: [`Inputs::brings`]), this upgrade's migration
/// makes them, so it warns.
pub fn judge_logins(missing: &[String], serving_role: &str, brought: bool) -> Finding {
    if missing.is_empty() {
        return finding(
            "database_logins",
            Verdict::Ready,
            "each component connects as its own login",
        );
    }
    if brought {
        return finding(
            "database_logins",
            Verdict::Warning,
            format!(
                "{} not made yet: on the database this chart brings, this upgrade's migration \
                 makes them",
                missing.join(", ")
            ),
        );
    }
    if let Some(refused) = meridian_changes::serving::logins_refused(missing, serving_role) {
        return finding(
            "database_logins",
            Verdict::Blocked,
            format!("{refused} Then upgrade again."),
        );
    }
    finding(
        "database_logins",
        Verdict::Warning,
        format!(
            "{} not made yet: the dashboard connects as the serving role until it is. The \
             database's administrator makes it: {}",
            missing.join(", "),
            meridian_changes::serving::logins_sql(missing, serving_role)
        ),
    )
}

/// [`judge_logins`] for the database `url` reaches, its serving role the
/// one the URL names, brought or not as `inputs` says of it
/// ([`Inputs::brings`]).
fn logins_at(url: &str, inputs: &Inputs) -> Finding {
    let config = match meridian_changes::database_config(url) {
        Ok(config) => config,
        Err(failed) => {
            return finding(
                "database_logins",
                Verdict::NotChecked,
                format!("its URL is unreadable: {}", with_causes(&failed)),
            )
        }
    };
    let Some(role) = config.get_user().map(str::to_string) else {
        return finding(
            "database_logins",
            Verdict::NotChecked,
            "its URL names no role",
        );
    };
    match meridian_changes::serving::logins_not_serving(&config, &role) {
        Some(missing) => judge_logins(&missing, &role, inputs.brings(&config)),
        None => finding(
            "database_logins",
            Verdict::Ready,
            format!("each component connects as {role}, which may create: none needs a login of its own"),
        ),
    }
}

/// The table that says a schema holds `store`'s tables, for the stores one
/// database may hold once only (B12): the book's and the lake's. A
/// takeover ends the deposed writer's sessions by the lock keys it held in
/// its database, whatever their schema, so two books -- or two lakes -- in
/// two schemas of one database would end each other's writers.
pub fn once_a_database(store: &str) -> Option<&'static str> {
    match store {
        "book of record" => Some("book_partition_head"),
        "lake" => Some("lake_change_head"),
        _ => None,
    }
}

/// `store`'s tables found in `others`, schemas of its database other than
/// its own: blocked, by name (B12). One book and one lake to a database.
pub fn judge_store_schemas(store: &str, others: &[String]) -> Finding {
    if others.is_empty() {
        return finding(
            "store_schemas",
            Verdict::Ready,
            format!("the {store}'s database holds no other {store}'s tables"),
        );
    }
    finding(
        "store_schemas",
        Verdict::Blocked,
        format!(
            "the {store}'s database holds another {store}'s tables in schema {}: a takeover \
             ends every session holding its lock keys in its database, whatever the schema, \
             so the two would end each other's writers. One {store} to a database: move the \
             other to a database of its own",
            others.join(", ")
        ),
    )
}

/// The connections in use against those allowed.
pub fn judge_connections(in_use: u64, max: u64) -> Finding {
    let why = format!(
        "{in_use} of {max} connections in use ({})",
        percent(in_use, max)
    );
    if share(in_use, max) >= BLOCK_AT {
        finding(
            "database_connections",
            Verdict::Warning,
            format!(
                "{why}: the new components' connections may be refused while the old ones close"
            ),
        )
    } else {
        finding("database_connections", Verdict::Ready, why)
    }
}

/// A bus answer built from stored records against the broker's payload
/// limit.
pub fn judge_answer(answer: &str, bytes: u64, max_payload: u64) -> Finding {
    let why = format!(
        "{answer} is {} of the broker's {} payload limit ({})",
        bytes_said(bytes),
        bytes_said(max_payload),
        percent(bytes, max_payload)
    );
    let s = share(bytes, max_payload);
    if s >= BLOCK_AT {
        finding(
            "bus_answers",
            Verdict::Blocked,
            format!("{why}: it may stop being answered; raise the limit or page it first"),
        )
    } else if s >= WARN_AT {
        finding(
            "bus_answers",
            Verdict::Warning,
            format!("{why}: near the limit"),
        )
    } else {
        finding("bus_answers", Verdict::Ready, why)
    }
}

/// One store's schema against this release's.
pub fn judge_schema(
    store: &str,
    applied: Option<i64>,
    latest: i64,
    pending: &[(i64, &str)],
) -> Finding {
    match applied {
        None => finding(
            "schema",
            Verdict::Ready,
            format!("{store}: no schema yet; this release's migration makes it"),
        ),
        Some(at) if at > latest => finding(
            "schema",
            Verdict::Blocked,
            format!(
                "{store}: the database is at schema version {at}, newer than this release's {latest}: \
                 this would be a downgrade, which reads it wrongly; install the release that wrote it"
            ),
        ),
        Some(at) if at < latest => finding(
            "schema",
            Verdict::Warning,
            format!(
                "{store}: {} migration(s) pending ({}): while the release rolls out, components still on \
                 the old version wait, not ready, until they are replaced",
                pending.len(),
                pending
                    .iter()
                    .map(|(v, name)| format!("{v} {name}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ),
        Some(at) => finding(
            "schema",
            Verdict::Ready,
            format!("{store}: at schema version {at}, this release's"),
        ),
    }
}

/// Why a migration's SQL is not additive, or none: what drops, renames,
/// retypes, deletes or empties something an older release reads.
pub fn not_additive(sql: &str) -> Option<&'static str> {
    // Comments are not statements.
    let code: String = sql
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let words: Vec<&str> = code.split_whitespace().collect();
    let has = |pattern: &[&str]| words.windows(pattern.len()).any(|w| w == pattern);
    if has(&["DROP", "TABLE"]) {
        Some("drops a table")
    } else if has(&["DROP", "COLUMN"]) {
        Some("drops a column")
    } else if has(&["RENAME"]) || has(&["RENAME", "TO"]) {
        Some("renames something")
    } else if has(&["ALTER", "COLUMN"]) && (has(&["TYPE"]) || has(&["SET", "NOT", "NULL"])) {
        Some("changes a column's type or makes it required")
    } else if has(&["DELETE", "FROM"]) {
        Some("deletes rows")
    } else if has(&["TRUNCATE"]) {
        Some("empties a table")
    } else {
        None
    }
}

/// The pending migrations of every store, each additive or named, with the
/// stores they migrate and the way out of a rollback: every store's start
/// refuses a schema newer than its binary, so an earlier release does not
/// start on a store once any migration is applied to it.
pub fn judge_additive(pending: &[(String, i64, &str, &str)]) -> Finding {
    let mut stores: Vec<&str> = Vec::new();
    for (store, ..) in pending {
        if !stores.contains(&store.as_str()) {
            stores.push(store);
        }
    }
    let stores = stores.join(", ");
    let named: Vec<String> = pending
        .iter()
        .filter_map(|(store, version, name, sql)| {
            not_additive(sql).map(|why| format!("{store} {version} {name} {why}"))
        })
        .collect();
    if pending.is_empty() {
        finding(
            "migrations_additive",
            Verdict::Ready,
            "no migration pending",
        )
    } else if named.is_empty() {
        finding(
            "migrations_additive",
            Verdict::Ready,
            format!(
                "{} pending migration(s), each additive, in: {stores}. Once they are applied, an earlier release \
                 does not start on those stores: after a rollback, upgrade again, or restore a backup taken \
                 before the upgrade",
                pending.len()
            ),
        )
    } else {
        finding(
            "migrations_additive",
            Verdict::Warning,
            format!(
                "not additive: {}. Once the pending migrations are applied, an earlier release does not start \
                 on: {stores}; after a rollback, upgrade again, or restore a backup taken before the upgrade, \
                 so take a backup first",
                named.join("; ")
            ),
        )
    }
}

/// The stored templates this release would read differently: one carrying
/// fields it does not know (decoded and written again, it is not the same
/// bytes), or naming a model its engine does not have.
pub fn judge_templates(stored: &[(String, String, Vec<u8>)]) -> Finding {
    let mut differently = Vec::new();
    for (id, version, bytes) in stored {
        match meridian_domain::v1::SecurityTemplate::decode(bytes.as_slice()) {
            Err(failed) => differently.push(format!("{id} {version} does not decode ({failed})")),
            Ok(template) => {
                // Written again shorter: the fields it does not know were
                // dropped (a length, not the bytes, so a map's order never
                // reads as a difference).
                if template.encoded_len() < bytes.len() {
                    differently.push(format!(
                        "{id} {version} carries fields this release does not read"
                    ));
                }
                if let Some(package) = &template.calculation_package {
                    let models = std::iter::once(package.model_id.as_str())
                        .chain(package.model_bindings.iter().map(|b| b.model_id.as_str()))
                        .filter(|m| !m.is_empty());
                    for model in models {
                        if !meridian_analytics_engine::definitions::MODELS.contains(&model) {
                            differently.push(format!(
                                "{id} {version} names the model {model}, which this release's engine does not have"
                            ));
                        }
                    }
                }
            }
        }
    }
    if differently.is_empty() {
        finding(
            "stored_records",
            Verdict::Ready,
            format!(
                "{} stored template version(s), each read as written",
                stored.len()
            ),
        )
    } else {
        finding(
            "stored_records",
            Verdict::Warning,
            format!(
                "read differently by this release: {}",
                differently.join("; ")
            ),
        )
    }
}

/// The newest backup's age.
pub fn judge_backups(
    newest_ns: Option<i64>,
    configured: bool,
    readable: bool,
    now_ns: i64,
) -> Finding {
    const DAY_NS: i64 = 86_400 * 1_000_000_000;
    if !configured {
        return finding(
            "backup",
            Verdict::Warning,
            "no backup is configured: take one with `meridian backup` before upgrading",
        );
    }
    if !readable {
        return finding(
            "backup",
            Verdict::NotChecked,
            "backups are kept on a claim of the administrator's own, which this check does not mount: \
             see that its newest is recent before upgrading",
        );
    }
    match newest_ns {
        None => finding(
            "backup",
            Verdict::Warning,
            "no backup has been written yet: take one with `meridian backup` before upgrading",
        ),
        Some(at) => {
            let hours = (now_ns - at).max(0) / (3_600 * 1_000_000_000);
            if now_ns - at > DAY_NS {
                finding(
                    "backup",
                    Verdict::Warning,
                    format!("the newest backup is {hours} hours old: take one with `meridian backup` before upgrading"),
                )
            } else {
                finding(
                    "backup",
                    Verdict::Ready,
                    format!("the newest backup is {hours} hours old"),
                )
            }
        }
    }
}

/// The label the launcher's template stamps on a launched Deployment whose
/// sidecar asks on per-credential inboxes, and its value.
pub const SIDECAR_INBOXES: (&str, &str) = ("meridian.dev/sidecar-inboxes", "per-credential");

/// A launched plugin's sidecar, as the chart reads it from its Deployment
/// when it renders the hook: a launched plugin is its own Deployment, made
/// from the launcher's template at its launch, and Helm does not move it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Sidecar {
    pub instance: String,
    pub image: String,
    /// Its Deployment's [`SIDECAR_INBOXES`] label; empty where it has none.
    pub inboxes: String,
}

/// The launched plugins' sidecars, where the chart read them.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Sidecars {
    pub running: Vec<Sidecar>,
}

impl Sidecars {
    /// `MERIDIAN_PREFLIGHT_SIDECARS_READ` and
    /// `MERIDIAN_PREFLIGHT_LAUNCHED_SIDECARS`, `<instance>=<image>=<label>`
    /// apart by spaces; None unless the chart said it read them, as it does
    /// only where a cluster answered its lookup.
    pub fn read(read: bool, running: Option<String>) -> Option<Sidecars> {
        read.then(|| Sidecars {
            running: running
                .unwrap_or_default()
                .split_whitespace()
                .filter_map(|each| {
                    let (instance, rest) = each.split_once('=')?;
                    let (image, inboxes) = rest.rsplit_once('=')?;
                    Some(Sidecar {
                        instance: instance.to_string(),
                        image: image.to_string(),
                        inboxes: inboxes.to_string(),
                    })
                })
                .collect(),
        })
    }
}

/// The launched plugins and the sidecar each runs. INTERIM(v33): gone once
/// no deployment can hold a plugin launched before per-credential inboxes.
///
/// From this release a sidecar asks on inboxes named for its credential,
/// `_INBOX.<user>`, the only ones the broker's grants allow; a sidecar
/// launched before asks on async-nats's default `_INBOX.<nuid>`, which they
/// refuse, so every call it makes would time out once the broker takes the
/// new grants. A launched plugin keeps the sidecar it was launched with
/// until it is relaunched, and the launcher's template stamps
/// [`SIDECAR_INBOXES`] on each it launches from this release: one launched
/// without it blocks the upgrade, named with the way through. Nothing is
/// relaunched for the person. Without the sidecars read -- run by hand, or
/// rendered where no cluster answered -- it is not checked.
pub fn judge_plugins(launched: &[String], sidecars: Option<&Sidecars>) -> Finding {
    if launched.is_empty() {
        return finding("plugins_relaunch", Verdict::Ready, "no plugin is launched");
    }
    let Some(sidecars) = sidecars else {
        return finding(
            "plugins_relaunch",
            Verdict::NotChecked,
            format!(
                "{} launched plugin(s); their sidecars were not read: the chart's hook reads them \
                 from their Deployments",
                launched.len()
            ),
        );
    };
    let before: Vec<&Sidecar> = launched
        .iter()
        .filter_map(|instance| {
            sidecars
                .running
                .iter()
                .find(|each| &each.instance == instance && each.inboxes != SIDECAR_INBOXES.1)
        })
        .collect();
    if before.is_empty() {
        return finding(
            "plugins_relaunch",
            Verdict::Ready,
            format!(
                "{} launched plugin(s), each on a sidecar with per-credential inboxes or not running",
                launched.len()
            ),
        );
    }
    let named = before
        .iter()
        .map(|each| format!("{} (sidecar {})", each.instance, each.image))
        .collect::<Vec<_>>()
        .join(", ");
    finding(
        "plugins_relaunch",
        Verdict::Blocked,
        format!(
            "{} launched plugin(s) run a sidecar launched before per-credential inboxes: {named}. \
             This release's broker allows a sidecar's answers only on inboxes named for its \
             credential, which an earlier sidecar does not ask on, so every call it makes would \
             time out. Stop them, upgrade, launch them again: `meridian plugin stop <instance>` \
             for each, then once upgraded `meridian plugin launch <name> <version> --instance \
             <instance>`",
            before.len()
        ),
    )
}

// ── Reading ────────────────────────────────────────────────────────────────

/// What the chart tells the check, beside the databases.
#[derive(Debug, Default, Clone)]
pub struct Inputs {
    /// Each store and its database URL; a store with none is skipped.
    pub stores: Vec<(&'static str, String)>,
    /// The host of the database this chart brings, as the chart gives it to
    /// the migrate too; none where it brings none.
    pub brought_host: Option<String>,
    pub volume: Option<u64>,
    /// The filesystem the database's volume is on, where the chart mounted
    /// that volume for the check (item 211).
    pub filesystem: Option<Filesystem>,
    pub memory_limit: Option<u64>,
    /// The brought database's max_connections once the upgrade is applied,
    /// counted by the chart from what it deploys: the memory is judged by
    /// it rather than by the server's count before the upgrade.
    pub max_connections: Option<u64>,
    /// Its max_locks_per_transaction once the upgrade is applied, which
    /// sizes the lock table the memory is judged with.
    pub max_locks: Option<u64>,
    /// The lake's databases past its first, whose months are not counted.
    pub lakes_not_read: u32,
    pub max_payload: u64,
    /// The backups' directory, mounted read-only, where backups are kept.
    pub backups: Option<String>,
    pub backup_configured: bool,
    /// The launched plugins' sidecars, where the chart read them.
    pub sidecars: Option<Sidecars>,
    /// The stores' keys in the administrator's own broker Secret; none where
    /// the chart brings the broker, and makes their logins itself.
    pub broker_logins: Vec<BrokerLogin>,
    pub now_ns: i64,
    /// How long, in all, a database is waited for before it is said not to
    /// answer: [`DATABASE_WAITS_AT_MOST`] from the chart's hook; nothing, one
    /// attempt, by default.
    pub database_waits_at_most: Duration,
}

impl Inputs {
    /// Whether `database` is the one this chart brings: asked of each
    /// database by its host, by the rule the migrate makes the components'
    /// logins by ([`meridian_member::on_brought`]), so the two never differ
    /// on one (review verify-b1-pr2-r3 N2). Not by whether a volume's size
    /// was read: that is one answer for every database, and none where the
    /// size is empty or unreadable.
    pub fn brings(&self, database: &postgres::Config) -> bool {
        self.brought_host
            .as_deref()
            .is_some_and(|host| meridian_member::on_brought(database, host))
    }

    /// From the environment the chart's hook sets.
    pub fn from_env(now_ns: i64) -> Inputs {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let stores = [
            ("configuration store", "MERIDIAN_CONFIG_DATABASE_URL"),
            ("street store", "MERIDIAN_STREET_DATABASE_URL"),
            ("book of record", "MERIDIAN_BOR_DATABASE_URL"),
            ("lake", "MERIDIAN_LAKE_DATABASE_URL"),
            ("instrument store", "MERIDIAN_DATABASE_URL"),
            ("dashboard", "MERIDIAN_DASHBOARD_DATABASE_URL"),
        ]
        .into_iter()
        .filter_map(|(store, name)| var(name).map(|url| (store, url)))
        .collect();
        Inputs {
            stores,
            brought_host: var(meridian_member::BROUGHT_HOST),
            volume: var("MERIDIAN_PREFLIGHT_DATABASE_VOLUME").and_then(|q| quantity(&q)),
            filesystem: var("MERIDIAN_PREFLIGHT_DATABASE_FILESYSTEM")
                .and_then(|path| Filesystem::at(&path)),
            memory_limit: var("MERIDIAN_PREFLIGHT_DATABASE_MEMORY").and_then(|q| quantity(&q)),
            max_connections: var("MERIDIAN_PREFLIGHT_DATABASE_MAX_CONNECTIONS")
                .and_then(|n| n.parse().ok()),
            max_locks: var("MERIDIAN_PREFLIGHT_DATABASE_MAX_LOCKS").and_then(|n| n.parse().ok()),
            // The chart renders a count alone; the migrate refuses another.
            lakes_not_read: meridian_changes::databases::count_from_env("lake").unwrap_or(1) - 1,
            max_payload: var("MERIDIAN_PREFLIGHT_MAX_PAYLOAD")
                .and_then(|q| quantity(&q))
                .unwrap_or(1024 * 1024),
            backups: var("MERIDIAN_PREFLIGHT_BACKUPS"),
            backup_configured: var("MERIDIAN_PREFLIGHT_BACKUP_CONFIGURED").is_some(),
            sidecars: Sidecars::read(
                var("MERIDIAN_PREFLIGHT_SIDECARS_READ").is_some(),
                var("MERIDIAN_PREFLIGHT_LAUNCHED_SIDECARS"),
            ),
            broker_logins: broker_logins::read(var),
            now_ns,
            database_waits_at_most: DATABASE_WAITS_AT_MOST,
        }
    }
}

/// How long the preflight waits for a database to answer before it says the
/// database does not.
///
/// The hook's pod is new at every upgrade, and a new pod's first connections
/// can be refused before the cluster's network policy admits it: on k3s the
/// policy controller adds a new pod to the database's admitted sources a
/// moment after the pod starts, and rejects it until then. Every component
/// waits for its database for that reason ([`crate::wait_until`],
/// [`crate::migrate_once_it_answers`]); the preflight once made one attempt,
/// and on CI's k3d cluster every store "did not answer" and the upgrade was
/// blocked with the database running (CI run 40423226625).
///
/// And a database whose member is new answers nobody through its Service
/// until it is ready: a second upgrade run by hand right after the one that
/// moved the database under Patroni met its preflight refused for 2 to 38 s
/// on ten CI runs, and past a minute on two (step 3b part 5; CI runs
/// 42462993343 and 42482853675). Three minutes covers that and stays well
/// inside the hook's five-minute deadline; a database that is truly not
/// there still blocks, after it, saying why.
pub const DATABASE_WAITS_AT_MOST: Duration = Duration::from_secs(180);

/// `attempt` until it succeeds or `deadline` passes, looking again every
/// `every`; at least once, however late. The last failure, and how long it
/// was waited for, when it never does.
pub fn answering<T>(
    what: &str,
    deadline: Instant,
    every: Duration,
    mut attempt: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let since = Instant::now();
    let mut said = false;
    loop {
        match attempt() {
            Ok(done) => {
                if said {
                    tracing::info!(
                        waited_s = since.elapsed().as_secs(),
                        "{what} is there; no longer waiting"
                    );
                }
                return Ok(done);
            }
            Err(failed) => {
                if Instant::now() + every > deadline {
                    return Err(if said {
                        format!("{failed} (waited {}s)", since.elapsed().as_secs())
                    } else {
                        failed
                    });
                }
                if !said {
                    tracing::info!("waiting for {what}: {failed}");
                    said = true;
                }
            }
        }
        std::thread::sleep(every);
    }
}

/// A read-only session, once the database at `url` answers or `deadline`
/// passes. Only the connection is waited for: a session that connects and
/// then fails fails at once.
fn read_only(store: &str, url: &str, deadline: Instant) -> Result<postgres::Client, String> {
    let _: postgres::Config = url
        .parse()
        .map_err(|failed| format!("its URL is unreadable: {}", with_causes(&failed)))?;
    // Each attempt bounded start to finish, so a server that accepts and
    // says nothing does not hold this past its deadline.
    let attempt = crate::reach::Attempt::at(url).map_err(|unusable| unusable.to_string())?;
    let mut client = answering(
        &format!("the {store}'s database"),
        deadline,
        crate::WAIT_AGAIN_AFTER,
        || attempt.blocking(|failed| with_causes(failed)),
    )?;
    client
        .batch_execute("SET default_transaction_read_only = on")
        .map_err(|failed| with_causes(&failed))?;
    Ok(client)
}

fn table_exists(client: &mut postgres::Client, table: &str) -> bool {
    client
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&table])
        .map(|row| row.get::<_, bool>(0))
        .unwrap_or(false)
}

fn applied(client: &mut postgres::Client, table: &str) -> Result<Option<i64>, String> {
    if !table_exists(client, table) {
        return Ok(None);
    }
    client
        .query_one(&format!("SELECT max(version) FROM {table}"), &[])
        .map(|row| row.get::<_, Option<i64>>(0))
        .map_err(|failed| failed.to_string())
}

/// One migration: its version, its name and its SQL.
type Migration = (i64, &'static str, &'static str);

/// A store's history table and this release's migrations, where it keeps
/// one: the instrument store's are additions under `IF NOT EXISTS`, applied
/// whole every release, so it has none.
fn migrations_of(store: &str) -> Option<(&'static str, Vec<Migration>)> {
    match store {
        "configuration store" => Some((
            "config_schema_migration",
            meridian_config::migrations::MIGRATIONS
                .iter()
                .map(|m| (m.version, m.name, m.sql))
                .collect(),
        )),
        "street store" => Some((
            "schema_migration",
            meridian_street_migrations::MIGRATIONS
                .iter()
                .map(|m| (m.version, m.name, m.sql))
                .collect(),
        )),
        "book of record" => Some((
            "book_schema_migration",
            meridian_bor_migrations::MIGRATIONS
                .iter()
                .map(|m| (m.version, m.name, m.sql))
                .collect(),
        )),
        "lake" => Some((
            "lake_schema_migration",
            meridian_lake_migrations::MIGRATIONS
                .iter()
                .map(|m| (m.version, m.name, m.sql))
                .collect(),
        )),
        "dashboard" => Some((
            "dashboard_schema_migration",
            meridian_dashboard_migrations::MIGRATIONS
                .iter()
                .map(|m| (m.version, m.name, m.sql))
                .collect(),
        )),
        _ => None,
    }
}

fn setting_bytes(client: &mut postgres::Client, name: &str) -> Option<u64> {
    let row = client
        .query_opt(
            "SELECT setting::bigint, COALESCE(unit, '') FROM pg_settings WHERE name = $1",
            &[&name],
        )
        .ok()??;
    let value: i64 = row.get(0);
    let unit: String = row.get(1);
    let factor: u64 = match unit.as_str() {
        "8kB" => 8 * 1024,
        "kB" => 1024,
        "MB" => 1024 * 1024,
        "" => 1,
        _ => return None,
    };
    Some(value.max(0) as u64 * factor)
}

/// Every check, against what the chart gives. A database that does not
/// answer within [`Inputs::database_waits_at_most`] blocks, saying why.
pub fn run(inputs: &Inputs) -> Vec<Finding> {
    let mut findings = Vec::new();
    findings.extend(judge_broker_logins(&inputs.broker_logins));
    // One limit for every store: most share one database, and one that is
    // not there is waited for once, not once a store.
    let deadline = Instant::now() + inputs.database_waits_at_most;
    if inputs.stores.is_empty() {
        findings.push(finding(
            "database",
            Verdict::NotChecked,
            "no database is configured yet: first run has not finished, so there is nothing to upgrade from",
        ));
    }
    // The database's own headroom, once per database however many stores
    // share it.
    let mut seen_urls: Vec<&str> = Vec::new();
    let mut pending_all: Vec<(String, i64, &'static str, &'static str)> = Vec::new();
    for (store, url) in &inputs.stores {
        let mut client = match read_only(store, url, deadline) {
            Ok(client) => client,
            Err(failed) => {
                findings.push(finding(
                    "database",
                    Verdict::Blocked,
                    format!("the {store}'s database does not answer: {failed}"),
                ));
                continue;
            }
        };
        if !seen_urls.contains(&url.as_str()) {
            seen_urls.push(url);
            findings.push(logins_at(url, inputs));
            match client.query_one("SELECT pg_database_size(current_database())", &[]) {
                Ok(row) => findings.push(judge_disk(
                    row.get::<_, i64>(0).max(0) as u64,
                    inputs.volume,
                    inputs.filesystem,
                )),
                Err(failed) => findings.push(finding(
                    "database_disk",
                    Verdict::NotChecked,
                    failed.to_string(),
                )),
            }
            match (
                setting_bytes(&mut client, "shared_buffers"),
                setting_bytes(&mut client, "work_mem"),
                setting_bytes(&mut client, "max_connections"),
                setting_bytes(&mut client, "max_locks_per_transaction"),
            ) {
                (Some(shared), Some(work), Some(max), Some(locks)) => {
                    findings.push(judge_memory(
                        shared,
                        work,
                        inputs.max_connections.unwrap_or(max),
                        inputs.max_locks.unwrap_or(locks),
                        inputs.memory_limit,
                    ));
                    if let Ok(row) = client.query_one("SELECT count(*) FROM pg_stat_activity", &[])
                    {
                        findings.push(judge_connections(row.get::<_, i64>(0).max(0) as u64, max));
                    }
                }
                _ => findings.push(finding(
                    "database_memory",
                    Verdict::NotChecked,
                    "the database's memory settings could not be read",
                )),
            }
        }
        if *store == "lake" {
            let brought = url.parse().is_ok_and(|at| inputs.brings(&at));
            let given = match brought {
                true => (inputs.max_connections, inputs.max_locks),
                false => (None, None),
            };
            findings.push(lake_months_at(&mut client, given));
            findings.extend(lakes_not_counted(inputs.lakes_not_read));
        }
        if let Some((table, migrations)) = migrations_of(store) {
            match applied(&mut client, table) {
                Ok(at) => {
                    let latest = migrations.last().map(|m| m.0).unwrap_or(0);
                    let pending: Vec<(i64, &str, &str)> = migrations
                        .iter()
                        .filter(|(v, ..)| at.is_none_or(|at| *v > at))
                        .copied()
                        .collect();
                    findings.push(judge_schema(
                        store,
                        at,
                        latest,
                        &pending.iter().map(|(v, n, _)| (*v, *n)).collect::<Vec<_>>(),
                    ));
                    // A store with no schema yet migrates from nothing: no
                    // rollback reads it.
                    if at.is_some() {
                        pending_all.extend(
                            pending
                                .into_iter()
                                .map(|(v, n, sql)| (store.to_string(), v, n, sql)),
                        );
                    }
                }
                Err(failed) => findings.push(finding(
                    "schema",
                    Verdict::NotChecked,
                    format!("{store}: {failed}"),
                )),
            }
        }
        if let Some(table) = once_a_database(store) {
            match client.query(
                "SELECT DISTINCT n.nspname::text FROM pg_class c
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE c.relname = $1 AND c.relkind IN ('r', 'p')
                    AND n.nspname <> current_schema()
                  ORDER BY 1",
                &[&table],
            ) {
                Ok(rows) => {
                    let others: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
                    findings.push(judge_store_schemas(store, &others));
                }
                Err(failed) => findings.push(finding(
                    "store_schemas",
                    Verdict::NotChecked,
                    format!("{store}: {}", with_causes(&failed)),
                )),
            }
        }
        if *store == "instrument store" && table_exists(&mut client, "instrument_template") {
            match client.query(
                "SELECT template_id, template_version, record FROM instrument_template",
                &[],
            ) {
                Ok(rows) => {
                    let stored: Vec<(String, String, Vec<u8>)> = rows
                        .iter()
                        .map(|r| (r.get(0), r.get(1), r.get(2)))
                        .collect();
                    findings.push(judge_templates(&stored));
                }
                Err(failed) => findings.push(finding(
                    "stored_records",
                    Verdict::NotChecked,
                    failed.to_string(),
                )),
            }
        }
        if *store == "configuration store" {
            // Read as this release reads it: a store whose schema this
            // release migrates first may not be readable yet.
            match meridian_config::PostgresStore::connect(url, 1)
                .and_then(|store| meridian_config::store::Store::snapshot(&store))
            {
                Ok(snapshot) => {
                    let launched: Vec<String> = snapshot
                        .catalogue
                        .launches
                        .iter()
                        .filter(|l| {
                            l.state == meridian_domain::v1::PluginLaunchState::Launched as i32
                        })
                        .map(|l| l.instance_id.clone())
                        .collect();
                    findings.push(judge_plugins(&launched, inputs.sidecars.as_ref()));
                    let records = meridian_config::access_records_of(snapshot, inputs.now_ns);
                    findings.push(judge_answer(
                        "the dashboard's access records",
                        records.encoded_len() as u64,
                        inputs.max_payload,
                    ));
                }
                Err(failed) => {
                    findings.push(finding(
                        "bus_answers",
                        Verdict::NotChecked,
                        format!("the configuration store is read after this release's migration: {failed}"),
                    ));
                }
            }
        }
    }
    findings.push(judge_additive(&pending_all));
    let newest = inputs.backups.as_deref().and_then(newest_backup);
    findings.push(judge_backups(
        newest,
        inputs.backup_configured,
        inputs.backups.is_some(),
        inputs.now_ns,
    ));
    findings
}

/// The newest `.meridian-backup` file's time, in a directory listing.
fn newest_backup(dir: &str) -> Option<i64> {
    std::fs::read_dir(Path::new(dir))
        .ok()?
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .ends_with(".meridian-backup")
        })
        .filter_map(|entry| entry.metadata().ok()?.modified().ok())
        .filter_map(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|since| since.as_nanos() as i64)
        .max()
}

#[cfg(test)]
mod tests;
