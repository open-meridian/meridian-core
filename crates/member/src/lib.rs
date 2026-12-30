//! What every component of a deployment needs, and none should write twice.
//!
//! The runtime was one process holding the street store, the instrument store and a sidecar.
//! Decision 010 gave them a bus that crosses a process boundary, and
//! `design/split-the-runtime-into-services` ruled that they are separate
//! processes upgraded on their own schedules. This is what they share: the
//! bus they connect to, the key they present, and the
//! environment they read.
//!
//! Each binary has a crate of its own, and each is small enough to read in one
//! sitting, which is the point of them being separate.

pub mod before_the_record;
pub mod broker;
pub mod floor;
pub mod launched;
pub mod lease;
pub mod member;
pub mod owner_map;
pub mod probe;
pub mod provision;
pub mod reach;
pub mod record;
pub mod resilience;
pub mod scrub;
pub mod shards;
pub mod starting;
pub mod waited;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use meridian_bus::{Backend, Bus, MemoryBackend, NatsBackend};
use meridian_clock::{Clock, SystemClock};

/// The release this binary is, as every component reports it (W5.19, W5.20).
///
/// Built in, never read at run time. The publish workflow passes the version
/// as the image's `MERIDIAN_VERSION` build argument -- the chart version it
/// publishes beside the image, and the commit, `0.1.57+1a2b3c4` -- and the
/// compiler keeps it. It was an environment variable, which the chart never
/// set, so every component said its crate version, `0.1.0`, whatever release
/// it ran; and a value a chart or a pod spec can set is one that can disagree
/// with the binary it describes (plans/a-plugin-moves-with-its-deployment).
///
/// A build nobody gave a version -- `cargo build`, `docker compose build` --
/// says so: its crate version, marked `-dev`.
pub const VERSION: &str = match option_env!("MERIDIAN_VERSION") {
    Some(version) if !version.is_empty() => version,
    _ => concat!(env!("CARGO_PKG_VERSION"), "-dev"),
};

/// Answer `--version` with [`VERSION`] and exit, before anything starts.
///
/// First in every binary's `main`, so what an image runs can be asked of the
/// image itself: the image build asks each binary, and refuses one that says
/// anything other than the version it was built as.
pub fn answer_version() {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("{VERSION}");
        std::process::exit(0);
    }
}

/// A process's telemetry, as [`start_telemetry`] started it: stopped as the
/// process ends ([`Observed::stop`]), so what is pending is pushed.
pub struct Observed(Option<&'static meridian_telemetry::Telemetry>);

/// This process's log lines and telemetry
/// (spec/a-deployment-is-observable-by-open-standards), started first in its
/// binary's `main` in place of the plain log subscriber. `binary` is its
/// `service.name`.
///
/// With nothing set -- no `MERIDIAN_METRICS_PORT`, no
/// `OTEL_EXPORTER_OTLP_ENDPOINT`, no `MERIDIAN_LOG_FORMAT=json` -- its log
/// lines are the text they were, and nothing else starts: no instrument, no
/// socket, no exporter. Where the deployment's admin set any, its metrics --
/// the requests it answers, by the bus ([`meridian_bus`]), and its memory as
/// its budget accounts for it -- are kept, pushed by OTLP where an endpoint
/// is set, and served on `/metrics` once it serves ([`serve_metrics`]); and
/// its log lines pass the redaction step, as JSON where asked. A setting
/// that is malformed stops the process, saying which.
pub fn start_telemetry(binary: &str) -> Observed {
    use tracing_subscriber::layer::SubscriberExt as _;
    use tracing_subscriber::util::SubscriberInitExt as _;
    let filter =
        || tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let plain = || tracing_subscriber::fmt().with_env_filter(filter()).init();
    let settings = match meridian_telemetry::Settings::from_env() {
        Ok(settings) => settings,
        Err(why) => {
            plain();
            tracing::error!("{why}");
            std::process::exit(1);
        }
    };
    if settings == meridian_telemetry::Settings::default() {
        plain();
        return Observed(None);
    }
    let started = match meridian_telemetry::Telemetry::start(settings, binary, VERSION) {
        Ok(started) => started,
        Err(why) => {
            plain();
            tracing::error!("{why}");
            std::process::exit(1);
        }
    };
    let telemetry = meridian_telemetry::install(started)
        .unwrap_or_else(|_| unreachable!("installed once, here, first in main"));
    telemetry.observe_memory(|| {
        let held = meridian_budget::process().accounting();
        meridian_telemetry::Memory {
            usage: held.resident,
            limit: held.limit,
            peak: held.resident.map(|_| held.peak_resident),
            budget_limit: held.working,
            budget_usage: Some(held.reserved),
            budget_peak: Some(held.peak_reserved),
            budget_reservations: Some(held.granted),
        }
    });
    tracing_subscriber::registry()
        .with(filter())
        .with(telemetry.log_layer(clock()))
        .init();
    Observed(Some(telemetry))
}

impl Observed {
    /// Push what is pending and stop, as the process ends.
    pub fn stop(&self) {
        if let Some(telemetry) = self.0 {
            if let Err(failed) = telemetry.shutdown() {
                tracing::warn!("{failed}");
            }
        }
    }
}

/// Serve `/metrics` on the port the deployment's admin set
/// (`MERIDIAN_METRICS_PORT`), from where a long-running component starts to
/// serve; nothing, and no socket, where none is set. Its own thread and
/// runtime, so it neither waits on the component's work nor holds it up. A
/// port it cannot take is said, and the component serves on without it.
pub fn serve_metrics() {
    let Some(telemetry) = meridian_telemetry::installed() else {
        return;
    };
    let Some(port) = telemetry.settings().metrics_port else {
        return;
    };
    let serving = std::thread::Builder::new()
        .name("metrics".into())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(failed) => {
                    tracing::error!(port, "/metrics is not served: {failed}");
                    return;
                }
            };
            runtime.block_on(async {
                match meridian_telemetry::listen(telemetry).await {
                    Ok(Some(listening)) => {
                        tracing::info!(address = %listening.address, "serving /metrics");
                        std::future::pending::<()>().await;
                    }
                    Ok(None) => {}
                    Err(failed) => tracing::error!(port, "/metrics is not served: {failed}"),
                }
            });
        });
    if let Err(failed) = serving {
        tracing::error!(port, "/metrics is not served: {failed}");
    }
}

/// How long a component waits on the platform before giving up on one attempt.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a component tells the platform what it is running. W5.19.
///
/// Often enough that a page is not stale after a deploy, rare enough that a
/// thousand deployments are not a load.
pub const REPORT_EVERY: Duration = Duration::from_secs(300);

/// How often a component says the same thing on the bus, for the instrument store to
/// carry. W5.20.
///
/// Much more often, because this one is a few dozen bytes inside a cluster and
/// because the instrument store learns what is running only by hearing it. At the
/// outward interval, a reporter that restarted under-reported the deployment
/// for up to five minutes, and the page said a component had gone when it had
/// not. Found by restarting one.
pub const REPORT_INWARD_EVERY: Duration = Duration::from_secs(20);

/// How long after starting a component reports again.
///
/// The first report leaves immediately, so a deployment appears as soon as it
/// is up, and carries only this component: nothing has been heard from the
/// others yet, and at-most-once delivery means what they said before this
/// process subscribed is gone. Long enough that they have said it again.
pub const REPORT_AGAIN_AFTER: Duration = Duration::from_secs(45);

/// How often a component waiting for something it needs looks again.
pub const WAIT_AGAIN_AFTER: Duration = Duration::from_secs(2);

/// How often a waiting component says, again, what it is waiting for: often
/// enough that somebody reading the log during an upgrade sees it, rarely
/// enough that a minute's migration is not a page of the same line.
pub const WAIT_SAY_EVERY: Duration = Duration::from_secs(20);

/// The pause between two tries of a wait in place ([`waited`]).
pub(crate) async fn again_after() {
    tokio::time::sleep(WAIT_AGAIN_AFTER).await;
}

/// Why something a component needs is not there to be used.
#[derive(Debug)]
pub enum Wait {
    /// Not yet, and time fixes it: a database not answering, a schema the
    /// migration Job has not reached, a broker still starting. An upgrade
    /// starts every component beside the Job that migrates for it, so each
    /// meets this on every release (task kernel/upgrading-a-deployment-in-place).
    NotYet(String),
    /// Never, by waiting: a schema newer than this binary understands, which
    /// only another release fixes. Refused, with the sentence that says so.
    Refused(String),
}

/// A component waiting, and saying so.
struct Waiting<'a> {
    what: &'a str,
    since: std::time::Instant,
    said: Option<std::time::Instant>,
}

impl<'a> Waiting<'a> {
    fn new(what: &'a str) -> Self {
        Self {
            what,
            since: std::time::Instant::now(),
            said: None,
        }
    }

    /// Said at once and then every [`WAIT_SAY_EVERY`], so the first line is
    /// the one that explains a pod that is running and not ready.
    fn not_yet(&mut self, why: &str) {
        let now = std::time::Instant::now();
        if self
            .said
            .is_none_or(|said| now.duration_since(said) >= WAIT_SAY_EVERY)
        {
            tracing::info!(
                waited_s = self.since.elapsed().as_secs(),
                "waiting for {}: {why}",
                self.what
            );
            self.said = Some(now);
        }
    }

    fn over(&self) {
        if self.said.is_some() {
            tracing::info!(
                waited_s = self.since.elapsed().as_secs(),
                "{} is there; no longer waiting",
                self.what
            );
        }
    }
}

/// Wait, on this thread, until `attempt` succeeds, or refuses in a way time
/// does not fix.
///
/// For what a component needs before its runtime starts: a store's database
/// and schema, which the blocking Postgres client reaches, and which must be
/// reached outside the runtime for the reason [`on_runtime`] gives.
///
/// Waiting rather than exiting is the point. A component that exits because
/// its migration has not finished is restarted by Kubernetes after a
/// back-off, and the upgrade that started it reads as a restart; one that
/// waits, not ready, is what a rollout waits for (task
/// kernel/upgrading-a-deployment-in-place, faults 3 and 4).
pub fn wait_until<T>(what: &str, attempt: impl FnMut() -> Result<T, Wait>) -> Result<T, String> {
    wait_within(what, None, WAIT_AGAIN_AFTER, attempt)
}

/// [`wait_until`], unless `told` -- to stop ([`stopping`]) -- says so
/// first: none then. For a wait inside the runtime, off its threads.
pub fn wait_until_unless<T>(
    what: &str,
    told: &tokio::sync::watch::Receiver<bool>,
    attempt: impl FnMut() -> Result<T, Wait>,
) -> Result<Option<T>, String> {
    wait_within_unless(what, None, WAIT_AGAIN_AFTER, Some(told), attempt)
}

/// [`wait_until`], giving up once `at_most` has passed, when there is a
/// limit. Waiting and looking again are parameters so the tests below need
/// not sleep for real.
fn wait_within<T>(
    what: &str,
    at_most: Option<Duration>,
    every: Duration,
    attempt: impl FnMut() -> Result<T, Wait>,
) -> Result<T, String> {
    wait_within_unless(what, at_most, every, None, attempt)?
        .ok_or_else(|| format!("stopped waiting for {what}, told by nobody"))
}

/// How soon a wait that hears a stop ([`wait_within_unless`]) hears it.
const HEARS_A_STOP_WITHIN: Duration = Duration::from_millis(100);

/// [`wait_within`], unless `told` -- to stop ([`stopping`]) -- says so
/// first: none then, said once. For a wait inside the runtime, after the
/// process listens for its signals: a stop is heard here, within
/// [`HEARS_A_STOP_WITHIN`], or nowhere until Kubernetes kills the pod
/// (review-245-r6 F1).
fn wait_within_unless<T>(
    what: &str,
    at_most: Option<Duration>,
    every: Duration,
    told: Option<&tokio::sync::watch::Receiver<bool>>,
    mut attempt: impl FnMut() -> Result<T, Wait>,
) -> Result<Option<T>, String> {
    let stop = || told.is_some_and(|told| *told.borrow());
    let mut waiting = Waiting::new(what);
    loop {
        if stop() {
            tracing::info!("told to stop while waiting for {what}: no longer waiting");
            return Ok(None);
        }
        match attempt() {
            Ok(done) => {
                waiting.over();
                return Ok(Some(done));
            }
            Err(Wait::Refused(why)) => return Err(why),
            Err(Wait::NotYet(why)) => {
                if at_most.is_some_and(|limit| waiting.since.elapsed() >= limit) {
                    return Err(format!(
                        "gave up waiting for {what} after {}s: {why}",
                        waiting.since.elapsed().as_secs()
                    ));
                }
                waiting.not_yet(&why);
            }
        }
        // In one piece where nothing can tell it to stop.
        let mut left = every;
        while !left.is_zero() && !stop() {
            let nap = match told {
                Some(_) => left.min(HEARS_A_STOP_WITHIN),
                None => left,
            };
            std::thread::sleep(nap);
            left -= nap;
        }
    }
}

/// How long a migration waits for its database to answer before it fails.
///
/// Long enough for a database restarting beside the migration Job to come
/// back, which is what an upgrade that changes the database's pod does; short
/// enough that a database that is not coming back fails the release within
/// minutes rather than never.
pub const MIGRATION_WAITS_AT_MOST: Duration = Duration::from_secs(300);

// A migration waits for its schema lock no longer than this
// (meridian_changes::take_schema_lock; review c5w3 L-c), and applied again,
// no longer than what is left of it (migrate_once_connected; review c5s, L3).
const _: () = assert!(
    MIGRATION_WAITS_AT_MOST.as_secs() == meridian_changes::SCHEMA_LOCK_WAITS_AT_MOST.as_secs()
);

/// A store's schema applied: once its database answers, and then once.
///
/// The migration Job starts beside everything else an upgrade changes, and on
/// 2026-09-29 that included the database the chart brings, restarting under
/// it: the migration raced the restart with a single attempt and lost, the Job
/// failed, and every component waited for a schema that never came (CI run
/// 36631603926). So the connection is waited for, as a component waits for
/// its own, for at most [`MIGRATION_WAITS_AT_MOST`].
///
/// Only the connection. A migration that fails once it is connected fails
/// at once: the Job runs with no retries so that a failed migration stops the
/// release rather than being tried again into it, and waiting on one would
/// undo that. A migration whose connection its database cut, restarting or
/// handing its primary on, did not fail: it is waited for and applied again
/// within the same bound (ruled 2026-11-18; c5w2's ha run, a writer-group
/// count changed). `migrate` is given how long it may wait for its schema
/// lock: what is left of the bound (review c5s, L3).
///
/// And, on the database the chart brings, the server this release starts:
/// one allowing the connections the release gives it ([`BROUGHT_DATABASE`]),
/// at the `max_locks_per_transaction` it gives it: the backfills lock every
/// month of the lake at once, and on the server before a raise of that alone
/// they were refused for want of room, which nothing here tries again.
/// An upgrade that moves that database between profiles replaces its
/// primary after it has let its standbys go, and a migration that reached
/// the one being replaced was cut there: on the move from ha back to
/// tolerant, its grant waited on a synchronous standby that had gone and
/// ended with the primary (step 3b part 6). The server that replaces it
/// starts on the count its data was last run with, and restarts once on
/// the lower one (files/database.sh): the two settings tell them apart.
pub fn migrate_once_it_answers<S>(
    what: &str,
    url: &str,
    connect: impl Fn(&str) -> Result<S, String>,
    migrate: impl FnMut(S, Duration) -> Result<(), String>,
) -> Result<(), String> {
    let brought = brought_database();
    migrate_once_connected(
        what,
        migration_began(),
        MIGRATION_WAITS_AT_MOST,
        WAIT_AGAIN_AFTER,
        || {
            database_as_released(url, brought.as_ref())?;
            connect(url).map_err(Wait::NotYet)
        },
        migrate,
    )
}

/// The database the chart brings, where it runs, and the connections this
/// release gives it, as the chart sets them on the migration: its Service's
/// name, `=`, the count (`<release>-meridian-runtime-database=82`).
pub const BROUGHT_DATABASE: &str = "MERIDIAN_BROUGHT_DATABASE";

/// The `max_locks_per_transaction` this release gives it, set beside
/// [`BROUGHT_DATABASE`].
pub const BROUGHT_DATABASE_MAX_LOCKS: &str = "MERIDIAN_BROUGHT_DATABASE_MAX_LOCKS";

/// The database the chart brings, as this release runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Brought {
    /// Its Service's name.
    name: String,
    connections: u32,
    /// Its `max_locks_per_transaction`: none where the chart said none.
    max_locks: Option<u32>,
}

impl Brought {
    /// What the two variables say, `None` where they name no database.
    fn said(database: &str, max_locks: Option<&str>) -> Option<Self> {
        let (name, connections) = database.trim().split_once('=')?;
        Some(Self {
            name: name.to_string(),
            connections: connections.parse().ok()?,
            max_locks: max_locks.and_then(|said| said.trim().parse().ok()),
        })
        .filter(|brought| !brought.name.is_empty())
    }
}

/// [`BROUGHT_DATABASE`] and [`BROUGHT_DATABASE_MAX_LOCKS`], read.
pub fn brought_database() -> Option<Brought> {
    let max_locks = std::env::var(BROUGHT_DATABASE_MAX_LOCKS).ok();
    Brought::said(&std::env::var(BROUGHT_DATABASE).ok()?, max_locks.as_deref())
}

/// Whether `host` is the brought database's Service, `name`, by any of the
/// names the cluster gives it (`name`, `name.<namespace>`, ... `.svc.cluster.local`).
fn is_brought(host: &str, name: &str) -> bool {
    host == name
        || host
            .strip_prefix(name)
            .is_some_and(|rest| rest.starts_with('.'))
}

/// Whether the server reached allows what this release gives it: `Ok` where
/// the URL is not the brought database's or its settings are this release's
/// (`allows`: its `max_connections` and its `max_locks_per_transaction`),
/// and why it is waited for where they are not. A lock setting past this
/// release's is enough: a larger table holds all a migration locks, and a
/// primary keeps it while a standby is still to restart on the lower one.
fn as_released(
    hosts: &[String],
    brought: Option<&Brought>,
    allows: Option<(i64, i64)>,
) -> Result<(), String> {
    let Some(brought) = brought else {
        return Ok(());
    };
    if !hosts.iter().any(|host| is_brought(host, &brought.name)) {
        return Ok(());
    }
    let given = (
        i64::from(brought.connections),
        brought.max_locks.map(i64::from),
    );
    let says = |(connections, max_locks): (i64, i64)| match given.1 {
        Some(_) => format!("{connections} connections at max_locks_per_transaction {max_locks}"),
        None => format!("{connections} connections"),
    };
    match allows {
        Some((connections, max_locks))
            if connections == given.0 && given.1.is_none_or(|given| max_locks >= given) =>
        {
            Ok(())
        }
        allowed => Err(format!(
            "the database allows {} and this release gives it {}: the server this release \
             starts has not taken over yet",
            allowed.map_or("an unknown number of connections".into(), says),
            says((given.0, given.1.unwrap_or_default())),
        )),
    }
}

/// A migration is applied on a primary, never a server in recovery: waited
/// for where the server reached is one (contract v30, stage D).
///
/// An upgrade moving the brought database under Patroni back to ha hands its
/// leadership to another member while member 0 restarts as a replica, and
/// the database's Service can still name member 0 for a moment: PR CI
/// 43058388339's e2e-cluster-reconfigure, the second move to ha, reached it
/// with the release's own connection count and failed "cannot execute
/// CREATE TABLE in a read-only transaction" (the Service named member 1,
/// the primary, a few seconds later). Stage C2's intermittent of the same
/// step, its pods' logs gone, is this one's likeliest cause.
fn a_primary(in_recovery: bool) -> Result<(), Wait> {
    if in_recovery {
        Err(Wait::NotYet(
            "the server reached is in recovery, a standby, not the primary a migration is \
             applied on"
                .into(),
        ))
    } else {
        Ok(())
    }
}

/// [`database_answers`], and on the database the chart brings, the server
/// this release starts ([`as_released`]): one connection, made and closed.
fn database_as_released(url: &str, brought: Option<&Brought>) -> Result<(), Wait> {
    as_released_or(url, brought, Wait::NotYet)
}

/// [`database_as_released`] for a migrate's seed, which is made last: the
/// logins its URLs name were made before this release's schema was, so one
/// the server refuses, for its name or its password (SQLSTATE 28000,
/// 28P01), is the server's answer, said at once. Waited for, a wrong
/// password spent what was left of the migration's bound first. Said with
/// `named`, the database that refused: a seed's wait covers its store's
/// and the record's, and one role may serve both.
fn seeds_database_as_released(
    named: &str,
    url: &str,
    brought: Option<&Brought>,
) -> Result<(), Wait> {
    as_released_or(url, brought, |refused| {
        Wait::Refused(format!("{named} refused the login: {refused}"))
    })
}

/// [`database_as_released`], a login the server refused answered as
/// `login_refused` says.
fn as_released_or(
    url: &str,
    brought: Option<&Brought>,
    login_refused: impl FnOnce(String) -> Wait,
) -> Result<(), Wait> {
    let attempt = attempt_at(url)?;
    let hosts = attempt.hosts();
    // Asked inside the attempt's bound, with the connection: a server that
    // connects and then answers nothing is given up on as one that never
    // connected is.
    let (in_recovery, allows) = attempt
        .asked_or_refused(async |client| {
            let in_recovery: bool = client
                .query_one("select pg_is_in_recovery()", &[])
                .await
                .map_err(|failed| reach::with_causes(&failed))?
                .get(0);
            if in_recovery || as_released(&hosts, brought, None).is_ok() {
                return Ok((in_recovery, None));
            }
            let allows = client
                .query_one(
                    "select current_setting('max_connections')::bigint,
                            current_setting('max_locks_per_transaction')::bigint",
                    &[],
                )
                .await
                .map_err(|failed| reach::with_causes(&failed))?;
            Ok((in_recovery, Some((allows.get(0), allows.get(1)))))
        })
        .map_err(|failed| match failed.login_refused {
            Some(code) => login_refused(format!("{} [sqlstate {code}]", failed.said)),
            None => Wait::NotYet(failed.said),
        })?;
    a_primary(in_recovery)?;
    match allows {
        None => Ok(()),
        allows => as_released(&hosts, brought, allows).map_err(Wait::NotYet),
    }
}

fn migrate_once_connected<S>(
    what: &str,
    since: std::time::Instant,
    at_most: Duration,
    every: Duration,
    mut connect: impl FnMut() -> Result<S, Wait>,
    mut migrate: impl FnMut(S, Duration) -> Result<(), String>,
) -> Result<(), String> {
    let started = since;
    loop {
        let left = at_most.saturating_sub(started.elapsed());
        let store = wait_within(what, Some(left), every, &mut connect)?;
        // The schema lock waited for within what is left of the bound, so
        // the two bounds nest (review c5s, L3): a session this migration's
        // last attempt left holding it is waited for no longer than that.
        let lock_waits = at_most
            .saturating_sub(started.elapsed())
            .max(Duration::from_millis(1));
        // INTERIM(v32): this Job write waits unbounded on a strict quorum with both standbys down
        // (R4's standing notice) until v32 item 2's check refuses it by name before it starts.
        match migrate(store, lock_waits) {
            Ok(()) => return Ok(()),
            // Cut off by its database restarting -- an upgrade that changes
            // the database's pod restarts it beside the migration Job (c5w2's
            // ha run, a writer-group count changed): waited for and applied
            // again once it answers, within the same bound, as a component
            // waits for its schema (ruled 2026-11-18). A migration's
            // statements commit together with its version, so one cut off
            // left nothing applied to apply twice.
            // So is one whose store opened no session, or whose database was
            // not answering at its checkout: nothing was sent.
            Err(failed)
                if (cut_off(&failed) || not_connected(&failed)) && started.elapsed() < at_most =>
            {
                tracing::warn!(
                    %failed,
                    "{what}: the migration was cut off or not connected; applied again once it \
                     answers"
                );
                std::thread::sleep(every);
            }
            Err(failed) => return Err(failed),
        }
    }
}

/// When this process began its migration: a migration Job's container
/// provisions a brought database where it has one, applies one schema and
/// then grants, and all of them wait within the one
/// [`MIGRATION_WAITS_AT_MOST`] counted from here, so the bounds nest rather
/// than add (review c5s, L3, the review of this step, and batch j2 item B:
/// set before provisioning, which had a bound of its own).
static MIGRATION_BEGAN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();

/// [`MIGRATION_BEGAN`], set by the first step to ask for it.
pub fn migration_began() -> std::time::Instant {
    *MIGRATION_BEGAN.get_or_init(std::time::Instant::now)
}

/// A database made and its roles, as its superuser
/// ([`provision::provision_brought`]), under the container's one clock, as
/// the grant is ([`grant_once_connected`]): its superuser's server waited
/// for until it answers as a primary, and an attempt that could not
/// connect, was cut off, or whose own connection was not made, made again
/// once it answers, within what is left of `at_most` since `since`.
/// Anything else fails at once.
pub(crate) fn provision_once_connected(
    what: &str,
    since: std::time::Instant,
    at_most: Duration,
    every: Duration,
    mut answers: impl FnMut() -> Result<(), Wait>,
    mut provision: impl FnMut() -> Result<(), String>,
) -> Result<(), String> {
    loop {
        let left = at_most.saturating_sub(since.elapsed());
        wait_within(what, Some(left), every, &mut answers)?;
        match provision() {
            Ok(()) => return Ok(()),
            Err(failed)
                if (failed.contains("could not connect")
                    || cut_off(&failed)
                    || not_connected(&failed))
                    && since.elapsed() < at_most =>
            {
                tracing::warn!(
                    %failed,
                    "{what}: provisioning was cut off or not connected; made again once it \
                     answers"
                );
                std::thread::sleep(every);
            }
            Err(failed) => return Err(failed),
        }
    }
}

/// What a migration Job's container does once its schema is applied -- the
/// serving role's grants, and on the conductor the components' logins on
/// the brought database -- under the wait the migration itself has
/// ([`migrate_once_it_answers`]): cut off by its database restarting or
/// handing its primary on, or its own connection not made while it does,
/// waited for and done again once it answers, within what is left of the
/// migration's own [`MIGRATION_WAITS_AT_MOST`]: one bound for the
/// container, never a second. Each is idempotent, a grant made again and a
/// login kept. Anything else it fails of -- a login refused, a privilege
/// denied -- fails at once, as before.
///
/// PR CI 48308985003's ha upgrade run: the second upgrade's roll stopped the
/// database's primary as the conductor's container made the components'
/// logins, a second after its schema was applied; that step had one attempt
/// ("meridian_lake could not be made: connection closed"), and the Job, with
/// no retries, failed a release whose every member then settled.
pub fn grant_once_it_answers(
    what: &str,
    url: &str,
    grant: impl FnMut() -> Result<(), String>,
) -> Result<(), String> {
    let brought = brought_database();
    grant_once_connected(
        what,
        migration_began(),
        MIGRATION_WAITS_AT_MOST,
        WAIT_AGAIN_AFTER,
        || database_as_released(url, brought.as_ref()),
        grant,
    )
}

fn grant_once_connected(
    what: &str,
    since: std::time::Instant,
    at_most: Duration,
    every: Duration,
    answers: impl FnMut() -> Result<(), Wait>,
    grant: impl FnMut() -> Result<(), String>,
) -> Result<(), String> {
    again_once_connected(what, "the grant", since, at_most, every, answers, grant)
}

/// `step`, `doing` in words, once `answers` says its database answers; cut
/// off or its own connection not made ([`cut_off`], [`not_connected`]),
/// waited for and made again, within what is left of `at_most` since
/// `since`. Anything else it fails of fails at once.
fn again_once_connected<T>(
    what: &str,
    doing: &str,
    since: std::time::Instant,
    at_most: Duration,
    every: Duration,
    mut answers: impl FnMut() -> Result<(), Wait>,
    mut step: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    loop {
        let left = at_most.saturating_sub(since.elapsed());
        wait_within(what, Some(left), every, &mut answers)?;
        match step() {
            Ok(done) => return Ok(done),
            Err(failed)
                if (cut_off(&failed) || not_connected(&failed)) && since.elapsed() < at_most =>
            {
                tracing::warn!(
                    %failed,
                    "{what}: {doing} was cut off by its database restarting; made again once \
                     it answers"
                );
                std::thread::sleep(every);
            }
            Err(failed) => return Err(failed),
        }
    }
}

/// What a store's migrate container does last -- its seats, items and
/// accounts seeded in the ownership record, its heads read for the seed and
/// stamped after it ([`record`]) -- under the wait the migration and its
/// grant have ([`grant_once_it_answers`]): each database at `urls`, named, waited
/// for until it answers as a primary, and a seed cut off by its database
/// restarting or handing its primary on, or whose own connection was not
/// made while it does, made again once they answer, within what is left of
/// the migration's own [`MIGRATION_WAITS_AT_MOST`]: one bound for the
/// container. The seed takes the greatest again on every run and keeps
/// what the record holds, so one made twice leaves what one made once
/// does. Anything else it fails of -- a seed the record refuses, a login
/// holding no seat -- fails at once, and so does its wait on a login the
/// server refuses ([`seeds_database_as_released`]).
///
/// PR CI 51298530781's ha upgrade run: the second upgrade's roll stopped the
/// database's primary as the conductor's container opened its seed's
/// session, under a second after its grant. That connect had one attempt
/// ("the connect to the record: db error"), and the Job, with no retries,
/// failed a release whose members then waited on it.
pub fn seed_once_it_answers<T>(
    what: &str,
    urls: &[(&str, &str)],
    seed: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let brought = brought_database();
    seed_once_connected(
        what,
        urls,
        brought.as_ref(),
        migration_began(),
        MIGRATION_WAITS_AT_MOST,
        WAIT_AGAIN_AFTER,
        seed,
    )
}

fn seed_once_connected<T>(
    what: &str,
    urls: &[(&str, &str)],
    brought: Option<&Brought>,
    since: std::time::Instant,
    at_most: Duration,
    every: Duration,
    seed: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    again_once_connected(
        what,
        "the ownership record's seed",
        since,
        at_most,
        every,
        || {
            urls.iter()
                .try_for_each(|(named, url)| seeds_database_as_released(named, url, brought))
        },
        seed,
    )
}

/// Whether a grant's failure is its own connection not made -- refused,
/// given up on within its bound, reaching a server still starting, or its
/// TLS handshake cut by the peer ([`handshake_cut`]) --
/// which a database restarting beside it does between the wait's answer and
/// the grant's connection, and between the conductor's grant and its
/// logins. A login the server refused is its answer, a `db error`, and is
/// not one of these.
fn not_connected(failed: &str) -> bool {
    const SAID: [&str; 5] = [
        "error connecting to server",
        "no connection within",
        "not yet accepting connections",
        // A store's pool that opened no connection within its own bound,
        // whatever each attempt met: a seed's read of its store.
        "timed out waiting for connection",
        // Refused by that pool, its database silent.
        meridian_changes::answering::NOT_ANSWERING,
    ];
    SAID.iter().any(|said| failed.contains(said)) || handshake_cut(failed)
}

/// Whether a failure is a TLS handshake its peer cut -- the connection
/// reset or closed under it, as a primary stopped while the handshake ran
/// does -- or one it never answered, given up on here or by the kernel: a
/// connection not made. A handshake the server answered
/// and the client refused, its certificate or its name, is not one: that
/// is the server's answer, and waiting changes nothing.
fn handshake_cut(failed: &str) -> bool {
    const CUT: [&str; 6] = [
        meridian_changes::answering::NO_ANSWER_IN_TIME,
        "timed out",
        "Connection reset by peer",
        "tls handshake eof",
        "unexpected end of file",
        "Broken pipe",
    ];
    failed
        .split_once("error performing TLS handshake")
        .is_some_and(|(_, cause)| CUT.iter().any(|cut| cause.contains(cut)))
}

/// Whether a migration's failure is its connection cut by its database
/// restarting or handing its primary on, not the migration failing: what
/// the Postgres client says of a closed connection, a server shutting down
/// or starting, a connection ended by its administrator, or a server that
/// is a standby now.
fn cut_off(failed: &str) -> bool {
    const SAID: [&str; 8] = [
        "connection closed",
        "error communicating with the server",
        "terminating connection due to administrator command",
        "the database system is shutting down",
        "the database system is starting up",
        "the database system is in recovery mode",
        "server closed the connection unexpectedly",
        "in a read-only transaction",
    ];
    SAID.iter().any(|said| failed.contains(said))
}

/// Whether the database at `url` answers, by one connection made and closed.
///
/// Asked before a store builds its pool, because the pool is the wrong tool
/// for the question: it spends thirty seconds failing, logging every attempt
/// as an error, and says only that it timed out. This fails in seconds and
/// says why.
pub fn database_answers(url: &str) -> Result<(), Wait> {
    attempt_at(url)?
        .asked(async |_| Ok(()))
        .map_err(Wait::NotYet)
}

/// One attempt at the database at `url` ([`reach::Attempt`]): bounded start
/// to finish, and a failure said with its cause -- the client's own words
/// are only "error connecting to server", and the cause, refused or no such
/// host, is what the waiting line is read for. A URL no attempt can be made
/// at is refused: waiting does not fix it.
fn attempt_at(url: &str) -> Result<reach::Attempt, Wait> {
    reach::Attempt::at(url).map_err(|unusable| Wait::Refused(unusable.to_string()))
}

/// A store, once its database answers and holds the schema this binary
/// expects.
///
/// `connect` builds the store's pool and `verify` reads its schema, saying
/// [`Wait::Refused`] for one newer than this binary. The pool is built once
/// and kept across attempts, so waiting for a migration is one read every
/// [`WAIT_AGAIN_AFTER`] rather than a pool made and thrown away.
pub fn wait_for_store<S>(
    what: &str,
    url: &str,
    connect: impl Fn(&str) -> Result<S, String>,
    verify: impl Fn(&S) -> Result<(), Wait>,
) -> Result<S, String> {
    let mut connected: Option<S> = None;
    wait_until(what, || {
        database_answers(url)?;
        let store = match connected.take() {
            Some(store) => store,
            None => connect(url).map_err(Wait::NotYet)?,
        };
        match verify(&store) {
            Ok(()) => Ok(store),
            Err(failed) => {
                connected = Some(store);
                Err(failed)
            }
        }
    })
}

/// Run a component's asynchronous half to its end, on a runtime of its own
/// that is stopped before this returns.
///
/// The blocking Postgres client closes a connection by running a runtime of
/// its own, and that panics on a thread already driving one. So a store
/// dropped inside the runtime -- by its last task ending, or by an early
/// return taking the async block's captures with it -- panicked on every
/// shutdown, and aborted as the pool's other connections were dropped while
/// unwinding ("panic in a destructor during cleanup"). The dashboard did that
/// on a cluster when it started before its database and broker were there
/// (task kernel/upgrading-a-deployment-in-place, fault 5).
///
/// The rule this keeps: a store is made before this is called and held by the
/// caller, the future borrows it, and the runtime is gone before the caller's
/// last reference is. Only a drop outside any runtime closes a connection.
///
/// And every task the component started with [`background`] is ended before
/// the runtime is: aborted, and awaited, so each is dropped at an await point
/// while the runtime still runs. Left to the runtime's own drop, a task in
/// the middle of its loop was polled once more as the runtime shut down --
/// the blocking task it awaited cancelled under it -- went on to its next
/// timer, and panicked ("A Tokio 1.x context was found, but it is being
/// shutdown"): the dashboard's sweep, stopped by SIGTERM during its first
/// tick (core#91's merge-queue run, 2026-11-07).
pub fn on_runtime<F>(serving: F) -> Result<(), String>
where
    F: std::future::Future<Output = Result<(), String>>,
{
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|failed| failed.to_string())?;
    served_on(runtime, serving)
}

/// [`on_runtime`]'s body, on a runtime given.
fn served_on<F>(runtime: tokio::runtime::Runtime, serving: F) -> Result<(), String>
where
    F: std::future::Future<Output = Result<(), String>>,
{
    let served = runtime.block_on(async {
        let served = serving.await;
        end_background().await;
        served
    });
    // Every task, and every store reference a task held, goes here, while the
    // caller still holds its own.
    drop(runtime);
    served
}

/// The tasks a component runs beside its serving, ended before its runtime is
/// ([`on_runtime`]).
static BACKGROUND: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>> =
    std::sync::Mutex::new(Vec::new());

/// Run `work` beside the component's serving until it ends, or until the
/// serving does: then it is aborted and awaited before the runtime stops.
/// Every loop a component starts -- its sweeps, its refreshes, its reports --
/// is started here, never with a bare `tokio::spawn`.
pub fn background<F>(work: F)
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    keep(tokio::spawn(async move {
        work.await;
    }));
}

/// `look`, a blocking read of the ownership record, made now and every five
/// seconds until the serving ends ([`again_every`]), as often as a member
/// reads its store's owners again. One that fails keeps what the last found.
pub fn look_every_few_seconds(look: impl Fn() -> Result<(), String> + Send + Sync + 'static) {
    let look = std::sync::Arc::new(look);
    if let Err(failed) = tokio::task::block_in_place(&*look) {
        tracing::warn!(%failed, "the ownership record was not read at the start");
    }
    background(again_every(
        "the ownership record's read",
        Duration::from_secs(5),
        move || {
            let look = std::sync::Arc::clone(&look);
            async move {
                tokio::task::spawn_blocking(move || look())
                    .await
                    .map_err(|failed| failed.to_string())?
            }
        },
    ));
}

/// `attempt` tried until it succeeds: a failure said, and tried again after a
/// pause that doubles from `first` to at most `most` (review-core-3c N7: a
/// start's one-off work that failed was only warned of, and never done).
/// Answers how many tries it took.
pub async fn until_it_succeeds<F, A>(
    what: &str,
    first: Duration,
    most: Duration,
    mut attempt: F,
) -> u32
where
    F: FnMut() -> A,
    A: std::future::Future<Output = Result<(), String>>,
{
    let mut pause = first;
    let mut tries = 0u32;
    loop {
        tries += 1;
        match attempt().await {
            Ok(()) => return tries,
            Err(failed) => {
                tracing::warn!(%failed, tries, retry_in_s = pause.as_secs_f64(), "{what}: tried again");
            }
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(most);
    }
}

/// The pause before work that failed is first tried again, and the most a
/// pause grows to, for a component's own work in the background
/// ([`until_it_succeeds`], [`again_every`]).
pub const TRIED_AGAIN_FIRST: Duration = Duration::from_secs(1);
pub const TRIED_AGAIN_AT_MOST: Duration = Duration::from_secs(60);

/// `attempt` asked for now and every `every` after, for as long as the
/// component runs: each ask tried until it succeeds ([`until_it_succeeds`],
/// from [`TRIED_AGAIN_FIRST`] to [`TRIED_AGAIN_AT_MOST`]), the next `every`
/// after it did (review-core-3d F1: the dashboard's removals owed, which the
/// release before goes on making after this release starts).
pub async fn again_every<F, A>(what: &str, every: Duration, mut attempt: F)
where
    F: FnMut() -> A,
    A: std::future::Future<Output = Result<(), String>>,
{
    loop {
        until_it_succeeds(what, TRIED_AGAIN_FIRST, TRIED_AGAIN_AT_MOST, &mut attempt).await;
        tokio::time::sleep(every).await;
    }
}

/// Blocking start-up work -- a store's, on a thread of its own -- tried until
/// it succeeds ([`until_it_succeeds`], from [`TRIED_AGAIN_FIRST`] to
/// [`TRIED_AGAIN_AT_MOST`]): the conductor's comparison of every group with
/// its latest record (review-core-3c N7). Answers how many tries it took.
pub async fn blocking_until_it_succeeds<W>(what: &str, work: W) -> u32
where
    W: Fn() -> Result<(), String> + Send + Sync + 'static,
{
    let work = std::sync::Arc::new(work);
    until_it_succeeds(what, TRIED_AGAIN_FIRST, TRIED_AGAIN_AT_MOST, || {
        let work = std::sync::Arc::clone(&work);
        async move {
            tokio::task::spawn_blocking(move || work())
                .await
                .map_err(|failed| failed.to_string())?
        }
    })
    .await
}

/// A task a library started, kept to be ended with the component's own.
pub fn keep(task: tokio::task::JoinHandle<()>) {
    let mut held = BACKGROUND
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    held.retain(|task| !task.is_finished());
    held.push(task);
}

/// Every background task aborted, then awaited: each dropped at an await
/// point, inside the runtime, before it is shut down.
async fn end_background() {
    let tasks = std::mem::take(
        &mut *BACKGROUND
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    );
    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        let _ = task.await;
    }
}

/// Whether this component serves, as the file its readiness probe looks for.
///
/// A component that waits for what it needs has to be seen waiting: without a
/// readiness that says otherwise, its pod counts as ready the moment it
/// starts, the rollout stops the old one, and an upgrade reports success over
/// a component still waiting for its schema. The components with no port say
/// it with a file (`MERIDIAN_READY_FILE`, which the chart sets and probes);
/// with the variable unset -- compose, a developer's shell -- this does
/// nothing.
pub struct Ready(Option<std::path::PathBuf>);

impl Ready {
    /// Not ready, whatever an earlier container in this pod said: the file
    /// is on a volume that outlives a restarted container, and a new process
    /// waiting for its schema must not inherit the old one's word.
    pub fn from_env() -> Self {
        let path = var("MERIDIAN_READY_FILE").map(std::path::PathBuf::from);
        if let Some(path) = &path {
            let _ = std::fs::remove_file(path);
        }
        Self(path)
    }

    /// Serving: said once everything this component needs is there and its
    /// handlers are registered.
    pub fn serving(&self) {
        let Some(path) = &self.0 else {
            member::set_serving(true);
            return;
        };
        match std::fs::write(path, b"serving\n") {
            Ok(()) => {
                tracing::debug!(path = %path.display(), "marked ready");
                // And its member's state beside it (step 3b).
                mark_ready(true);
            }
            Err(failed) => tracing::warn!(
                path = %path.display(),
                %failed,
                "this component serves and could not say so; its readiness probe will fail"
            ),
        }
    }
}

impl Ready {
    /// [`Ready::serving`], said only once `bus` holds every handler this
    /// component has served and every subscription it has made
    /// ([`meridian_bus::Bus::subscribed`]; step 3d, stage T). A broker's
    /// subscriptions are made after `serve` returns: said before the broker
    /// held them, a pod was ready, its rollout stopped the member that did
    /// serve, and its topics were served by nobody. A bus that cannot say
    /// so yet is asked again every second, the pod not ready meanwhile.
    pub async fn serving_on(&self, bus: &Bus) {
        let mut waiting = false;
        while let Err(failed) = bus.subscribed().await {
            if !waiting {
                tracing::warn!(
                    %failed,
                    "not ready yet: the bus does not hold this component's subscriptions"
                );
                waiting = true;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        self.serving();
    }

    /// [`Ready::serving_on`], unless this process is told to stop first
    /// (`told`, from [`stopping`]): false then, nothing said. A writer that
    /// holds its lease waits here for as long as the broker does not hold
    /// its subscriptions -- a broker rolling in the same upgrade -- and,
    /// told to stop meanwhile, goes on to give its lease up rather than be
    /// ended where it stands (stage T's review, finding 6).
    pub async fn serving_on_unless(
        &self,
        bus: &Bus,
        told: &mut tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        tokio::select! {
            biased;
            _ = told.wait_for(|told| *told) => false,
            () = self.serving_on(bus) => true,
        }
    }
}

impl Drop for Ready {
    /// Stopping is no longer serving.
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Say whether this member serves, by its readiness file, from anywhere in
/// the process: a standby is ready while it could take its Lease, a reader
/// while its lag is under its bound, and a member stepping down is not. Nothing where the variable is
/// unset. Beside it, `member.json` says the member's mode, lag and
/// partitions, which `meridian status` reads in the pod (the probe shape).
pub fn mark_ready(serving: bool) {
    // Said in the process too, whether or not a file says it: what the
    // member says of itself in its store's members (stage T).
    member::set_serving(serving);
    let Some(path) = var("MERIDIAN_READY_FILE").map(std::path::PathBuf::from) else {
        return;
    };
    if serving {
        let _ = std::fs::write(&path, b"serving\n");
    } else {
        let _ = std::fs::remove_file(&path);
    }
    if let Some(dir) = path.parent() {
        let said = member::said();
        let member = serde_json::json!({
            "member": member::member_name(),
            "mode": said.mode(),
            "zone": member::zone(),
            "lag_ms": said.lag_ms(),
            "partitions": said.partitions(),
            "ready": serving,
        });
        let _ = std::fs::write(dir.join("member.json"), member.to_string());
    }
}

/// The bus this component talks on.
///
/// A broker when one is configured, and in-process when none is. Both are
/// real: a developer running one binary needs no broker, and a deployment with
/// separate components cannot work without one. What decides it is a single
/// setting rather than a build flag, so the same image does both.
///
/// A broker that does not answer yet is waited for, and never a reason to
/// exit: in an upgrade the broker restarts beside everything that connects to
/// it, and a component that exited on it was restarted once per release.
pub async fn bus_from_env(instance_id: &str) -> Result<Arc<Bus>, String> {
    // Every component's working memory is budgeted before it answers
    // anything (stage M; the resilience spec's section 10a): one installed
    // by its binary with its hot layer's and held answers' bounds, or else
    // installed here with none held. A process with no limit known runs
    // unbounded, as before.
    if meridian_budget::installed().is_none() {
        let component = instance_id.split('-').next().unwrap_or(instance_id);
        install_budget(component, 0)?;
    }
    bus_from_env_budgeted(instance_id, false).await
}

/// [`bus_from_env`], for a data plugin's sidecar in `ha` (the resilience
/// spec's section 4): its lake writes routed to the lake's write-ahead
/// stream, everything else to the broker as before. Where the chart does not
/// say the deployment writes ahead (`MERIDIAN_LAKE_WRITE_AHEAD`), or there
/// is no broker, the same bus as [`bus_from_env`].
pub async fn bus_from_env_writing_ahead(instance_id: &str) -> Result<Arc<Bus>, String> {
    if meridian_budget::installed().is_none() {
        let component = instance_id.split('-').next().unwrap_or(instance_id);
        install_budget(component, 0)?;
    }
    let on = var("MERIDIAN_LAKE_WRITE_AHEAD").as_deref() == Some("jetstream");
    bus_from_env_budgeted(instance_id, on).await
}

/// This serving component's own database login and its sessions' bounds
/// (the resilience spec's section 10a): `meridian_<component>` in the
/// serving role's place, `statement_timeout` 5 s, and `work_mem` from its
/// working budget (meridian_changes::serving). Called by a serving binary
/// before it connects, never by its migration or its scrub.
pub fn serve_database_as(component: &str) {
    let working = meridian_budget::Settings::from_env()
        .ok()
        .and_then(|settings| settings.working_bytes(0).ok().flatten());
    meridian_changes::serving::serve_as(component, working);
}

/// This component's budget, installed from the chart's memory settings, less
/// `held` bytes of hot layer and held answers (section 10a); refused, and the
/// component stopped, where they leave nothing to answer with -- as the
/// chart refuses such a configuration before it is applied.
pub fn install_budget(component: &str, held: u64) -> Result<(), String> {
    // Its start counted beside its ready file, for its report's restarts.
    member::count_this_start(clock().now_ns());
    meridian_budget::install(component, held, meridian_budget::permits_from_env()).map(|_| ())
}

async fn bus_from_env_budgeted(instance_id: &str, write_ahead: bool) -> Result<Arc<Bus>, String> {
    let backend: Arc<dyn Backend> = match var("MERIDIAN_BROKER_URL") {
        Some(url) => {
            let broker = waited::reached("the broker", || NatsBackend::connect(&url)).await;
            tracing::info!("connected to the broker");
            Arc::new(broker)
        }
        None => {
            // Said out loud. A component that cannot hear another component is
            // a deployment that half works, and the quiet version of that is
            // an afternoon with a packet capture.
            tracing::warn!(
                "no MERIDIAN_BROKER_URL: this component talks only to itself, \
                 which is a development arrangement rather than a deployment"
            );
            Arc::new(MemoryBackend::new())
        }
    };

    let bus = Bus::single(instance_id, Arc::clone(&backend), clock());
    let Some(url) = var("MERIDIAN_BROKER_URL").filter(|_| write_ahead) else {
        return Ok(Arc::new(bus));
    };
    let stream = waited::reached("the lake's write-ahead stream", || {
        meridian_bus::write_ahead::WriteAhead::connect(&url, Arc::clone(&backend))
    })
    .await;
    tracing::info!("the plugin's lake writes go by the lake's write-ahead stream");
    Ok(Arc::new(
        bus.with_backend(meridian_bus::write_ahead::BACKEND, Arc::new(stream))
            .with_rules(meridian_bus::write_ahead::routes()),
    ))
}

/// Where a component says what it is running, inside the deployment. W5.20.
pub const COMPONENT_REPORT_TOPIC: &str = "platform.deployment.event.component-reported";

/// Say what this component is running, on the bus, for the instrument store to collect.
///
/// Inward rather than to the platform, because reporting outward needs the
/// deployment's key and a component holding one is a second thing able to
/// authenticate as the whole deployment. That is a large thing to grant for a
/// version string.
pub async fn report_inward_forever(bus: Arc<Bus>, component: &'static str, schema: i64) {
    use prost::Message as _;

    let started_at_ns = now_ns();

    loop {
        // With its member's mode, zone, lag, partitions and name (step 3b).
        let report = member::member_report(component, schema, started_at_ns);

        if let Err(failed) = bus.publish(
            COMPONENT_REPORT_TOPIC,
            "meridian.v1.ComponentReport",
            report.encode_to_vec(),
            None,
            None,
        ) {
            // Not a warning. A deployment whose components cannot say what
            // they run still runs them, and the platform shows an age rather
            // than inferring failure from silence.
            tracing::debug!(%failed, "could not report inward");
        }

        tokio::time::sleep(REPORT_INWARD_EVERY).await;
    }
}

/// The monitor's topic, which a component's own hops are sent on (W4.16).
pub const REPORT_LATENCY_TOPIC: &str = "platform.deployment.command.report-latency";

/// A core component's own hops, sent to the monitor every 10 seconds as a
/// plugin sends its own (contract v28; W4.16; ruling 606, reversing 570
/// (ii)'s direct write): what this process's
/// [`meridian_domain::latency::recorder`] holds, in batches of at most 500.
/// Nothing is sent while nothing was recorded. A monitor that does not
/// answer loses that interval's measurements, never the component's work:
/// they are measurements, not records.
pub async fn report_latency_forever(bus: Arc<Bus>) {
    use prost::Message as _;
    let every = Duration::from_nanos(meridian_domain::latency::REPORT_EVERY_NS as u64);
    loop {
        tokio::time::sleep(every).await;
        let snapshots = meridian_domain::latency::recorder().take(bus.clock().now_ns());
        for batch in snapshots.chunks(500) {
            let request = meridian_domain::v1::ReportLatencyRequest {
                snapshots: batch.to_vec(),
            };
            if let Err(failed) = bus
                .call(
                    REPORT_LATENCY_TOPIC,
                    "meridian.v1.ReportLatencyRequest",
                    request.encode_to_vec(),
                    None,
                    None,
                )
                .await
            {
                tracing::debug!(%failed, "this component's hops were not reported");
            }
        }
    }
}

/// The conductor's read of every member's health (W6.40; contract v30).
pub const READ_COMPONENT_HEALTH_TOPIC: &str = "platform.deployment.query.read-component-health";

/// Every member's latest report, whole, by component and member (W6.40;
/// stage M): what the conductor answers `ReadComponentHealth` with. A
/// member not heard for ten of its report intervals is let go, so a member
/// gone holds nothing.
pub fn members_heard(bus: &Bus) -> MembersHeard {
    use prost::Message as _;
    let heard: MembersHeard = Arc::new(Mutex::new(BTreeMap::new()));
    let collecting = Arc::clone(&heard);
    let mut inward = bus.subscribe_every(COMPONENT_REPORT_TOPIC);
    let clock = bus.clock();
    tokio::spawn(async move {
        let stale_ns = 10 * REPORT_INWARD_EVERY.as_nanos() as i64;
        while let Some(delivery) = inward.recv().await {
            let Ok(report) =
                meridian_domain::v1::ComponentReport::decode(&delivery.envelope.payload[..])
            else {
                continue;
            };
            let now = clock.now_ns();
            let key = format!("{}/{}", report.component, report.member);
            let mut held = collecting.lock().expect("member reports poisoned");
            held.insert(key, (report, now));
            held.retain(|_, (_, heard_at)| *heard_at >= now - stale_ns);
        }
    });
    heard
}

/// Every member's latest report, and when it was heard.
pub type MembersHeard = Arc<Mutex<BTreeMap<String, (meridian_domain::v1::ComponentReport, i64)>>>;

/// What the cluster says of each pod's restarts: by pod name, its
/// containers' restarts together and the last one's reason (OOMKilled,
/// Error, Completed).
pub type PodRestarts = Arc<Mutex<BTreeMap<String, (u32, String)>>>;

/// Each pod's restarts and the last one's reason, from a pod list.
pub fn restarts_of(pods: &serde_json::Value) -> BTreeMap<String, (u32, String)> {
    let mut said = BTreeMap::new();
    for pod in pods["items"].as_array().into_iter().flatten() {
        let Some(name) = pod["metadata"]["name"].as_str() else {
            continue;
        };
        let mut restarts = 0u32;
        let mut last: Option<(String, String)> = None;
        for container in pod["status"]["containerStatuses"]
            .as_array()
            .into_iter()
            .flatten()
        {
            restarts += container["restartCount"].as_u64().unwrap_or(0) as u32;
            let ended = &container["lastState"]["terminated"];
            if let (Some(reason), Some(at)) =
                (ended["reason"].as_str(), ended["finishedAt"].as_str())
            {
                // RFC 3339 in UTC sorts as text.
                if last.as_ref().is_none_or(|(_, before)| at > before.as_str()) {
                    last = Some((reason.to_string(), at.to_string()));
                }
            }
        }
        said.insert(
            name.to_string(),
            (restarts, last.map(|(reason, _)| reason).unwrap_or_default()),
        );
    }
    said
}

/// The cluster's word on each member's restarts, read every minute by the
/// conductor where its Role lets it (W6.40; read-only `get` and `list` on
/// pods, approved 2026-11-10). Where it may not, nothing is filled and
/// `meridian status` and `doctor` read the reasons themselves.
pub async fn pod_restarts_forever(api: meridian_first_run::cluster::ApiServer, held: PodRestarts) {
    loop {
        match api.pods().await {
            Ok(pods) => {
                if let Ok(mut held) = held.lock() {
                    *held = restarts_of(&pods);
                }
            }
            Err(failed) => {
                tracing::debug!("the pods were not read for their restarts: {}", failed.0)
            }
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

/// A member's report with what the cluster says of its restarts: the more
/// of the two counts, and the last one's reason.
pub fn with_restarts(
    mut report: meridian_domain::v1::ComponentReport,
    pods: &BTreeMap<String, (u32, String)>,
) -> meridian_domain::v1::ComponentReport {
    if let Some((restarts, reason)) = pods.get(&report.member) {
        report.restarts = report.restarts.max(*restarts);
        if !reason.is_empty() {
            report.last_restart_reason = reason.clone();
        }
    }
    report
}

/// Answer `ReadComponentHealth` (W6.40): every member heard, and this
/// conductor's own member's report beside them.
pub fn serve_component_health(
    bus: &Bus,
    heard: MembersHeard,
    pods: PodRestarts,
    own: impl Fn() -> meridian_domain::v1::ComponentReport + Send + Sync + 'static,
) {
    use prost::Message as _;
    let clock = bus.clock();
    bus.serve(READ_COMPONENT_HEALTH_TOPIC, move |_| {
        let mut members = vec![own()];
        members.extend(
            heard
                .lock()
                .map_err(|_| "the member reports' lock".to_string())?
                .values()
                .map(|(report, _)| report.clone()),
        );
        let pods = pods
            .lock()
            .map_err(|_| "the pods' restarts' lock".to_string())?
            .clone();
        let members = members
            .into_iter()
            .map(|report| with_restarts(report, &pods))
            .collect();
        Ok((
            "meridian.v1.ReadComponentHealthReply".into(),
            meridian_domain::v1::ReadComponentHealthReply {
                members,
                read_at_ns: clock.now_ns(),
            }
            .encode_to_vec(),
        ))
    });
}

/// The deployment's clock, as this process reads it (decisions/024).
///
/// Chosen here, once, and handed to the bus and to every component the
/// process wires up, so everything in it reads one clock. A component never
/// constructs one: `make check-one-clock` refuses that outside this crate.
pub fn clock() -> Arc<dyn Clock> {
    #[cfg(test)]
    if let Some(stepped) = STEPPED.with(|stepped| stepped.borrow().clone()) {
        return stepped;
    }
    static CLOCK: OnceLock<Arc<dyn Clock>> = OnceLock::new();
    Arc::clone(CLOCK.get_or_init(|| Arc::new(SystemClock)))
}

#[cfg(test)]
thread_local! {
    /// A test's own deployment clock for its thread, to step it.
    pub(crate) static STEPPED: std::cell::RefCell<Option<Arc<dyn Clock>>> =
        const { std::cell::RefCell::new(None) };
}

/// The time now, by [`clock`].
pub fn now_ns() -> i64 {
    clock().now_ns()
}

/// Names from one comma-separated value, blanks dropped: a sidecar's roles.
///
/// Empty and unset are the same thing here: a sidecar with no roles is a
/// plugin admitted with no topics
/// (decisions/020). v1 read this from the environment too, and a null value
/// there meant a plugin that registered and then had every publish denied, so
/// the sidecar logs what it was launched with rather than leaving an operator
/// to infer it from refusals.
pub fn names_from(raw: Option<String>) -> Vec<String> {
    raw.unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect()
}

/// Stop on either signal, because compose sends one and a terminal sends the
/// other, and a process that only handles the terminal's gets killed instead of
/// asked.
pub async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};

        let mut term = match signal(SignalKind::terminate()) {
            Ok(term) => term,
            Err(_) => return std::future::pending().await,
        };

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }

    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

/// Told to stop, heard from this call on: true once either signal lands.
///
/// [`shutdown`] listens from when it is first polled, and each call is a
/// new listener that has not heard a signal already delivered. A process
/// that waits in more than one place -- a sidecar for its shard, then
/// while it serves -- asks once here and passes the answer on, so a signal
/// landing between two waits, or while neither is polled, is still heard
/// (step 3d, review finding 6). Call it inside the runtime.
pub fn stopping() -> tokio::sync::watch::Receiver<bool> {
    let (tell, told) = tokio::sync::watch::channel(false);
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        // Listening before this returns, not when a task is first run.
        let listeners = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        );
        tokio::spawn(async move {
            match listeners {
                (Ok(mut term), Ok(mut int)) => {
                    tokio::select! {
                        _ = term.recv() => {}
                        _ = int.recv() => {}
                    }
                }
                _ => shutdown().await,
            }
            let _ = tell.send(true);
            // Kept, so a waiter that asks later still reads it.
            tell.closed().await;
        });
    }
    #[cfg(not(unix))]
    tokio::spawn(async move {
        shutdown().await;
        let _ = tell.send(true);
        tell.closed().await;
    });
    told
}

/// The platform's public keys the chart carries (W8.10; the spec's
/// requirement 23): each `*.pem` in the directory, the current and the
/// next. None where the chart names no directory, or it holds none.
pub fn platform_keys_at(dir: &str) -> Result<Vec<String>, String> {
    let mut found: Vec<(String, String)> = std::fs::read_dir(dir)
        .map_err(|failed| format!("the platform's keys at {dir}: {failed}"))?
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|e| e == "pem"))
        .filter_map(|entry| {
            let path = entry.path();
            let pem = std::fs::read_to_string(&path).ok()?;
            Some((path.display().to_string(), pem))
        })
        .collect();
    found.sort();
    Ok(found.into_iter().map(|(_, pem)| pem).collect())
}

pub fn var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// Where the chart names the brought database's record-read replica a
/// store's readers read the record's past from (contract v30, stage C2; the
/// resilience spec's section 5, approved 2026-11-11): its host, the store's
/// own URL otherwise, so no Secret is edited by hand.
pub const READ_DATABASE_HOST: &str = "MERIDIAN_READ_DATABASE_HOST";

/// A store reader's read replica's URL: the variable `name` where set, on
/// the host [`READ_DATABASE_HOST`] names where the chart set one -- the
/// brought database's record-read replica, reached with the store's own
/// credentials, database and settings.
pub fn read_database_url(name: &str) -> Option<String> {
    let url = var(name)?;
    Some(match var(READ_DATABASE_HOST) {
        Some(host) => with_host(&url, &host),
        None => url,
    })
}

/// A reader member's record-read replica, where `name` names one: its store
/// made and verified before the component's runtime starts, and held by the
/// caller (contract v30, stage D; stage C2's leftover).
///
/// A reader's replica was made inside the runtime, so its last reference --
/// the reader's service, its handlers' captures -- went with the runtime's
/// tasks, and its blocking Postgres client closed its connections on the
/// runtime's worker, which panics ([`on_runtime`]'s rule). Made here and
/// held by the caller as the primary is, the runtime is gone before its
/// last reference, and its connections close off any worker.
pub fn read_replica<S>(
    what: &str,
    name: &str,
    connect: impl Fn(&str) -> Result<S, String>,
    verify: impl Fn(&S) -> Result<(), Wait>,
) -> Result<Option<S>, String> {
    match read_database_url(name) {
        None => Ok(None),
        Some(url) => wait_for_store(what, &url, connect, verify).map(Some),
    }
}

/// `url` with its host `host`, its credentials, port, database and settings
/// as they were: a URL (`postgres://user:pass@host:port/db?...`) or libpq's
/// `key=value` form.
pub fn with_host(url: &str, host: &str) -> String {
    if let Some(scheme) = url.find("://") {
        let start = scheme + 3;
        let rest = &url[start..];
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let authority = &rest[..end];
        let (user, at) = match authority.rfind('@') {
            Some(i) => (&authority[..=i], &authority[i + 1..]),
            None => ("", authority),
        };
        let port = if at.starts_with('[') {
            at.find("]:").map_or("", |i| &at[i + 1..])
        } else {
            at.rfind(':').map_or("", |i| &at[i..])
        };
        return format!("{}{user}{host}{port}{}", &url[..start], &rest[end..]);
    }
    let mut named = false;
    let mut parts: Vec<String> = url
        .split_whitespace()
        .map(|part| {
            if part.starts_with("host=") {
                named = true;
                format!("host={host}")
            } else {
                part.to_string()
            }
        })
        .collect();
    if !named {
        parts.push(format!("host={host}"));
    }
    parts.join(" ")
}

pub fn required(name: &str) -> Result<String, String> {
    var(name).ok_or_else(|| format!("{name} is not set"))
}

/// Let the serving role read and write what the migration just made.
///
/// The two roles are the point of having two: the migrating one may create a
/// table and the serving one may not (spec/installation-and-first-run,
/// requirement 13). What follows from that, and what nothing did until a
/// cluster trial on 2026-09-22 found it, is that the tables belong to the
/// migrating role and the serving role can read none of them. Every component
/// then reports that the database has no schema, which is true from where it
/// is standing and is not what is wrong.
///
/// So the migration grants what it owns: the tables and sequences it just
/// made, and default privileges so the next release's are readable without
/// another grant.
///
/// What it cannot grant is `USAGE` on the schema, unless it happens to own
/// that too: Postgres lets only an owner pass on a privilege, and warns
/// rather than failing when somebody else tries. The schema belongs to
/// whoever made the database, so usage on it is theirs to grant, and the
/// wizard's database check refuses an answer whose serving role does not have
/// it and names the statement that fixes it.
///
/// Idempotent, and a no-op when both roles are the same, which is what an
/// administrator who supplied one connection has.
/// Where the chart names the host of the database it brings, for the
/// migrate and for the upgrade's preflight: unset where it brings none.
pub const BROUGHT_HOST: &str = "MERIDIAN_FIRST_RUN_BROUGHT_HOST";

/// Whether `database` is the one this chart brings, at `host`: one of its
/// hosts is `host`, or the first labels of it (the Service's short name).
/// The one rule for the migrate, which makes the components' logins there
/// ([`component_logins_on_brought`]), and for the preflight, which blocks
/// on a seat holder's missing anywhere else (review verify-b1-pr2-r3 N2).
pub fn on_brought(database: &postgres::Config, host: &str) -> bool {
    database.get_hosts().iter().any(|named| match named {
        postgres::config::Host::Tcp(name) => name == host || host.starts_with(&format!("{name}.")),
        #[allow(unreachable_patterns)]
        _ => false,
    })
}

/// Each component's own login on the database this chart brings (the
/// resilience spec's section 10a), made or kept by its superuser, with the
/// serving role's password -- where the chart gives the brought database's
/// superuser (`MERIDIAN_FIRST_RUN_BROUGHT_*`, as first run reads them) and
/// the serving URL is the brought database's. Nothing on a database
/// somebody else runs: its administrator makes them, as the upgrade's
/// preflight says.
pub fn component_logins_on_brought(serving_url: &str) -> Result<(), String> {
    let (Some(host), Some(superuser), Some(password), Some(serving_password)) = (
        var(BROUGHT_HOST),
        var("MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER"),
        var("MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER_PASSWORD"),
        var("MERIDIAN_FIRST_RUN_BROUGHT_SERVING_PASSWORD"),
    ) else {
        return Ok(());
    };
    let serving: postgres::Config = serving_url
        .parse()
        .map_err(|failed| format!("the serving database URL is unreadable: {failed}"))?;
    let brought = on_brought(&serving, &host);
    let (Some(role), Some(database)) = (serving.get_user(), serving.get_dbname()) else {
        return Ok(());
    };
    if !brought {
        return Ok(());
    }
    let named = |name: &str| -> Result<String, String> {
        if !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            Ok(format!("\"{name}\""))
        } else {
            Err(format!("{name} is not a name this can grant to"))
        }
    };
    let mut config: tokio_postgres::Config = serving_url
        .parse()
        .map_err(|failed| format!("the serving database URL is unreadable: {failed}"))?;
    config.user(&superuser).password(password.as_bytes());
    let attempt = reach::Attempt::held(config, meridian_changes::tls::names_ssl_mode(serving_url))
        .map_err(|unusable| unusable.to_string())?;
    let (role, database) = (named(role)?, named(database)?);
    std::thread::scope(|threads| {
        std::thread::Builder::new()
            .spawn_scoped(threads, || {
                let mut client = attempt
                    .blocking(|failed| meridian_changes::serving::described(failed))
                    .map_err(|failed| {
                        format!(
                            "the brought database could not be reached as its superuser: {failed}"
                        )
                    })?;
                meridian_changes::serving::ensure_logins(
                    &mut client,
                    &role,
                    &serving_password,
                    &database,
                )
            })
            .map_err(|failed| format!("no thread to make the components' logins on: {failed}"))?
            .join()
            .unwrap_or_else(|_| Err("the components' logins could not be made".into()))
    })?;
    tracing::info!("each component's own database login is made or kept on the brought database");
    Ok(())
}

pub fn grant_serving(migrating_url: &str, serving_url: &str) -> Result<(), String> {
    // INTERIM(v32): this Job write waits unbounded on a strict quorum with both standbys down
    // (R4's standing notice) until v32 item 2's check refuses it by name before it starts.
    let serving: postgres::Config = serving_url
        .parse()
        .map_err(|failed| format!("the serving database URL is unreadable: {failed}"))?;
    let migrating: postgres::Config = migrating_url
        .parse()
        .map_err(|failed| format!("the migrating database URL is unreadable: {failed}"))?;

    let (Some(role), Some(migrator)) = (serving.get_user(), migrating.get_user()) else {
        return Err("a database URL names no role".into());
    };
    if role == migrator {
        return Ok(());
    }

    // Quoted as an identifier, and refused if it is not one. A role name
    // arrives from a wizard somebody typed into, and this is the one place a
    // name becomes SQL.
    if !role
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!("{role} is not a role name this can grant to"));
    }
    let role = format!("\"{role}\"");

    // The connection within an attempt's bound, its failure said with its
    // cause; the grants after it wait as long as the database has them wait.
    let mut client = reach::Attempt::at(migrating_url)
        .map_err(|unusable| unusable.to_string())?
        .blocking(|failed| reach::with_causes(failed))
        .map_err(|failed| format!("the migrating role could not connect: {failed}"))?;

    // The schema the migration just wrote into, rather than `public` by name:
    // a deployment whose URL sets a search_path keeps its tables there, and
    // granting on the wrong schema grants nothing and says it worked.
    let schema: String = client
        // Cast, because `current_schema()` is a `name` and this wants text.
        .query_one("select current_schema()::text", &[])
        .and_then(|row| row.try_get(0))
        .map_err(|failed| {
            // With its causes: the client's own word for a session its
            // server ended is "db error", and what tells a cut-off apart is
            // underneath it.
            format!(
                "the migrating role's schema could not be read: {}",
                reach::with_causes(&failed)
            )
        })?;
    let schema = format!("\"{schema}\"");

    for statement in [
        format!("grant usage on schema {schema} to {role}"),
        format!(
            "alter default privileges in schema {schema} \
             grant select, insert, update, delete on tables to {role}"
        ),
        format!("alter default privileges in schema {schema} grant usage, select on sequences to {role}"),
    ] {
        client.batch_execute(&statement).map_err(|failed| {
            // The crate's own word for every failure is "db error", and what
            // an operator needs is underneath it.
            let mut said = failed.to_string();
            let mut source = std::error::Error::source(&failed);
            while let Some(cause) = source {
                said = format!("{said}: {cause}");
                source = cause.source();
            }
            format!("{statement}: {said}")
        })?;
    }

    // The schema's tables, sequences and functions by name, the ownership
    // record's never: it is no component's to write, its functions only.
    meridian_changes::serving::grant_all_but_the_record(&mut client, &role)?;
    meridian_changes::serving::narrow_the_record(&mut client, &role)?;

    tracing::info!(%role, %schema, "the serving role may read and write what was migrated");
    Ok(())
}

/// A Kubernetes quantity in bytes: `8Gi`, `512Mi`, `1G`, `1048576`; `1MB` as
/// NATS writes it, 1,048,576.
pub fn quantity(said: &str) -> Option<u64> {
    let said = said.trim();
    if said.is_empty() {
        return None;
    }
    let split = said
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(said.len());
    let (number, unit) = said.split_at(split);
    let number: f64 = number.parse().ok()?;
    let factor: f64 = match unit {
        "" => 1.0,
        "Ki" | "KB" | "kb" => 1024.0,
        "Mi" | "MB" | "mb" => 1024.0 * 1024.0,
        "Gi" | "GB" | "gb" => 1024.0 * 1024.0 * 1024.0,
        "Ti" => 1024.0_f64.powi(4),
        "k" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "T" => 1e12,
        _ => return None,
    };
    Some((number * factor) as u64)
}

#[cfg(test)]
mod tests {
    /// Review-core-3c N7: a start's one-off work that fails is tried again,
    /// each pause twice the last up to its most, until it succeeds.
    #[tokio::test(start_paused = true)]
    async fn work_that_fails_is_tried_again_with_a_growing_pause() {
        use std::time::Duration;
        let started = tokio::time::Instant::now();
        let mut failing = 4;
        let tries = super::until_it_succeeds(
            "the work",
            Duration::from_secs(1),
            Duration::from_secs(4),
            || {
                failing -= 1;
                let left = failing;
                async move {
                    if left >= 0 {
                        Err("not yet".to_string())
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .await;
        assert_eq!(tries, 5);
        // 1 + 2 + 4 + 4 seconds of pauses.
        assert_eq!(started.elapsed(), Duration::from_secs(11));
    }

    /// Review-core-3d F1: work asked for again and again is asked now,
    /// tried again after a failure with the first pause, and asked again
    /// each period after it succeeded.
    #[tokio::test(start_paused = true)]
    async fn work_asked_again_and_again_is_retried_then_asked_each_period() {
        use std::sync::{Arc, Mutex};
        use std::time::Duration;
        let started = tokio::time::Instant::now();
        let asked = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&asked);
        let every = Duration::from_secs(15 * 60);
        let task = tokio::spawn(super::again_every("the work", every, move || {
            let mut noted = noted.lock().unwrap();
            noted.push(started.elapsed());
            let first = noted.len() == 1;
            async move {
                if first {
                    Err("not yet".to_string())
                } else {
                    Ok(())
                }
            }
        }));
        tokio::time::sleep(Duration::from_secs(1) + every * 2 + Duration::from_millis(1)).await;
        task.abort();
        let one = Duration::from_secs(1);
        assert_eq!(
            *asked.lock().unwrap(),
            [Duration::ZERO, one, one + every, one + every * 2]
        );
    }

    /// Review-core-3d (N7's residual): the conductor's start-up comparison,
    /// against a store that fails once and then answers, is tried again
    /// after the first pause and done.
    #[tokio::test]
    async fn blocking_work_against_a_store_that_fails_once_is_tried_again() {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::sync::Arc;
        let asked = Arc::new(AtomicU32::new(0));
        let store = Arc::clone(&asked);
        let tries = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            super::blocking_until_it_succeeds("the groups could not be compared", move || {
                if store.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err("the store is not answering yet".to_string())
                } else {
                    Ok(())
                }
            }),
        )
        .await
        .expect("done after one pause");
        assert_eq!(tries, 2);
        assert_eq!(asked.load(Ordering::SeqCst), 2);
    }

    /// Review finding 6, shown both ways: a SIGTERM that lands while
    /// nothing waits is heard by [`stopping`], asked once before; a
    /// [`shutdown`] first asked after it never hears it.
    #[cfg(unix)]
    #[test]
    fn a_signal_that_lands_while_nothing_waits_is_heard_by_the_one_listener_asked_before() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let mut stop = super::stopping();
                assert!(!*stop.borrow());
                // SAFETY: a signal to this process, which listens for it.
                assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
                // The runtime runs on meanwhile, as it does under a look
                // in flight: the signal is delivered to who listens now.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                let late =
                    tokio::time::timeout(std::time::Duration::from_secs(1), super::shutdown());
                assert!(
                    late.await.is_err(),
                    "a listener made after the signal heard it"
                );
                let heard = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    stop.wait_for(|stop| *stop),
                );
                assert!(heard.await.is_ok(), "the listener made before it did not");
            });
    }

    /// A migration waits for a primary: a server in recovery is waited past,
    /// never migrated (PR CI 43058388339, e2e-cluster-reconfigure).
    #[test]
    fn a_migration_waits_past_a_server_in_recovery() {
        assert!(
            matches!(super::a_primary(true), Err(super::Wait::NotYet(why)) if why.contains("in recovery"))
        );
        assert!(super::a_primary(false).is_ok());
    }

    /// The brought database's record-read replica reached with the store's
    /// own URL, its host the chart's (contract v30, stage C2).
    #[test]
    fn a_readers_replica_url_is_the_stores_own_on_the_replicas_host() {
        let replica = "om-database-3.om.svc.cluster.local";
        assert_eq!(
            super::with_host("postgres://meridian:p%40ss@om-database:5432/meridian?sslmode=verify-full", replica),
            "postgres://meridian:p%40ss@om-database-3.om.svc.cluster.local:5432/meridian?sslmode=verify-full"
        );
        assert_eq!(
            super::with_host("postgresql://u@om-database/m", replica),
            "postgresql://u@om-database-3.om.svc.cluster.local/m"
        );
        assert_eq!(
            super::with_host("postgres://u:p@[fd00::1]:5432/m", replica),
            "postgres://u:p@om-database-3.om.svc.cluster.local:5432/m"
        );
        assert_eq!(
            super::with_host("host=om-database port=5432 dbname=m user=u", replica),
            "host=om-database-3.om.svc.cluster.local port=5432 dbname=m user=u"
        );
    }

    use std::cell::Cell;
    use std::time::{Duration, Instant};

    use super::{
        again_once_connected, grant_once_connected, migrate_once_connected,
        provision_once_connected, Wait,
    };

    const EVERY: Duration = Duration::from_millis(1);
    const AT_MOST: Duration = Duration::from_secs(5);

    /// A sweep stopped mid-tick (core#91's merge-queue run): a background
    /// loop still in its poll -- its store's blocking work in hand -- when the
    /// serving ends. Left to the runtime's drop, that poll ran on as the
    /// runtime shut down: its next blocking work was cancelled at once, and
    /// it reached for a timer the stopping runtime no longer had, and
    /// panicked. Ended first, it finishes its poll on a running runtime and
    /// is dropped where it next waits.
    #[test]
    fn a_background_loop_mid_poll_is_ended_before_the_runtime_stops() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let polling = Arc::new(tokio::sync::Notify::new());
        let (d, c, p) = (
            Arc::clone(&dropped),
            Arc::clone(&cancelled),
            Arc::clone(&polling),
        );
        let served = super::served_on(runtime, async move {
            super::background(async move {
                let _guard = Dropped(d);
                p.notify_one();
                // Still in this poll when the serving ends: a store's
                // blocking client, synchronous on the worker.
                std::thread::sleep(Duration::from_millis(300));
                if tokio::task::spawn_blocking(|| ()).await.is_err() {
                    c.store(true, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            });
            polling.notified().await;
            Ok(())
        });
        assert_eq!(served, Ok(()));
        assert!(
            dropped.load(Ordering::SeqCst),
            "the loop was not ended with the serving"
        );
        assert!(
            !cancelled.load(Ordering::SeqCst),
            "the loop ran on into the runtime's shutdown: its blocking work was cancelled under it"
        );
    }

    /// A store whose connections close as the blocking Postgres client's
    /// do: by running a runtime of its own, which panics on a thread already
    /// driving one.
    struct ClosesLikePostgres(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl Drop for ClosesLikePostgres {
        fn drop(&mut self) {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("a runtime of its own")
                .block_on(async {});
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A reader shuts down cleanly (contract v30, stage D; stage C2's
    /// leftover): its replica made before the runtime and held by the
    /// caller, as [`super::read_replica`] is in the lake's, the book's and
    /// the instrument store's readers, while its service and a background
    /// task hold it too. The serving ends, the runtime stops, and the
    /// replica's connections close after, off any worker.
    #[test]
    fn a_reader_holding_its_replica_shuts_down_cleanly() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let closed = Arc::new(AtomicBool::new(false));
        let replica = Some(Arc::new(ClosesLikePostgres(Arc::clone(&closed))));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            super::served_on(runtime, async {
                // The reader's service and its handlers' captures.
                let service = replica.clone();
                let held = replica.clone();
                super::background(async move {
                    let _held = held;
                    std::future::pending::<()>().await;
                });
                tokio::task::yield_now().await;
                drop(service);
                Ok(())
            })
        }));
        assert_eq!(
            served.ok(),
            Some(Ok(())),
            "the reader panicked as it shut down"
        );
        assert!(
            !closed.load(Ordering::SeqCst),
            "the replica closed inside the runtime"
        );
        drop(replica);
        assert!(closed.load(Ordering::SeqCst), "the replica never closed");
    }

    /// What the test above keeps from happening: a replica made inside the
    /// runtime, its last reference dropped there, panics as it closes.
    #[test]
    fn a_replica_closed_on_the_runtimes_worker_panics() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let closing = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async {
                let replica = ClosesLikePostgres(Arc::new(AtomicBool::new(false)));
                drop(replica);
            })
        }));
        assert!(closing.is_err(), "a close on the worker did not panic");
    }

    /// The migration reaches the server its release starts, on the database
    /// the chart brings: one still allowing another release's connections is
    /// the one being replaced (step 3b part 6, ha -> tolerant), and is
    /// waited past; any other database is the administrator's own.
    #[test]
    fn a_migration_waits_for_the_brought_database_this_release_starts() {
        let name = "fo-meridian-runtime-database";
        let brought = super::Brought::said(&format!("{name}=82"), None).unwrap();
        let full = format!("{name}.ns.svc.cluster.local");
        let at = |host: &str, brought: Option<&super::Brought>, allows| {
            super::as_released(&[host.to_string()], brought, allows)
        };
        assert_eq!(at(&full, Some(&brought), Some((82, 64))), Ok(()));
        assert_eq!(at(name, Some(&brought), Some((82, 64))), Ok(()));
        let older = at(&full, Some(&brought), Some((213, 64))).unwrap_err();
        assert!(
            older.contains("allows 213 connections") && older.contains("gives it 82"),
            "{older}"
        );
        assert!(at(&full, Some(&brought), None).is_err());
        // Not the brought database: another's, or one named like it.
        let replica = format!("{name}-replica");
        assert_eq!(
            at("db.example.com", Some(&brought), Some((500, 64))),
            Ok(())
        );
        assert_eq!(at(&replica, Some(&brought), Some((500, 64))), Ok(()));
        // Nothing said: no brought database running.
        assert_eq!(at(&full, None, Some((500, 64))), Ok(()));
    }

    /// An upgrade that raises only the brought database's lock setting
    /// restarts it too: a migration on the server it replaces was refused
    /// for want of room in its lock table, and the upgrade failed for good.
    /// One that lowers it is not waited for: a larger table has the room, and
    /// under ha the primary keeps it while a standby is still to restart.
    #[test]
    fn a_migration_waits_for_the_brought_databases_lock_setting_too() {
        let name = "fo-meridian-runtime-database";
        let brought = super::Brought::said(&format!("{name}=82"), Some("1024")).unwrap();
        let at = |host: &str, allows| super::as_released(&[host.into()], Some(&brought), allows);
        assert_eq!(at(name, Some((82, 1024))), Ok(()));
        assert_eq!(at(name, Some((82, 2048))), Ok(()));
        for (allows, said) in [
            ((82, 512), "82 connections at max_locks_per_transaction 512"),
            (
                (213, 1024),
                "213 connections at max_locks_per_transaction 1024",
            ),
            (
                (213, 2048),
                "213 connections at max_locks_per_transaction 2048",
            ),
        ] {
            let waits = at(name, Some(allows)).unwrap_err();
            assert!(waits.contains(said), "{waits}");
            assert!(
                waits.contains("gives it 82 connections at max_locks_per_transaction 1024"),
                "{waits}"
            );
        }
        // Any other database is at its owner's setting.
        assert_eq!(at("db.example.com", Some((82, 64))), Ok(()));
    }

    #[test]
    fn a_build_never_reports_the_bare_crate_version() {
        // `0.1.0` was what every component said, whatever release it ran. A
        // published build says what publish gave it; any other says `-dev`.
        assert_ne!(super::VERSION, env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn a_database_that_does_not_answer_yet_is_waited_for_and_then_migrated() {
        let tried = Cell::new(0);
        let migrated = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || {
                tried.set(tried.get() + 1);
                if tried.get() < 3 {
                    Err(Wait::NotYet("error connecting to server".into()))
                } else {
                    Ok("connected")
                }
            },
            |store, _| {
                assert_eq!(store, "connected");
                migrated.set(migrated.get() + 1);
                Ok(())
            },
        );
        assert_eq!(done, Ok(()));
        assert_eq!(tried.get(), 3, "it did not try again until it answered");
        assert_eq!(migrated.get(), 1);
    }

    #[test]
    fn a_migration_that_fails_once_connected_fails_at_once() {
        // The Job runs with no retries so a failed migration stops the
        // release. Waiting on one here would be retrying it anyway.
        let tried = Cell::new(0);
        let migrated = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || {
                tried.set(tried.get() + 1);
                Ok(())
            },
            |(), _| {
                migrated.set(migrated.get() + 1);
                Err("column \"note\" is of the wrong type".into())
            },
        );
        assert_eq!(done, Err("column \"note\" is of the wrong type".into()));
        assert_eq!(
            tried.get(),
            1,
            "it connected again after the migration failed"
        );
        assert_eq!(migrated.get(), 1, "it migrated again after failing");
    }

    #[test]
    fn a_migration_cut_off_by_its_database_restarting_is_applied_once_it_answers_again() {
        // c5w2's ha run 2: a writer-group count changed restarted every
        // Patroni member, and the migration, connected, was cut off ("the
        // book is unavailable: connection closed"); the Job failed at its
        // backoff limit. A cut connection is the database restarting, not
        // the migration failing: it is waited for and applied again, within
        // the same bound (ruled 2026-11-18).
        let tried = Cell::new(0);
        let migrated = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || {
                tried.set(tried.get() + 1);
                Ok(())
            },
            |(), _| {
                migrated.set(migrated.get() + 1);
                if migrated.get() == 1 {
                    Err("the book is unavailable: connection closed".into())
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(done, Ok(()));
        assert_eq!(
            (tried.get(), migrated.get()),
            (2, 2),
            "not connected again and applied again once the database answered"
        );
    }

    /// And one whose database went silent between its connect and its first
    /// statement: refused by the store's pool, nothing sent.
    #[test]
    fn a_migration_whose_database_went_silent_is_applied_once_it_answers_again() {
        let migrated = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || Ok(()),
            |(), _| {
                migrated.set(migrated.get() + 1);
                match migrated.get() {
                    1 => Err(
                        "the book is unavailable: the book's database does not answer: ask \
                              again"
                            .into(),
                    ),
                    _ => Ok(()),
                }
            },
        );
        assert_eq!((done, migrated.get()), (Ok(()), 2));
    }

    #[test]
    fn a_migration_cut_off_again_and_again_is_given_up_on_within_its_bound() {
        let migrated = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            Duration::from_millis(30),
            EVERY,
            || Ok(()),
            |(), _| {
                migrated.set(migrated.get() + 1);
                Err(
                    "the book is unavailable: db error: FATAL: terminating connection due to \
                     administrator command"
                        .into(),
                )
            },
        );
        let said = done.expect_err("it tried for ever");
        assert!(
            said.contains("terminating connection due to administrator command"),
            "it did not say why: {said}"
        );
        assert!(migrated.get() > 1, "it gave up without trying again");
    }

    /// PR CI 48308985003, the ha upgrade's second migration: the step after
    /// the schema, the components' logins, cut off by the roll stopping the
    /// primary, is done again once the database answers.
    #[test]
    fn a_grant_cut_off_by_its_database_restarting_is_made_again_once_it_answers() {
        let (asked, granted) = (Cell::new(0), Cell::new(0));
        let done = grant_once_connected(
            "the database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || {
                asked.set(asked.get() + 1);
                Ok(())
            },
            || {
                granted.set(granted.get() + 1);
                if granted.get() == 1 {
                    Err("meridian_lake could not be made: connection closed".into())
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(done, Ok(()), "a grant cut off failed the migration");
        assert_eq!(
            (asked.get(), granted.get()),
            (2, 2),
            "not asked again and granted again once the database answered"
        );
    }

    /// PR CI 51298530781, the ha upgrade's second migration: the step after
    /// the grant, the ownership record's seed, whose session's connect met
    /// the primary stopping under the roll, is made again once the database
    /// answers, and answers what the seed made again answered.
    #[test]
    fn a_seed_whose_connect_met_its_database_shutting_down_is_made_again_once_it_answers() {
        for cut in [
            "the connect to the record: db error: FATAL: the database system is shutting down \
             [sqlstate 57P03]",
            "the connect to the store's database: db error: FATAL: the database system is \
             starting up [sqlstate 57P03]",
            "the connect to the record: error connecting to server: Connection refused (os \
             error 111)",
            "the seed of conductor's writer group 0 (SELECT ownership_seed_seat): db error: \
             FATAL: terminating connection due to administrator command",
            "the seed of bor's writer group 1 (SELECT ownership_seed_seat): db error: ERROR: \
             cannot execute INSERT in a read-only transaction",
            "the book is unavailable: timed out waiting for connection: db error",
            // A store's pool whose database went silent, by its own words.
            "the book is unavailable: the book's database does not answer: ask again",
            // A session on the record whose handshake was never answered:
            // ended here, and by the kernel.
            "the connect to the record: error performing TLS handshake: no answer came in the \
             time the ask is given",
            "the connect to the record: error performing TLS handshake: Connection timed out (os \
             error 110)",
        ] {
            let (asked, seeded) = (Cell::new(0), Cell::new(0));
            let done = again_once_connected(
                "the ownership record's database",
                "the ownership record's seed",
                Instant::now(),
                AT_MOST,
                EVERY,
                || {
                    asked.set(asked.get() + 1);
                    Ok(())
                },
                || {
                    seeded.set(seeded.get() + 1);
                    if seeded.get() == 1 {
                        Err(cut.to_string())
                    } else {
                        Ok(7u32)
                    }
                },
            );
            assert_eq!(done, Ok(7), "a seed cut off failed the migration: {cut}");
            assert_eq!(
                (asked.get(), seeded.get()),
                (2, 2),
                "not asked again and seeded again once the database answered: {cut}"
            );
        }
    }

    /// And a seed the record refuses, or a login the server refuses, fails
    /// at once: nothing is seeded again into a record that answered no. So
    /// does a failure that says only the client's "db error": a session's
    /// connect says the server's words under it
    /// (floor::tests::a_session_refused_by_a_database_shutting_down_says_the_servers_words_and_sqlstate).
    #[test]
    fn a_seed_the_record_refuses_fails_at_once() {
        for refused in [
            "seat seed refused: writer group 3 is past bor's count of 2",
            "the connect to the record: db error: FATAL: password authentication failed for \
             user \"meridian_conductor\" [sqlstate 28P01]",
            "the connect to the record: db error",
        ] {
            let seeded = Cell::new(0);
            let done: Result<u32, String> = again_once_connected(
                "the ownership record's database",
                "the ownership record's seed",
                Instant::now(),
                AT_MOST,
                EVERY,
                || Ok(()),
                || {
                    seeded.set(seeded.get() + 1);
                    Err(refused.into())
                },
            );
            assert_eq!(done, Err(refused.to_string()));
            assert_eq!(seeded.get(), 1, "it was tried again: {refused}");
        }
    }

    /// A read of a store's heads refused on a standby
    /// (`meridian_changes::timeline::read_on_the_primary`) is made again
    /// with its seed, as one cut off is: the wait before the next attempt
    /// is for the primary.
    #[test]
    fn a_seeds_read_refused_on_a_standby_is_made_again() {
        let read = Cell::new(0);
        let done: Result<u32, String> = again_once_connected(
            "the databases of bor's seed",
            "the ownership record's seed",
            Instant::now(),
            AT_MOST,
            EVERY,
            || Ok(()),
            || {
                read.set(read.get() + 1);
                match read.get() {
                    1 => Err(format!(
                        "bor's heads could not be read for the ownership record's seed: {}",
                        meridian_changes::timeline::READ_ON_A_STANDBY
                    )),
                    _ => Ok(7),
                }
            },
        );
        assert_eq!(done, Ok(7));
        assert_eq!(read.get(), 2, "the read was not made again");
    }

    /// A login the server refuses -- its password (28P01) or its name
    /// (28000) -- is the server's answer to the seed's wait too, and fails
    /// at once: waited for as a database restarting is, a wrong password on
    /// the record's URL spent what was left of the migration's bound before
    /// it was said.
    #[test]
    fn a_seeds_wait_fails_at_once_on_a_login_the_server_refuses() {
        for (code, said) in [
            (
                "28P01",
                "password authentication failed for user \"meridian_app\"",
            ),
            ("28000", "role \"meridian_app\" is not permitted to log in"),
        ] {
            let port = crate::reach::fakes::refusing(code, said);
            let url = format!("postgres://meridian_app:wrong@127.0.0.1:{port}/m?sslmode=disable");
            let began = Instant::now();
            let done: Result<(), String> = super::seed_once_connected(
                "the databases of bor's seed",
                &[("the ownership record's database", url.as_str())],
                None,
                began,
                Duration::from_secs(8),
                EVERY,
                || panic!("a seed was made on a login the server refuses"),
            );
            let failed = done.expect_err("a login refused was seeded");
            assert!(
                failed.contains(said),
                "it does not say the server's words: {failed}"
            );
            assert!(
                failed.starts_with("the ownership record's database refused the login: ")
                    && failed.ends_with(&format!("[sqlstate {code}]")),
                "it does not name the database that refused, and the SQLSTATE: {failed}"
            );
            assert!(
                began.elapsed() < Duration::from_secs(4),
                "a login refused ({code}) was waited on for {:?}: {failed}",
                began.elapsed()
            );
        }
    }

    /// And one cut off again and again is given up on within the
    /// migration's one bound, counted from the container's start.
    #[test]
    fn a_seed_cut_off_again_and_again_is_given_up_on_within_the_migrations_bound() {
        let at_most = Duration::from_millis(300);
        let since = Instant::now();
        let done: Result<u32, String> = again_once_connected(
            "the ownership record's database",
            "the ownership record's seed",
            since,
            at_most,
            EVERY,
            || Ok(()),
            || {
                Err(
                    "the connect to the record: db error: FATAL: the database system is \
                    shutting down [sqlstate 57P03]"
                        .into(),
                )
            },
        );
        assert!(done.unwrap_err().contains("shutting down"));
        assert!(
            since.elapsed() < at_most + Duration::from_millis(500),
            "the seed took {:?}, past the bound of {at_most:?}",
            since.elapsed()
        );
    }

    /// And one that fails of anything else fails at once, as a migration
    /// does: no grant is tried again into a database that refused it, a
    /// privilege denied or a login's password wrong.
    #[test]
    fn a_grant_that_fails_once_connected_fails_at_once() {
        for refused in [
            "grant usage on schema \"public\" to \"serving\": permission denied",
            "the migrating role could not connect: db error: FATAL: password authentication \
             failed for user \"migrator\"",
            "the brought database could not be reached as its superuser: db error: FATAL: \
             password authentication failed for user \"postgres\"",
        ] {
            let granted = Cell::new(0);
            let done = grant_once_connected(
                "the database",
                Instant::now(),
                AT_MOST,
                EVERY,
                || Ok(()),
                || {
                    granted.set(granted.get() + 1);
                    Err(refused.into())
                },
            );
            assert_eq!(done, Err(refused.to_string()));
            assert_eq!(granted.get(), 1, "it was tried again: {refused}");
        }
    }

    /// The review of this step, finding 1: the grant waits within what is
    /// left of the migration's bound, one deadline for the container, where
    /// it had a bound of its own after the migration's and the two added.
    #[test]
    fn a_grant_cut_off_again_and_again_is_given_up_on_within_the_migrations_bound() {
        let at_most = Duration::from_secs(2);
        let since = Instant::now();
        migrate_once_connected(
            "the database",
            since,
            at_most,
            EVERY,
            || Ok(()),
            |(), _| {
                std::thread::sleep(at_most - Duration::from_millis(200));
                Ok(())
            },
        )
        .expect("the migration");
        let done = grant_once_connected(
            "the database",
            since,
            at_most,
            EVERY,
            || Ok(()),
            || Err("meridian_lake could not be made: connection closed".into()),
        );
        assert!(done.unwrap_err().contains("connection closed"));
        assert!(
            since.elapsed() < at_most + Duration::from_millis(500),
            "the migration and its grant took {:?}, past the one bound of {at_most:?}",
            since.elapsed()
        );
    }

    /// Batch j2, item B: a migration Job's container provisions a brought
    /// database, applies its schema and grants under one clock, set before
    /// provisioning: provisioning cut off or not connected, or reaching a
    /// server in recovery, is waited for and made again, as the migration
    /// and the grant are, and the three end within one bound. It had a
    /// bound of its own (300 s), retried only "could not connect", and the
    /// migration's bound began after it.
    #[test]
    fn provisioning_migrating_and_granting_are_waited_for_within_the_containers_one_bound() {
        let at_most = Duration::from_secs(2);
        let since = Instant::now();
        let (asked, provisioned) = (Cell::new(0), Cell::new(0));
        let done = provision_once_connected(
            "the brought database",
            since,
            at_most,
            EVERY,
            || {
                asked.set(asked.get() + 1);
                match asked.get() {
                    1 => Err(Wait::NotYet(
                        "the server reached is in recovery, a standby".into(),
                    )),
                    _ => Ok(()),
                }
            },
            || {
                provisioned.set(provisioned.get() + 1);
                match provisioned.get() {
                    1 => Err("\"meridian\" could not be created: connection closed".into()),
                    2 => Err(
                        "postgres could not connect to meridian: error connecting to \
                              server: Connection refused (os error 111)"
                            .into(),
                    ),
                    3 => Err(
                        "\"serving\" could not be made: db error: FATAL: the database \
                              system is not yet accepting connections"
                            .into(),
                    ),
                    _ => {
                        std::thread::sleep(at_most / 2);
                        Ok(())
                    }
                }
            },
        );
        assert_eq!(done, Ok(()), "provisioning was not made again");
        assert_eq!(provisioned.get(), 4);
        assert!(
            asked.get() >= 2,
            "the superuser's server was not asked first"
        );
        let migrated = migrate_once_connected(
            "the brought database",
            since,
            at_most,
            EVERY,
            || Ok(()),
            |(), _| {
                std::thread::sleep(Duration::from_millis(100));
                Err("the lake is unavailable: connection closed".into())
            },
        );
        assert!(migrated.unwrap_err().contains("connection closed"));
        let granted = grant_once_connected(
            "the brought database",
            since,
            at_most,
            EVERY,
            || Ok(()),
            || Err("meridian_lake could not be made: connection closed".into()),
        );
        assert!(granted.unwrap_err().contains("connection closed"));
        assert!(
            since.elapsed() < at_most + Duration::from_millis(500),
            "provisioning, the migration and its grant took {:?}, past the one bound of \
             {at_most:?}",
            since.elapsed()
        );

        // Anything else fails at once.
        let tried = Cell::new(0);
        let refused = "\"serving\" could not be made: db error: ERROR: permission denied to \
                       create role";
        let done = provision_once_connected(
            "the brought database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || Ok(()),
            || {
                tried.set(tried.get() + 1);
                Err(refused.into())
            },
        );
        assert_eq!(done, Err(refused.to_string()));
        assert_eq!(tried.get(), 1);
    }

    /// Finding 2: the grant's own connection not made -- the primary's
    /// Service without an endpoint, the attempt given up on, the server
    /// still starting -- is waited through as the migration's is.
    #[test]
    fn a_grant_whose_own_connection_is_not_made_is_made_again_once_it_answers() {
        for not_made in [
            "the brought database could not be reached as its superuser: error connecting to \
             server: Connection refused (os error 111)",
            "the migrating role could not connect: no connection within 5s: the attempt was \
             given up on",
            "the migrating role could not connect: db error: FATAL: the database system is not \
             yet accepting connections",
            // A primary stopped as the handshake began (PR CI 48832312275).
            "the migrating role could not connect: error performing TLS handshake: Connection \
             reset by peer (os error 104)",
            "the migrating role could not connect: error performing TLS handshake: tls \
             handshake eof",
            "the migrating role could not connect: error performing TLS handshake: unexpected \
             end of file",
            "the migrating role could not connect: error performing TLS handshake: Broken pipe \
             (os error 32)",
        ] {
            let granted = Cell::new(0);
            let done = grant_once_connected(
                "the database",
                Instant::now(),
                AT_MOST,
                EVERY,
                || Ok(()),
                || {
                    granted.set(granted.get() + 1);
                    if granted.get() == 1 {
                        Err(not_made.into())
                    } else {
                        Ok(())
                    }
                },
            );
            assert_eq!(done, Ok(()), "{not_made}");
            assert_eq!(granted.get(), 2, "{not_made}");
        }
    }

    /// A handshake the server answered and refused -- its certificate not
    /// the internal CA's, or not its name -- is its answer, and fails at
    /// once: only one the peer cut is a connection not made.
    #[test]
    fn a_grant_whose_server_fails_its_certificate_fails_at_once() {
        for refused in [
            "the migrating role could not connect: error performing TLS handshake: invalid peer \
             certificate: UnknownIssuer",
            "the migrating role could not connect: error performing TLS handshake: invalid peer \
             certificate: NotValidForName",
            "the migrating role could not connect: error performing TLS handshake: server does \
             not support TLS",
        ] {
            let granted = Cell::new(0);
            let done = grant_once_connected(
                "the database",
                Instant::now(),
                AT_MOST,
                EVERY,
                || Ok(()),
                || {
                    granted.set(granted.get() + 1);
                    Err(refused.into())
                },
            );
            assert_eq!(done, Err(refused.to_string()));
            assert_eq!(granted.get(), 1, "{refused}");
        }
    }

    /// Finding 3: a session its server ends as the grant reads its schema
    /// (FATAL 57P01) is said with its cause, and so read as a cut-off: the
    /// client's own word for it is "db error".
    #[test]
    fn a_grant_ended_by_its_server_as_it_reads_its_schema_is_read_as_cut_off() {
        let port = super::reach::fakes::starts_and_ends_the_first_query();
        let said = super::grant_serving(
            &format!("postgres://migrator@127.0.0.1:{port}/meridian?sslmode=disable"),
            "postgres://serving@127.0.0.1/meridian",
        )
        .unwrap_err();
        assert!(
            said.starts_with("the migrating role's schema could not be read: "),
            "{said}"
        );
        assert!(
            said.contains("terminating connection due to administrator command"),
            "its cause is not said: {said}"
        );
        assert!(super::cut_off(&said), "not read as a cut-off: {said}");
    }

    /// Review c5s L3: a migration cut off near the end of its bound, applied
    /// again, waits for the schema lock its cut-off session still holds only
    /// for what is left of the bound, so the two bounds nest rather than add.
    #[test]
    fn a_migration_applied_again_waits_for_its_lock_within_what_is_left_of_its_bound() {
        let at_most = Duration::from_secs(2);
        let started = std::time::Instant::now();
        let migrated = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            at_most,
            EVERY,
            || Ok(()),
            |(), lock_waits| {
                migrated.set(migrated.get() + 1);
                if migrated.get() == 1 {
                    std::thread::sleep(at_most - Duration::from_millis(200));
                    return Err("the book is unavailable: connection closed".into());
                }
                // The lock the cut-off session holds, waited for as
                // take_schema_lock does: refused once its wait is spent.
                std::thread::sleep(lock_waits);
                Err("the book is unavailable: canceling statement due to lock timeout".into())
            },
        );
        let waited = started.elapsed();
        assert!(done.is_err(), "the lock was taken: {done:?}");
        assert_eq!(migrated.get(), 2, "it was not applied again");
        assert!(
            waited <= at_most + Duration::from_millis(500),
            "it waited {waited:?}, past its bound of {at_most:?}"
        );
    }

    #[test]
    fn a_database_that_never_answers_is_given_up_on() {
        let tried = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            Duration::from_millis(30),
            EVERY,
            || -> Result<(), Wait> {
                tried.set(tried.get() + 1);
                Err(Wait::NotYet("error connecting to server".into()))
            },
            |(), _| panic!("it migrated without a connection"),
        );
        let said = done.expect_err("it waited for ever");
        assert!(
            said.starts_with("gave up waiting for the database after ")
                && said.ends_with(": error connecting to server"),
            "it did not say what it gave up on, or why: {said}"
        );
        assert!(tried.get() > 1, "it gave up without trying again");
    }

    /// LazyFS run 3 (2026-11-27): the cluster's DNS was down for six minutes
    /// and every store said only "error connecting to server", the Postgres
    /// client's kind, its cause dropped. A name that cannot be looked up is
    /// said as that, by the wait and by the migration's.
    #[test]
    fn a_database_whose_name_cannot_be_looked_up_is_waited_for_saying_so() {
        let url = "postgres://meridian@no-such-host..invalid:5432/meridian";
        for (asked, waits) in [
            ("database_answers", super::database_answers(url)),
            (
                "database_as_released",
                super::database_as_released(url, None),
            ),
        ] {
            match waits {
                Err(Wait::NotYet(said)) => assert!(
                    said.contains("failed to lookup address information"),
                    "{asked} did not say why: {said}"
                ),
                other => {
                    panic!("{asked}: a name that cannot be looked up is waited for: {other:?}")
                }
            }
        }
    }

    /// `asked` on a thread, and its answer where it comes within eight
    /// seconds: an attempt is bounded, so one still out then never is.
    fn within_eight_seconds<T: Send + 'static>(
        asked: impl FnOnce() -> T + Send + 'static,
    ) -> (T, Duration) {
        let (tell, told) = std::sync::mpsc::channel();
        let began = std::time::Instant::now();
        std::thread::spawn(move || {
            let _ = tell.send(asked());
        });
        let answer = told
            .recv_timeout(Duration::from_secs(8))
            .expect("the attempt was still out after 8 s: nothing bounds it but the TCP connect");
        (answer, began.elapsed())
    }

    fn not_yet(waits: Result<(), Wait>) -> String {
        match waits {
            Err(Wait::NotYet(said)) => said,
            other => panic!("it is waited for: {other:?}"),
        }
    }

    /// One attempt is given five seconds start to finish. The client's own
    /// connect timeout covers each address's TCP connect and nothing else:
    /// here a server accepts and never says a word, which held an attempt,
    /// and the component's whole wait, for good. The component's wait and
    /// the migration's both, and the step said is the connection, not the
    /// lookup of a name that was never slow.
    #[test]
    fn a_server_that_accepts_and_says_nothing_is_given_up_on_within_the_attempts_five_seconds() {
        let (port, _ended) = super::reach::fakes::silent();
        let url = format!("postgres://meridian@127.0.0.1:{port}/meridian?sslmode=disable");
        for (asked, attempt) in [
            (
                "database_answers",
                super::database_answers as fn(&str) -> Result<(), Wait>,
            ),
            ("database_as_released", |url: &str| {
                super::database_as_released(url, None)
            }),
        ] {
            let url = url.clone();
            let (waits, took) = within_eight_seconds(move || attempt(&url));
            assert!(took >= Duration::from_secs(4), "{asked}: {took:?}");
            let said = not_yet(waits);
            assert!(
                said.contains("no connection within 5s") && !said.contains("lookup"),
                "{asked}: {said}"
            );
        }
    }

    /// Review-within, finding 1: the migration's wait asks two things of the
    /// connection it made, and they were outside the attempt's bound: a
    /// server that started the session and then froze held it for good.
    #[test]
    fn a_server_that_connects_and_then_answers_nothing_is_given_up_on_within_the_same_bound() {
        let port = super::reach::fakes::starts_and_says_no_more();
        let url = format!("postgres://meridian@127.0.0.1:{port}/meridian?sslmode=disable");
        let (waits, took) = within_eight_seconds(move || super::database_as_released(&url, None));
        assert!(took >= Duration::from_secs(4), "{took:?}");
        let said = not_yet(waits);
        assert!(
            said.starts_with(
                "connected, and what was asked of the database had no answer within 5s"
            ),
            "it did not say which step was out: {said}"
        );
    }

    /// Review-within, findings 2 and 3: an attempt given up on was left on a
    /// thread of its own, its socket open, for as long as the server kept
    /// silent -- one more every seven seconds of a wait that has no end.
    /// Given up on, an attempt now closes its connection and leaves no
    /// thread behind.
    #[test]
    fn an_attempt_given_up_on_closes_its_connection_and_leaves_no_thread() {
        let threads = || std::fs::read_dir("/proc/self/task").map(|tasks| tasks.count());
        let (port, ended) = super::reach::fakes::silent();
        let url = format!("postgres://meridian@127.0.0.1:{port}/meridian?sslmode=disable");
        let before = threads();
        for _ in 0..2 {
            not_yet(super::database_answers(&url));
        }
        for _ in 0..2 {
            ended
                .recv_timeout(Duration::from_secs(1))
                .expect("an attempt given up on kept its connection open");
        }
        // The silent server's own two threads end with their connections.
        std::thread::sleep(Duration::from_millis(200));
        if let (Ok(before), Ok(after)) = (before, threads()) {
            assert!(after <= before, "{} threads were left", after - before);
        }
    }

    /// Review-within, finding 4: the bound is five seconds for each host the
    /// URL names, so a first host that drops what it is sent leaves the
    /// second its share, as it did before one attempt was bounded whole.
    #[test]
    fn a_url_of_two_hosts_reaches_the_second_when_the_first_drops_what_it_is_sent() {
        let (dead, _kept) = super::reach::fakes::drops_connections();
        let live = super::reach::fakes::starts_and_says_no_more();
        let url = format!(
            "postgres://meridian@127.0.0.1:{dead},127.0.0.1:{live}/meridian?sslmode=disable"
        );
        let began = std::time::Instant::now();
        let waits = super::database_answers(&url);
        assert!(waits.is_ok(), "the second host was not reached: {waits:?}");
        assert!(
            began.elapsed() >= Duration::from_secs(4),
            "the first host did not drop what it was sent: {:?}",
            began.elapsed()
        );
    }

    /// The same bound and the same cause where the migration's grant
    /// connects: it had no bound at all, and said only the client's kind.
    #[test]
    fn the_grant_gives_up_on_a_silent_server_within_the_bound_and_says_why_it_cannot_connect() {
        let (port, _ended) = super::reach::fakes::silent();
        let (migrating, serving) = (
            format!("postgres://migrator@127.0.0.1:{port}/meridian?sslmode=disable"),
            "postgres://serving@127.0.0.1/meridian",
        );
        let (granted, took) =
            within_eight_seconds(move || super::grant_serving(&migrating, serving));
        assert!(took >= Duration::from_secs(4), "{took:?}");
        assert_eq!(
            granted.unwrap_err(),
            "the migrating role could not connect: no connection within 5s: the attempt was \
             given up on"
        );
        let said = super::grant_serving(
            "postgres://migrator@no-such-host..invalid:5432/meridian",
            serving,
        )
        .unwrap_err();
        assert!(
            said.contains("failed to lookup address information"),
            "the grant did not say why: {said}"
        );
    }

    /// And where the components' logins are made on the brought database:
    /// its connect was bounded an address at a time, and a server that
    /// accepted and said nothing held the migration for good.
    #[test]
    fn the_components_logins_give_up_on_a_silent_server_within_the_bound() {
        let (port, _ended) = super::reach::fakes::silent();
        for (name, value) in [
            ("MERIDIAN_FIRST_RUN_BROUGHT_HOST", "127.0.0.1"),
            ("MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER", "postgres"),
            ("MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER_PASSWORD", "not-used"),
            ("MERIDIAN_FIRST_RUN_BROUGHT_SERVING_PASSWORD", "not-used"),
        ] {
            std::env::set_var(name, value);
        }
        let url = format!("postgres://serving@127.0.0.1:{port}/meridian?sslmode=disable");
        let (made, took) = within_eight_seconds(move || super::component_logins_on_brought(&url));
        assert!(took >= Duration::from_secs(4), "{took:?}");
        assert_eq!(
            made.unwrap_err(),
            "the brought database could not be reached as its superuser: no connection within \
             5s: the attempt was given up on"
        );
    }

    /// The blocking client's attempt, on a thread of its own: one that would
    /// take a minute is given up on within its limit, and one that answers
    /// in time is answered as it was, a failure said with its cause.
    #[test]
    fn a_blocking_attempt_is_given_up_on_within_its_limit_and_a_failure_keeps_its_cause() {
        #[derive(Debug)]
        struct Failed(std::io::Error);
        impl std::fmt::Display for Failed {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("error connecting to server")
            }
        }
        impl std::error::Error for Failed {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let said = |failed: &Failed| super::reach::with_causes(failed);
        let began = std::time::Instant::now();
        let slow = super::reach::within(
            Duration::from_millis(50),
            || {
                std::thread::sleep(Duration::from_secs(60));
                Ok::<(), Failed>(())
            },
            said,
        );
        assert_eq!(
            slow.unwrap_err(),
            "no connection within 50ms: the attempt was given up on"
        );
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "{:?}",
            began.elapsed()
        );
        assert_eq!(
            super::reach::within(AT_MOST, || Ok::<u8, Failed>(7), said),
            Ok(7)
        );
        let failed = super::reach::within(
            AT_MOST,
            || Err::<(), _>(Failed(std::io::Error::other("no such host"))),
            said,
        );
        assert_eq!(
            failed.unwrap_err(),
            "error connecting to server: no such host"
        );
    }

    #[test]
    fn a_url_that_cannot_be_read_is_not_waited_for() {
        let tried = Cell::new(0);
        let done = migrate_once_connected(
            "the database",
            Instant::now(),
            AT_MOST,
            EVERY,
            || -> Result<(), Wait> {
                tried.set(tried.get() + 1);
                Err(Wait::Refused("the database URL is unreadable".into()))
            },
            |(), _| panic!("it migrated without a connection"),
        );
        assert_eq!(done, Err("the database URL is unreadable".into()));
        assert_eq!(tried.get(), 1);
    }

    /// A broker that never holds this component's subscriptions: it is
    /// restarting, with the same upgrade.
    struct NeverHeld(meridian_bus::MemoryBackend);

    impl meridian_bus::Backend for NeverHeld {
        fn publish(
            &self,
            topic: &str,
            envelope: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            self.0.publish(topic, envelope)
        }
        fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
            self.0.subscribe(pattern)
        }
        fn subscribe_shared(&self, pattern: &str, group: &str) -> meridian_bus::Subscription {
            self.0.subscribe_shared(pattern, group)
        }
        fn dropped(&self) -> u64 {
            self.0.dropped()
        }
        fn subscribed(&self) -> meridian_bus::Settled<'_> {
            Box::pin(async {
                Err(meridian_bus::BusError::HandlerFailed {
                    topic: "the broker".into(),
                    detail: "it does not answer".into(),
                })
            })
        }
    }

    /// Stage T's review, finding 6: a writer that holds its lease and is
    /// still waiting on the broker to hold its subscriptions, told to stop,
    /// stops waiting -- and goes on to give its lease up. Before, it
    /// waited on the broker alone, and the signal ended it where it stood:
    /// its lease lapsed, and the standby recorded a lapse.
    #[tokio::test]
    async fn a_member_told_to_stop_while_the_broker_holds_nothing_stops_waiting_to_serve() {
        let bus = meridian_bus::Bus::single(
            "bor-1",
            std::sync::Arc::new(NeverHeld(meridian_bus::MemoryBackend::new())),
            std::sync::Arc::new(meridian_clock::SystemClock),
        );
        let ready = super::Ready(None);
        let (tell, mut told) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let _ = tell.send(true);
            tell.closed().await;
        });
        let serving = tokio::time::timeout(
            std::time::Duration::from_secs(4),
            ready.serving_on_unless(&bus, &mut told),
        )
        .await;
        assert_eq!(
            serving,
            Ok(false),
            "told to stop, it stopped waiting on the broker, and never said it serves"
        );
        // And one never told serves once the broker holds its subscriptions.
        let held = meridian_bus::Bus::single(
            "bor-1",
            std::sync::Arc::new(meridian_bus::MemoryBackend::new()),
            std::sync::Arc::new(meridian_clock::SystemClock),
        );
        let (_quiet, mut never) = tokio::sync::watch::channel(false);
        assert!(ready.serving_on_unless(&held, &mut never).await);
    }
}
