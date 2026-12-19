//! A member's seat in the ownership record (M2 2.1 "Pools", 2.3, 4.1 step
//! 1, 4.6): where the record is, and which seat is this member's. Each call
//! is a session of its own, made afresh and bounded as the generation
//! floor's are ([`crate::floor`]): connected within a store's bounds, each
//! statement within a serving session's. A take is rare: once a takeover,
//! and once a new database timeline.

use std::sync::Arc;

use meridian_changes::seat::{NotTaken, Seat};
use meridian_changes::token::Token;

/// Where a seat holder finds the ownership record: the control database's
/// serving URL, the conductor's own (`conductor.database`, else
/// `database`), which the chart hands each seat holder and its migrate.
/// The component connects there as its own login (section 10a). Unset: no
/// seat is taken or seeded, and the store raises by itself.
pub const URL_VAR: &str = "MERIDIAN_CONTROL_DATABASE_URL";

/// The generation floor's ConfigMap, by name, as the chart renders it
/// (`<release>-generation-floor`; the restore orchestrator 5.2): told to
/// every seat holder with a lease, whose look raises through it (M2 6.4).
pub const FLOOR_VAR: &str = "MERIDIAN_GENERATION_FLOOR_CONFIG_MAP";

/// How a member opens a session on the record.
pub type Open = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// A member's seat, and the record it takes it through. Every session its
/// take path opens is looked at first ([`crate::floor::Look`], M2 6.4):
/// no `Seats` is made without the look -- [`Self::from_env`] makes the
/// binaries' -- but a test's ([`Self::through`]).
#[derive(Clone)]
pub struct Seats {
    seat: Seat,
    open: Arc<Open>,
    look: Arc<crate::floor::Look>,
    /// The token this member last took the seat at, through this `Seats`
    /// or a clone of it: what a re-take answers for (verify-b1-pr2-r3 N1).
    taken: Arc<std::sync::Mutex<Option<Token>>>,
}

impl std::fmt::Debug for Seats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Seats").field("seat", &self.seat).finish()
    }
}

impl Seats {
    /// `component`'s seat, as the chart says it: through the record at
    /// [`URL_VAR`], connected by a store's own database configuration
    /// ([`meridian_changes::database_config`]: its connect timeout, its TLS)
    /// as the component's own login, its writer group and count from
    /// `MERIDIAN_WRITER_GROUP` and `MERIDIAN_WRITER_GROUPS`; its look
    /// raising through the floor [`FLOOR_VAR`] names, by the API server
    /// within `api_within`, the floor's `deployment` key
    /// `MERIDIAN_DEPLOYMENT_ID` (empty before registration, and no reason
    /// to refuse a take). None where the URL is unset or the component holds
    /// no seat (M2 2.1, decision 18). A seat holder told the record and not
    /// the floor does not start: it would take seats on a control timeline
    /// nobody answered (M2 6.4).
    pub fn from_env(
        component: &str,
        api_within: std::time::Duration,
    ) -> Result<Option<Self>, String> {
        let Some(url) = crate::var(URL_VAR) else {
            return Ok(None);
        };
        if !meridian_changes::serving::SEAT_HOLDERS.contains(&component) {
            return Ok(None);
        }
        let floor = crate::var(FLOOR_VAR).ok_or_else(|| {
            format!(
                "{component} takes its seat through the ownership record ({URL_VAR}) and is told \
                 no generation floor ({FLOOR_VAR} unset): it would take a seat on a control \
                 timeline nobody answered (M2 6.4)"
            )
        })?;
        let floors = crate::floor::KubeFloors {
            api: Arc::new(crate::lease::KubeLeases::in_cluster(api_within)?),
            name: floor,
            deployment: crate::var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default(),
        };
        let look = crate::floor::Look::at(&url, floors, crate::member::member_name())?;
        let groups = meridian_changes::groups::Groups::from_env()?;
        let config = meridian_changes::database_config(&url)
            .map_err(|failed| format!("the record's database URL: {failed}"))?;
        let tls = meridian_changes::tls::database_tls()
            .map_err(|failed| format!("the record's database TLS: {failed}"))?;
        Ok(Some(Self {
            seat: Seat {
                store: component.to_string(),
                writer_group: groups.mine(),
                writer_groups: groups.count(),
            },
            open: Arc::new(move || crate::floor::opened(&config, tls.clone())),
            look: Arc::new(look),
            taken: Arc::default(),
        }))
    }

    /// `seat`, through sessions `open` makes, each looked at by `look`: what
    /// tests stand in. Never in a binary: there every `Seats` is
    /// [`Self::from_env`]'s (the CTO's condition 3c, 2026-12-13).
    #[cfg(any(test, feature = "fakes"))]
    pub fn through<F>(seat: Seat, open: F, look: crate::floor::Look) -> Self
    where
        F: Fn() -> Result<postgres::Client, String> + Send + Sync + 'static,
    {
        Self {
            seat,
            open: Arc::new(open),
            look: Arc::new(look),
            taken: Arc::default(),
        }
    }

    /// A session on the record, looked at before anything it answers is
    /// used (M2 6.4): the take's, and the read-back's.
    fn looked(&self) -> Result<postgres::Client, String> {
        // A session not opened is the control database not answering: the
        // take is refused naming it (M2 6.1, T12), and the writer keeps
        // what it holds.
        let mut client = (self.open)().map_err(|failed| meridian_changes::seat::silent(&failed))?;
        self.look.on(&mut client)?;
        Ok(client)
    }

    /// The seat.
    pub fn seat(&self) -> &Seat {
        &self.seat
    }

    /// A session on the record, looked at first (M2 6.4), as the take's
    /// are: what its store's mover makes each compare-and-set of a move on
    /// (4.2).
    pub fn session(&self) -> Result<postgres::Client, String> {
        self.looked()
    }

    /// The token this member last took the seat at, through this `Seats`
    /// or a clone of it: a re-take's after a take (4.6). None before its
    /// first take.
    pub fn last_taken(&self) -> Option<Token> {
        *self.taken.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Take the seat for `holder`, saying `why` (4.1 step 1). Blocking.
    pub fn take(&self, holder: &str, why: &str) -> Result<meridian_changes::seat::Taken, NotTaken> {
        meridian_changes::seat::take_items(&|| self.looked(), &self.seat, holder, why)
            .inspect(|taken| {
                self.took(taken.token);
            })
            .map_err(|failed| self.named(failed))
    }

    /// `token`, kept as the one this member last took the seat at.
    fn took(&self, token: Token) -> Token {
        *self.taken.lock().unwrap_or_else(|held| held.into_inner()) = Some(token);
        token
    }

    /// `failed`, named where this member's sessions hold no seat
    /// ([`named`]), asked on a session of its own -- and only of a failure
    /// that says its login lacks the right, which is never a refusal of
    /// the seat and stays [`NotTaken::Failed`]: any other take that fails
    /// (a refusal, an answer lost across a failover) opens no session more
    /// than its own, the take's and the read-back's, and is as it was.
    fn named(&self, failed: NotTaken) -> NotTaken {
        match failed {
            NotTaken::Failed(words) if words.contains(meridian_changes::serving::NO_EXECUTE) => {
                NotTaken::Failed(match (self.open)() {
                    Ok(mut client) => named(&mut client, &self.seat.store, words),
                    Err(_) => words,
                })
            }
            other => other,
        }
    }

    /// Whether this member's writer-group count is not the record's for its
    /// store (`ownership_seat_now`; the coordinator's ruling, 2026-12-13): a
    /// standby whose count is not the record's leaves a free lease to one
    /// at the record's count ([`crate::member::Member::deferring_to_newer`]),
    /// since its own take would be refused ("not the owner") and it would
    /// hold the lease taking nothing. A store the record holds no count for
    /// yet -- its migrate has not seeded it -- is not this member's count
    /// either. Blocking: the record is read, and only read: no look, so a
    /// standby raises nothing before it holds the lease.
    pub fn newer(&self) -> Result<bool, String> {
        let mut client = (self.open)()?;
        let now = meridian_changes::seat::now(&mut client, &self.seat)
            .map_err(|failed| named(&mut client, &self.seat.store, failed))?;
        Ok(now.writer_groups != Some(self.seat.writer_groups))
    }

    /// Take it again for `holder`, its holder now (4.6). Blocking.
    ///
    /// A seat a raise of the generation cleared is this member's to take
    /// again where its epoch is the one this member last took it at
    /// through this `Seats` (R5; verify-b1-pr2-r3 N1) -- not `held`, the
    /// epoch the asking store's fence holds: a writer has a fence for each
    /// of its databases, and one lags the record once another's re-take
    /// raised it, or once a re-take landed whose store transaction did
    /// not. `held` answers only where this `Seats` took nothing yet.
    pub fn take_again(&self, holder: &str, why: &str, held: u64) -> Result<Token, NotTaken> {
        let last = *self.taken.lock().unwrap_or_else(|held| held.into_inner());
        let held = last.map_or(held, |token| token.epoch);
        meridian_changes::seat::take_again(&|| self.looked(), &self.seat, holder, why, held)
            .map(|token| self.took(token))
            .map_err(|failed| self.named(failed))
    }
}

/// `failed`, a call on the record that failed for `component`, named where
/// `client`'s session holds no seat (the coordinator and the CTO,
/// 2026-12-13): its own login not made on a database somebody else runs,
/// so the serving role stands in, with the SQL that makes it; or made
/// after the last migrate. As it was otherwise.
fn named(client: &mut postgres::Client, component: &str, failed: String) -> String {
    match meridian_changes::serving::seat_holder_refused(client, component) {
        Some(refused) => format!("{refused} ({failed})"),
        None => failed,
    }
}

/// Seed `component`'s seats in the record at [`URL_VAR`] from `epochs`,
/// each writer group's greatest head epoch its migrate found, at
/// `writer_groups` (M2 2.5; `ownership_seed_seat`): what a store's `migrate`
/// does last, after its own schema and grants, as the component's own
/// login. Nothing where the URL is unset, said once. A seed refused -- a
/// group past the count, an epoch at the ceiling, a session holding no
/// seat because the component's own login is not made ([`named`]) --
/// stops the migration, by name; and so does a pointer head with no open
/// head anywhere, decided by
/// the store's last container once every database has seeded. Answers the
/// record's generation after, which the store then stamps on its heads
/// still at 0 (M2 2.5, 3.1); none where the URL is unset.
pub fn seed_from_env(
    component: &str,
    writer_groups: u32,
    epochs: &[(u32, i64)],
) -> Result<Option<u32>, String> {
    seed_store_from_env(component, writer_groups, epochs, &Found::default())
}

/// What a store's migrate found in the database it applied, for the
/// record's seed (M2 2.5): each writer group's epoch, for its seat; each
/// item's head, in database `database`; and, for the book, each account's
/// partition as the journals keep it.
#[derive(Debug, Clone, Default)]
pub struct Found {
    pub epochs: Vec<(u32, i64)>,
    pub database: u32,
    pub heads: Vec<meridian_changes::assignment::Head>,
    pub accounts: Vec<meridian_changes::account::Placed>,
    /// The shard fences it keeps (M2 2.5, "shard fences included").
    pub shards: Vec<meridian_changes::seat::ShardFence>,
}

/// How many accounts' rows one call of the accounts' seed makes: set-based,
/// never one round trip an account (DL 2026-11-28 P5: 100k at v32).
pub const ACCOUNTS_A_CALL: usize = 10_000;

/// How many of the accounts the record places elsewhere than the journals
/// a migrate names one by one; the rest it counts.
const DIFFERENCES_NAMED: usize = 100;

/// [`seed_from_env`], and after the seats each item's head in
/// `found.database` (`ownership_seed_assignment`), its shard fences
/// (`ownership_seed_shard`), then the accounts, a
/// batch of [`ACCOUNTS_A_CALL`] a call (`ownership_seed_accounts`); every
/// change row marked backfilled with the store's valid time (M2 2.4). The
/// last container's check follows them all.
fn seed_store_from_env(
    component: &str,
    writer_groups: u32,
    epochs: &[(u32, i64)],
    found: &Found,
) -> Result<Option<u32>, String> {
    let Some(url) = crate::var(URL_VAR) else {
        tracing::info!(
            component,
            "no ownership record named ({URL_VAR} unset): no seat seeded"
        );
        return Ok(None);
    };
    crate::serve_database_as(component);
    let config = meridian_changes::database_config(&url)
        .map_err(|failed| format!("the record's database URL: {failed}"))?;
    let tls = meridian_changes::tls::database_tls()
        .map_err(|failed| format!("the record's database TLS: {failed}"))?;
    let mut client = crate::floor::opened(&config, tls)?;
    for (group, epoch) in epochs {
        let seat = Seat {
            store: component.to_string(),
            writer_group: *group,
            writer_groups,
        };
        let seeded = meridian_changes::seat::seed(&mut client, &seat, *epoch)
            .map_err(|failed| named(&mut client, component, failed))?;
        tracing::info!(
            component,
            writer_group = group,
            writer_groups,
            from = epoch,
            seat_epoch = seeded,
            "the seat is seeded in the ownership record"
        );
    }
    for head in &found.heads {
        let seeded =
            meridian_changes::assignment::seed_head(&mut client, component, found.database, head)
                .map_err(|failed| named(&mut client, component, failed))?;
        if let Some(difference) = &seeded.difference {
            tracing::warn!(component, database = found.database, "{difference}");
        }
        tracing::debug!(
            component,
            item = head.item,
            writer_group = head.writer_group,
            database = found.database,
            from = head.epoch,
            item_epoch = seeded.epoch,
            "the item is seeded in the ownership record"
        );
    }
    // Its shard fences (M2 2.4, 2.5): the record's shard rows at the
    // greatest, the sequence past them. No valid time: a store keeps no
    // time of a shard's take (a gap).
    for fence in &found.shards {
        meridian_changes::seat::seed_shard(
            &mut client,
            &fence.instance,
            fence.shard,
            fence.epoch,
            None,
        )
        .map_err(|failed| named(&mut client, component, failed))?;
    }
    if !found.shards.is_empty() {
        tracing::info!(
            component,
            database = found.database,
            shards = found.shards.len(),
            "the shard fences are seeded in the ownership record"
        );
    }
    let mut made = 0;
    let mut differences = 0;
    for batch in found.accounts.chunks(ACCOUNTS_A_CALL) {
        let seeded = meridian_changes::account::seed_valid_from(&mut client, batch)
            .map_err(|failed| named(&mut client, component, failed))?;
        made += seeded.made;
        // Each one the record places elsewhere: kept, and reported, the
        // first of them by name (M2 4.5, 4.7 step 5).
        for difference in &seeded.differences {
            if differences < DIFFERENCES_NAMED {
                tracing::warn!(component, database = found.database, "{difference}");
            }
            differences += 1;
        }
    }
    if differences > DIFFERENCES_NAMED {
        tracing::warn!(
            component,
            database = found.database,
            differences,
            "{differences} accounts in all are placed by the record in another partition than \
             this database's journals: the record's are kept (M2 4.5); {} are named above",
            DIFFERENCES_NAMED
        );
    }
    if !found.heads.is_empty() || !found.accounts.is_empty() {
        tracing::info!(
            component,
            database = found.database,
            items = found.heads.len(),
            accounts = found.accounts.len(),
            accounts_made = made,
            "the items and accounts are seeded in the ownership record"
        );
    }
    // The store's last migrate container checks its seed once every
    // database has seeded (the chart tells it, [`SEED_CHECK_VAR`]): a
    // pointer head with no open head anywhere stops the migration (M2 2.5).
    if crate::var(SEED_CHECK_VAR).is_some() {
        meridian_changes::seat::check_seed(&mut client, component)?;
        tracing::info!(
            component,
            "the seats' seed is checked: every pointer head has an open head"
        );
    }
    let generation = meridian_changes::seat::now(
        &mut client,
        &Seat {
            store: component.to_string(),
            writer_group: 0,
            writer_groups,
        },
    )?
    .generation;
    Ok(Some(generation))
}

/// A writer that adopts its epoch (a sole member: no lease, no seat) waits
/// here, where a record is named ([`URL_VAR`], what the seed and the stamp
/// are keyed on), until its store's migrate has stamped the record's
/// generation on its heads: `stamped`, the store's own look, at once and
/// every [`crate::WAIT_AGAIN_AFTER`], saying what it waits for as a
/// database or a schema not there yet is said ([`crate::wait_until`]; rule
/// 1051). A head at generation 0 with a record named is a migration not
/// finished, as a schema not applied is (M2 2.5, 3.1: no head sits at 0
/// with a live epoch). Before, a member that started between its migrate's
/// schema and its stamp adopted at generation 0, the stamp moved its head
/// to the record's generation under it, and its next commit was refused
/// as fenced by its own head (debug-245-r7; PR CI 49184770063). The stamp
/// is one statement or one transaction a database, and one-way, so one
/// look that finds it removes the window. No record named: nothing is
/// stamped, generation 0 stays for good, and nothing is waited for.
///
/// `named` is whether a record is, and `every` how often it looks.
/// Whether the stamp is there: false where `told` -- to stop
/// ([`crate::stopping`]) -- says so first: this runs inside the runtime,
/// after the process listens for its signals, and a stamp landing after a
/// stop nobody heard let a member already told to stop adopt, or raise by
/// itself and fence its replacement (review-245-r6 F1). Blocking.
pub(crate) fn wait_for_stamp<S>(
    named: bool,
    component: &str,
    every: std::time::Duration,
    told: &tokio::sync::watch::Receiver<bool>,
    mut stamped: S,
) -> Result<bool, String>
where
    S: FnMut() -> Result<bool, String>,
{
    if !named {
        return Ok(true);
    }
    crate::wait_within_unless(
        &format!("the ownership record's generation on {component}'s heads"),
        None,
        every,
        Some(told),
        || match stamped() {
            Ok(true) => Ok(()),
            Ok(false) => Err(crate::Wait::NotYet(not_stamped(
                component,
                databases_of(component),
            ))),
            Err(failed) => Err(crate::Wait::NotYet(format!(
                "its heads could not be read: {failed}"
            ))),
        },
    )
    .map(|stamped| stamped.is_some())
}

/// What a writer waiting for its stamp says it waits on, and where the
/// cause is while it goes on (rule 1051; review-245-r6 F3): the migrate
/// Job never retries, so one that stopped after this store's schema and
/// before its stamp -- its seed refused, its seed's check, the stamp's own
/// error -- leaves this wait with no end of its own. The Job is the
/// chart's `<release>-migrate-<revision>`; `component`'s container in it
/// stamps database 0, and where the store has `databases` of them, its
/// `<component>-database-<n>` container each one past it.
pub(crate) fn not_stamped(component: &str, databases: u32) -> String {
    let past_the_first = if databases > 1 {
        format!(
            ", or its `{component}-database-<n>` container for a database past the first \
             (n from 1 to {})",
            databases - 1
        )
    } else {
        String::new()
    };
    format!(
        "its migration has not stamped them yet (a head is at generation 0, and \
         {URL_VAR} names a record): this writer adopts no epoch before it has. The stamp is \
         the last step of the `{component}` container of this release's migrate Job \
         (`<release>-migrate-<revision>`){past_the_first}: where this goes on, that \
         container's log says why"
    )
}

/// How many databases the chart gives `component`'s store
/// (`MERIDIAN_<STORE>_DATABASES`), 1 where it says none.
fn databases_of(component: &str) -> u32 {
    crate::var(&meridian_changes::databases::count_var(component))
        .and_then(|said| said.trim().parse().ok())
        .unwrap_or(1)
}

/// Set by the chart on a store's last migrate container, after every one of
/// its databases' (M2 2.5): that container checks the store's seed
/// ([`meridian_changes::seat::check_seed`]).
pub const SEED_CHECK_VAR: &str = "MERIDIAN_SEED_CHECK";

/// Set by the chart on each of a store's migrate containers past its first:
/// the number of the database it applies, `d` of `<store>-database-<d>`
/// (M2 2.5: an item is seeded with the database its head is found in). 0
/// where unset: the store's first container, database 0's.
pub const SEED_DATABASE_VAR: &str = "MERIDIAN_SEED_DATABASE";

/// Seed a store's writer groups' seats, the book's or the lake's, at the
/// count `MERIDIAN_WRITER_GROUPS` says (1 unset), then its items and, for
/// the book, its accounts: what `read` finds in the database this migrate
/// applied, given the count, that database's number ([`SEED_DATABASE_VAR`])
/// and the store's count of databases (`MERIDIAN_<STORE>_DATABASES`, 1
/// unset). Each of the store's databases seeds what it holds; the record
/// keeps the greatest. Nothing read where the URL is unset. Answers the
/// record's generation, as [`seed_from_env`] does.
pub fn seed_groups<F>(component: &str, read: F) -> Result<Option<u32>, String>
where
    F: FnOnce(u32, u32, u32) -> Result<Found, String>,
{
    if crate::var(URL_VAR).is_none() {
        return seed_from_env(component, 1, &[]);
    }
    let count = meridian_changes::groups::Groups::from_env()?.count();
    let databases = databases_of(component);
    let database = match crate::var(SEED_DATABASE_VAR) {
        None => 0,
        Some(said) => said
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|database| *database < databases)
            .ok_or_else(|| {
                format!(
                    "{SEED_DATABASE_VAR} is {said:?}: the number of one of {component}'s \
                     {databases} databases, from 0"
                )
            })?,
    };
    let mut found = read(count, database, databases).map_err(|failed| {
        format!("{component}'s heads could not be read for the ownership record's seed: {failed}")
    })?;
    found.database = database;
    let epochs = std::mem::take(&mut found.epochs);
    seed_store_from_env(component, count, &epochs, &found)
}

/// Seed a captured store's one seat (writer group 0 of 1) from the greatest
/// epoch its heads hold at `store_url` ([`seed_from_env`]): the
/// configuration, instrument and street stores' migrate, last. Then the
/// heads still at generation 0 stamped with the record's (M2 2.5; the
/// CTO's check of 2026-12-13): no head sits at 0 with a live epoch.
pub fn seed_captured(
    spec: &meridian_changes::captured::Spec,
    store_url: &str,
) -> Result<(), String> {
    if crate::var(URL_VAR).is_none() {
        return seed_from_env(spec.component, 1, &[]).map(|_| ());
    }
    let config = meridian_changes::database_config(store_url)
        .map_err(|failed| format!("the store's database URL: {failed}"))?;
    let tls = meridian_changes::tls::database_tls()
        .map_err(|failed| format!("the store's database TLS: {failed}"))?;
    let mut store = crate::floor::opened(&config, tls)?;
    let epoch = spec.seed_epoch(&mut store).map_err(|failed| {
        format!(
            "{}'s head epochs could not be read for its seat's seed: {}",
            spec.component,
            meridian_changes::serving::described(&failed)
        )
    })?;
    let Some(generation) = seed_from_env(spec.component, 1, &[(0, epoch)])? else {
        return Ok(());
    };
    let stamped = spec
        .stamp_generation(&mut store, generation)
        .map_err(|failed| {
            format!(
                "{}'s heads could not be stamped with the record's generation {generation}: {}",
                spec.component,
                meridian_changes::serving::described(&failed)
            )
        })?;
    tracing::info!(
        component = spec.component,
        generation,
        stamped,
        "the heads at no generation are stamped with the record's"
    );
    Ok(())
}
