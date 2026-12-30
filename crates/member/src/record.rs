//! A member's seat in the ownership record (M2 2.1 "Pools", 2.3, 4.1 step
//! 1, 4.6): where the record is, and which seat is this member's. Each call
//! is a session of its own, made afresh and bounded as the generation
//! floor's are ([`crate::floor`]): connected within a store's bounds, each
//! statement within a serving session's. A take is rare: once a takeover,
//! and once a new database timeline.

use std::sync::Arc;

use meridian_changes::generation::Unread;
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

/// [`FLOOR_VAR`]'s value where a deployment keeps no generation floor: one
/// with no Kubernetes API to keep it in, as a compose file's. Said, never
/// left out: a setting left out is a mistake, and refused as one. A pod told
/// it does not start ([`Floor::told`]).
pub const NO_FLOOR: &str = "none";

/// What a member is told of the generation floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Floor {
    /// Nothing: a store that waits for the conductor's raise.
    NotTold,
    /// This deployment keeps none ([`NO_FLOOR`]).
    NotKept,
    /// Its ConfigMap, by name.
    Kept(String),
}

impl Floor {
    /// `said`, [`FLOOR_VAR`]'s value. [`NO_FLOOR`] is refused `in_a_pod`:
    /// there the floor can be kept, and a store's database can hold a
    /// generation the control database lost (M2 10.3).
    pub fn told(said: Option<String>, in_a_pod: bool) -> Result<Self, String> {
        match said {
            None => Ok(Self::NotTold),
            Some(name) if name != NO_FLOOR => Ok(Self::Kept(name)),
            Some(_) if in_a_pod => Err(format!(
                "{FLOOR_VAR} is {NO_FLOOR:?} in a Kubernetes pod: only a deployment outside \
                 Kubernetes keeps no generation floor; here it is the ConfigMap the chart makes \
                 (M2 6.4)"
            )),
            Some(_) => Ok(Self::NotKept),
        }
    }
}

/// How a member opens a session on the record.
pub type Open = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// [`Open`], a session refused for a right its login lacks told by its
/// type: how a [`Seats`] opens its own, and what the lake's pin reads the
/// record's rows on ([`Seats::session_by_type`]).
pub type Opening = dyn Fn() -> Result<postgres::Client, Unread> + Send + Sync;

/// How a process opens its sessions on the record at `url`: by a store's own
/// database configuration, as its component's login.
pub(crate) fn opening(url: &str) -> Result<Arc<Opening>, String> {
    let config = meridian_changes::database_config(url)
        .map_err(|failed| format!("the record's database URL: {failed}"))?;
    let tls = meridian_changes::tls::database_tls()
        .map_err(|failed| format!("the record's database TLS: {failed}"))?;
    Ok(Arc::new(move || crate::floor::opened(&config, tls.clone())))
}

/// How a member holding no seat, a reader, reads the record at [`URL_VAR`]:
/// as its component's own login, which may ([`Seats::from_env`]'s). Each
/// session passes only where the record names its control timeline as
/// answered (M2 6.4): a token read before the raise is of a generation
/// about to end. The look raises nothing and holds no API client. None
/// where the URL is unset. Nothing is connected here.
pub fn reading_from_env() -> Result<Option<Arc<Open>>, String> {
    let Some(url) = crate::var(URL_VAR) else {
        return Ok(None);
    };
    let open = opening(&url)?;
    let look = crate::floor::Look::waiting();
    Ok(Some(Arc::new(move || {
        let mut client = open()?;
        look.on(&mut client)?;
        Ok(client)
    })))
}

/// `read`, a reader's first look at the record, blocking, made again each
/// second until it succeeds: a record that does not answer is waited for.
pub async fn waited_for(read: impl Fn() -> Result<(), String>) {
    let pause = std::time::Duration::from_secs(1);
    let look = || std::future::ready(read());
    crate::until_it_succeeds("the ownership record's first read", pause, pause, look).await;
}

/// A member's seat, and the record it takes it through. Every session its
/// take path opens is looked at first ([`crate::floor::Look`], M2 6.4):
/// no `Seats` is made without the look -- [`Self::from_env`] makes the
/// binaries' -- but a test's ([`Self::through`]).
#[derive(Clone)]
pub struct Seats {
    seat: Seat,
    open: Arc<Opening>,
    look: Arc<crate::floor::Look>,
    /// The token this member last took the seat at, through this `Seats`
    /// or a clone of it: what a re-take answers for (verify-b1-pr2-r3 N1).
    taken: Arc<std::sync::Mutex<Option<Token>>>,
    /// The seat as a take of this process's read it, where that take was
    /// refused or lost and the seat could not be read after, or refused for
    /// what time settles: until its next Lease grant ([`Self::granted`]), or
    /// with no lease its next start, no other holder is taken from (review
    /// rows PR 1 R4 F6 b, R5 F6;
    /// [`meridian_changes::seat::take_items_since_on`]).
    first: Arc<std::sync::Mutex<Option<meridian_changes::seat::Now>>>,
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
    /// no seat (M2 2.1, decision 18). Told the floor, its look raises for a
    /// new control timeline; told none, it waits for that raise and holds
    /// no API client ([`crate::floor::Look::waiting`]; DL 2026-12-21,
    /// condition 4). The conductor told the record and not the floor does
    /// not start ([`raises`]). Told that none is kept ([`NO_FLOOR`]), a
    /// record holding no seat of this store is refused
    /// ([`Self::seeded_where_no_floor_is_kept`]).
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
        let in_a_pod = crate::var("KUBERNETES_SERVICE_HOST").is_some();
        let floor = Floor::told(crate::var(FLOOR_VAR), in_a_pod)?;
        let raises = raises(component, &floor)?;
        let kept = floor != Floor::NotKept;
        let look = match floor {
            Floor::Kept(name) => {
                let floors = crate::floor::KubeFloors {
                    api: Arc::new(crate::lease::KubeLeases::in_cluster(api_within)?),
                    name,
                    deployment: crate::var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default(),
                };
                crate::floor::Look::at(&url, floors, crate::member::member_name())?
            }
            Floor::NotKept if raises => crate::floor::Look::keeping_none(&url)?,
            Floor::NotKept | Floor::NotTold => crate::floor::Look::waiting(),
        };
        let groups = meridian_changes::groups::Groups::from_env()?;
        let open = opening(&url)?;
        let seats = Self {
            seat: Seat {
                store: component.to_string(),
                writer_group: groups.mine(),
                writer_groups: groups.count(),
            },
            open,
            look: Arc::new(look),
            taken: Arc::default(),
            first: Arc::default(),
        };
        if !kept {
            seats.seeded_where_no_floor_is_kept()?;
        }
        Ok(Some(seats))
    }

    /// Refused where the record holds nothing of this seat's store: a local
    /// database whose stores were made before the record was kept there.
    /// Nothing seeds it while its stores run, so a take of the seat would
    /// wait for ever. A record not read is no such database: the take waits
    /// for it, as any does.
    pub fn seeded_where_no_floor_is_kept(&self) -> Result<(), String> {
        match self.newer() {
            Ok(crate::member::Count::NoneYet) => Err(format!(
                "the ownership record holds no seat of {0}: this database was made before the \
                 record was kept here, or its stores were not migrated after the conductor. \
                 Discard it with `docker compose down -v` and migrate again, the conductor \
                 first; or, to keep it, migrate each store again in that order",
                self.seat.store
            )),
            Ok(_) | Err(_) => Ok(()),
        }
    }

    /// Whether this seat's look raises for a new control timeline (a member
    /// told the floor), rather than waiting for that raise.
    pub fn raises(&self) -> bool {
        self.look.raises()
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
            open: Arc::new(move || open().map_err(Unread::Failed)),
            look: Arc::new(look),
            taken: Arc::default(),
            first: Arc::default(),
        }
    }

    /// A session on the record, looked at before anything it answers is
    /// used (M2 6.4): the take's, and the read-back's. One not opened, or
    /// not passed by its look, for a right its login lacks says so by its
    /// type ([`Unread::NoRight`]; SQLSTATE 42501, never the words).
    fn looked(&self) -> Result<postgres::Client, Unread> {
        // A session not opened is the control database not answering: the
        // take is refused naming it (M2 6.1, T12), and the writer keeps
        // what it holds.
        let mut client = (self.open)().map_err(|failed| match failed {
            Unread::Failed(words) => Unread::Failed(meridian_changes::seat::silent(&words)),
            no_right => no_right,
        })?;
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
        self.looked().map_err(String::from)
    }

    /// [`Self::session`], one not opened or not passed by its look for a
    /// right its login lacks told by its type ([`Unread::NoRight`]): what
    /// the lake's pin and the book's owners' read read the record on, so a
    /// right not granted yet is never worded as the control database's
    /// silence (the take-over's rule B as re-ruled, condition 2; CTO
    /// 2026-12-24).
    pub fn session_by_type(&self) -> Result<postgres::Client, Unread> {
        self.looked()
    }

    /// The token this member last took the seat at, through this `Seats`
    /// or a clone of it: a re-take's after a take (4.6). None before its
    /// first take.
    pub fn last_taken(&self) -> Option<Token> {
        *self.taken.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Take the seat for `holder`, saying `why` (4.1 step 1). Blocking.
    ///
    /// INTERIM(v33): a take has no bound of its own, so a writer whose take gets no answer from a control database that still holds the connection waits for as long as it does, and no standby takes over meanwhile (by reading; no test); ended by the proposal for M2 4.1.1(d), since giving up on a write needs its own read-back
    pub fn take(&self, holder: &str, why: &str) -> Result<meridian_changes::seat::Taken, NotTaken> {
        let mut first = self.first.lock().unwrap_or_else(|held| held.into_inner());
        meridian_changes::seat::take_items_since_on(
            &|| self.looked(),
            &self.seat,
            holder,
            why,
            &mut first,
        )
        .inspect(|taken| {
            self.took(taken.token);
        })
        .map_err(|failed| self.named(failed))
    }

    /// A new Lease grant forgets the seat as a take under the last one
    /// read it ([`Self::first`]): the seat is this member's to take from
    /// whoever holds it, another writer that took it since this member's
    /// last take included. M2 4.1 step 4 bars a member deposed by another's
    /// compare-and-set from that seat "under the same Lease grant" only
    /// (I5). Kept across grants, a member that gave its Lease back
    /// after a take of unknown outcome -- the database's primary changing
    /// under it -- was answered "another took it" at its next rightful
    /// take, perhaps hours later, and ended its process (DL 2026-12-24,
    /// "PR 254, a take-over while the database changes its primary", R4).
    pub fn granted(&self) {
        *self.first.lock().unwrap_or_else(|held| held.into_inner()) = None;
    }

    /// Whether a take under this grant left the seat as it read it.
    #[cfg(test)]
    pub(crate) fn keeps_a_read(&self) -> bool {
        self.first
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .is_some()
    }

    /// `read` kept as a refused or lost take of this process read it:
    /// what a test plants one with.
    #[cfg(test)]
    pub(crate) fn kept_a_read(&self, read: meridian_changes::seat::Now) {
        *self.first.lock().unwrap_or_else(|held| held.into_inner()) = Some(read);
    }
    /// `token`, kept as the one this member last took the seat at.
    fn took(&self, token: Token) -> Token {
        *self.taken.lock().unwrap_or_else(|held| held.into_inner()) = Some(token);
        token
    }

    /// `failed`, named where this member's sessions hold no seat
    /// ([`named`]), asked on a session of its own -- and only of a take
    /// its login lacks the right to make ([`NotTaken::NoRight`], told by
    /// its type, never its words, wherever the take's session was opened,
    /// looked at or first read), which is never a refusal of the seat:
    /// any other take that fails (a refusal, an answer lost across a
    /// failover) opens no session more than its own, the take's and the
    /// read-back's, and is as it was.
    fn named(&self, failed: NotTaken) -> NotTaken {
        match failed {
            NotTaken::NoRight(words) => NotTaken::NoRight(match (self.open)() {
                Ok(mut client) => named(&mut client, &self.seat.store, words),
                Err(_) => words,
            }),
            other => other,
        }
    }

    /// What the record answers of its store's writer-group count, to this
    /// member's (`ownership_seat_now`; the coordinator's ruling, 2026-12-13):
    /// a standby whose count is not the record's leaves a free lease to one
    /// at the record's count ([`crate::member::Member::deferring_to_newer`]),
    /// since its own take would be refused ("not the owner") and it would
    /// hold the lease taking nothing. A store the record holds no count for
    /// yet -- its migrate has not seeded it -- answers none, which is not
    /// another count ([`crate::member::Count`]). Blocking: the record is
    /// read, and only read: no look, so this read raises nothing.
    pub fn newer(&self) -> Result<crate::member::Count, String> {
        let mut client = (self.open)().map_err(String::from)?;
        let now = meridian_changes::seat::now(&mut client, &self.seat)
            .map_err(|failed| named(&mut client, &self.seat.store, failed))?;
        Ok(crate::member::Count::of(
            now.writer_groups,
            self.seat.writer_groups,
        ))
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
    pub fn take_again(
        &self,
        holder: &str,
        why: &str,
        held: u64,
    ) -> Result<meridian_changes::seat::Taken, NotTaken> {
        let last = *self.taken.lock().unwrap_or_else(|held| held.into_inner());
        let held = last.map_or(held, |token| token.epoch);
        meridian_changes::seat::take_again_on(&|| self.looked(), &self.seat, holder, why, held)
            .inspect(|taken| {
                self.took(taken.token);
            })
            .inspect_err(|not| {
                // Deposed, or as good as: this member steps down (M2 4.1
                // step 4; 4.6).
                if not.steps_down() {
                    // INTERIM(v32): the process's fenced flag set here outlives an attempt at the seat that is given up: where a look re-takes the seat inside an attempt, another member is found to have taken it, and the raise then fails, this member stands by with the flag set, so its next rightful grant steps down once at its first renewal: one restart and one more passing of the Lease, nothing written (by reading; no test shows it); ended by the proposal owed for M2 4.1.1(d) (DL 2026-12-25 12:07, C)
                    meridian_changes::seat_taken_seen();
                }
            })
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

/// Whether `component`, told the record, raises for a new control timeline:
/// where it is told a floor. A store told none waits for that raise (DL
/// 2026-12-21, condition 4), and so does one told that none is kept. The
/// conductor is the raiser in every profile (condition 5): told that none is
/// kept it raises by the record alone ([`crate::floor::raise_by_the_record`]),
/// and told nothing it does not start, since nobody would answer a new
/// control timeline (M2 6.4).
pub fn raises(component: &str, floor: &Floor) -> Result<bool, String> {
    match floor {
        Floor::Kept(_) => Ok(true),
        Floor::NotKept => Ok(component == "conductor"),
        Floor::NotTold if component != "conductor" => Ok(false),
        Floor::NotTold => Err(format!(
            "the conductor takes its seat through the ownership record ({URL_VAR}) and is told \
             no generation floor ({FLOOR_VAR} unset): it raises for every new control timeline, \
             and with no floor nobody would answer one (M2 6.4)"
        )),
    }
}

/// Said by a store's `migrate` once, where no record is named to it: its
/// schema and grants are applied, nothing is seeded and nothing stamped.
fn no_record_named(component: &str) {
    tracing::info!(
        component,
        "no ownership record named ({URL_VAR} unset): no seat seeded"
    );
}

/// What a store's migrate container does once its seed is written and its
/// database's heads are stamped (M2 2.5 rule 2: no seat is taken, and no
/// account placed, until the store's seed has passed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Last {
    /// The store's one container, with nothing across databases to check:
    /// its seed has passed ([`meridian_changes::seat::pass_seed`]).
    Passes,
    /// One of a store's containers: the last of them, as the chart tells
    /// it ([`SEED_CHECK_VAR`]), checks the seed, which passes it.
    ChecksWhereTold,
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

/// What a stamp that `failed` is refused by: ended by a deadlock, in words
/// that name its database and say what to do, for Postgres names no row; any
/// other as it is. It is not tried again by itself
/// ([`crate::seed_once_it_answers`]): the seed is run again by a person.
fn stamp_refused(component: &str, database: u32, generation: u32, failed: &str) -> String {
    if failed.ends_with(" [sqlstate 40P01]") {
        return format!(
            "the stamp of {component}'s database {database} was ended by a deadlock with \
             another writer's transaction. Nothing was stamped. Run migrate again."
        );
    }
    format!(
        "{component}'s heads could not be stamped with the record's generation \
         {generation}: {failed}"
    )
}

/// Seed `component`'s seats in the record at `url` from `epochs`, each
/// writer group's greatest head epoch its migrate found, at `writer_groups`
/// (M2 2.5; `ownership_seed_seat`): what a store's `migrate` does last,
/// after its own schema and grants, as the component's own login. After the
/// seats each item's head in `found.database` (`ownership_seed_assignment`),
/// its shard fences (`ownership_seed_shard`), then the accounts, a batch of
/// [`ACCOUNTS_A_CALL`] a call (`ownership_seed_accounts`); every change row
/// marked backfilled with the store's valid time (M2 2.4). A seat a take
/// has set is left at the epoch its last holder took it at, whatever is
/// found ([`meridian_changes::seat::seed`]): its line here then says a
/// `seat_epoch` below its `from`.
///
/// Then `stamp`, given the record's generation, stamps it on the heads of
/// the database this container applied that are still at generation 0, and
/// only then does the store's seed pass, or its last container check it
/// (M2 2.5 rule 2; DL 2026-12-23, item A): the pass is the one state a take
/// reads, so it says the stamp is made too. Each of a store's containers
/// stamps its own database before it ends, and they run in order, so the
/// last one's check follows every stamp. Passed before it, a take would
/// raise over heads still at generation 0.
///
/// A seed refused -- a group past the count, an epoch at the ceiling, a
/// session holding no seat because the component's own login is not made
/// ([`named`]) -- stops the migration, by name; so does a stamp refused,
/// nothing passed; and so does a pointer head with no open head anywhere,
/// decided by the store's last container once every database has seeded.
/// Answers the record's generation, and the heads stamped with it.
///
/// One attempt, on a session of its own on the record: every call of it
/// takes the greatest again and keeps what the record holds (M2 2.5,
/// "Re-runnable"), and the stamp writes only heads still at 0, so an
/// attempt cut off part-way is made again from its first call.
fn seed_store_once(
    component: &str,
    url: &str,
    writer_groups: u32,
    epochs: &[(u32, i64)],
    found: &Found,
    stamp: impl FnOnce(u32) -> Result<u64, String>,
    last: Last,
) -> Result<(u32, u64), String> {
    crate::serve_database_as(component);
    let config = meridian_changes::database_config(url)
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
    // The heads stamped before the pass, which says they are (above).
    let generation = meridian_changes::seat::now(
        &mut client,
        &Seat {
            store: component.to_string(),
            writer_group: 0,
            writer_groups,
        },
    )?
    .generation;
    let stamped = stamp(generation)
        .map_err(|failed| stamp_refused(component, found.database, generation, &failed))?;
    tracing::info!(
        component,
        database = found.database,
        generation,
        stamped,
        "the heads at no generation are stamped with the record's"
    );
    // The store's last migrate container checks its seed once every
    // database has seeded and been stamped (the chart tells it, [`SEED_CHECK_VAR`]): a
    // pointer head with no open head anywhere stops the migration (M2 2.5).
    if crate::var(SEED_CHECK_VAR).is_some() {
        meridian_changes::seat::check_seed(&mut client, component)?;
        tracing::info!(
            component,
            "the seats' seed is checked: every pointer head has an open head; the store's seed \
             has passed"
        );
    } else if last == Last::Passes {
        meridian_changes::seat::pass_seed(&mut client, component)
            .map_err(|failed| named(&mut client, component, failed))?;
        tracing::info!(component, "the store's seed has passed");
    }
    Ok((generation, stamped))
}

/// Refuses a start of `component` whose own configured counts cannot be
/// served ([`meridian_changes::databases::refuse_unserved`]): asked by each
/// of a store's processes that serves its databases or seeds them, before
/// any database is.
pub fn refuse_unserved_counts(component: &str) -> Result<(), String> {
    meridian_changes::databases::refuse_unserved(
        component,
        meridian_changes::databases::count_from_env(component)?,
        meridian_changes::groups::Groups::from_env()?.count(),
        URL_VAR,
        crate::var(URL_VAR).is_some(),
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
/// keeps the greatest. Then `stamp` stamps that database's heads still at
/// generation 0 with the record's, before the store's seed passes
/// ([`seed_store_once`]). Nothing read where the URL is unset.
///
/// `open` reads the store's URL at `store_url` once, before the seed: this
/// process serves as the component from its seed on ([`seed_store_once`]),
/// and sessions made of what was read before are the migration's own,
/// never ones bounded as the component's serving sessions are. `read`
/// reads the store on a session it makes for the attempt,
/// and the read and the seed are waited for and made again together
/// ([`crate::seed_once_it_answers`]): every attempt seeds what it read
/// itself, and stamps after it. A database handed on cuts the seed and lets a writer of the
/// release before raise its heads in the same moment, and a seed made
/// again from the read before it would stand below them (M2 2.5, "The
/// seed", "Re-runnable").
pub fn seed_groups<S>(
    component: &str,
    store_url: &str,
    open: impl Fn(&str) -> Result<S, String>,
    mut read: impl FnMut(&S, u32, u32, u32) -> Result<Found, String>,
    stamp: impl Fn(u32) -> Result<u64, String>,
) -> Result<(), String> {
    let Some(record_url) = crate::var(URL_VAR) else {
        no_record_named(component);
        return Ok(());
    };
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
    let unread = |failed: String| {
        format!("{component}'s heads could not be read for the ownership record's seed: {failed}")
    };
    let stores = format!("{component}'s database");
    let store =
        crate::seed_once_it_answers(&stores, &[(stores.as_str(), store_url)], || open(store_url))
            .map_err(unread)?;
    crate::seed_once_it_answers(
        &format!("the databases of {component}'s seed"),
        &[
            (stores.as_str(), store_url),
            ("the ownership record's database", record_url.as_str()),
        ],
        || {
            let mut found = read(&store, count, database, databases).map_err(unread)?;
            found.database = database;
            let epochs = std::mem::take(&mut found.epochs);
            seed_store_once(
                component,
                &record_url,
                count,
                &epochs,
                &found,
                &stamp,
                Last::ChecksWhereTold,
            )
        },
    )
    .map(|_| ())
}

/// Seed a captured store's one seat (writer group 0 of 1) from the greatest
/// epoch its heads hold at `store_url` ([`seed_store_once`]): the
/// configuration, instrument and street stores' migrate, last. The heads
/// still at generation 0 are stamped with the record's (M2 2.5; the CTO's
/// check of 2026-12-13) before its seed passes: no head sits at 0 with a
/// live epoch once a take is let through.
pub fn seed_captured(
    spec: &meridian_changes::captured::Spec,
    store_url: &str,
) -> Result<(), String> {
    let Some(record_url) = crate::var(URL_VAR) else {
        no_record_named(spec.component);
        return Ok(());
    };
    // The store's sessions as the migration's, read before this process
    // serves as the component for its seed ([`seed_store_once`]).
    let config = meridian_changes::database_config(store_url)
        .map_err(|failed| format!("the store's database URL: {failed}"))?;
    let tls = meridian_changes::tls::database_tls()
        .map_err(|failed| format!("the store's database TLS: {failed}"))?;
    // Its read, the seed and the stamp waited for and made again together
    // ([`crate::seed_once_it_answers`]): each connects, and the database
    // restarts beside this Job in an upgrade that rolls it. The read is
    // one statement, so made again it reads the heads afresh.
    crate::seed_once_it_answers(
        &format!("the database of {}'s seed", spec.component),
        &[
            (format!("{}'s database", spec.component).as_str(), store_url),
            ("the ownership record's database", record_url.as_str()),
        ],
        || {
            let mut store = crate::floor::session("the store's database", &config, tls.clone())?;
            let epoch = spec.seed_epoch(&mut store).map_err(|failed| {
                format!(
                    "{}'s head epochs could not be read for its seat's seed: {}",
                    spec.component,
                    meridian_changes::serving::described(&failed)
                )
            })?;
            seed_store_once(
                spec.component,
                &record_url,
                1,
                &[(0, epoch)],
                &Found::default(),
                |generation| {
                    spec.stamp_generation(&mut store, generation)
                        .map_err(|failed| meridian_changes::serving::described(&failed))
                },
                Last::Passes,
            )
        },
    )
    .map(|_| ())
}

#[cfg(test)]
mod tests;
