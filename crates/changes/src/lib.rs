//! The change log each store keeps (step 3, plan Track 1;
//! spec/one-data-access-model section 3, "The change log"; rulings 1046,
//! 1056, 1057, 1060).
//!
//! Each partition of each store keeps one ordered log of its committed
//! changes. It is not a new record: it is the store's own committed changes
//! read in their order -- the lake's rows, the book's journal, and for the
//! instrument store, the street store and the conductor's configuration store
//! every row their transactions write, captured in the same transaction
//! ([`captured`]).
//!
//! - **Ordering.** A change takes the next sequence of its partition from the
//!   partition's head row inside its own transaction; a rollback takes it
//!   back, so there are no holes. A follower applies changes in that order.
//! - **Catch-up.** A follower asks for the changes after a sequence on
//!   `platform.{domain}.internal.read-changes`, a page of at most 512 KiB at a
//!   time ([`serve`]), and hears new ones on
//!   `platform.{domain}.internal.changes.{partition}`, published after commit,
//!   at most once ([`publish`]). A delivery missed is caught up by the read,
//!   never inferred.
//! - **Behind retention.** A follower whose sequence is below the partition's
//!   lowest kept is refused naming `after_sequence` ([`ReadError::Behind`]);
//!   it reloads the partition's state at its head and follows from there.
//! - **Fencing.** Each partition's head row carries an `epoch`; a writer
//!   commits only while the head row's epoch is its own, checked under the
//!   lock it already takes ([`Fence`]). A takeover raises it; a deposed
//!   writer's next commit fails.
//! - **Origin.** Every change carries the deployment it was made in (1049).
//!
//! These are component topics and core's own protos: the plugin contract and
//! `CONTRACT_CURRENT` do not move for them.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use meridian_bus::Bus;
pub use meridian_domain::v1::{Change, ReadChangesReply, ReadChangesRequest};
use prost::Message;

pub mod account;
pub mod assignment;
pub mod busy;
pub mod captured;
#[cfg(feature = "scratch")]
pub mod conformance;
pub mod databases;
pub mod feed;
pub mod generation;
pub mod group_commit;
pub mod groups;
pub mod integrity;
pub mod members;
pub mod moves;
pub mod records;
#[cfg(feature = "scratch")]
pub mod scratch;
pub mod seat;
pub mod serving;
pub mod shard_fence;
pub mod timeline;
pub mod tls;
pub mod token;
pub mod transaction;

/// The most a page of changes holds, encoded (1056: 512 KiB pages).
pub const PAGE_MOST: usize = 512 * 1024;

/// The partition every store keeps beside its others for its own control:
/// assignments, takeovers, moves, switches and findings (ruling 1060). The
/// book has kept one since its first migration.
pub const CONTROL: &str = "control";

/// How long a store waits on a database that has stopped answering before
/// it gives the connection up (step 3b; spec section 4): a primary lost
/// mid-connection -- its pod gone, its node cut -- sends no reset, and a
/// connection left to the kernel's defaults waits minutes for one. Each
/// bound is the URL's where it names one.
pub const DATABASE_GIVE_UP: std::time::Duration = std::time::Duration::from_secs(5);

/// A store's database URL read, with the bounds above where it names none,
/// so after a failover the pool's next connection reaches the promoted
/// primary through the database's Service rather than waiting on the old.
pub fn database_config(url: &str) -> Result<postgres::Config, postgres::Error> {
    let mut config: postgres::Config = url.parse()?;
    gives_up(&mut config);
    // TLS where the deployment's internal TLS is on, or the URL asks for
    // it; in the clear, as always, otherwise (ruling 1084).
    tls::database_tls_mode(&mut config, tls::names_ssl_mode(url));
    // A serving process's own login and its session's bounds (section 10a).
    serving::applied(&mut config);
    Ok(config)
}

/// The bounds above, on `config` where it names none: shared by every
/// connection a store opens, its pool's and its change log's tail's.
pub(crate) fn gives_up(config: &mut postgres::Config) {
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(DATABASE_GIVE_UP);
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(DATABASE_GIVE_UP);
    }
    // The kernel's own idle time, two hours, unless the URL said otherwise.
    if config.get_keepalives_idle() == std::time::Duration::from_secs(2 * 60 * 60) {
        config
            .keepalives(true)
            .keepalives_idle(DATABASE_GIVE_UP)
            .keepalives_interval(std::time::Duration::from_secs(2))
            .keepalives_retries(2);
    }
}

/// How many connections a store's pool keeps open while it is idle (PO 67,
/// 2026-11-17). Each one is a database backend held for nothing while the
/// store is quiet, and the desktop footprint (ruling 1058) counts them. A
/// pool still opens more, up to its size, as they are wanted, and each it
/// opens reads the database's timeline first ([`timeline::Watching`]).
pub const IDLE_CONNECTIONS: u32 = 2;

/// A store's pool of at most `size` connections, keeping
/// [`IDLE_CONNECTIONS`] open while idle (fewer where it is smaller). Before
/// PO 67 a pool kept its whole size open from its start.
pub fn pool<M: r2d2::ManageConnection>(size: u32) -> r2d2::Builder<M> {
    let size = size.max(1);
    r2d2::Pool::builder()
        .max_size(size)
        .min_idle(Some(IDLE_CONNECTIONS.min(size)))
}

/// Where a store's members ask a partition's changes after a sequence.
pub fn read_changes_topic(domain: &str) -> String {
    format!("platform.{domain}.internal.read-changes")
}

/// Where a store's members hear each new change of a partition.
pub fn changes_topic(domain: &str, partition: &str) -> String {
    format!("platform.{domain}.internal.changes.{partition}")
}

/// Every partition's tail of a domain, as one subscription names it.
pub fn every_changes_topic(domain: &str) -> String {
    format!("platform.{domain}.internal.changes.*")
}

/// The bytes a page may hold for what was asked: 512 KiB where nothing, or
/// more than that, was.
pub fn page_most(asked: u64) -> usize {
    if asked == 0 || asked > PAGE_MOST as u64 {
        PAGE_MOST
    } else {
        asked as usize
    }
}

/// Why a read of changes was not answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// The store keeps no such partition.
    UnknownPartition(String),
    /// The asker is below the partition's lowest kept: it reloads the
    /// partition's state at its head and follows from there.
    Behind {
        after_sequence: u64,
        lowest_kept: u64,
    },
    /// The store could not be read.
    Unavailable(String),
}

/// The words a refusal behind retention starts with, which a follower reads
/// to know it must reload rather than retry.
pub const BEHIND: &str = "after_sequence is behind the partition's lowest kept";

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::UnknownPartition(partition) => {
                write!(f, "no partition {partition} is kept here")
            }
            ReadError::Behind {
                after_sequence,
                lowest_kept,
            } => write!(
                f,
                "{BEHIND}: after_sequence {after_sequence}, lowest kept {lowest_kept}; \
                 reload the partition at its head and follow from there"
            ),
            ReadError::Unavailable(detail) => write!(f, "the store could not be read: {detail}"),
        }
    }
}

impl std::error::Error for ReadError {}

/// What an act is refused with where it needs an item its writer holds and
/// does not serve (M2 4.1, the new owner's side, per item).
pub const NOT_SERVED: &str = "is not served by its writer yet";

/// The words an act needing `item` is refused with, `UNAVAILABLE` and
/// retryably, where its writer holds it and does not serve it, and `why`
/// (DL 2026-12-19: "naming the item and why, and the database only where
/// the database is the cause").
pub fn not_served(item: &str, why: &str) -> String {
    format!("{item} {NOT_SERVED}, and nothing that needs it is decided: {why}")
}

/// Whether a refusal's words say an item its writer does not serve yet
/// ([`not_served`]).
pub fn is_not_served(detail: &str) -> bool {
    detail.contains(NOT_SERVED)
}

/// Whether a refusal's words say the asker is behind retention.
pub fn is_behind(detail: &str) -> bool {
    detail.contains(BEHIND)
}

/// The floor below which a partition's log no longer reaches: its lowest
/// kept sequence, or past its head where it keeps none. An asker after a
/// sequence below `floor - 1` would need changes no longer kept.
pub fn check_kept(after_sequence: u64, lowest_kept: u64, head: u64) -> Result<(), ReadError> {
    let floor = if lowest_kept == 0 {
        head + 1
    } else {
        lowest_kept
    };
    if after_sequence + 1 < floor && after_sequence < head {
        return Err(ReadError::Behind {
            after_sequence,
            lowest_kept,
        });
    }
    Ok(())
}

/// A page of changes being filled: at least one change whatever its size,
/// then as many as fit within the page's bytes.
#[derive(Debug)]
pub struct Page {
    most: usize,
    used: usize,
    pub changes: Vec<Change>,
}

impl Page {
    pub fn new(most: usize) -> Self {
        Self {
            most,
            used: 0,
            changes: Vec::new(),
        }
    }

    /// Take the change if it fits; false once the page is full, the change
    /// left for the next page.
    pub fn take(&mut self, change: Change) -> bool {
        let size = change.encoded_len() + 4;
        if !self.changes.is_empty() && self.used + size > self.most {
            return false;
        }
        self.used += size;
        self.changes.push(change);
        true
    }

    pub fn is_full(&self) -> bool {
        self.used >= self.most
    }
}

/// A store's change log, read a page at a time.
pub trait ChangeLog: Send + Sync {
    /// The changes of `partition` after `after_sequence`, in order, at most
    /// `most_bytes` encoded (and always at least one, where there is one),
    /// with the partition's head, lowest kept and epoch.
    fn read_changes(
        &self,
        partition: &str,
        after_sequence: u64,
        most_bytes: usize,
    ) -> Result<ReadChangesReply, ReadError>;
}

/// Serve `platform.{domain}.internal.read-changes` from `log`.
pub fn serve(bus: &Arc<Bus>, domain: &str, log: Arc<dyn ChangeLog>) {
    // Its reads held to their `read_after` (contract v30, stage B): never
    // answered from behind the watermark a read names, by this log's heads.
    bus.reads_after()
        .keep(domain, Arc::new(LogPosition(Arc::clone(&log))));
    let topic = read_changes_topic(domain);
    let named = topic.clone();
    let serving = interest_key(bus, domain);
    bus.serve(&topic, move |envelope| {
        if envelope.payload_type != "meridian.v1.ReadChangesRequest" {
            return Err(format!(
                "{named} takes meridian.v1.ReadChangesRequest, not {}",
                envelope.payload_type
            ));
        }
        let request = ReadChangesRequest::decode(envelope.payload.as_slice())
            .map_err(|failed| format!("a ReadChangesRequest did not read: {failed}"))?;
        if request.partition.is_empty() {
            return Err("partition is empty; name the partition whose changes are asked".into());
        }
        // A follower asking is a follower holding interest: the tail is
        // published while one does (ruling 1062).
        note_interest(&serving);
        let started = std::time::Instant::now();
        let reply = log
            .read_changes(
                &request.partition,
                request.after_sequence,
                page_most(request.page_size),
            )
            .map_err(|failed| failed.to_string())?;
        tracing::debug!(
            topic = named.as_str(),
            changes = reply.changes.len(),
            head = reply.head,
            bytes = reply.encoded_len(),
            ms = format!("{:.1}", started.elapsed().as_secs_f64() * 1e3),
            "a page of changes read"
        );
        Ok((
            "meridian.v1.ReadChangesReply".to_string(),
            reply.encode_to_vec(),
        ))
    });
}

/// What the tail has published since the process started (ruling 1062):
/// pages, their bytes as published (compressed), the changes they held, and
/// the changes committed while no follower held interest, published as
/// nothing. What the tail's traffic measurement reads.
pub static TAIL_MESSAGES: AtomicU64 = AtomicU64::new(0);
pub static TAIL_BYTES: AtomicU64 = AtomicU64::new(0);
pub static TAIL_CHANGES: AtomicU64 = AtomicU64::new(0);
pub static TAIL_WITHHELD: AtomicU64 = AtomicU64::new(0);

/// The tail's payload: one page, a `ReadChangesReply`, LZ4-compressed with
/// its length before it (ruling 1062: one compressed message per committed
/// transaction, as Postgres ships a commit and Kafka a producer's batch).
pub const TAIL_PAYLOAD: &str = "meridian.v1.ReadChangesReply+lz4";

/// How long a follower's last read keeps the tail published. A standby or
/// reader asks at least once a second (`Member`'s follower), so a follower
/// that stopped asking is gone well within this; with none, the writer
/// publishes nothing (the desktop; ruling 1062).
pub const INTEREST_LASTS: std::time::Duration = std::time::Duration::from_secs(10);

static INTEREST: OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> =
    OnceLock::new();

fn interest(
) -> std::sync::MutexGuard<'static, std::collections::HashMap<String, std::time::Instant>> {
    INTEREST
        .get_or_init(Default::default)
        .lock()
        .expect("the tail's interest is poisoned")
}

/// Which writer a follower's interest is in: this process's bus (one per
/// process; a test may hold several) and the store's domain.
fn interest_key(bus: &Bus, domain: &str) -> String {
    format!("{:p}/{domain}", bus as *const Bus)
}

fn note_interest(key: &str) {
    interest().insert(key.to_string(), std::time::Instant::now());
}

/// Whether a follower of `domain` on this bus asked within
/// [`INTEREST_LASTS`].
pub fn followed(bus: &Bus, domain: &str) -> bool {
    interest()
        .get(&interest_key(bus, domain))
        .is_some_and(|at| at.elapsed() < INTEREST_LASTS)
}

/// Publish one committed transaction's changes on their partition's tail,
/// after commit, at most once: one page (or, past 512 KiB, a page per 512
/// KiB), compressed, saying the sequence it follows (`after`, the
/// partition's head before the transaction) so a follower knows whether it
/// missed one. A member that misses one catches up by the read. Published
/// only while a follower holds interest; with none, nothing (ruling 1062).
pub fn publish(bus: &Bus, domain: &str, after: u64, changes: &[Change]) {
    if changes.is_empty() {
        return;
    }
    // Committed by this process, so a read naming no more is answered with
    // no look at the record (contract v30, stage B).
    for change in changes {
        bus.reads_after()
            .committed(domain, &change.partition, change.sequence);
    }
    if !followed(bus, domain) {
        TAIL_WITHHELD.fetch_add(changes.len() as u64, Ordering::Relaxed);
        return;
    }
    let mut after = after;
    let mut start = 0;
    while start < changes.len() {
        let partition = changes[start].partition.as_str();
        let end = changes[start..]
            .iter()
            .position(|change| change.partition != partition)
            .map_or(changes.len(), |at| start + at);
        let mut page = Page::new(PAGE_MOST);
        for change in &changes[start..end] {
            if !page.take(change.clone()) {
                after = publish_page(
                    bus,
                    domain,
                    partition,
                    after,
                    std::mem::take(&mut page.changes),
                );
                page = Page::new(PAGE_MOST);
                page.take(change.clone());
            }
        }
        publish_page(bus, domain, partition, after, page.changes);
        // A transaction over two partitions does not say where the second
        // starts: its follower reads what it lacks.
        after = 0;
        start = end;
    }
}

/// One page on the tail; answers its head, which the next page follows.
fn publish_page(bus: &Bus, domain: &str, partition: &str, after: u64, changes: Vec<Change>) -> u64 {
    let Some(last) = changes.last() else {
        return after;
    };
    let page = ReadChangesReply {
        head: last.sequence,
        lowest_kept: 0,
        epoch: last.epoch,
        after_sequence: after,
        changes,
    };
    let head = page.head;
    let count = page.changes.len() as u64;
    let payload = lz4_flex::compress_prepend_size(&page.encode_to_vec());
    let topic = changes_topic(domain, partition);
    TAIL_MESSAGES.fetch_add(1, Ordering::Relaxed);
    TAIL_BYTES.fetch_add(payload.len() as u64, Ordering::Relaxed);
    TAIL_CHANGES.fetch_add(count, Ordering::Relaxed);
    if let Err(failed) = bus.publish(&topic, TAIL_PAYLOAD, payload, None, None) {
        // Committed is committed: a follower catches up by the read.
        tracing::warn!(topic, %failed, "a change was committed and not published");
    }
    head
}

/// A page heard on the tail, decompressed and read.
pub fn read_tail(payload_type: &str, payload: &[u8]) -> Result<ReadChangesReply, String> {
    if payload_type != TAIL_PAYLOAD {
        return Err(format!(
            "the tail carries {TAIL_PAYLOAD}, not {payload_type}"
        ));
    }
    let raw = lz4_flex::decompress_size_prepended(payload)
        .map_err(|failed| format!("a page on the tail did not decompress: {failed}"))?;
    ReadChangesReply::decode(raw.as_slice())
        .map_err(|failed| format!("a page on the tail did not read: {failed}"))
}

/// Follow a partition from `after`: read pages until the head, applying each
/// change in order, and answer the sequence reached. A page that does not
/// start where the follower is, or a change out of order, is refused: a hole
/// is never inferred over.
pub fn catch_up<R, A>(mut read: R, mut after: u64, mut apply: A) -> Result<u64, ReadError>
where
    R: FnMut(u64) -> Result<ReadChangesReply, ReadError>,
    A: FnMut(&Change),
{
    loop {
        let page = read(after)?;
        for change in &page.changes {
            if change.sequence <= after {
                return Err(ReadError::Unavailable(format!(
                    "change {} came after {after}: the log is out of order",
                    change.sequence
                )));
            }
            apply(change);
            after = change.sequence;
        }
        if page.changes.is_empty() || after >= page.head {
            return Ok(after);
        }
    }
}

/// The deployment a store's changes are made in: its ID, set once at start
/// from what the chart says (`MERIDIAN_DEPLOYMENT_ID`), and empty where
/// nothing said (a test, a local stack).
static ORIGIN: OnceLock<String> = OnceLock::new();

/// Name this process's deployment, once.
pub fn set_origin(deployment_id: &str) {
    let _ = ORIGIN.set(deployment_id.to_string());
}

/// This process's deployment, as every change it makes carries it.
pub fn origin() -> &'static str {
    ORIGIN.get().map(String::as_str).unwrap_or("")
}

/// This process's member, its pod's name (step 3b): who a store's writer
/// says raised its epoch, where it raises one itself on a new database
/// timeline (contract v30, stage C). Set once by the runtime; empty in a
/// test.
static MEMBER: OnceLock<String> = OnceLock::new();

/// Name this process's member, once.
pub fn set_member(name: &str) {
    let _ = MEMBER.set(name.to_string());
}

/// This process's member.
pub fn member() -> &'static str {
    MEMBER.get().map(String::as_str).unwrap_or("")
}

/// How long a takeover waits for each deposed writer's session it ends to
/// go, in milliseconds (`pg_terminate_backend`'s timeout).
pub const DEPOSED_GONE_WITHIN_MS: i64 = 5_000;

/// End every other session holding a writer's lock on a store's head tables
/// -- a row taken `FOR UPDATE`, or written -- before a takeover raises the
/// epoch there: a deposed writer stopped mid-transaction (its node paused,
/// its process frozen) holds the head row it locked until its own client
/// moves again, and the server never hears it go (the frozen node's kernel
/// still answers TCP). The takeover's raise waited on it for 35 s in CI
/// (#99's ha run 42496994613, node-freeze, under the write driver's load),
/// past the component tier (1048). A transaction ended before its COMMIT is
/// aborted. One whose COMMIT was waiting on a synchronous standby is not:
/// the wait is cancelled and the commit stays, committed locally and seen
/// once its session has gone, and perhaps not on the standby (debug-234,
/// 2026-12-12; Postgres `syncrep.c`). Its writer never hears it answered.
/// What a writer does with that outcome is not settled here: a known gap,
/// M4 stage 1's commit outcomes (v32 A2). Each raise takes its head rows
/// before it reads the epoch, so a raise committed this way is seen, never
/// raised to again. Readers, which take
/// no row lock, are left alone. A session of the store's own role may end
/// another of that role, so no new right is needed. Answers how many ended.
pub fn end_deposed_writers(
    client: &mut impl postgres::GenericClient,
    heads: &[&str],
) -> Result<i64, postgres::Error> {
    let heads: Vec<String> = heads.iter().map(|head| head.to_string()).collect();
    let ended: i64 = client
        .query_one(
            "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid, $2))
               FROM (SELECT DISTINCT l.pid
                       FROM pg_locks l
                      WHERE l.locktype = 'relation' AND l.granted
                        AND l.pid <> pg_backend_pid()
                        AND l.mode IN ('RowShareLock', 'RowExclusiveLock')
                        AND l.relation = ANY (SELECT to_regclass(name)::oid
                                                FROM unnest($1::text[]) AS name)) AS held",
            &[&heads, &DEPOSED_GONE_WITHIN_MS],
        )?
        .get(0);
    if ended > 0 {
        tracing::warn!(
            sessions = ended,
            "ended the deposed writer's sessions still holding the head rows, so the takeover is not held up by them"
        );
    }
    Ok(ended)
}

/// The deployment's clock, as the composition root hands it over: what a
/// captured log dates each change by.
static CLOCK: OnceLock<Arc<dyn meridian_clock::Clock>> = OnceLock::new();

/// Hand this process's clock over, once.
pub fn set_clock(clock: Arc<dyn meridian_clock::Clock>) {
    let _ = CLOCK.set(clock);
}

/// The deployment's time now; 0 where no clock was handed over.
pub fn now_ns() -> i64 {
    CLOCK.get().map_or(0, |clock| clock.now_ns())
}

/// A writer's fencing token (Kleppmann's): the token, `(generation, epoch)`
/// compared in order (M2 3.1), it adopted when it started writing. The store
/// that is the record checks it against the partition's head row under the
/// lock each commit already takes; a takeover raises the head row's, and a
/// deposed writer's next commit fails. The two parts are held together, so
/// no compare reads one part of a token and the other of the next.
#[derive(Debug, Default)]
pub struct Fence {
    /// Absent (0, 0) until adopted.
    token: std::sync::Mutex<Held>,
    /// A token per item where the record answered one above the seat's
    /// (M2 2.3: "the writer holds a token per item (a map)"): an item a
    /// move raised past the seat's epoch. An item not here is held at
    /// [`Fence::token`], as every item is just after a take, whose epoch
    /// is the greatest minted.
    items: std::sync::Mutex<std::collections::BTreeMap<String, token::Token>>,
    /// The items of its seat this writer holds and does not serve, each
    /// with why (M2 4.1, "the new owner's side, per item"; DL 2026-12-19,
    /// an act needing an item its member has not served): an item the take
    /// answered whose database's raise has not committed (E3). Every other
    /// item it holds it serves: raised by its take, or by a commit's raise
    /// of a head the take did not reach (3.3). A commit needing one held
    /// here is refused naming it ([`Fence::serves`]).
    unserved: std::sync::Mutex<std::collections::BTreeMap<String, Unserved>>,
    /// The database the record named for each item of the take (M2 2.3,
    /// A11): where the item is written, found without reading any other
    /// database's head. An item not here is found by its heads (step 3d's
    /// routing): a take not answered with its items.
    placed: std::sync::Mutex<std::collections::BTreeMap<String, u32>>,
    /// The greatest token the ownership record was read to hold this same
    /// member's seat at ([`Fence::seat_found_at`]).
    found_at: std::sync::Mutex<token::Token>,
    /// Told to stop, and committing nothing more ([`Fence::stop`]).
    stopped: std::sync::atomic::AtomicBool,
}

/// A writer's token in one store database, and the identity it was made
/// good on there (M2 4.6): one value, so neither is ever read beside the
/// other's successor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Held {
    token: token::Token,
    /// The database's identity ([`timeline::database_identity`]) as the
    /// transaction that raised or adopted the token read it. None between a
    /// take and its raise in this database: the writer has nothing to
    /// present there (3.3).
    good_on: Option<String>,
    /// That take, while its raise here is still to commit: what a look
    /// raises, under the member and the reason it was taken with.
    awaiting: Option<TookOver>,
    /// The identity a raise of it was sent on whose answer was lost: it may
    /// stand there ([`Fence::raise_sent`]).
    sent_on: Option<String>,
    /// The seat is asked for again for this database ([`Fence::retaking`]):
    /// the pair is kept for the look to compare, and not presented.
    retaking: bool,
}

/// Why an item is held unserved.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unserved {
    /// [`not_served`]'s words.
    why: String,
    /// Held as the ownership record had it at this writer's last raise
    /// ([`Fence::hold_as_recorded`]).
    as_recorded: bool,
    /// One held so, whose row the record answered since, and placed here
    /// ([`Fence::record_answered`]).
    answered: bool,
}

impl Unserved {
    fn new(why: String, as_recorded: bool) -> Self {
        Self {
            why,
            as_recorded,
            answered: false,
        }
    }
}

impl Fence {
    pub const fn new() -> Self {
        Self {
            token: std::sync::Mutex::new(Held {
                token: token::Token {
                    generation: 0,
                    epoch: 0,
                },
                good_on: None,
                awaiting: None,
                sent_on: None,
                retaking: false,
            }),
            items: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            unserved: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            placed: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            found_at: std::sync::Mutex::new(token::Token {
                generation: 0,
                epoch: 0,
            }),
            stopped: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.token.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Commit nothing more under this fence: every commit from here is
    /// refused as a fenced one is, whatever the head's epoch (step 3d,
    /// stage T's review, finding 3). What a writer with no lease does when
    /// told to stop while it serves on: its replacement starts beside it
    /// under the same epoch, which fences neither, so the one stopping
    /// stops committing itself, at once and for good. No epoch is raised
    /// and no takeover recorded; this process is not told it was deposed.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    /// Whether [`Fence::stop`] was called.
    pub fn stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// The epoch adopted; 0 if none yet.
    pub fn epoch(&self) -> u64 {
        self.held().token.epoch
    }

    /// The token adopted, both parts; absent (0, 0) if none yet.
    pub fn token(&self) -> token::Token {
        self.held().token
    }

    /// Adopt `epoch` at the generation held: a store whose heads carry no
    /// generation (the in-memory stores), and a sole member's own raise.
    pub fn adopt(&self, epoch: u64) {
        self.held().token.epoch = epoch;
    }

    /// The record's answer to a take, held before its raise in this
    /// database (M2 3.3, 4.6): its tokens, and no identity, so every commit
    /// is refused there until the raise commits. Nothing where the take
    /// names no token, or one no higher than the token held: a take raised
    /// here already, or one a later take passed.
    pub fn hold_taken(&self, by: &TookOver) {
        let Some(token) = by.token else {
            return;
        };
        {
            let mut held = self.held();
            if token <= held.token {
                return;
            }
            *held = Held {
                token,
                good_on: None,
                awaiting: Some(by.clone()),
                sent_on: None,
                retaking: false,
            };
        }
        self.name_items(by);
    }

    /// The take still to be raised in this database, for `group`'s look to
    /// raise ([`timeline::Look::Raise`]): its items as the writer holds
    /// them now, one learnt since ([`Fence::learn`]) at the token and the
    /// database the record answered then.
    pub fn awaiting(&self, group: u32) -> TookOver {
        let held = self.held().clone();
        let by = held.awaiting.unwrap_or_else(|| TookOver {
            member: member().to_string(),
            token: Some(held.token),
            ..TookOver::unnamed(groups::ASSIGNED)
        });
        self.with_learnt(by, group)
    }

    /// The take `by`, of `group`'s seat, with its items as this writer holds
    /// them now: one learnt since the record answered it ([`Fence::learn`])
    /// at the token and the database the record answered then. A takeover
    /// with no token names no items, and none is added.
    pub fn with_learnt(&self, mut by: TookOver, group: u32) -> TookOver {
        if by.token.is_none() {
            return by;
        }
        let items = self.items().clone();
        let placed = self.placed();
        for (item, token) in items {
            let mut assigned = assignment::Assigned {
                writer_group: group,
                database: placed.get(&item).copied(),
                moving_to: None,
                token,
                closed_sequence: None,
            };
            match by.items.iter_mut().find(|held| held.item == item) {
                Some(held) => {
                    assigned.closed_sequence = held.assigned.closed_sequence;
                    held.assigned = assigned;
                }
                None => by.items.push(assignment::ItemToken { item, assigned }),
            }
        }
        by
    }

    /// Adopt what a take's raise committed in this database: `token`, made
    /// good on `identity`, both as the raise answered them, and each item's
    /// token above the seat's (M2 2.3, 4.1 step 1), replacing every item's
    /// held before. A takeover with no token names no items.
    pub fn adopt_raised(&self, by: &TookOver, token: token::Token, identity: String) {
        {
            let mut held = self.held();
            // A look took the seat again meanwhile: that one stands.
            if held.token > token {
                return;
            }
            *held = Held {
                token,
                good_on: Some(identity),
                awaiting: None,
                sent_on: None,
                retaking: false,
            };
        }
        // A take whose raise committed here serves every item it raised.
        if by.token.is_some() {
            self.unserved().clear();
            self.name_items(by);
        }
    }

    /// What this writer presents for `item` in this database: its token for
    /// it ([`Fence::token_of`]) and the identity its tokens there were made
    /// good on, read as one. A commit compares both, and writes this token
    /// and no other read of it: a take answered meanwhile is not raised here
    /// yet.
    pub fn presented(&self, item: &str) -> (token::Token, Option<String>) {
        let (seat, good_on) = self.presented_seat();
        (self.at_least(seat, item), good_on)
    }

    /// [`Fence::presented`] of the seat itself: what a commit under the
    /// group's own row presents.
    pub fn presented_seat(&self) -> (token::Token, Option<String>) {
        let held = self.held().clone();
        (held.token, held.good_on.filter(|_| !held.retaking))
    }

    /// Present nothing in this database from here: its look asks the record
    /// for the seat again (M2 4.6), and between the record's answer and
    /// [`Fence::hold_taken`] an item can be opened here at the new take's
    /// token, which the pair held before is not good for. Until a take is
    /// held or raised here, or a look finds the pair good after all
    /// ([`Fence::still_good`]): a seat not taken again commits nothing
    /// ([`timeline::NOT_RETAKEN`]).
    pub fn retaking(&self) {
        self.held().retaking = true;
    }

    /// The pair held is this database's, as its look has just found.
    pub fn still_good(&self) {
        self.held().retaking = false;
    }

    /// The ownership record holds this same member's seat at `token`: where
    /// that is past the take held here, the answer to a later take of its own
    /// was lost ([`Fence::passed`]).
    pub fn seat_found_at(&self, token: token::Token) {
        let mut found = self
            .found_at
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        *found = (*found).max(token);
    }

    /// Whether this member's own later take passed the one held here (M2
    /// 4.6): the next look takes the seat again, though it finds the group's
    /// row and the database's identity as this writer left them. Until a take
    /// at that token or past it is held here, and by nothing else.
    pub fn passed(&self) -> bool {
        let found = *self
            .found_at
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        found > self.token()
    }

    /// The seat's token and the identity it was made good on here, for a
    /// look ([`timeline::look`]).
    pub fn pair(&self) -> (token::Token, Option<String>) {
        let held = self.held().clone();
        (held.token, held.good_on)
    }

    /// A raise of `token` is about to be committed on `identity`, or was and
    /// its answer lost. Until the answer is held, the take may stand there:
    /// on another identity it is never raised, and the seat is taken again
    /// (M2 4.6). Nothing where another token is held, or this one was made
    /// good here.
    pub fn raise_sent(&self, token: token::Token, identity: &str) {
        let mut held = self.held();
        if held.token == token && held.good_on.is_none() {
            held.sent_on = Some(identity.to_string());
        }
    }

    /// The identity the token held was sent to be raised on, its answer not
    /// known ([`Fence::raise_sent`]).
    pub fn sent_on(&self) -> Option<String> {
        self.held().sent_on.clone()
    }

    /// This writer's token made good on `identity` and not what its raise
    /// read, or sent there where no answer came: what a failover leaves it
    /// holding (tests).
    #[doc(hidden)]
    pub fn known_by(&self, identity: &str) {
        let mut held = self.held();
        let known = match held.sent_on {
            Some(_) => &mut held.sent_on,
            None => &mut held.good_on,
        };
        *known = Some(identity.to_string());
    }

    fn items(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, token::Token>> {
        self.items.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Each item of `by`'s take: its token where it is above the seat's, and
    /// the database the record names for it, replacing those held before.
    fn name_items(&self, by: &TookOver) {
        let Some(seat) = by.token else {
            return;
        };
        let mut items = self.items();
        items.clear();
        let mut placed = self.placed();
        placed.clear();
        for held in &by.items {
            if held.assigned.token > seat {
                items.insert(held.item.clone(), held.assigned.token);
            }
            if let Some(database) = held.assigned.database {
                placed.insert(held.item.clone(), database);
            }
        }
    }

    fn placed(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, u32>> {
        self.placed.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// The database the record named for `item` in the take this writer
    /// adopted (A11); none where the take named none for it.
    pub fn placed_in(&self, item: &str) -> Option<u32> {
        self.placed().get(item).copied()
    }

    /// Find `item` by its heads from here: a move between databases let it
    /// go where the take named it (step 3d's pointer, until a move's switch
    /// updates the record: rows part 4). Whether one was named.
    pub fn unplace(&self, item: &str) -> bool {
        self.placed().remove(item).is_some()
    }

    /// Learn `item` from the record's row for it (M2 2.3, 4.2 step 5; DL
    /// 2026-12-20, ruling A): an item moved into this writer's group, its
    /// token the record's answer and its database the row's, beside the
    /// items the take answered. The refreshed map is the learn (7.1's
    /// switch-learn window). A token at or below the seat's is held at the
    /// seat's, as [`Fence::token_of`] holds every item; one below the
    /// item's held already is never taken: the record's tokens only grow.
    pub fn learn(&self, item: &str, token: token::Token, database: Option<u32>) {
        self.items()
            .entry(item.to_string())
            .and_modify(|held| *held = (*held).max(token))
            .or_insert(token);
        match database {
            Some(database) => self.placed().insert(item.to_string(), database),
            None => self.placed().remove(item),
        };
    }

    /// Drop what [`Fence::learn`] took of `item`, its token and its
    /// database, and say to the process that a newer writer holds it
    /// ([`fenced_seen`]), whose member steps down: the open the learn was
    /// for was refused at the head as fenced (M2 3.3, lower; 4.1 step 4;
    /// DL 2026-12-20, rows 5f's stopped questions, B). The item is held at
    /// the seat's token after, as every item never learnt is.
    pub fn unlearn_fenced(&self, item: &str) {
        self.items().remove(item);
        self.placed().remove(item);
        FENCED_SEEN.store(true, Ordering::SeqCst);
    }

    /// The token this writer holds for `item`: the record's answer for it
    /// where one above the seat's was adopted, the seat's otherwise.
    pub fn token_of(&self, item: &str) -> token::Token {
        self.at_least(self.token(), item)
    }

    /// The token held for `item` where it is above `seat`, else `seat`.
    fn at_least(&self, seat: token::Token, item: &str) -> token::Token {
        self.items()
            .get(item)
            .copied()
            .filter(|token| *token > seat)
            .unwrap_or(seat)
    }

    fn unserved(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, Unserved>> {
        self.unserved
            .lock()
            .unwrap_or_else(|held| held.into_inner())
    }

    /// Hold `items` unserved, each with why ([`not_served`]'s words),
    /// replacing those held before: what a take whose raise did not commit
    /// in one of its databases leaves (M2 4.1 step 2, E3).
    pub fn hold_unserved(&self, items: std::collections::BTreeMap<String, String>) {
        let held = |(item, why)| (item, Unserved::new(why, false));
        *self.unserved() = items.into_iter().map(held).collect();
    }

    /// Hold `item` unserved, with why ([`not_served`]'s words), beside
    /// those held already: one insert, never [`Fence::hold_unserved`]'s
    /// replace. What a move leaves its item between its source's let-go
    /// and its open, or its abort and its reopen (M2 4.2 step 5, Abort),
    /// and an item whose open waits on another database (DL 2026-12-19, M2
    /// batch 1219b item 1).
    pub fn hold_one(&self, item: &str, why: String) {
        self.unserved()
            .insert(item.to_string(), Unserved::new(why, false));
    }

    /// [`Fence::hold_one`], for what the ownership record said of `item` at
    /// this writer's raise, which passed it by: placed elsewhere, or short of
    /// its last move's close. Its mover repairs it in another process, so
    /// the store asks the record again before the item's next write
    /// ([`Fence::record_answered`]), and a later raise says it anew
    /// ([`Fence::forget_recorded`]).
    pub fn hold_as_recorded(&self, item: &str, why: String) {
        self.unserved()
            .insert(item.to_string(), Unserved::new(why, true));
    }

    /// Whether `item` is held so.
    pub fn is_held_as_recorded(&self, item: &str) -> bool {
        self.unserved()
            .get(item)
            .is_some_and(|held| held.as_recorded)
    }

    /// The items held as the record had them ([`Fence::hold_as_recorded`]).
    pub fn held_as_recorded(&self) -> Vec<String> {
        self.unserved()
            .iter()
            .filter(|(_, held)| held.as_recorded)
            .map(|(item, _)| item.clone())
            .collect()
    }

    /// What the record, asked again of `item` with no lock held, said of it:
    /// that it is placed here, or the words it is held with from now on.
    /// Until it is placed here, a write needing the item is refused from
    /// memory. Said of one held as the record had it alone.
    pub fn record_answered(&self, item: &str, placed_here: Result<(), String>) {
        if let Some(held) = self
            .unserved()
            .get_mut(item)
            .filter(|held| held.as_recorded)
        {
            held.answered = placed_here.is_ok();
            if let Err(why) = placed_here {
                held.why = why;
            }
        }
    }

    /// Whether `item` is held so and the record placed it here since.
    pub fn is_record_answered(&self, item: &str) -> bool {
        self.unserved().get(item).is_some_and(|held| held.answered)
    }

    /// Drop every hold of [`Fence::hold_as_recorded`]: another raise of this
    /// writer's has read the record since. The holds for a silent database
    /// and for a move stay.
    pub fn forget_recorded(&self) {
        self.unserved().retain(|_, held| !held.as_recorded);
    }

    /// Serve `items` from here: their database's raise has committed for
    /// this writer at last (4.1 step 2). The open after a move (4.2 step
    /// 5) serves its item the same way (rows part 4).
    pub fn serve<'a>(&self, items: impl IntoIterator<Item = &'a str>) {
        let mut unserved = self.unserved();
        for item in items {
            unserved.remove(item);
        }
    }

    /// Serve each of `items` still held for the words beside it: its silent
    /// database's raise has committed (4.1 step 2). One held since for
    /// another reason -- behind its last move's close, placed elsewhere,
    /// under a move -- stays held.
    pub fn serve_held_for(&self, items: &std::collections::BTreeMap<String, String>) {
        self.unserved()
            .retain(|item, held| items.get(item) != Some(&held.why));
    }

    /// Whether this writer serves `item` (M2 4.1, the new owner's side, per
    /// item): refused where it holds it unserved, with the words naming the
    /// item and why, the database where the database is the cause. Never
    /// [`Fenced`]: nothing newer took it, and the writer does not step down.
    pub fn serves(&self, item: &str) -> Result<(), String> {
        match self.unserved().get(item) {
            Some(held) => Err(held.why.clone()),
            None => Ok(()),
        }
    }

    /// [`Fence::compare_token`] with the token a commit read once for its
    /// item (M2 3.3), beside the identity it was made good on
    /// ([`Fence::presented`]).
    pub fn compare_presented(
        &self,
        presented: token::Token,
        head: token::Token,
    ) -> Result<Admitted, Fenced> {
        self.compare_held(presented, head)
    }

    /// Adopt `token`, which this writer raised on `identity` in the
    /// transaction `commit` commits, before that commit can be read: the two
    /// as one, or neither. Where it fails, what was held before is kept (PR
    /// CI 44283011761). A commit of this writer's own that waits behind the
    /// raise's locks reads the raised head row the moment it lands: adopted
    /// only after, that commit was refused as fenced by a newer writer, and
    /// the member stepped down from its own raise. Where a later take is held
    /// here by then, from a look of another of the seat's databases (M2 4.6),
    /// that one stands, still to be raised.
    pub fn adopt_committing_on<T, E>(
        &self,
        token: token::Token,
        identity: String,
        commit: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let raised = Held {
            token,
            good_on: Some(identity.clone()),
            awaiting: None,
            sent_on: None,
            retaking: false,
        };
        let before = {
            let mut held = self.held();
            if held.token > token {
                drop(held);
                return commit();
            }
            std::mem::replace(&mut *held, raised.clone())
        };
        let committed = commit();
        if committed.is_err() {
            let mut held = self.held();
            if *held == raised {
                *held = before;
                drop(held);
                self.raise_sent(token, &identity);
            }
        }
        committed
    }

    /// Adopt `epoch` where nothing was adopted yet, and answer the epoch
    /// held, at the generation held: a store whose heads keep no identity
    /// (the in-memory stores).
    pub fn adopt_once(&self, epoch: u64) -> u64 {
        let generation = self.token().generation;
        self.adopt_once_held(token::Token { generation, epoch }, None)
            .epoch
    }

    /// Adopt `token` where nothing was adopted yet, and answer the one held:
    /// one this writer's group's row keeps as made good on `identity`, the
    /// database's now (M2 4.6, "a start").
    pub fn adopt_once_on(&self, token: token::Token, identity: String) -> token::Token {
        self.adopt_once_held(token, Some(identity))
    }

    fn adopt_once_held(&self, token: token::Token, good_on: Option<String>) -> token::Token {
        let mut held = self.held();
        if held.token.epoch == 0 {
            *held = Held {
                token,
                good_on,
                awaiting: None,
                sent_on: None,
                retaking: false,
            };
        }
        held.token
    }

    /// [`Fence::compare_token`] against a head that holds only an epoch, at
    /// the generation this writer holds: the in-memory stores'.
    pub fn compare(&self, head_epoch: u64) -> Result<Admitted, Fenced> {
        let generation = self.token().generation;
        self.compare_token(token::Token {
            generation,
            epoch: head_epoch,
        })
    }

    /// The compare a commit makes under the head row's lock (M2 3.3), this
    /// writer's token against the head's `head`, generation then epoch:
    /// lower than the head, refused, nothing written, and said to the
    /// process ([`fenced_seen`]), whose member steps down; equal, it passes
    /// ([`Admitted::Held`]); higher, the caller raises the head to this
    /// writer's token in the same transaction and passes
    /// ([`Admitted::Raises`], the whole token compared). Sound
    /// because a writer holds only a token the record answered for its
    /// seat, and those only grow: one higher than the head's is genuine and
    /// newer. Under the eager takeover (4.1) the raise is the backstop, for
    /// a head the takeover did not reach. A writer told to stop passes
    /// nothing.
    pub fn compare_token(&self, head: token::Token) -> Result<Admitted, Fenced> {
        self.compare_held(self.token(), head)
    }

    fn compare_held(&self, mine: token::Token, head: token::Token) -> Result<Admitted, Fenced> {
        if self.stopped() {
            return Err(Fenced::stopped(head));
        }
        match mine.cmp(&head) {
            std::cmp::Ordering::Equal => Ok(Admitted::Held),
            std::cmp::Ordering::Greater if mine.epoch != 0 => Ok(Admitted::Raises(mine)),
            std::cmp::Ordering::Greater => Err(Fenced { mine, head }),
            std::cmp::Ordering::Less => {
                if mine.epoch != 0 {
                    FENCED_SEEN.store(true, Ordering::SeqCst);
                }
                Err(Fenced { mine, head })
            }
        }
    }
}

/// How a commit's compare passed ([`Fence::compare`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admitted {
    /// The head holds this writer's epoch.
    Held,
    /// The head is below this writer's token: raise it to this one, both
    /// parts, in the commit's transaction, then commit. The whole token
    /// compared, from the one read of the fence the compare made (M2 2.3:
    /// no part read again, which a raise between two reads would tear).
    Raises(token::Token),
}

/// Who took a store's partitions over, and why: written as the store's
/// `WriterTookOver` record in the same transaction that raises the epoch
/// (step 3b; spec/a-deployment-scales-out-and-fails-over-by-configuration
/// section 3; decisions/031). Kept for good, one per epoch raised.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TookOver {
    /// The member taking over: its pod's name.
    pub member: String,
    /// The member that held the lease before, its pod's name; empty where
    /// none did or it is not known (contract v30, stage D: the record's
    /// `previous_member`).
    pub previous: String,
    /// Why: the lease lapsed, the writer released it, or nobody held it.
    pub why: String,
    /// When, in the deployment's time.
    pub at_ns: i64,
    /// The token the record answered the member's take of its seat with
    /// (M2 2.3, 4.1 step 1): the store raises its heads to its epoch, and
    /// mints none. None where no seat was taken through the record.
    pub token: Option<token::Token>,
    /// The seat's group's items as the take answered them, each with its
    /// token and database (M2 2.3, 4.1 step 1): the store raises each
    /// item's head to that item's token, and its writer holds a token per
    /// item. Empty where no seat was taken through the record, or the
    /// group has none: every head is raised to `token`.
    pub items: Vec<assignment::ItemToken>,
}

impl TookOver {
    /// A takeover where no member is named: a test's, or a store's tool.
    pub fn unnamed(why: &str) -> Self {
        Self {
            member: String::new(),
            previous: String::new(),
            why: why.to_string(),
            at_ns: now_ns(),
            token: None,
            items: Vec::new(),
        }
    }

    /// The token the record answered for `item` where it is above the
    /// seat's ([`TookOver::token`]): an item a move raised past the seat's
    /// epoch (M2 2.3: `greatest(assignment.epoch, seat.epoch)`). None where
    /// the item's token is the seat's, or the item is not among those the
    /// take answered.
    pub fn above_the_seat(&self, item: &str) -> Option<token::Token> {
        let seat = self.token?;
        self.items
            .iter()
            .find(|held| held.item == item)
            .map(|held| held.assigned.token)
            .filter(|token| *token > seat)
    }
}

impl TookOver {
    /// Whether the record names `item` in a database other than `here`
    /// (M2 2.2, A11; 4.1 step 2): a raise in `here` leaves it alone, and
    /// the item is raised where its data lives. False where the take named
    /// no database for it, or did not answer it.
    pub fn lives_elsewhere(&self, item: &str, here: u32) -> bool {
        self.items.iter().any(|held| {
            held.item == item && held.assigned.database.is_some_and(|there| there != here)
        })
    }

    /// Whether the take answered `item`.
    pub fn answers(&self, item: &str) -> bool {
        self.items.iter().any(|held| held.item == item)
    }

    /// The sequence `item`'s last move closed at, as the take answered it;
    /// none where no move switched it, or the take does not hold it.
    pub fn closed_at(&self, item: &str) -> Option<u64> {
        self.items
            .iter()
            .find(|held| held.item == item)
            .and_then(|held| held.assigned.closed_sequence)
    }

    /// [`assignment::Assigned::short_of_close`] of `item` as the take
    /// answered it: none where it did not.
    pub fn short_of_close(&self, item: &str, place: &str, holds: u64) -> Option<String> {
        self.items
            .iter()
            .find(|held| held.item == item)
            .and_then(|held| held.assigned.short_of_close(item, place, holds))
    }

    /// The databases the record names for the take's items, ascending,
    /// each once: where its raise runs (M2 4.1 step 2).
    pub fn databases(&self) -> Vec<u32> {
        let named: std::collections::BTreeSet<u32> = self
            .items
            .iter()
            .filter_map(|held| held.assigned.database)
            .collect();
        named.into_iter().collect()
    }
}

/// The words each takeover is recorded with.
pub const LEASE_LAPSED: &str = "the writer's lease lapsed";
pub const LEASE_RELEASED: &str = "the writer released its lease";
pub const LEASE_FREE: &str = "no member held the lease";
/// A writer with no Lease taking its seat at its process's start (M2 I5;
/// DL 2026-12-21, condition 4). Recorded as a lapse (`reason_of`'s other
/// arm) until the contract names a reason of its own: the words are a
/// candidate.
pub const STARTED: &str = "the writer started, holding no lease";

/// Set once a commit of this process was refused by a newer epoch: another
/// member took the partition over, and this one steps down and follows as a
/// standby (spec/a-deployment-scales-out-and-fails-over-by-configuration
/// section 3, "A frozen writer").
static FENCED_SEEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The ownership record answered that another member took this process's
/// seat since: seen as a commit refused by its epoch is ([`fenced_seen`]).
/// A writer whose database is on another timeline too commits nothing there
/// and reads no newer epoch, so nothing else says it is deposed (M2 4.6).
pub fn seat_taken_seen() {
    FENCED_SEEN.store(true, Ordering::SeqCst);
}

/// Whether a commit of this process was refused by a newer epoch, or its
/// seat's re-take since another member took it ([`seat_taken_seen`]).
pub fn fenced_seen() -> bool {
    FENCED_SEEN.load(Ordering::SeqCst)
}

/// A commit refused by the token: another writer took the partition over.
/// Both tokens whole, generation and epoch (M2 3.4: the refusal carries the
/// token held): a writer at an earlier generation refused by a head whose
/// epoch is below its own reads as what it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fenced {
    pub mine: token::Token,
    pub head: token::Token,
}

/// The words a fenced commit is refused with, everywhere.
pub const FENCED: &str = "fenced: this writer's epoch is no longer the partition's";

/// The words a commit is refused with once its writer was told to stop.
pub const STOPPED: &str = "this writer was told to stop and commits nothing more";

impl Fenced {
    /// `mine` where no epoch refused the commit: its writer was told to
    /// stop, and commits nothing more ([`Fence::stop`]).
    pub const STOPPED: u64 = u64::MAX;

    /// A refusal between two epochs at one generation, 0: an in-memory
    /// store's, or a test's.
    pub fn epochs(mine: u64, head: u64) -> Self {
        Self {
            mine: token::Token {
                generation: 0,
                epoch: mine,
            },
            head: token::Token {
                generation: 0,
                epoch: head,
            },
        }
    }

    /// The refusal of a writer told to stop, by a head at `head`.
    pub fn stopped(head: token::Token) -> Self {
        Self {
            mine: token::Token {
                generation: 0,
                epoch: Self::STOPPED,
            },
            head,
        }
    }

    /// Whether its writer was told to stop: no token refused the commit.
    pub fn was_stopped(&self) -> bool {
        self.mine.epoch == Self::STOPPED
    }

    /// As the bus carries it to the caller: UNAVAILABLE with retry-after 1,
    /// asked again of the writer that serves by then (ruled 2026-11-18,
    /// items 110 and 120; the resilience spec's section 5). Nothing of the
    /// commit was made. What every store answers a fenced commit with
    /// (review-c5n5 F1): in plain words the sidecar said it ABORTED, with
    /// no retry-after.
    pub fn on_the_bus(&self) -> String {
        meridian_bus::refusal_status_retrying(
            meridian_bus::RefusalStatus::Unavailable,
            FENCED_RETRY_SECONDS,
            self,
        )
    }
}

/// How long a caller refused by a fenced writer waits before it asks again
/// ([`Fenced::on_the_bus`]; ruled 2026-11-18, item 120).
pub const FENCED_RETRY_SECONDS: u32 = 1;

impl std::fmt::Display for Fenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.was_stopped() {
            return write!(
                f,
                "{STOPPED}; its group's writer that replaces it commits it: ask again"
            );
        }
        write!(
            f,
            "{FENCED} (this writer's generation {} epoch {}, the partition's generation {} \
             epoch {}); another writer took it over, and this one steps down",
            self.mine.generation, self.mine.epoch, self.head.generation, self.head.epoch
        )
    }
}

impl std::error::Error for Fenced {}

/// How long a migration waits for its schema's advisory lock: the
/// runtime's bound on a migration's wait (MIGRATION_WAITS_AT_MOST).
pub const SCHEMA_LOCK_WAITS_AT_MOST: std::time::Duration = std::time::Duration::from_secs(300);

/// A migration's schema lock (`pg_advisory_lock(key)`, held by the session
/// until it lets it go), waited for at most `wait` (review c5w3 L-c). Cut
/// off by the network alone, a migration's server session lives on holding
/// the lock until its keepalive ends it; the migration applied again
/// (meridian_member::migrate_once_it_answers) would wait for it past its
/// bound. Only the lock's wait is bounded: the migration's own statements
/// wait as they did. Refused past `wait` (SQLSTATE 55P03, lock not
/// available).
pub fn take_schema_lock(
    client: &mut impl postgres::GenericClient,
    key: i64,
    wait: std::time::Duration,
) -> Result<(), postgres::Error> {
    client.batch_execute(&format!(
        "SET lock_timeout = '{}ms'",
        wait.as_millis().max(1)
    ))?;
    let taken = client.execute("SELECT pg_advisory_lock($1)", &[&key]);
    let reset = client.batch_execute("RESET lock_timeout");
    taken?;
    reset
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    reason = "the tests call the bus and wait on it with no transaction open (rule 1 binds transactions)"
)]
mod tests;

/// A store's member's position in its record, for `read_after` (contract
/// v30, stage B): each partition's head, as its change log reads it. A
/// partition the record does not hold is absent, so a read naming it waits.
struct LogPosition(Arc<dyn ChangeLog>);

impl meridian_bus::read_after::Position for LogPosition {
    fn heads(
        &self,
        partitions: &[String],
    ) -> Result<std::collections::HashMap<String, u64>, String> {
        let mut heads = std::collections::HashMap::new();
        for partition in partitions {
            // From past the head: the head alone, no change read.
            match self.0.read_changes(partition, i64::MAX as u64, 1) {
                Ok(reply) => {
                    heads.insert(partition.clone(), reply.head);
                }
                Err(ReadError::UnknownPartition(_)) => {}
                Err(failed) => return Err(failed.to_string()),
            }
        }
        Ok(heads)
    }
}
