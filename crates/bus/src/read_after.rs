//! `MessageMeta.read_after` (contract v30, step 3c stage B; W4.4;
//! spec/a-deployment-scales-out-and-fails-over-by-configuration section 5;
//! approved 2026-11-09, the product owner's rulings of 2026-11-10).
//!
//! **Stamped by the sidecar, never by the plugin.** A plugin's sidecar keeps
//! a [`Session`] on its bus: the highest sequence it has seen on each of a
//! store's partitions, from the plugin's acknowledged writes, the deliveries
//! it passed on and the watermark each of its reads was answered at. Every
//! read it asks of that store names them as `read_after`, so read-your-writes
//! and monotonic reads hold for the instance with no plugin-facing field:
//! session consistency.
//!
//! **Never answered from behind it.** A member serving a store's reads keeps
//! its [`Position`] on its bus. A read naming a watermark the member's record
//! has not reached waits for it, up to the member's bound (its
//! `<store>.readyLagMs`) or the call's remaining deadline less [`MARGIN`],
//! whichever is sooner, so the caller is told the answer or the refusal and
//! never runs out its own deadline. One behind by its partition's token alone
//! has a reader's follower look at the store's rows meanwhile ([`Prompts`]).
//! Where the wait ends behind it:
//!
//! - a **reader** member answers from the store's primary database (its
//!   primary's position kept by [`Reads::keep_primary`]), the handler told
//!   so by [`answering_from_primary`] -- once the primary has reached it;
//!   and its follower, told so ([`Reads::left_behind`]), reads what the
//!   member lacks from the writer, so the next read is its own record's;
//! - a **writer**, whose record is the primary, refuses UNAVAILABLE with no
//!   reason code: it can be behind only after a database failover that lost
//!   acknowledged rows, and the caller may ask again.
//!
//! The waits are bounded in number too: a read past [`WAITING_MOST`] waiting
//! at once is refused for load, with its retry-after, as every component's
//! overload is (section 10a). A read naming nothing is answered at once,
//! eventually consistent, its reply's watermark saying how current it is.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use meridian_pb::v1::{PartitionSequence, Watermark};

mod prompts;

pub use prompts::Prompts;

/// How far a partition is, or is asked to be: a sequence, under the token of
/// the partition's owner when it was reached (M2 section 5, rule 1), its
/// `generation` and `epoch`. No token is known where either is 0, as a store
/// that says none, an acknowledged write and a delivery leave them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Head {
    pub generation: u32,
    pub epoch: u64,
    pub sequence: u64,
    /// Whether the row it was read from is let go: a copy a move left in
    /// another database, or the partition itself from its move's close to
    /// its open. Known in the process that read the row, and while the heads
    /// of several databases are merged; no mark, watermark or session says it.
    pub let_go: bool,
}

impl Head {
    fn token(&self) -> Option<(u32, u64)> {
        (self.generation != 0 && self.epoch != 0).then_some((self.generation, self.epoch))
    }

    /// Whether a record here holds all that one at `wanted` did: the token
    /// compared, then the sequence, so a copy that stopped at an old token is
    /// behind, and a sequence from before a restore names none the restored
    /// record took again. By their sequences alone where either says no
    /// token, as every watermark was compared before one carried it.
    pub fn reached(&self, wanted: &Head) -> bool {
        match (self.token(), wanted.token()) {
            (Some(here), Some(asked)) if here != asked => here > asked,
            _ => self.sequence >= wanted.sequence,
        }
    }

    /// Whether a member that stands here answers a read naming `wanted`:
    /// [`Self::reached`], but where it stands at a row let go, which decides
    /// nothing. There it holds what a read of that row's own token, or of
    /// none, names, and is behind any other's, higher or lower.
    // INTERIM(v33): at a reader begun in a move's window that stands at the row let go, a read naming the new owner's token waits its bound and goes to the primary until a look there reads the owner's row: the look's next tick, or as long as the owner's database is silent to that reader; ended by a reader told the owner's token with the changes it hears
    fn answers(&self, wanted: &Head) -> bool {
        let anothers = wanted.token().is_some() && wanted.token() != self.token();
        !(self.let_go && anothers) && self.reached(wanted)
    }

    /// The later of two heads of one partition, its owner's and the copy
    /// another database let go. The one open before one let go, whatever
    /// their sequences: an owner that lost a tail stands below a copy made
    /// before. Of two open, by the token and then the sequence; where one
    /// says no token, the higher sequence, and the one that says a token of
    /// two equal. Of two let go, neither is known to be its owner's: the
    /// higher sequence under no token, which [`Self::over`] takes only where
    /// the record places the partition in neither.
    // INTERIM(v32): the lake's heads say no token, so of two rows of one range both open, a stray beside its owner's, a reader stands at the higher sequence, which may be the stray's; until item A2 has the lake say its owner's token
    pub fn later(self, other: Head) -> Head {
        match (self.let_go, other.let_go) {
            (false, true) => self,
            (true, false) => other,
            (true, true) => Self::closed_at(self.sequence.max(other.sequence)),
            (false, false) => {
                match other.reached(&self) && (!self.reached(&other) || other.epoch != 0) {
                    true => other,
                    false => self,
                }
            }
        }
    }

    /// Each item's head over the `databases` that answered, by number, in
    /// any order: the one its owner's row gives ([`Self::later`]). Where
    /// every row of it is let go, as from a move's close to its open, that of
    /// the database the record names for it (`named`), its move's source,
    /// under the token it was closed under; or the highest under no token
    /// where that gives none. Let go either way, so it decides nothing
    /// ([`Self::is_an_owners`]). The one place several databases' heads are
    /// merged.
    pub fn over<H>(
        databases: impl IntoIterator<Item = (u32, H)>,
        named: impl Fn(&str) -> Option<u32>,
    ) -> HashMap<String, Head>
    where
        H: IntoIterator<Item = (String, Head)>,
    {
        let mut heads: HashMap<String, Head> = HashMap::new();
        let mut placed: HashMap<String, Head> = HashMap::new();
        for (database, held) in databases {
            for (item, head) in held {
                if head.let_go && named(&item) == Some(database) {
                    placed.insert(item.clone(), head);
                }
                let at = heads.entry(item).or_insert(head);
                *at = at.later(head);
            }
        }
        for (item, at) in heads.iter_mut().filter(|(_, at)| at.let_go) {
            let unnamed = Self::closed_at(at.sequence);
            *at = placed.remove(item).unwrap_or(unnamed);
        }
        heads
    }

    /// Of a row let go at `sequence`, under no token.
    fn closed_at(sequence: u64) -> Head {
        Head {
            let_go: true,
            ..sequence.into()
        }
    }

    /// Whether it is its owner's row, under its owner's token: what a reader
    /// holds a partition from. One let go decides nothing, whatever it says.
    pub fn is_an_owners(&self) -> bool {
        !self.let_go && self.epoch != 0
    }

    /// Where a session that stood here stands once it has seen `seen`: at
    /// the later of the two. Which of them is later is not known where one
    /// says no token and the other's sequence is not past it: it stands at
    /// the higher sequence and says no token then, so it is held to no less
    /// than its sequences alone would hold it to.
    // INTERIM(v33): a session that holds a token and then sees a mark with none, at a sequence not past its own, stands at the sequence with no token; a reader on a lost tail under an older token at or past that sequence then answers it without its own write; a reader's mark lacks its token from a failover whose row it could not read until its next look, or its partition's next page; by reading, no test; ended by write acknowledgements that say their token, after which a mark of no token not past the session's own tells it nothing and it keeps its token
    pub fn having_seen(self, seen: Head) -> Head {
        match (self.token(), seen.token()) {
            (Some(_), Some(_)) if self.reached(&seen) => self,
            (Some(_), Some(_)) => seen,
            // At or past what was held with no token: it holds that too.
            (None, Some(_)) if seen.sequence >= self.sequence => seen,
            _ => self.sequence.max(seen.sequence).into(),
        }
    }
}

impl From<u64> for Head {
    /// A sequence with no token known.
    fn from(sequence: u64) -> Self {
        Self {
            sequence,
            ..Self::default()
        }
    }
}

impl From<&PartitionSequence> for Head {
    fn from(at: &PartitionSequence) -> Self {
        Self {
            generation: at.generation,
            epoch: at.epoch,
            sequence: at.sequence,
            let_go: false,
        }
    }
}

impl std::fmt::Display for Head {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.sequence)?;
        match self.token() {
            Some((generation, epoch)) => {
                write!(f, " under generation {generation} epoch {epoch}")
            }
            None => Ok(()),
        }
    }
}

/// What a store's member has reached, per partition, in the record it
/// answers from.
pub trait Position: Send + Sync {
    /// The head of each of `partitions` in this member's record; a partition
    /// it does not hold is absent.
    fn heads(&self, partitions: &[String]) -> Result<HashMap<String, u64>, String>;

    /// The same, each under its owner's token where the store says it: read
    /// with the head, never beside it. What a read's `read_after` is held to.
    fn heads_under_tokens(&self, partitions: &[String]) -> Result<HashMap<String, Head>, String> {
        let heads = self.heads(partitions)?;
        Ok(heads.into_iter().map(|(p, at)| (p, at.into())).collect())
    }

    /// Every partition's head in this member's record, where it reads them
    /// whole: what a reader reconciles with each time its writer answers it
    /// again. None where its record cannot list them.
    fn all_heads(&self) -> Option<Result<HashMap<String, u64>, String>> {
        None
    }

    /// The same, each under its owner's token where the store says it, read
    /// with the head: what a reader takes its token from.
    fn all_heads_under_tokens(&self) -> Option<Result<HashMap<String, Head>, String>> {
        let heads = self.all_heads()?;
        Some(heads.map(|all| all.into_iter().map(|(p, at)| (p, at.into())).collect()))
    }
}

/// A position read whole -- every partition's head in one look, as a store's
/// own `heads` answers -- and narrowed to the partitions asked.
pub struct AllHeads<F>(pub F);

impl<F> Position for AllHeads<F>
where
    F: Fn() -> Result<std::collections::BTreeMap<String, u64>, String> + Send + Sync,
{
    fn heads(&self, partitions: &[String]) -> Result<HashMap<String, u64>, String> {
        let all = (self.0)()?;
        Ok(partitions
            .iter()
            .filter_map(|partition| all.get(partition).map(|head| (partition.clone(), *head)))
            .collect())
    }

    fn all_heads(&self) -> Option<Result<HashMap<String, u64>, String>> {
        Some((self.0)().map(|all| all.into_iter().collect()))
    }
}

/// A position whose partitions are kept in several databases, as a store of
/// several is: `of` reads the heads of the partitions asked, each where it
/// is kept, so a read's wait asks no database that holds none of them (M2
/// 6.2); `all` reads every head, for what reconciles with the whole record.
/// Each under its owner's token where the store's heads say it.
pub struct HeadsOf<P, A> {
    pub of: P,
    pub all: A,
}

impl<P, A, H> Position for HeadsOf<P, A>
where
    P: Fn(&[String]) -> Result<std::collections::BTreeMap<String, H>, String> + Send + Sync,
    A: Fn() -> Result<std::collections::BTreeMap<String, H>, String> + Send + Sync,
    H: Into<Head>,
{
    fn heads(&self, partitions: &[String]) -> Result<HashMap<String, u64>, String> {
        let heads = self.heads_under_tokens(partitions)?;
        Ok(heads.into_iter().map(|(p, at)| (p, at.sequence)).collect())
    }

    fn heads_under_tokens(&self, partitions: &[String]) -> Result<HashMap<String, Head>, String> {
        let heads = (self.of)(partitions)?;
        Ok(heads.into_iter().map(|(p, at)| (p, at.into())).collect())
    }

    fn all_heads(&self) -> Option<Result<HashMap<String, u64>, String>> {
        let heads = self.all_heads_under_tokens()?;
        Some(heads.map(|all| all.into_iter().map(|(p, at)| (p, at.sequence)).collect()))
    }

    fn all_heads_under_tokens(&self) -> Option<Result<HashMap<String, Head>, String>> {
        let heads = (self.all)();
        Some(heads.map(|all| all.into_iter().map(|(p, at)| (p, at.into())).collect()))
    }
}

/// A sidecar's session: what it has seen for its instance, and what each of
/// its reads must not be answered behind.
pub trait Session: Send + Sync {
    /// The watermark a read of `domain`'s store names, if anything has been
    /// seen of it.
    fn read_after(&self, domain: &str) -> Option<Watermark>;

    /// An answer this bus was given to a call on `topic`.
    fn answered(&self, topic: &str, payload_type: &str, payload: &[u8]);

    /// A delivery on `topic` it passed on to its plugin, at `sequence` of
    /// `partition` of the store.
    fn delivered(&self, topic: &str, partition: &str, sequence: u64);
}

/// A member's bound where its chart says none: `<store>.readyLagMs`'s
/// default, five seconds.
pub const BOUND_DEFAULT: Duration = Duration::from_millis(5_000);

/// How many reads may wait for their `read_after` at once in one process:
/// half the bus's handler permits, so reads that wait never hold every turn
/// and the rest keep being answered. One more is refused for load.
pub const WAITING_MOST: usize = meridian_budget::HANDLERS_AT_ONCE / 2;

/// How long a head this member's record was seen at answers for it without
/// a look at the record again: a record only moves forward, but after a
/// database failover that lost acknowledged rows it moved back, and a read
/// past what it holds then is refused within this long.
const LOOKED_FOR: Duration = Duration::from_secs(1);

/// How often a waiting read looks at its member's position again: at first
/// soon, then less often, never less often than this.
const LOOK_MOST: Duration = Duration::from_millis(100);

/// What a read's wait leaves of the call's deadline (ruled 2026-11-10): one
/// second, for a reader's answer from the primary and the answer's way back
/// to the caller. At the default 5 s bound and 5 s call timeout a read waits
/// at most 4 s, so its caller hears the answer or the refusal, never
/// DEADLINE_EXCEEDED.
pub use crate::constants::MARGIN;

thread_local! {
    /// When the call being answered on this thread stops being waited for:
    /// set from its timeout as it arrives, before its turn at the gate.
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };

    /// The read being answered on this thread: the watermark it named, and
    /// whether it is answered from the store's primary database.
    static ANSWERING: RefCell<Option<(Watermark, bool)>> = const { RefCell::new(None) };

    /// Whether the store's primary database answered any part of the read
    /// being answered on this thread without its wait: a reader's record
    /// past with no read replica reached, or what its hot layer did not
    /// hold.
    static PRIMARY_ANSWERED: Cell<bool> = const { Cell::new(false) };

    /// Which read this thread is answering: moved by each [`begin_read`], so
    /// what a store noted of one read (a read replica's snapshot, contract
    /// v30, stage C2) is never taken for the next's.
    static READ: Cell<u64> = const { Cell::new(0) };
}

/// Run `answer` with the call's deadline known to it, the deadline being
/// when its caller stops waiting.
pub fn within_deadline<R>(deadline: Option<Instant>, answer: impl FnOnce() -> R) -> R {
    struct Before(Option<Instant>);
    impl Drop for Before {
        fn drop(&mut self) {
            DEADLINE.set(self.0);
        }
    }
    let _before = Before(DEADLINE.replace(deadline));
    answer()
}

/// The deadline of the call this thread answers, where its caller said one.
pub fn deadline() -> Option<Instant> {
    DEADLINE.with(Cell::get)
}

/// The `read_after` of the read this thread answers, where it named one.
pub fn answering_after() -> Option<Watermark> {
    ANSWERING.with(|held| held.borrow().as_ref().map(|(asked, _)| asked.clone()))
}

/// Whether the read this thread answers is answered from the store's primary
/// database: a reader member behind its `read_after` past its wait.
pub fn answering_from_primary() -> bool {
    ANSWERING.with(|held| held.borrow().as_ref().is_some_and(|(_, primary)| *primary))
}

/// A read begins on this thread: nothing of it answered from the primary
/// yet. [`Bus::serve`] calls it before each store's read; a store's own
/// tests, answering a read with no bus, call it too.
///
/// [`Bus::serve`]: crate::Bus::serve
pub fn begin_read() {
    PRIMARY_ANSWERED.with(|held| held.set(false));
    READ.with(|read| read.set(read.get().wrapping_add(1)));
}

/// Which read this thread is answering, as [`begin_read`] last moved it:
/// what a store keeps of one read is held to it.
pub fn this_read() -> u64 {
    READ.with(Cell::get)
}

/// Part of the read this thread answers was answered from the store's
/// primary database, though it did not wait: a reader member's reply then
/// carries the primary's watermark (spec section 5, "the primary's for an
/// answer from the primary").
pub fn primary_answered_part() {
    PRIMARY_ANSWERED.with(|held| held.set(true));
}

/// Whether the store's primary database answered the read this thread
/// answers, in whole past its wait or in part without one: its reply's
/// watermark is then the primary's.
pub fn answered_by_primary() -> bool {
    answering_from_primary() || PRIMARY_ANSWERED.with(Cell::get)
}

fn answering<R>(asked: &Watermark, from_primary: bool, answer: impl FnOnce() -> R) -> R {
    struct Before(Option<(Watermark, bool)>);
    impl Drop for Before {
        fn drop(&mut self) {
            ANSWERING.set(self.0.take());
        }
    }
    let _before = Before(ANSWERING.replace(Some((asked.clone(), from_primary))));
    answer()
}

/// Where a read held to its `read_after` is answered from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// This member's own record, at or past it.
    Here,
    /// The store's primary database: a reader still behind it.
    FromPrimary,
}

/// The store a topic belongs to: `platform.<domain>.…`.
pub fn domain_of(topic: &str) -> Option<&str> {
    let mut parts = topic.split('.');
    match (parts.next(), parts.next()) {
        (Some("platform"), Some(domain)) if !domain.is_empty() => Some(domain),
        _ => None,
    }
}

/// Whether a topic is a store's read (`platform.<domain>.query.…`).
pub fn is_read(topic: &str) -> bool {
    topic.split('.').nth(2) == Some("query")
}

/// The highest of `at` and each of `seen`, per partition: a session only
/// ever moves forward.
pub fn raise(at: &mut HashMap<String, u64>, seen: impl IntoIterator<Item = (String, u64)>) {
    for (partition, sequence) in seen {
        if partition.is_empty() || sequence == 0 {
            continue;
        }
        let held = at.entry(partition).or_insert(0);
        *held = (*held).max(sequence);
    }
}

/// A watermark of `at`, its partitions in order, each under its owner's
/// token where `at` says it.
pub fn watermark_of<H: Copy + Into<Head>>(at: &HashMap<String, H>) -> Watermark {
    let mut partitions: Vec<PartitionSequence> = at
        .iter()
        .map(|(partition, at)| {
            let at: Head = (*at).into();
            PartitionSequence {
                partition: partition.clone(),
                sequence: at.sequence,
                generation: at.generation,
                epoch: at.epoch,
            }
        })
        .collect();
    partitions.sort_by(|a, b| a.partition.cmp(&b.partition));
    Watermark { partitions }
}

/// The partitions of `asked` that `heads` has not reached
/// ([`Head::answers`]), with what is asked of each and where it is.
pub fn behind<H: Copy + Into<Head>>(
    asked: &Watermark,
    heads: &HashMap<String, H>,
) -> Vec<(String, Head, Head)> {
    asked
        .partitions
        .iter()
        .filter_map(|asked| {
            let wanted = Head::from(asked);
            let at: Head = heads
                .get(&asked.partition)
                .map_or_else(Head::default, |at| (*at).into());
            (!at.answers(&wanted)).then(|| (asked.partition.clone(), wanted, at))
        })
        .collect()
}

/// The heads a store's record was seen at, per partition, and when.
type Looked = HashMap<String, (Head, Instant)>;

/// A bus's part in `read_after`: the positions of the stores it serves the
/// reads of, the bound they wait up to, and the sidecar's session where it
/// is one.
pub struct Reads {
    positions: RwLock<HashMap<String, Arc<dyn Position>>>,
    /// A reader member's store's primary database, per store: where a read
    /// still behind its `read_after` at the end of its wait is answered.
    primaries: RwLock<HashMap<String, Arc<dyn Position>>>,
    /// What this process has itself committed, per store and partition: a
    /// read naming no more than these is answered with no look at the record.
    committed: Mutex<HashMap<String, HashMap<String, u64>>>,
    /// The heads its record was last seen at, per store and partition, and
    /// when: a read naming no more is answered with no look for
    /// [`LOOKED_FOR`], so reads that keep naming a session's watermark cost
    /// the record one look a second, not one each.
    looked: Mutex<HashMap<String, Looked>>,
    bound_ms: AtomicU64,
    waiting: AtomicUsize,
    session: RwLock<Option<Arc<dyn Session>>>,
    /// The stores a read of was answered from the primary past its wait
    /// since the member's follower last asked ([`Reads::left_behind`]): the
    /// member's record is behind its primary there, and stays so where the
    /// partition is not written again.
    left_behind: Mutex<HashMap<String, Instant>>,
    prompts: Prompts,
}

impl Default for Reads {
    fn default() -> Self {
        Self {
            positions: RwLock::new(HashMap::new()),
            primaries: RwLock::new(HashMap::new()),
            committed: Mutex::new(HashMap::new()),
            looked: Mutex::new(HashMap::new()),
            bound_ms: AtomicU64::new(BOUND_DEFAULT.as_millis() as u64),
            waiting: AtomicUsize::new(0),
            session: RwLock::new(None),
            left_behind: Mutex::new(HashMap::new()),
            prompts: Prompts::default(),
        }
    }
}

impl Reads {
    /// Keep `domain`'s reads from being answered behind their `read_after`,
    /// by `position`.
    pub fn keep(&self, domain: &str, position: Arc<dyn Position>) {
        self.positions
            .write()
            .expect("positions poisoned")
            .insert(domain.to_string(), position);
    }

    /// A reader member's store's primary database, `primary` its position:
    /// a read of `domain` still behind its `read_after` when its wait ends is
    /// answered from it, where it has reached it.
    pub fn keep_primary(&self, domain: &str, primary: Arc<dyn Position>) {
        self.primaries
            .write()
            .expect("primaries poisoned")
            .insert(domain.to_string(), primary);
    }

    /// The member's bound: how long a read waits for its `read_after`.
    pub fn set_bound(&self, bound: Duration) {
        self.bound_ms
            .store(bound.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn bound(&self) -> Duration {
        Duration::from_millis(self.bound_ms.load(Ordering::Relaxed))
    }

    /// This process committed `partition` of `domain` to `sequence`.
    // INTERIM(v33): a commit is told with its epoch and no generation, so it is kept by its sequence alone, and a member that committed past a mark of a later token, in a tail since lost, answers the read naming it with no look at the record, until it forgets what it committed as it finds its database's new timeline; until a commit is told under its whole token
    pub fn committed(&self, domain: &str, partition: &str, sequence: u64) {
        let mut committed = self.committed.lock().expect("committed poisoned");
        raise(
            committed.entry(domain.to_string()).or_default(),
            [(partition.to_string(), sequence)],
        );
    }

    /// What this process committed of `domain`, and the heads its record
    /// was last seen at, forgotten: its database moved to a new timeline,
    /// which may have lost some of it (contract v30, stage C), so the next
    /// read looks at the record.
    pub fn forget(&self, domain: &str) {
        self.committed
            .lock()
            .expect("committed poisoned")
            .remove(domain);
        self.looked.lock().expect("looked poisoned").remove(domain);
    }

    /// Whether a read of `domain` was answered from the primary past its
    /// wait since this was last asked: this member's record was behind its
    /// primary's then. A reader's follower asks each time its writer answers
    /// it, and reads what it lacks from the writer. The tail tells a follower
    /// it missed a page only by the partition's next page, so a partition
    /// not written again -- a store's `control`, most of the time -- stayed
    /// behind for good, every read naming it waiting out its bound
    /// (failover-repeat 43697279874, ha run 2: the book's reader, one
    /// behind on `control` from a writer's hand-over to that partition's
    /// next change, a minute later).
    ///
    /// Said with when the earliest such read came, its wait before it: the
    /// member was behind from then, not from when its follower asks
    /// (review-delta A3).
    pub fn left_behind(&self, domain: &str) -> Option<Instant> {
        self.left_behind
            .lock()
            .expect("left behind poisoned")
            .remove(domain)
    }

    /// What the reads held here for their partition's token alone ask of
    /// the member's follower: to look at the rows now.
    pub fn prompts(&self) -> &Prompts {
        &self.prompts
    }

    pub fn set_session(&self, session: Arc<dyn Session>) {
        *self.session.write().expect("session poisoned") = Some(session);
    }

    pub fn session(&self) -> Option<Arc<dyn Session>> {
        self.session.read().expect("session poisoned").clone()
    }

    /// Hold a read of `topic` naming `asked` until the member's record has
    /// reached it: at once where it has, waiting where not -- up to the
    /// bound or the call's remaining deadline less [`MARGIN`], whichever is
    /// sooner -- and then answered from the primary by a reader, or refused
    /// UNAVAILABLE by a writer; refused for load where too many already wait.
    /// Never answered from behind it. A blocking wait, on the handler's
    /// thread.
    pub fn hold(&self, topic: &str, asked: &Watermark) -> Result<Held, String> {
        if asked.partitions.is_empty() {
            return Ok(Held::Here);
        }
        let Some(domain) = domain_of(topic) else {
            return Ok(Held::Here);
        };
        if self.reached_by_own_commits(domain, asked) || self.reached_lately(domain, asked) {
            return Ok(Held::Here);
        }
        let position = self
            .positions
            .read()
            .expect("positions poisoned")
            .get(domain)
            .cloned();
        // A process that keeps no position of the store answers nothing
        // of it but what it serves itself, which is never a store's record.
        let Some(position) = position else {
            return Ok(Held::Here);
        };
        let partitions: Vec<String> = asked
            .partitions
            .iter()
            .map(|p| p.partition.clone())
            .collect();
        let look = |position: &Arc<dyn Position>| -> Result<Vec<(String, Head, Head)>, String> {
            let mut heads = position.heads_under_tokens(&partitions)?;
            // A record itself, a writer's or the primary, is reached by its
            // row's token, let go or not: a reader alone stands behind one.
            let primaries = self.primaries.read().expect("primaries poisoned");
            (heads.values_mut()).for_each(|at| at.let_go &= primaries.contains_key(domain));
            self.saw_heads(domain, &heads);
            Ok(behind(asked, &heads))
        };
        let mut still = look(&position)?;
        if still.is_empty() {
            return Ok(Held::Here);
        }
        let mut asked_of = BTreeSet::new();
        self.prompts.held(domain, &still, &mut asked_of);
        // Behind: wait the bound, or what the call's deadline leaves less
        // the margin, whichever is sooner (ruled 2026-11-10).
        let bound = self.bound();
        let wait = match deadline() {
            Some(deadline) => bound.min(
                deadline
                    .saturating_duration_since(Instant::now())
                    .saturating_sub(MARGIN),
            ),
            None => bound,
        };
        if !wait.is_zero() {
            let waiting = self.waiting.fetch_add(1, Ordering::AcqRel) + 1;
            let _left = Leave(&self.waiting);
            if waiting > WAITING_MOST {
                return Err(crate::backend::overloaded(&meridian_budget::Overloaded {
                    retry_after_seconds: bound.as_secs().clamp(1, 30) as u32,
                    words: format!(
                        "overloaded: {topic} waits behind its read_after, and {WAITING_MOST} reads already wait"
                    ),
                }));
            }
            let started = Instant::now();
            let mut every = Duration::from_millis(5);
            loop {
                let left = wait.saturating_sub(started.elapsed());
                if left.is_zero() {
                    break;
                }
                std::thread::sleep(every.min(left));
                every = (every * 2).min(LOOK_MOST);
                still = look(&position)?;
                if still.is_empty() {
                    return Ok(Held::Here);
                }
                // One whose pages came since may lack its token alone now.
                self.prompts.held(domain, &still, &mut asked_of);
            }
        }
        self.past_the_wait(topic, domain, asked, &partitions, &still, wait)
    }

    /// The wait ended with the member still behind: a reader's read answered
    /// from the store's primary database where it has reached the watermark;
    /// otherwise refused UNAVAILABLE, with no reason code.
    fn past_the_wait(
        &self,
        topic: &str,
        domain: &str,
        asked: &Watermark,
        partitions: &[String],
        still: &[(String, Head, Head)],
        waited: Duration,
    ) -> Result<Held, String> {
        let (partition, wanted, at) = still[0].clone();
        let primary = self
            .primaries
            .read()
            .expect("primaries poisoned")
            .get(domain)
            .cloned();
        if let Some(primary) = primary {
            let mut heads = primary.heads_under_tokens(partitions)?;
            heads.values_mut().for_each(|at| at.let_go = false);
            if behind(asked, &heads).is_empty() {
                tracing::info!(
                    topic,
                    partition,
                    %wanted,
                    %at,
                    waited_ms = waited.as_millis() as u64,
                    "a reader behind its read_after past its wait: answered from the primary"
                );
                let came = Instant::now()
                    .checked_sub(waited)
                    .unwrap_or_else(Instant::now);
                self.left_behind
                    .lock()
                    .expect("left behind poisoned")
                    .entry(domain.to_string())
                    .and_modify(|earliest| *earliest = (*earliest).min(came))
                    .or_insert(came);
                return Ok(Held::FromPrimary);
            }
        }
        tracing::info!(
            topic,
            partition,
            %wanted,
            %at,
            waited_ms = waited.as_millis() as u64,
            "a read refused: the store has not reached its read_after"
        );
        Err(crate::backend::refusal_with_status(
            crate::backend::RefusalStatus::Unavailable,
            &[],
            format!(
                "behind read_after: partition {partition} is at {at} here, the read names {wanted}; \
                 not answered from behind it (waited {} ms); ask again",
                waited.as_millis()
            ),
        ))
    }

    /// Answer `handler`'s read of `topic` held to `asked`: what [`Bus::serve`]
    /// wraps each store's read in.
    ///
    /// [`Bus::serve`]: crate::Bus::serve
    pub fn answer<R>(
        &self,
        topic: &str,
        asked: &Watermark,
        handler: impl FnOnce() -> Result<R, String>,
    ) -> Result<R, String> {
        let held = self.hold(topic, asked)?;
        answering(asked, held == Held::FromPrimary, handler)
    }

    fn saw_heads(&self, domain: &str, heads: &HashMap<String, Head>) {
        let now = Instant::now();
        let mut looked = self.looked.lock().expect("looked poisoned");
        let held = looked.entry(domain.to_string()).or_default();
        for (partition, head) in heads {
            held.insert(partition.clone(), (*head, now));
        }
    }

    fn reached_lately(&self, domain: &str, asked: &Watermark) -> bool {
        let looked = self.looked.lock().expect("looked poisoned");
        let Some(held) = looked.get(domain) else {
            return false;
        };
        asked.partitions.iter().all(|wanted| {
            held.get(&wanted.partition)
                .is_some_and(|(head, at)| head.answers(&wanted.into()) && at.elapsed() < LOOKED_FOR)
        })
    }

    fn reached_by_own_commits(&self, domain: &str, asked: &Watermark) -> bool {
        let committed = self.committed.lock().expect("committed poisoned");
        committed
            .get(domain)
            .is_some_and(|heads| behind(asked, heads).is_empty())
    }
}

struct Leave<'a>(&'a AtomicUsize);

impl Drop for Leave<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Lagging(Mutex<HashMap<String, u64>>);

    impl Position for Lagging {
        fn heads(&self, _: &[String]) -> Result<HashMap<String, u64>, String> {
            Ok(self.0.lock().unwrap().clone())
        }
    }

    fn mark(partition: &str, sequence: u64) -> Watermark {
        Watermark {
            partitions: vec![PartitionSequence {
                partition: partition.into(),
                sequence,
                epoch: 0,
                generation: 0,
            }],
        }
    }

    #[test]
    fn a_topic_names_its_store_and_whether_it_reads() {
        assert_eq!(domain_of("platform.lake.query.list-quotes"), Some("lake"));
        assert_eq!(domain_of("plugin.x"), None);
        assert!(is_read("platform.book.query.list-positions"));
        assert!(!is_read("platform.book.command.record-entry"));
    }

    #[test]
    fn a_session_only_moves_forward() {
        let mut at = HashMap::new();
        raise(&mut at, [("P0".to_string(), 7), ("P1".to_string(), 2)]);
        raise(
            &mut at,
            [
                ("P0".to_string(), 3),
                ("".to_string(), 9),
                ("P2".to_string(), 0),
            ],
        );
        assert_eq!(
            watermark_of(&at),
            Watermark {
                partitions: vec![
                    PartitionSequence {
                        partition: "P0".into(),
                        sequence: 7,
                        epoch: 0,
                        generation: 0,
                    },
                    PartitionSequence {
                        partition: "P1".into(),
                        sequence: 2,
                        epoch: 0,
                        generation: 0,
                    },
                ]
            }
        );
    }

    /// (generation, epoch, sequence), 0 and 0 for no token known.
    fn at(generation: u32, epoch: u64, sequence: u64) -> Head {
        Head {
            generation,
            epoch,
            sequence,
            ..Head::default()
        }
    }

    /// M2 section 5, rule 1.
    #[test]
    fn a_head_is_compared_by_its_token_and_then_its_sequence() {
        // Of one token, the sequence.
        assert!(at(1, 5, 100).reached(&at(1, 5, 100)));
        assert!(!at(1, 5, 99).reached(&at(1, 5, 100)));
        // A copy that stopped at an old token is behind, however far it had
        // come: its owner changed, or its record was restored.
        assert!(!at(1, 5, 200).reached(&at(1, 6, 100)));
        assert!(!at(1, 9, 200).reached(&at(2, 1, 60)));
        // A watermark from before a failover that lost its tail, or before a
        // restore, asks for nothing the record took again.
        assert!(at(1, 6, 85).reached(&at(1, 5, 100)));
        assert!(at(2, 1, 60).reached(&at(1, 9, 100)));
        // No token on either side, or half of one: the sequences alone.
        for (here, wanted) in [
            (at(0, 0, 100), at(1, 6, 100)),
            (at(1, 5, 100), at(0, 0, 100)),
            (at(0, 7, 100), at(1, 9, 100)),
            (at(1, 0, 100), at(1, 9, 100)),
        ] {
            assert!(here.reached(&wanted), "{here:?} {wanted:?}");
            let short = Head {
                sequence: 99,
                ..here
            };
            assert!(!short.reached(&wanted), "{short:?} {wanted:?}");
        }
    }

    /// A session never asks for less than its sequences alone would have it
    /// ask, but where a later token says they are of a record replaced.
    #[test]
    fn a_session_moves_to_a_later_token_and_guesses_none() {
        // A restore, a failover: the later token, though its sequence is
        // lower; and never back.
        assert_eq!(at(1, 5, 100).having_seen(at(2, 1, 60)), at(2, 1, 60));
        assert_eq!(at(2, 1, 60).having_seen(at(1, 5, 100)), at(2, 1, 60));
        assert_eq!(at(1, 5, 100).having_seen(at(1, 5, 90)), at(1, 5, 100));
        // A write acknowledged at 101 says no token. It may be the next
        // owner's, so it is not taken for this one's: a copy at that owner's
        // 100 would then answer without it.
        assert_eq!(at(1, 5, 100).having_seen(101.into()), at(0, 0, 101));
        assert!(!at(1, 6, 100).reached(&at(1, 5, 100).having_seen(101.into())));
        // Nor is one at 61 passed over: it may be a restored record's.
        assert_eq!(at(1, 5, 100).having_seen(61.into()), at(0, 0, 100));
        // An answer at or past it says the token again; one before it none.
        assert_eq!(at(0, 0, 101).having_seen(at(1, 6, 101)), at(1, 6, 101));
        assert_eq!(at(0, 0, 101).having_seen(at(1, 6, 100)), at(0, 0, 101));
        assert_eq!(Head::from(7).having_seen(3.into()), 7.into());
        assert_eq!(Head::from(3).having_seen(7.into()), 7.into());
    }

    /// A reader past a let-go row's sequence marks no token: a session its
    /// write left at 92 is held to 92 still, behind at the next owner's 90.
    /// Under the let-go row's token it would be answered there without it.
    #[test]
    fn a_session_that_sees_a_mark_of_no_token_is_held_to_its_sequence() {
        let session = Head::from(92).having_seen(92.into());
        assert_eq!(session, 92.into());
        assert!(!at(1, 7, 90).answers(&session));
        assert!(at(1, 7, 90).answers(&Head::from(92).having_seen(at(1, 6, 92))));
    }

    /// Every order the heads of three databases can be merged in, and the
    /// two of them.
    fn merged(heads: [Head; 3]) -> Vec<Head> {
        let [a, b, c] = heads;
        let orders = [
            [a, b, c],
            [a, c, b],
            [b, a, c],
            [b, c, a],
            [c, a, b],
            [c, b, a],
        ];
        let from_left = orders.map(|[a, b, c]| a.later(b).later(c));
        let from_right = orders.map(|[a, b, c]| a.later(b.later(c)));
        from_left.into_iter().chain(from_right).collect()
    }

    /// M2 section 5: an open row before any let go, whatever their sequences
    /// and tokens and in whatever order they are merged. Before, (1,7,85)
    /// beside a let-go (0,0,90) gave the latter, and over three the order
    /// counted.
    #[test]
    fn an_open_row_is_taken_before_any_let_go_one() {
        let let_go = |head: Head| Head {
            let_go: true,
            ..head
        };
        let owner = at(1, 7, 85);
        for copy in [at(0, 0, 90), at(1, 0, 90), at(1, 8, 90), at(1, 6, 10)].map(let_go) {
            assert_eq!(owner.later(copy), owner, "{copy:?}");
            assert_eq!(copy.later(owner), owner, "{copy:?}");
        }
        let copies = [let_go(at(1, 5, 100)), let_go(at(0, 0, 90))];
        for head in merged([copies[0], at(1, 6, 85), copies[1]]) {
            assert_eq!(head, at(1, 6, 85));
        }
        // An owner whose store says no token yet.
        assert_eq!(copies[0].later(7.into()), 7.into());
        // Each let go: the furthest, under no token.
        for head in merged([copies[0], let_go(at(1, 6, 85)), copies[1]]) {
            assert_eq!(head, let_go(100.into()));
        }
    }

    /// Each row let go: the one the record names keeps the token it was
    /// closed under, in any order of the databases, and is still let go. None
    /// named, or no row of it there, the furthest under no token.
    #[test]
    fn a_let_go_row_the_record_names_keeps_its_token() {
        let let_go = |head: Head| Head {
            let_go: true,
            ..head
        };
        let (source, older) = (let_go(at(1, 6, 85)), let_go(at(1, 5, 90)));
        for databases in [[(0, source), (1, older)], [(1, older), (0, source)]] {
            let over = |named: Option<u32>| {
                let held = databases.map(|(d, head)| (d, [("P0".to_string(), head)]));
                Head::over(held, |_| named)["P0"]
            };
            assert_eq!(over(Some(0)), source);
            assert!(!over(Some(0)).is_an_owners(), "it decides nothing");
            assert_eq!(over(Some(1)), older);
            for unnamed in [None, Some(2)] {
                assert_eq!(over(unnamed), let_go(90.into()));
            }
        }
        let alone = |named| Head::over([(0, [("P0".to_string(), source)])], |_| named)["P0"];
        assert_eq!(alone(Some(0)), source);
        assert_eq!(alone(None), let_go(85.into()));
    }

    /// A member that says its heads under their tokens.
    struct UnderTokens(HashMap<String, Head>);

    impl Position for UnderTokens {
        fn heads(&self, _: &[String]) -> Result<HashMap<String, u64>, String> {
            Err("asked without its tokens".into())
        }

        fn heads_under_tokens(&self, _: &[String]) -> Result<HashMap<String, Head>, String> {
            Ok(self.0.clone())
        }
    }

    fn mark_under(generation: u32, epoch: u64, sequence: u64) -> Watermark {
        watermark_of(&HashMap::from([(
            "P0".to_string(),
            at(generation, epoch, sequence),
        )]))
    }

    #[test]
    fn a_read_is_held_to_the_token_its_read_after_names() {
        let topic = "platform.book.query.list-positions";
        let reads = Reads::default();
        let here = HashMap::from([("P0".to_string(), at(1, 5, 200))]);
        reads.keep("book", Arc::new(UnderTokens(here)));
        reads.set_bound(Duration::from_millis(20));
        assert_eq!(reads.hold(topic, &mark_under(1, 5, 200)), Ok(Held::Here));
        // It stopped at an old token: behind, also by the head just seen.
        let refused = reads.hold(topic, &mark_under(1, 6, 100)).unwrap_err();
        assert!(
            refused.contains(
                "is at 200 under generation 1 epoch 5 here, \
                 the read names 100 under generation 1 epoch 6"
            ),
            "{refused}"
        );
        // A reader's primary, restored, answers it and a session from before.
        let primary = HashMap::from([("P0".to_string(), at(2, 1, 60))]);
        reads.keep_primary("book", Arc::new(UnderTokens(primary)));
        assert_eq!(
            reads.hold(topic, &mark_under(1, 6, 100)),
            Ok(Held::FromPrimary)
        );
        // One naming no token is held to its sequence, as before.
        assert_eq!(reads.hold(topic, &mark("P0", 200)), Ok(Held::Here));
        assert!(reads.hold(topic, &mark("P0", 201)).is_err());
    }

    /// The CTO's rule of 2026-12-27. The primary, let go itself, answers what
    /// a reader there does not; so does a writer's record, which is its own.
    #[test]
    fn a_reader_at_a_row_let_go_answers_a_read_of_that_rows_own_token_or_of_none() {
        let topic = "platform.book.query.list-positions";
        let let_go = Head {
            let_go: true,
            ..at(1, 6, 90)
        };
        let here = || Arc::new(UnderTokens(HashMap::from([("P0".to_string(), let_go)])));
        let reads = Reads::default();
        reads.keep("book", here());
        reads.set_bound(Duration::from_millis(20));
        assert_eq!(reads.hold(topic, &mark_under(1, 5, 90)), Ok(Held::Here));

        let reads = Reads::default();
        reads.keep("book", here());
        reads.keep_primary("book", here());
        reads.set_bound(Duration::from_millis(20));
        // Twice: the head just seen answers no more than a look does.
        for _ in 0..2 {
            let held = reads.hold(topic, &mark_under(1, 5, 90));
            assert_eq!(held, Ok(Held::FromPrimary));
        }
        assert!(reads.hold(topic, &mark_under(1, 7, 90)).is_err());
        assert_eq!(reads.hold(topic, &mark_under(1, 6, 90)), Ok(Held::Here));
        assert_eq!(reads.hold(topic, &mark("P0", 90)), Ok(Held::Here));
        assert!(reads.hold(topic, &mark_under(1, 6, 91)).is_err());
    }

    #[test]
    fn a_member_at_or_past_read_after_answers_at_once() {
        let reads = Reads::default();
        reads.keep(
            "lake",
            Arc::new(Lagging(Mutex::new([("fx".to_string(), 9)].into()))),
        );
        let started = Instant::now();
        assert!(reads
            .hold("platform.lake.query.list-quotes", &mark("fx", 9))
            .is_ok());
        assert!(started.elapsed() < Duration::from_millis(50));
    }

    #[test]
    fn a_member_behind_waits_until_it_has_caught_up() {
        let reads = Arc::new(Reads::default());
        let lagging = Arc::new(Lagging(Mutex::new([("fx".to_string(), 3)].into())));
        reads.keep("lake", lagging.clone());
        reads.set_bound(Duration::from_secs(5));
        let catching = Arc::clone(&lagging);
        let caught = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            catching.0.lock().unwrap().insert("fx".into(), 5);
        });
        let started = Instant::now();
        assert!(reads
            .hold("platform.lake.query.list-quotes", &mark("fx", 5))
            .is_ok());
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(150),
            "answered behind, after {took:?}"
        );
        assert!(took < Duration::from_secs(5));
        caught.join().unwrap();
    }

    #[test]
    fn a_member_behind_past_its_bound_refuses_and_never_answers() {
        let reads = Reads::default();
        reads.keep(
            "book",
            Arc::new(Lagging(Mutex::new([("P0".to_string(), 3)].into()))),
        );
        reads.set_bound(Duration::from_millis(200));
        let started = Instant::now();
        let refused = reads
            .hold("platform.book.query.list-positions", &mark("P0", 4))
            .unwrap_err();
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(refused.contains("behind read_after"), "{refused}");
        // A writer behind its read_after refuses UNAVAILABLE, no reason code
        // (ruled 2026-11-10).
        assert_eq!(
            crate::backend::read_refusal_status(&refused).map(|(status, _, _)| status),
            Some(crate::backend::RefusalStatus::Unavailable)
        );
        assert_eq!(crate::backend::read_refusal(&refused), None);
        // A partition the member does not hold is behind any sequence.
        let refused = reads
            .hold("platform.book.query.list-positions", &mark("P9", 1))
            .unwrap_err();
        assert!(refused.contains("P9"), "{refused}");
    }

    #[test]
    fn its_own_commits_answer_with_no_look_at_the_record() {
        struct Never;
        impl Position for Never {
            fn heads(&self, _: &[String]) -> Result<HashMap<String, u64>, String> {
                Err("looked".into())
            }
        }
        let reads = Reads::default();
        reads.keep("lake", Arc::new(Never));
        reads.committed("lake", "fx", 12);
        assert!(reads
            .hold("platform.lake.query.list-quotes", &mark("fx", 12))
            .is_ok());
        assert_eq!(
            reads.hold("platform.lake.query.list-quotes", &mark("fx", 13)),
            Err("looked".to_string())
        );
    }

    #[test]
    fn reads_past_the_most_waiting_are_refused_for_load_with_a_retry_after() {
        let reads = Arc::new(Reads::default());
        reads.keep("lake", Arc::new(Lagging(Mutex::new(HashMap::new()))));
        reads.set_bound(Duration::from_millis(600));
        let waiting: Vec<_> = (0..WAITING_MOST)
            .map(|_| {
                let reads = Arc::clone(&reads);
                std::thread::spawn(move || {
                    reads.hold("platform.lake.query.list-quotes", &mark("fx", 1))
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(150));
        let refused = reads
            .hold("platform.lake.query.list-quotes", &mark("fx", 1))
            .unwrap_err();
        assert_eq!(
            crate::backend::read_refusal(&refused).map(|(reason, _)| reason),
            Some(meridian_pb::v1::RefusalReason::Overloaded as i32)
        );
        assert!(crate::backend::refusal_retry_after(&refused).unwrap_or(0) >= 1);
        for one in waiting {
            assert!(
                one.join().unwrap().is_err(),
                "nothing caught up: each refused"
            );
        }
        assert_eq!(reads.waiting.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_reader_behind_past_its_wait_answers_from_the_primary() {
        let reads = Reads::default();
        reads.keep(
            "lake",
            Arc::new(Lagging(Mutex::new([("fx".to_string(), 3)].into()))),
        );
        reads.keep_primary(
            "lake",
            Arc::new(Lagging(Mutex::new([("fx".to_string(), 9)].into()))),
        );
        reads.set_bound(Duration::from_millis(150));
        let started = Instant::now();
        let from_primary = reads
            .answer("platform.lake.query.list-quotes", &mark("fx", 7), || {
                Ok((answering_from_primary(), answering_after()))
            })
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(150));
        assert_eq!(from_primary, (true, Some(mark("fx", 7))));
        // Told only while it answers.
        assert!(!answering_from_primary());
        // A read it has reached is its own, from memory.
        let here = reads
            .answer("platform.lake.query.list-quotes", &mark("fx", 3), || {
                Ok(answering_from_primary())
            })
            .unwrap();
        assert!(!here);
    }

    /// A read answered from the primary past its wait leaves word that the
    /// member's record is behind there, once, for its follower to take; a
    /// read answered from its own record leaves none.
    #[test]
    fn a_read_answered_from_the_primary_says_its_member_was_left_behind() {
        let reads = Reads::default();
        reads.keep(
            "book",
            Arc::new(Lagging(Mutex::new([("control".to_string(), 23)].into()))),
        );
        reads.keep_primary(
            "book",
            Arc::new(Lagging(Mutex::new([("control".to_string(), 24)].into()))),
        );
        reads.set_bound(Duration::from_millis(50));
        assert_eq!(
            reads.hold("platform.book.query.list-orders", &mark("control", 23)),
            Ok(Held::Here)
        );
        assert!(
            reads.left_behind("book").is_none(),
            "its own record answered"
        );
        let came = Instant::now();
        assert_eq!(
            reads.hold("platform.book.query.list-orders", &mark("control", 24)),
            Ok(Held::FromPrimary)
        );
        assert!(
            reads.left_behind("lake").is_none(),
            "another store's is not said"
        );
        // Behind from when the read came, its wait before it (review-delta
        // A3), never from when its follower asks.
        let behind = reads.left_behind("book").unwrap();
        assert!(
            behind <= came + Duration::from_millis(20),
            "behind from {} ms after the read came",
            behind.saturating_duration_since(came).as_millis()
        );
        assert!(reads.left_behind("book").is_none(), "said once");
    }

    #[test]
    fn a_reader_whose_primary_is_behind_too_refuses_unavailable() {
        let reads = Reads::default();
        reads.keep("lake", Arc::new(Lagging(Mutex::new(HashMap::new()))));
        reads.keep_primary(
            "lake",
            Arc::new(Lagging(Mutex::new([("fx".to_string(), 4)].into()))),
        );
        reads.set_bound(Duration::from_millis(50));
        let refused = reads
            .answer("platform.lake.query.list-quotes", &mark("fx", 5), || {
                Ok::<_, String>(())
            })
            .unwrap_err();
        assert_eq!(
            crate::backend::read_refusal_status(&refused).map(|(status, _, _)| status),
            Some(crate::backend::RefusalStatus::Unavailable)
        );
    }

    #[test]
    fn the_wait_ends_at_the_calls_deadline_less_the_margin_when_that_is_sooner() {
        let reads = Reads::default();
        reads.keep(
            "book",
            Arc::new(Lagging(Mutex::new([("P0".to_string(), 1)].into()))),
        );
        reads.set_bound(Duration::from_secs(5));
        // The caller waits 1.3 s in all: the read waits 0.3 s, not 5.
        let deadline = Instant::now() + MARGIN + Duration::from_millis(300);
        let started = Instant::now();
        let refused = within_deadline(Some(deadline), || {
            reads.hold("platform.book.query.list-positions", &mark("P0", 2))
        });
        let took = started.elapsed();
        assert!(refused.is_err());
        assert!(
            took >= Duration::from_millis(250) && took < Duration::from_millis(900),
            "{took:?}"
        );
        // A deadline already inside the margin waits not at all.
        let started = Instant::now();
        let refused = within_deadline(Some(Instant::now() + MARGIN / 2), || {
            reads.hold("platform.book.query.list-positions", &mark("P0", 2))
        });
        assert!(refused.is_err());
        assert!(started.elapsed() < Duration::from_millis(100));
        assert_eq!(deadline_now_unset(), None);
    }

    fn deadline_now_unset() -> Option<Instant> {
        deadline()
    }

    /// What a panic leaves by is restored behind it: the thread's next work
    /// has no deadline of the call it ended, and answers no read of it.
    #[test]
    fn a_panic_leaves_no_deadline_and_no_read_on_its_thread() {
        let panics = |answer: &dyn Fn()| {
            let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(answer));
            assert!(caught.is_err());
        };
        panics(&|| within_deadline(Some(Instant::now()), || panic!("inside a call")));
        assert_eq!(deadline(), None);
        panics(&|| answering(&mark("P0", 7), true, || panic!("inside a read")));
        assert_eq!(answering_after(), None);
        assert!(!answering_from_primary());
    }

    #[test]
    fn a_head_seen_answers_for_a_second_and_a_whole_position_is_narrowed() {
        let looks = Arc::new(AtomicUsize::new(0));
        let counting = Arc::clone(&looks);
        let reads = Reads::default();
        reads.keep(
            "lake",
            Arc::new(AllHeads(move || {
                counting.fetch_add(1, Ordering::Relaxed);
                Ok([("fx".to_string(), 9), ("rates".to_string(), 4)].into())
            })),
        );
        for _ in 0..5 {
            assert_eq!(
                reads.hold("platform.lake.query.list-quotes", &mark("fx", 8)),
                Ok(Held::Here)
            );
        }
        assert_eq!(looks.load(Ordering::Relaxed), 1, "one look a second");
        // Past what was seen: looked at again.
        reads.set_bound(Duration::from_millis(20));
        assert!(reads
            .hold("platform.lake.query.list-quotes", &mark("fx", 10))
            .is_err());
        assert!(looks.load(Ordering::Relaxed) > 1);
        let narrowed = AllHeads(|| Ok([("fx".to_string(), 9)].into()))
            .heads(&["fx".to_string(), "absent".to_string()])
            .unwrap();
        assert_eq!(narrowed, [("fx".to_string(), 9)].into());
    }

    #[test]
    fn a_read_naming_nothing_or_a_store_kept_by_nobody_is_answered() {
        let reads = Reads::default();
        assert!(reads
            .hold("platform.lake.query.list-quotes", &Watermark::default())
            .is_ok());
        assert!(reads
            .hold("platform.lake.query.list-quotes", &mark("fx", 1))
            .is_ok());
    }
}
