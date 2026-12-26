//! The asker's reading of the owner map (M5 5.1, 7.1): the one reader that
//! keeps an [`OwnerMap`] as the conductor answers it, or for a member with a
//! login to the control database, as the record itself does.
//!
//! - **A run** reads on by position and generation until an answer holds no
//!   entry, and is then applied whole. Its position is kept beside the map
//!   and moved by nothing else.
//! - **From the first entry**, a run replaces the map and never merges: the
//!   first, one after a change of what this asker may see, one where a store
//!   newly needed has no shape in the map, and one every [`WHOLE_EVERY`]. So
//!   does one the conductor answers from the first, for a record that went
//!   back. A store such a run needed and was told no shape of is not
//!   answered to this asker, and is settled until the next.
//! - **Otherwise** it takes each entry whose token is higher, or equal at a
//!   later position.
//! - **After either**, a held range that strictly contains one read is
//!   dropped: a split's parent, which the record no longer names.
//! - **No answer changes nothing.** A map held is routed by, and corrected by
//!   refusals, until a read answers.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use meridian_clock::Deadline;
use meridian_domain::v1::{OwnerMapEntry, ReadOwnerMapReply, ReadOwnerMapRequest};
use prost::Message;

use super::{is_owner, range, Owner, OwnerMap, Token};
use crate::{Bus, BusError};

mod on_demand;
pub use on_demand::LookedUp;

/// The owner map's read, answered by any member of the conductor.
pub const READ_OWNER_MAP: &str = "platform.config.query.read-owner-map";

/// The longest between two reads of what changed: each wait is drawn from
/// its last quarter, so askers started together do not go on asking
/// together.
const READ_EVERY: Duration = Duration::from_secs(10);

/// The longest between two reads from the first entry, drawn as
/// [`READ_EVERY`] is and made at the next read after it: how long a dataset
/// that left this asker's scope and came back, its owner changed meanwhile
/// and neither event heard, may stay at the owner it had. A wrong owner
/// costs a refusal, which corrects it; an entry not held at all is found by
/// nothing else. Long beside [`READ_EVERY`], since a whole listing costs the
/// conductor many times what "nothing new" does.
const WHOLE_EVERY: Duration = Duration::from_secs(300);

/// The first read is made within this of the start, so that askers started
/// together do not find the conductor's connections all taken.
const FIRST_WITHIN: Duration = Duration::from_secs(1);

/// How often the count of the connections made to the broker is looked at:
/// the client's own, in this process.
const RECONNECT_SEEN_WITHIN: Duration = Duration::from_secs(1);

/// How long a read that was not answered waits, where its refusal says no
/// longer.
const ASK_AGAIN: Duration = Duration::from_secs(2);

/// How far a listing is complete: the record's change sequence, good only
/// with the generation it was read under. Both come of one answer, and both
/// are named back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadPosition {
    pub sequence: u64,
    pub generation: u32,
}

/// Why a run read nothing. The map and its position stay as they were.
#[derive(Debug, thiserror::Error)]
pub enum Unread {
    /// Refused, or not answered: silence is one too.
    #[error("the owner map was not read: {0}")]
    NotAnswered(BusError),
    /// The record itself refused, or could not be read.
    #[error("{0}")]
    NotRead(String),
    #[error("the owner map was not read: its answer does not decode: {0}")]
    Malformed(prost::DecodeError),
    /// An answer whose generation is not said can't be read on after.
    #[error("the owner map was not read: its answer says no generation")]
    NoGeneration,
    /// A generation only rises, so the answer is of a record left behind.
    #[error(
        "the owner map was not read: it was answered under generation {answered}, below {held}, \
         the one held"
    )]
    Behind { held: u32, answered: u32 },
    /// The request that asked it had no time left to wait.
    #[error("the owner map was not read before the deadline of the request that asked it")]
    GivenUp,
    /// The serving whose bus it is asked over has ended.
    #[error("the owner map was not read: the bus it is asked over is gone")]
    Ended,
}

impl Unread {
    /// How long until the next read: what the refusal says; the timer where
    /// it says none, since asked again it says the same, but [`ASK_AGAIN`]
    /// until a map is `held`, since a plugin new to the conductor is refused
    /// only until it has reported; [`ASK_AGAIN`] where nobody answered, or a
    /// member with an older record did.
    fn again(&self, held: bool) -> Duration {
        let unsaid = if held { READ_EVERY } else { ASK_AGAIN };
        match self {
            Unread::NotAnswered(BusError::HandlerFailed { detail, .. })
            | Unread::NotRead(detail) => crate::refusal_retry_after(detail)
                .map_or(unsaid, |seconds| Duration::from_secs(seconds.into())),
            _ => ASK_AGAIN,
        }
    }
}

/// What a run read, to be applied whole.
struct Run {
    /// It holds the map whole, from the first entry.
    whole: bool,
    entries: Vec<OwnerMapEntry>,
    shapes: BTreeMap<String, u64>,
    at: Option<ReadPosition>,
}

impl Run {
    fn after(from: Option<ReadPosition>) -> Self {
        Self {
            whole: from.is_none(),
            entries: Vec::new(),
            shapes: BTreeMap::new(),
            at: from,
        }
    }
}

impl OwnerMap {
    /// How far the listings this map was read by are complete; none before
    /// the first.
    pub fn read_position(&self) -> Option<ReadPosition> {
        self.held.read().expect("owner map poisoned").read
    }

    /// Whether the map was read past `position`, that of an answer under
    /// `generation`: positions compare within one generation alone, and 0 is
    /// none said.
    pub(super) fn is_past(&self, position: u64, generation: u32) -> bool {
        self.read_position().is_some_and(|read| {
            position != 0 && generation == read.generation && position < read.sequence
        })
    }

    /// `store`'s shape number, as last listed.
    pub fn shape(&self, store: &str) -> Option<u64> {
        let held = self.held.read().expect("owner map poisoned");
        held.shapes.get(store).copied()
    }

    /// Apply `run`. The accounts are looked up and never listed, so a whole
    /// listing of the same generation says nothing of them; under another
    /// they go with the rest.
    fn take(&self, run: Run) {
        let mut held = self.held.write().expect("owner map poisoned");
        if run.whole {
            held.items.clear();
            held.shapes.clear();
            let generation = |at: Option<ReadPosition>| at.map(|at| at.generation);
            if generation(held.read) != generation(run.at) {
                held.accounts.clear();
            }
        }
        let mut listed: HashMap<(&str, &str), Vec<&str>> = HashMap::new();
        for entry in &run.entries {
            let token = Token::new(entry.generation, entry.epoch);
            if token.is_none() || !is_owner(&entry.owner_segment) {
                continue;
            }
            listed
                .entry((&entry.store, range::dataset_of(&entry.item)))
                .or_default()
                .push(&entry.item);
            let key = (entry.store.clone(), entry.item.clone());
            let owner = Owner {
                segment: entry.owner_segment.clone(),
                read_segment: entry.read_segment.clone(),
                token,
                map_position: entry.map_position,
            };
            match held.items.get_mut(&key) {
                None => {
                    held.items.insert(key, owner);
                }
                Some(held) if (token, owner.map_position) > (held.token, held.map_position) => {
                    *held = owner;
                }
                // Heard first of a refusal, which names no read segment.
                Some(held) if (token, &owner.segment) == (held.token, &held.segment) => {
                    held.read_segment = owner.read_segment;
                }
                Some(_) => {}
            }
        }
        held.items.retain(|(store, item), _| {
            listed
                .get(&(store.as_str(), range::dataset_of(item)))
                .is_none_or(|inner| {
                    !inner
                        .iter()
                        .any(|inner| range::strictly_contains(item, inner))
                })
        });
        held.shapes.extend(run.shapes);
        held.read = run.at;
        drop(held);
        self.changed.notify_waiters();
    }
}

/// The stores whose shape this asker needs: those its requests are routed
/// to. Read at each run, since its roles may change.
pub type Needs = Box<dyn Fn() -> Vec<String> + Send + Sync>;

/// The record asked where it is: a request, and its answer or its refusal,
/// as the conductor would give each.
pub type Record = Box<
    dyn Fn(
            ReadOwnerMapRequest,
        ) -> Pin<Box<dyn Future<Output = Result<ReadOwnerMapReply, String>> + Send>>
        + Send
        + Sync,
>;

/// Whom the map is asked of (M5 5.1). Everything else a reader does is the
/// same for both.
enum Source {
    /// Any member of the conductor, over the bus: an asker with no login to
    /// the control database.
    Conductor(Arc<Bus>),
    /// The same, over the bus of one serving of several its process makes,
    /// and not held: that bus may route by this reader, and is let go of as
    /// the serving ends.
    Serving(Weak<Bus>),
    /// The record itself: a member with one.
    Record(Record),
}

/// The one reader of an asker's map.
pub struct OwnerMapReader {
    source: Source,
    map: Arc<OwnerMap>,
    needs: Needs,
    /// How many changes of this asker's scope it has heard.
    scope: AtomicU64,
    wanted: tokio::sync::Notify,
    /// Held for the length of a run, so two never interleave.
    runs: tokio::sync::Mutex<Runs>,
    /// How many runs have ended, whatever they read: one that has is told by
    /// it to those that waited for it.
    ended: AtomicU64,
    /// The accounts being looked up.
    lookups: on_demand::Lookups,
}

/// The runs that ended.
#[derive(Default)]
struct Runs {
    whole: Option<Whole>,
    /// Whether the last was answered, and applied.
    read: bool,
}

/// The last run from the first entry.
struct Whole {
    /// The changes of scope heard before it.
    scope: u64,
    /// When the next is due.
    due: Deadline,
    /// The stores it needed and was told no shape of. A listing is refused
    /// until the seed of every store it answers has passed, so these are not
    /// answered to this asker at all.
    left_out: BTreeSet<String>,
}

impl OwnerMapReader {
    /// One that asks the conductor over `bus`.
    pub fn new(bus: Arc<Bus>, map: Arc<OwnerMap>, needs: Needs) -> Self {
        Self::of(Source::Conductor(bus), map, needs)
    }

    /// One that asks the conductor over `bus`, which it doesn't hold: a bus
    /// made for one serving, gone once that ended, and the reading with it.
    pub fn of_a_serving(bus: &Arc<Bus>, map: Arc<OwnerMap>, needs: Needs) -> Self {
        Self::of(Source::Serving(Arc::downgrade(bus)), map, needs)
    }

    /// One that asks `record`, by its process's own login to the control
    /// database.
    pub fn on_the_record(record: Record, map: Arc<OwnerMap>, needs: Needs) -> Self {
        Self::of(Source::Record(record), map, needs)
    }

    fn of(source: Source, map: Arc<OwnerMap>, needs: Needs) -> Self {
        Self {
            source,
            map,
            needs,
            scope: AtomicU64::new(0),
            wanted: tokio::sync::Notify::new(),
            runs: tokio::sync::Mutex::default(),
            ended: AtomicU64::new(0),
            lookups: on_demand::Lookups::default(),
        }
    }

    /// The map it keeps.
    pub fn map(&self) -> &OwnerMap {
        &self.map
    }

    /// What this asker may see changed: its roles, its entitlements, or the
    /// running instances that declare what it reads. What it gained changed
    /// before the position it holds, so it reads from the first entry, and a
    /// run under way begins again.
    pub fn scope_changed(&self) {
        self.scope.fetch_add(1, Ordering::SeqCst);
        self.wanted.notify_one();
    }

    /// The connection to the broker the map is asked over, by the client's
    /// count of those it made; none of the record's, each ask its own.
    fn connection(&self) -> u64 {
        let refused = |bus: &Bus| bus.refused(READ_OWNER_MAP).connection;
        match &self.source {
            Source::Conductor(bus) => refused(bus),
            Source::Serving(bus) => bus.upgrade().map_or(0, |bus| refused(&bus)),
            Source::Record(_) => 0,
        }
    }

    /// Once the connection is another than `last`.
    async fn reconnected(&self, last: u64) {
        while self.connection() == last {
            meridian_clock::wait(RECONNECT_SEEN_WITHIN).await;
        }
    }

    /// Read the map for as long as the process runs: within
    /// [`FIRST_WITHIN`], then on the timer, on a change of scope, when the
    /// connection to the broker was made again, and when an entry names a
    /// generation above the one read. Ends with the serving whose bus it asks
    /// over.
    pub async fn follow(&self) {
        meridian_clock::wait(drawn(Duration::ZERO, FIRST_WITHIN)).await;
        let mut said = String::new();
        loop {
            let connection = self.connection();
            let wait = match self.read().await {
                Ok(()) => {
                    said.clear();
                    drawn(READ_EVERY * 3 / 4, READ_EVERY)
                }
                Err(Unread::Ended) => return,
                Err(unread) => {
                    let why = unread.to_string();
                    if why != said {
                        tracing::warn!("{why}; the map held stays, and is asked for again");
                        said = why;
                    }
                    let again = unread.again(self.map.read_position().is_some());
                    drawn(again, again * 5 / 4)
                }
            };
            tokio::select! {
                () = meridian_clock::wait(wait) => {}
                () = self.wanted.notified() => {}
                () = self.reconnected(connection) => {}
                () = self.map.ahead.notified() => {}
            }
        }
    }

    /// One run, applied to the map; or why there was none.
    pub async fn read(&self) -> Result<(), Unread> {
        let mut runs = self.runs.lock().await;
        self.read_in(&mut runs).await
    }

    async fn read_in(&self, runs: &mut Runs) -> Result<(), Unread> {
        let read = self.run_to_end(&mut runs.whole).await;
        runs.read = read.is_ok();
        self.ended.fetch_add(1, Ordering::SeqCst);
        read
    }

    async fn run_to_end(&self, whole: &mut Option<Whole>) -> Result<(), Unread> {
        loop {
            let scope = self.scope.load(Ordering::SeqCst);
            let needed = (self.needs)();
            let good = whole.as_ref().is_some_and(|last| {
                last.scope == scope
                    && !last.due.left().is_zero()
                    && needed.iter().all(|store| {
                        self.map.shape(store).is_some() || last.left_out.contains(store)
                    })
            });
            let from = self.map.read_position().filter(|_| good);
            let Some(run) = self.run(from, scope).await? else {
                continue;
            };
            if run.whole {
                tracing::debug!(
                    entries = run.entries.len(),
                    shapes = run.shapes.len(),
                    position = run.at.map(|at| at.sequence),
                    "the owner map is read whole"
                );
                let left_out: BTreeSet<String> = needed
                    .into_iter()
                    .filter(|store| !run.shapes.contains_key(store))
                    .collect();
                for store in &left_out {
                    let said = whole
                        .as_ref()
                        .is_some_and(|last| last.left_out.contains(store));
                    if !said {
                        tracing::warn!(
                            "the owner map names nothing of {store}, which requests from here \
                             are routed to: it is not answered to this process"
                        );
                    }
                }
                *whole = Some(Whole {
                    scope,
                    due: Deadline::after(drawn(WHOLE_EVERY * 3 / 4, WHOLE_EVERY)),
                    left_out,
                });
            }
            self.map.take(run);
            return Ok(());
        }
    }

    /// Read on after `from`, or from the first entry, until an answer holds
    /// none. None where the scope is no longer `scope`: what it gained may
    /// have changed before an answer already read.
    async fn run(&self, from: Option<ReadPosition>, scope: u64) -> Result<Option<Run>, Unread> {
        let mut run = Run::after(from);
        let mut newest = self.map.read_position().map_or(0, |held| held.generation);
        let mut cursor = String::new();
        loop {
            let request = ReadOwnerMapRequest {
                after_map_position: run.at.map_or(0, |held| held.sequence),
                after_generation: run.at.map_or(0, |held| held.generation),
                cursor,
                ..Default::default()
            };
            let reply = self.ask(request, newest).await?;
            if self.scope.load(Ordering::SeqCst) != scope {
                return Ok(None);
            }
            let told = ReadPosition {
                sequence: reply.map_position,
                generation: reply.generation,
            };
            newest = told.generation;
            // Of another generation, or behind the position named: the
            // record went back, and was answered from its first entry.
            if run
                .at
                .is_some_and(|at| at.generation != told.generation || told.sequence < at.sequence)
            {
                run = Run::after(None);
            }
            let nothing_new = run.at == Some(told) && reply.next_cursor.is_empty();
            let ended = reply.entries.is_empty() && reply.next_cursor.is_empty();
            run.at = Some(told);
            run.entries.extend(reply.entries);
            run.shapes.extend(
                reply
                    .shapes
                    .into_iter()
                    .map(|shape| (shape.store, shape.shape_number)),
            );
            if nothing_new || ended {
                return Ok(Some(run));
            }
            cursor = reply.next_cursor;
        }
    }

    /// The answer to `request`, of no generation below `newest`. Boxed: the
    /// bus asks it for a request it routes by this map, and a future can't
    /// hold itself.
    fn ask(
        &self,
        request: ReadOwnerMapRequest,
        newest: u32,
    ) -> Pin<Box<dyn Future<Output = Result<ReadOwnerMapReply, Unread>> + Send + '_>> {
        Box::pin(self.asked(request, newest))
    }

    async fn asked(
        &self,
        request: ReadOwnerMapRequest,
        newest: u32,
    ) -> Result<ReadOwnerMapReply, Unread> {
        let reply = match &self.source {
            Source::Conductor(bus) => conductors(bus, request).await?,
            Source::Serving(bus) => {
                let bus = bus.upgrade().ok_or(Unread::Ended)?;
                conductors(&bus, request).await?
            }
            Source::Record(record) => record(request).await.map_err(Unread::NotRead)?,
        };
        match reply.generation {
            0 => Err(Unread::NoGeneration),
            answered if answered < newest => Err(Unread::Behind {
                held: newest,
                answered,
            }),
            _ => Ok(reply),
        }
    }
}

/// The conductor's answer to `request`, asked over `bus`.
async fn conductors(bus: &Bus, request: ReadOwnerMapRequest) -> Result<ReadOwnerMapReply, Unread> {
    let kind = "meridian.v1.ReadOwnerMapRequest";
    let asked = bus.call(READ_OWNER_MAP, kind, request.encode_to_vec(), None, None);
    let (_, reply) = asked.await.map_err(Unread::NotAnswered)?;
    ReadOwnerMapReply::decode(reply.as_slice()).map_err(Unread::Malformed)
}

/// A wait drawn at random between `least` and `most`.
fn drawn(least: Duration, most: Duration) -> Duration {
    let between = most.saturating_sub(least).as_nanos() as u64;
    let random = uuid::Uuid::new_v4().as_u128() as u64;
    least + Duration::from_nanos(random % (between + 1))
}

#[cfg(test)]
mod tests;
