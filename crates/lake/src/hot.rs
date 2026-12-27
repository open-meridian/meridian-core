//! The lake's hot layer (step 3a; spec/one-data-access-model section 3, "The
//! hot layer"; plan Track 2): the reads a live page asks most, answered from
//! the lake's own memory, Postgres the record.
//!
//! - **Latest rows** per dataset, data type and subject: what the record
//!   answers a read of the latest in force now for that one subject, each
//!   conflation key's latest and latest not invalid. A read of several
//!   subjects is the union of theirs, which holds every row the record's own
//!   answer would (a store may answer more; the read chooses), and the read
//!   chooses from it as it chooses from the record's.
//! - **Listings**: a chain's series per underlying and dataset, as of now.
//! - **The catalogue's counts**, which `list-datasets` answers beside the
//!   configuration the lake already holds: from memory while no batch has
//!   changed a dataset since they were read. Once one has, what is held is
//!   still answered, at most [`COUNTS_BEHIND_AT_MOST`] behind the batch,
//!   and the asking begins a read of it from the record off the asker's
//!   path: one read of each count at a time ([`Count`]) and one read of any
//!   of them at a time ([`Turn`]). An asker waits for that read only where
//!   nothing is held or what is held is further behind.
//!
//! **The writer holds the copy**, so it is never behind its own commit: every
//! write passes through this store, and a batch's rows are applied to what
//! is held as it commits -- a new row key's row added, a restatement of the
//! row a key holds as its latest replacing it where the record's answer is
//! known to be that ([`restated_in_place`]), anything else that could
//! change what a key answers (another restatement, a rate, an assessment, a
//! closed-day amendment, a removal) evicting what it touches. A key held
//! that a committed row evicts is queued for the loader, so the next read of
//! it is not the record's.
//!
//! **Same answer.** Only a read of the latest now (no `as_of_ns` but the
//! lake's own cut-off, none a cursor carried, no valid time, no
//! published-time cut, not every version) or a listing as of now is answered
//! from memory, and only when every key it names is held; any
//! other read, and a read naming a key not yet held, goes to the record --
//! never partly from memory (DAM requirement 10).
//!
//! **Bounded.** Each layer's bound is a chart value (`lake.hotLayer.latestMiB`,
//! `lake.hotLayer.listingsMiB`); the least recently read keys are evicted
//! first, and an evicted key is answered from the record and loaded again.
//!
//! **Recovery from a watermark.** A key is loaded off the read's path: it is
//! marked loading, read from the record, and installed with every row the
//! writer committed for it while it loaded (what is above the record's
//! watermark, applied again where the record already held it, which changes
//! nothing). A load something evicted while it ran is not installed, and is
//! queued again. A restarted lake answers from the record until each key is loaded, then
//! from memory, equally.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, Weak};
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;

use meridian_changes::assignment::Assigned;
use meridian_changes::{ReadChangesReply, ReadError};
use meridian_domain::v1::{EntitlementsChangedEvent, SourcePriority};

use crate::row::{DataType, Observation};
use crate::store::{
    invalid, Assessment, ClosedDayAmendment, Listed, Query, Recorded, Removal, Result, Served,
    Stale, Store, StoreError, WantChange, When,
};

mod counts;
mod lru;
mod taken;

pub use counts::{COUNTS_BEHIND_AT_MOST, COUNT_PAUSE_FIRST};

#[cfg(test)]
pub(crate) use counts::{pause_after, NO_THREAD_FOR_A_COUNT};
use counts::{Count, Turn};
use lru::Lru;
pub(crate) use taken::row_place;

/// The bounds of each layer, in bytes, from the chart's values.
#[derive(Debug, Clone, Copy)]
pub struct Bounds {
    pub latest_bytes: usize,
    pub listings_bytes: usize,
}

impl Bounds {
    /// The defaults, within the lake's 1 GiB (ruling 808), set from core's
    /// bench: 64 MiB of latest rows and 32 MiB of listings.
    pub const DEFAULT: Bounds = Bounds {
        latest_bytes: 64 * 1024 * 1024,
        listings_bytes: 32 * 1024 * 1024,
    };

    /// From the chart's values, MiB each; the default where one is unset.
    pub fn from_mib(
        latest: Option<&str>,
        listings: Option<&str>,
    ) -> std::result::Result<Self, String> {
        let mib = |said: Option<&str>, named: &str, default: usize| match said {
            None | Some("") => Ok(default),
            Some(text) => text
                .parse::<usize>()
                .ok()
                .filter(|mib| *mib > 0 && *mib <= 4096)
                .map(|mib| mib * 1024 * 1024)
                .ok_or_else(|| {
                    format!("{named} is {text:?}; a whole number of MiB from 1 to 4096")
                }),
        };
        Ok(Bounds {
            latest_bytes: mib(
                latest,
                "lake.hotLayer.latestMiB",
                Self::DEFAULT.latest_bytes,
            )?,
            listings_bytes: mib(
                listings,
                "lake.hotLayer.listingsMiB",
                Self::DEFAULT.listings_bytes,
            )?,
        })
    }
}

/// Which layer answered a read, for the read's timing line (`from_memory`,
/// `layer`): noted by the store on the thread that reads, each row read
/// from memory or the record, and taken by the line.
pub mod noted {
    use std::cell::Cell;

    thread_local! {
        static READS: Cell<(u32, u32, Option<&'static str>)> = const { Cell::new((0, 0, None)) };
    }

    /// A read begins: nothing noted yet.
    pub fn begin() {
        READS.with(|held| held.set((0, 0, None)));
        super::taken::marked_at(Default::default());
    }

    /// Whether every row read this read made was answered from memory, and
    /// from which layer: `record` where any was not, empty where it read
    /// no rows.
    pub fn take() -> (bool, &'static str) {
        let (memory, record, layer) = READS.with(|held| held.replace((0, 0, None)));
        if record > 0 {
            (false, "record")
        } else {
            (memory > 0, layer.unwrap_or(""))
        }
    }

    /// What [`take`] would answer, leaving it to be taken: whether every
    /// row read so far came from memory.
    pub fn peek() -> (bool, &'static str) {
        let (memory, record, layer) = READS.with(|held| held.get());
        if record > 0 {
            (false, "record")
        } else {
            (memory > 0, layer.unwrap_or(""))
        }
    }

    pub(crate) fn memory(layer: &'static str) {
        READS.with(|held| {
            let (memory, record, _) = held.get();
            held.set((memory + 1, record, Some(layer)));
        });
    }

    pub(crate) fn record() {
        READS.with(|held| {
            let (memory, record, layer) = held.get();
            held.set((memory, record + 1, layer));
        });
    }
}

/// A latest key: dataset, data type and subject.
type LatestKey = (String, i16, String);
/// A listing key: dataset and underlying.
type ListingKey = (String, String);

/// A key being loaded: the rows committed for it since it was marked, and
/// whether something evicted it meanwhile.
#[derive(Default)]
struct Loading {
    rows: Vec<Observation>,
    spoiled: bool,
    /// The store databases those rows were committed in.
    from: BTreeSet<usize>,
}

/// A listing held, and the store databases it was read from: what its
/// answer from memory is gated on ([`meridian_changes::held::Seat`]).
struct Listing {
    listed: Vec<Listed>,
    from: BTreeSet<usize>,
}

struct Layer {
    latest: Lru<LatestKey, Held>,
    listings: Lru<ListingKey, Listing>,
    loading_latest: HashMap<LatestKey, Loading>,
    loading_listings: HashMap<ListingKey, Loading>,
    /// Keys asked and not held, waiting for the loader.
    wanted_latest: BTreeSet<LatestKey>,
    wanted_listings: BTreeSet<ListingKey>,
    /// Up to where each dataset held was taken.
    taken: taken::Taken,
}

/// What a row costs held, roughly: its slot, its boxed message, and its
/// strings and lists at three bytes of heap a byte encoded (as the lake's
/// held answers count them, pages.rs).
fn cost(row: &Observation) -> usize {
    std::mem::size_of::<Observation>() + row.boxed_bytes() + row.encoded_len() * 3
}

fn cost_of(rows: &[Observation]) -> usize {
    rows.iter().map(cost).sum::<usize>() + 96
}

fn listed_cost(listed: &[Listed]) -> usize {
    listed
        .iter()
        .map(|l| l.dataset.len() + l.series.len() + 64)
        .sum::<usize>()
        + 96
}

/// A row's conflation key within its subject's latest: what the read
/// chooses one latest and one latest not invalid of. Kept finer than the
/// record's and the read's own, so what is pruned is never one either would
/// choose.
fn conflation(row: &Observation) -> (String, i32, String, i64, String, String, String) {
    let keyed = row.latest_key();
    let key = if keyed.is_empty() {
        format!("row:{}", row.meta().row_key)
    } else {
        keyed
    };
    (
        row.subject().to_string(),
        row.kind(),
        row.venue().to_string(),
        row.interval_ns(),
        key,
        row.asset(),
        row.point(),
    )
}

/// Each conflation key's latest and latest not invalid, by valid time then
/// sequence; every other row of a key dropped. A row key with no
/// `latest_key` is a key of its own, as in the record.
fn pruned(rows: Vec<Observation>) -> Vec<Observation> {
    let order = |row: &Observation| (row.meta().valid_from_ns, row.meta().sequence);
    let mut latest: BTreeMap<_, usize> = BTreeMap::new();
    let mut valid: BTreeMap<_, usize> = BTreeMap::new();
    for (at, row) in rows.iter().enumerate() {
        let key = conflation(row);
        if latest
            .get(&key)
            .is_none_or(|held: &usize| order(&rows[*held]) < order(row))
        {
            latest.insert(key.clone(), at);
        }
        if !invalid(row)
            && valid
                .get(&key)
                .is_none_or(|held: &usize| order(&rows[*held]) < order(row))
        {
            valid.insert(key, at);
        }
    }
    let kept: BTreeSet<usize> = latest.into_values().chain(valid.into_values()).collect();
    let mut out: Vec<Observation> = rows
        .into_iter()
        .enumerate()
        .filter(|(at, _)| kept.contains(at))
        .map(|(_, row)| row)
        .collect();
    out.sort_by_key(|row| row.meta().sequence);
    out
}

/// Whether a read is one memory may answer: the latest in force at the
/// latest valid time, as recorded by now or by the lake's own cut-off
/// ([`crate::reader::cut_off_its_own`]). A time its caller names, and a later
/// page's, is the record's: memory holds what a key answers now, and an
/// assessment, a rate, an amendment or a removal since is no row of it.
pub(crate) fn answers_latest(query: &Query) -> bool {
    query.latest_only
        && crate::reader::latest_cut(query.as_of_ns)
        && matches!(query.when, When::Latest { at_ns: 0 })
        && query.published_as_of_ns == 0
        && !crate::store::every_version(query)
}

/// A key's latest rows, and the latest time any row it has seen was
/// recorded: a read cut off before it is the record's to answer. With the
/// store databases its rows were read from or committed in: what its
/// answer from memory is gated on ([`meridian_changes::held::Seat`];
/// verify-b2-part1-fixes V1).
#[derive(Default)]
struct Held {
    rows: Vec<Observation>,
    newest_ns: i64,
    from: BTreeSet<usize>,
}

fn newest(rows: &[Observation]) -> i64 {
    rows.iter()
        .map(|row| row.meta().recorded_at_ns)
        .max()
        .unwrap_or(0)
}

/// Whether a committed row can be added to what a key holds without asking
/// the record again: a new row key, of a data type in force by version.
fn appendable(row: &Observation) -> bool {
    row.meta().version == 1 && row.data_type() != DataType::Rate
}

/// Where a committed restatement can replace, in what a key holds, the row
/// it restates, without asking the record again: the place of that row.
///
/// Only where the record's answer is known to be the held one with the row
/// replaced: a data type in force by version (not a rate, in force by
/// published time); the new version not invalid (else the record says
/// which earlier version is the latest not invalid) and on no closed day;
/// and the row it restates held as its conflation key's latest, with the
/// same row key, the same subjects (a key the restatement no longer names
/// is never visited) and the same valid time (so it stays the latest). A
/// bar still forming is restated so as it fills (the-lake), and each
/// restatement evicted its keys (dev, 2026-12-09). Anything else evicts.
fn restated_in_place(held: &Held, row: &Observation) -> Option<usize> {
    let meta = row.meta();
    if meta.version <= 1
        || row.data_type() == DataType::Rate
        || invalid(row)
        || meta.closed_day.is_some()
    {
        return None;
    }
    let key = conflation(row);
    let order = |row: &Observation| (row.meta().valid_from_ns, row.meta().sequence);
    let (at, was) = held
        .rows
        .iter()
        .enumerate()
        .filter(|(_, was)| conflation(was) == key)
        .max_by_key(|(_, was)| order(was))?;
    let restates = was.meta().row_key == meta.row_key
        && was.data_type() == row.data_type()
        && was.meta().version < meta.version
        && was.meta().valid_from_ns == meta.valid_from_ns
        && was.subjects() == row.subjects();
    restates.then_some(at)
}

/// When the wait of the request this thread answers ends, where it answers
/// one ([`meridian_budget::waiting`]): none for the lake's own work.
fn waits_until() -> Option<Instant> {
    meridian_budget::waiting().map(|waiting| waiting.until)
}

/// The lake's store, with its hot layer in front.
pub struct HotStore {
    inner: Arc<dyn Store>,
    layer: Mutex<Layer>,
    /// The loader waits here for keys wanted.
    wake: Condvar,
    /// Its member's writer group (step 3d): a dataset another group writes
    /// is read from the record, since its commits never reach this layer.
    groups: std::sync::RwLock<meridian_changes::groups::Groups>,
    /// Each dataset's count of group changes as this layer last held it
    /// (step 3d): what it held of one is let go once its ranges changed
    /// group since, as another group may have written it meanwhile.
    held_at: Mutex<HashMap<String, u64>>,
    /// M2 section 5 rule 5's bound on a writer's held copy
    /// ([`HotStore::held_to`]); unset, as a reader's, unbounded.
    bound: std::sync::OnceLock<Arc<meridian_changes::held::Seat>>,
    /// The listing's counts, each read one at a time ([`Count`]), and one
    /// of them at a time ([`Turn`]).
    counts_turn: Arc<Turn>,
    unconverted: Arc<Count<Unconverted>>,
    closed_day: Arc<Count<ClosedDay>>,
    quality: Arc<Count<Quality>>,
}

/// The listing's counts by dataset: rows as reported; rows on a closed day
/// and those re-checked; rows by quality state.
type Unconverted = BTreeMap<String, u64>;
type ClosedDay = BTreeMap<String, (u64, u64)>;
type Quality = BTreeMap<String, (u64, u64, u64)>;

impl HotStore {
    /// Its member writes for writer group `groups` (step 3d): only its own
    /// datasets are answered from memory.
    pub fn for_group(&self, groups: meridian_changes::groups::Groups) {
        *self.groups.write().expect("groups poisoned") = groups;
    }

    /// Whether every one of `datasets` is this member's group's, so memory
    /// holds what each committed.
    fn holds(&self, datasets: &[String]) -> bool {
        let groups = *self.groups.read().expect("groups poisoned");
        // Every open range of each its group's (step 3d; ruling 2 of
        // 2026-11-14): a dataset split across groups is read from the store.
        if !groups.several() {
            return true;
        }
        let mut held = true;
        for dataset in datasets {
            let dataset = crate::range::dataset_of(dataset);
            if crate::service::whole_owner(groups, dataset) != Some(groups.mine()) {
                held = false;
                continue;
            }
            let now = groups.changes_of(dataset);
            let was = self
                .held_at
                .lock()
                .expect("held-at poisoned")
                .insert(dataset.to_string(), now);
            if was.unwrap_or(0) != now {
                // Moved away and back: what memory held of it is stale.
                self.evict_dataset(dataset);
            }
        }
        held
    }

    /// The store, its hot layer bounded by `bounds`, and a loader thread
    /// that loads each key asked and not held.
    pub fn new(inner: Arc<dyn Store>, bounds: Bounds) -> Arc<Self> {
        let hot = Arc::new(Self {
            inner,
            layer: Mutex::new(Layer {
                latest: Lru::new(bounds.latest_bytes),
                listings: Lru::new(bounds.listings_bytes),
                loading_latest: HashMap::new(),
                loading_listings: HashMap::new(),
                wanted_latest: BTreeSet::new(),
                wanted_listings: BTreeSet::new(),
                taken: taken::Taken::new(meridian_budget::permits_from_env()),
            }),
            wake: Condvar::new(),
            groups: std::sync::RwLock::new(meridian_changes::groups::Groups::one()),
            held_at: Mutex::new(HashMap::new()),
            bound: std::sync::OnceLock::new(),
            counts_turn: Arc::new(Turn::default()),
            unconverted: Arc::new(Count::new("unconverted")),
            closed_day: Arc::new(Count::new("closed-day")),
            quality: Arc::new(Count::new("quality")),
        });
        let held = Arc::downgrade(&hot);
        std::thread::Builder::new()
            .name("lake-hot-layer".into())
            .spawn(move || Self::load_forever(held))
            .expect("a thread for the hot layer's loader");
        hot
    }

    /// Hold this writer's copy to M2 section 5 rule 5's bound, its seat's
    /// per store database: its latest rows and listings answer from memory
    /// only while those databases confirmed its token within one lease
    /// duration ([`meridian_changes::held::Seat`]). Over one database each
    /// commit through it confirms; over several, the spread confirms the
    /// database that admitted each (review-b2-part1 F5), given the same
    /// seat. A reader member's layer is never held to one (rules 6 and 7).
    /// Set once; a second is ignored.
    pub fn held_to(&self, seat: Arc<meridian_changes::held::Seat>) {
        let _ = self.bound.set(seat);
    }

    /// How many reads of its seat's head the bound made.
    pub fn head_reads(&self) -> u64 {
        self.bound.get().map_or(0, |seat| seat.head_reads())
    }

    /// Taken before a commit is sent: what it confirms if it is admitted,
    /// where the seat is over one database (over several, the spread's).
    fn sending(&self) -> Option<meridian_changes::held::Sending> {
        let seat = self.bound.get().filter(|seat| !seat.several())?;
        seat.sending(seat.own())
    }

    /// A commit sent at `sending` was admitted at this writer's database.
    fn confirmed(&self, sending: Option<meridian_changes::held::Sending>) {
        if let (Some(seat), Some(sending)) = (self.bound.get(), sending) {
            seat.confirmed(seat.own(), sending);
        }
    }

    /// The last check before an answer from memory of items read from or
    /// committed in the store databases `from`: within the bound of each,
    /// if held to one. A head showing a higher token drops everything held
    /// first (review-b2-part1 F3).
    fn answers_from_memory(&self, from: &BTreeSet<usize>) -> bool {
        use meridian_changes::held::Answer;
        match self.bound.get().map(|seat| seat.answers_for(from)) {
            None | Some(Answer::Memory) => true,
            Some(Answer::Record) => false,
            Some(Answer::Dropped) => {
                self.evict_all();
                false
            }
        }
    }

    fn layer(&self) -> std::sync::MutexGuard<'_, Layer> {
        self.layer.lock().expect("the hot layer is poisoned")
    }

    /// A commit may have changed the listing's counts: each is behind from
    /// now, and kept to be answered while it is read again ([`Count`]).
    fn counts_changed(&self) {
        self.unconverted.changed();
        self.closed_day.changed();
        self.quality.changed();
    }

    /// The quality counts, a wait for another's read of them ending at
    /// `until`, and what is held answered while no further behind than
    /// `behind_at_most`: what a test of either bound asks.
    #[cfg(test)]
    pub(crate) fn quality_counts_within(
        &self,
        until: Option<Instant>,
        behind_at_most: Duration,
    ) -> Result<BTreeMap<String, (u64, u64, u64)>> {
        let inner = self.inner.clone();
        self.quality
            .asked(&self.counts_turn, until, behind_at_most, move || {
                inner.quality_counts()
            })
    }

    /// The first pause after a count's failed read, for a test of it.
    #[cfg(test)]
    pub(crate) fn pausing_counts_first(&self, first: Duration) {
        self.unconverted.now.lock().unwrap().first_pause = first;
        self.closed_day.now.lock().unwrap().first_pause = first;
        self.quality.now.lock().unwrap().first_pause = first;
    }

    /// What each layer holds: keys and bytes, for the bench and the tests.
    pub fn held(&self) -> ((usize, usize), (usize, usize)) {
        let layer = self.layer();
        (
            (layer.latest.len(), layer.latest.bytes),
            (layer.listings.len(), layer.listings.bytes),
        )
    }

    /// Load every key wanted now, on this thread: what the loader does, for
    /// a test that waits for it.
    pub fn load_wanted(&self) {
        loop {
            if self.load_one() {
                continue;
            }
            // The loader's own thread may hold one still loading, and a
            // load it ends spoiled is wanted again.
            let busy = {
                let layer = self.layer();
                !layer.loading_latest.is_empty()
                    || !layer.loading_listings.is_empty()
                    || !layer.wanted_latest.is_empty()
                    || !layer.wanted_listings.is_empty()
            };
            if !busy {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn load_forever(held: Weak<HotStore>) {
        loop {
            let Some(hot) = held.upgrade() else {
                return;
            };
            if !hot.load_one() {
                let layer = hot.layer();
                if layer.wanted_latest.is_empty() && layer.wanted_listings.is_empty() {
                    let _ = hot
                        .wake
                        .wait_timeout(layer, std::time::Duration::from_secs(1))
                        .expect("the hot layer is poisoned");
                }
            }
        }
    }

    /// Load one wanted key; false when none is wanted.
    fn load_one(&self) -> bool {
        let next = {
            let mut layer = self.layer();
            if let Some(key) = layer.wanted_latest.pop_first() {
                if layer.latest.contains(&key) || layer.loading_latest.contains_key(&key) {
                    return true;
                }
                layer.loading_latest.insert(key.clone(), Loading::default());
                Ok(key)
            } else if let Some(key) = layer.wanted_listings.pop_first() {
                if layer.listings.contains(&key) || layer.loading_listings.contains_key(&key) {
                    return true;
                }
                layer
                    .loading_listings
                    .insert(key.clone(), Loading::default());
                Err(key)
            } else {
                return false;
            }
        };
        match next {
            Ok(key) => self.load_latest(key),
            Err(key) => self.load_listing(key),
        }
        true
    }

    /// Its member's place is what it has applied, not this layer's to keep.
    pub(crate) fn followed(&self) {
        self.layer().taken.followed = true;
    }

    /// Whether memory's places of `dataset` are known, its heads read now
    /// where they are not: before a key of it is loaded.
    fn begun(&self, dataset: &str) -> bool {
        let Some(begun) = self.layer().taken.begins(dataset) else {
            return true;
        };
        let (heads, unread) = self.inner.heads_apart(&[dataset.to_string()]);
        let heads = unread.is_empty().then_some(heads);
        self.layer().taken.begin(dataset, begun, heads)
    }

    fn load_latest(&self, key: LatestKey) {
        let (dataset, code, subject) = key.clone();
        let begun = self.begun(&dataset).then_some(code).ok_or(());
        let (read, from) = meridian_changes::held::noting(|| {
            let code = begun?;
            let data_type = DataType::from_code(code).ok_or(())?;
            self.inner
                .read(&Query {
                    datasets: vec![dataset],
                    subjects: vec![subject],
                    data_type,
                    kinds: Vec::new(),
                    interval_ns: 0,
                    when: When::Latest { at_ns: 0 },
                    as_of_ns: 0,
                    published_as_of_ns: 0,
                    latest_only: true,
                })
                .map_err(|_| ())
        });
        let mut layer = self.layer();
        let Some(loading) = layer.loading_latest.remove(&key) else {
            return;
        };
        let Ok(mut rows) = read else {
            return;
        };
        if loading.spoiled {
            // What it read may be behind what spoiled it: read again.
            layer.wanted_latest.insert(key);
            self.wake.notify_one();
            return;
        }
        // What the writer committed while it loaded, applied again where
        // the record already held it.
        let from: BTreeSet<usize> = from.into_iter().chain(loading.from).collect();
        let held: HashSet<_> = rows.iter().map(row_place).collect();
        let since = loading.rows.into_iter();
        rows.extend(since.filter(|row| !held.contains(&row_place(row))));
        let newest_ns = newest(&rows);
        let rows = pruned(rows);
        let size = cost_of(&rows);
        layer.latest.put(
            key,
            Held {
                rows,
                newest_ns,
                from,
            },
            size,
        );
    }

    fn load_listing(&self, key: ListingKey) {
        let (dataset, subject) = key.clone();
        let begun = self.begun(&dataset);
        let (read, from) =
            meridian_changes::held::noting(|| self.inner.listing(&[dataset], &[subject], 0));
        let mut layer = self.layer();
        let Some(loading) = layer.loading_listings.remove(&key) else {
            return;
        };
        let Ok(listed) = read else {
            return;
        };
        if !begun || loading.spoiled || !loading.rows.is_empty() {
            // A series committed while it loaded: loaded again when asked.
            return;
        }
        let size = listed_cost(&listed);
        layer.listings.put(key, Listing { listed, from }, size);
    }

    /// One commit's batches of a dataset in the store databases `from`, in
    /// the order they were numbered: their rows applied to what each key
    /// holds, but those memory has already, each key then held to those
    /// databases too, and its place moved on.
    pub(crate) fn committed(&self, dataset: &str, parts: &[&Recorded], from: &BTreeSet<usize>) {
        let mut layer = self.layer();
        for done in parts {
            let new = |at: &usize| !layer.taken.holds(dataset, done, *at);
            let new: Vec<usize> = (0..done.rows.len()).filter(new).collect();
            self.apply(
                &mut layer,
                dataset,
                new.iter().map(|at| &done.rows[*at]),
                from,
            );
        }
        let kept = layer.taken.took(dataset, parts);
        drop(layer);
        if !kept {
            self.evict_dataset(dataset);
        }
    }

    /// The parts of one commit to `dataset` ended, each as it did, in the
    /// store databases `from`.
    fn ended<'a>(
        &self,
        dataset: &str,
        parts: impl Iterator<Item = &'a Result<Recorded>>,
        from: &BTreeSet<usize>,
    ) {
        let (mut done, mut failed) = (Vec::new(), Vec::new());
        parts.for_each(|part| match part {
            Ok(part) => done.push(part),
            Err(why) => failed.push(why),
        });
        self.committed(dataset, &done, from);
        for failed in failed {
            self.unanswered(dataset, failed);
        }
    }

    /// A write of `dataset` ended `failed`: where its answer was lost, what
    /// it committed is not known, and nothing of it is kept in memory.
    ///
    /// INTERIM(v33): a write whose answer was lost and which commits only after its dataset was loaded into memory again leaves memory short of its rows, no one telling it: a latest read naming no `read_after` past them is answered without them, marked below them, so a catch-up from its mark gives them. It lasts until the write is sent again, as many later commits to the dataset as a member runs at once, or the eviction of the key or the dataset, and so has no bound in a dataset written no more; ended by comparing the dataset's place with the record's head once the write's time is over
    fn unanswered(&self, dataset: &str, failed: &StoreError) {
        if matches!(
            failed,
            StoreError::Unavailable(_) | StoreError::RecordUnread(_)
        ) {
            self.evict_dataset(dataset);
        }
    }

    /// `rows` of a dataset applied to what each key holds, each then held to
    /// the store databases `from` too.
    fn apply<'a>(
        &self,
        layer: &mut Layer,
        dataset: &str,
        rows: impl Iterator<Item = &'a Observation>,
        from: &BTreeSet<usize>,
    ) {
        for (at, row) in rows.enumerate() {
            if at == 0 {
                self.counts_changed();
            }
            let code = row.data_type().code();
            for subject in row.subjects() {
                let key = (dataset.to_string(), code, subject.clone());
                if let Some(loading) = layer.loading_latest.get_mut(&key) {
                    loading.from.extend(from);
                    if appendable(row) {
                        loading.rows.push(row.clone());
                    } else {
                        loading.spoiled = true;
                    }
                }
                if !appendable(row) {
                    let replaced = layer.latest.get_mut(&key).and_then(|held| {
                        let at = restated_in_place(held, row)?;
                        held.rows[at] = row.clone();
                        held.from.extend(from);
                        held.rows = pruned(std::mem::take(&mut held.rows));
                        held.newest_ns = held.newest_ns.max(row.meta().recorded_at_ns);
                        Some(cost_of(&held.rows))
                    });
                    if let Some(size) = replaced {
                        layer.latest.resize(&key, size);
                        continue;
                    }
                    // Only the record says what the key answers now: read
                    // again by the loader, off the next read's path.
                    if layer.latest.contains(&key) {
                        layer.latest.remove(&key);
                        layer.wanted_latest.insert(key);
                        self.wake.notify_one();
                    }
                    continue;
                }
                let resized = layer.latest.get_mut(&key).map(|held| {
                    let mut rows = std::mem::take(&mut held.rows);
                    rows.push(row.clone());
                    held.rows = pruned(rows);
                    held.from.extend(from);
                    held.newest_ns = held.newest_ns.max(row.meta().recorded_at_ns);
                    cost_of(&held.rows)
                });
                if let Some(size) = resized {
                    layer.latest.resize(&key, size);
                }
            }
            if row.data_type() == DataType::Series {
                let key = (dataset.to_string(), row.subject().to_string());
                layer.listings.remove(&key);
                if let Some(loading) = layer.loading_listings.get_mut(&key) {
                    loading.rows.push(row.clone());
                }
            }
        }
    }

    /// Something changed what a dataset's keys answer that is not a row
    /// added: everything held of it evicted, every load of it spoiled.
    fn evict_dataset(&self, dataset: &str) {
        let mut layer = self.layer();
        layer.taken.drop_dataset(dataset);
        layer.latest.retain(|(held, _, _)| held != dataset);
        layer.listings.retain(|(held, _)| held != dataset);
        for (key, loading) in layer.loading_latest.iter_mut() {
            if key.0 == dataset {
                loading.spoiled = true;
            }
        }
        for (key, loading) in layer.loading_listings.iter_mut() {
            if key.0 == dataset {
                loading.spoiled = true;
            }
        }
        self.counts_changed();
    }

    /// A reader member's following (contract v30, stage B): changes the
    /// writer committed to `partition`, applied to what is held as the
    /// writer's own commit applies them -- a dataset's rows added, anything
    /// else that could change what its keys answer evicting the dataset --
    /// and a closed day's amendment or an assessment, which can change any
    /// dataset's rows, evicting everything held.
    pub fn follow(&self, partition: &str, changes: &[meridian_changes::Change]) {
        if partition == meridian_changes::CONTROL {
            let amended = changes.iter().any(|change| {
                change.kind == crate::store::CONTROL_CLOSED_DAY
                    || change.kind == crate::store::CONTROL_ASSESSMENT
            });
            if amended {
                self.evict_all();
            }
            return;
        }
        // A range's rows are its dataset's (step 3d).
        let partition = crate::range::dataset_of(partition);
        let mut rows = Vec::with_capacity(changes.len());
        for change in changes {
            // Rows served and not kept were never the record's, nor held.
            if change.kind == "served" {
                continue;
            }
            match DataType::named(&change.kind)
                .and_then(|data_type| Observation::decode(data_type, &change.body).ok())
            {
                Some(row) => rows.push(row),
                None => {
                    self.evict_dataset(partition);
                    return;
                }
            }
        }
        self.apply(&mut self.layer(), partition, rows.iter(), &BTreeSet::new());
    }

    /// Everything held of a dataset dropped: a reader's partition whose
    /// changes it did not follow.
    pub fn forget_dataset(&self, dataset: &str) {
        self.evict_dataset(crate::range::dataset_of(dataset));
    }

    fn evict_all(&self) {
        let mut layer = self.layer();
        layer.taken.drop_all();
        layer.latest.retain(|_| false);
        layer.listings.retain(|_| false);
        for loading in layer.loading_latest.values_mut() {
            loading.spoiled = true;
        }
        for loading in layer.loading_listings.values_mut() {
            loading.spoiled = true;
        }
        self.counts_changed();
    }

    /// The latest now, from memory where every key asked is held, and the
    /// store databases those keys came from. Its caller asks
    /// [`HotStore::answers_from_memory`] of them last, before it answers.
    fn latest_from_memory(&self, query: &Query) -> Option<(Vec<Observation>, BTreeSet<usize>)> {
        let code = query.data_type.code();
        let mut layer = self.layer();
        let subjects: BTreeSet<&String> = query.subjects.iter().collect();
        let datasets: BTreeSet<&String> = query.datasets.iter().collect();
        let mut missing = Vec::new();
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut from = BTreeSet::new();
        for dataset in &datasets {
            for subject in &subjects {
                let key = ((*dataset).clone(), code, (*subject).clone());
                match layer.latest.get(&key) {
                    // Cut off before what the key has seen: the record's.
                    Some(held) if query.as_of_ns != 0 && held.newest_ns > query.as_of_ns => {
                        return None;
                    }
                    Some(held) => {
                        from.extend(held.from.iter().copied());
                        for row in &held.rows {
                            let wanted = (query.kinds.is_empty()
                                || query.kinds.contains(&row.kind()))
                                && (query.interval_ns == 0
                                    || row.interval_ns() == query.interval_ns);
                            if wanted && seen.insert(row_place(row)) {
                                out.push(row.clone());
                            }
                        }
                    }
                    None => missing.push(key),
                }
            }
        }
        if !missing.is_empty() {
            layer.wanted_latest.extend(missing);
            self.wake.notify_one();
            return None;
        }
        if !layer.taken.answers(&query.datasets) {
            return None;
        }
        out.sort_by(|a, b| (a.dataset(), a.meta().sequence).cmp(&(b.dataset(), b.meta().sequence)));
        Some((out, from))
    }

    fn listing_from_memory(
        &self,
        named: &[String],
        subjects: &[String],
    ) -> Option<(Vec<Listed>, BTreeSet<usize>)> {
        let (mut layer, datasets) = (self.layer(), named);
        let subjects: BTreeSet<&String> = subjects.iter().collect();
        let datasets: BTreeSet<&String> = datasets.iter().collect();
        let mut missing = Vec::new();
        let mut out = Vec::new();
        let mut from = BTreeSet::new();
        for dataset in &datasets {
            for subject in &subjects {
                let key = ((*dataset).clone(), (*subject).clone());
                match layer.listings.get(&key) {
                    Some(held) => {
                        out.extend(held.listed.iter().cloned());
                        from.extend(held.from.iter().copied());
                    }
                    None => missing.push(key),
                }
            }
        }
        if !missing.is_empty() {
            layer.wanted_listings.extend(missing);
            self.wake.notify_one();
            return None;
        }
        layer.taken.answers(named).then_some((out, from))
    }
}

impl Store for HotStore {
    fn record(&self, dataset: &str, rows: Vec<Observation>, now_ns: i64) -> Result<Recorded> {
        let sending = self.sending();
        let (done, from) =
            meridian_changes::held::noting(|| self.inner.record(dataset, rows, now_ns));
        let done = done.inspect_err(|failed| self.unanswered(dataset, failed))?;
        self.confirmed(sending);
        self.committed(dataset, &[&done], &from);
        Ok(done)
    }

    fn record_parts(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<crate::store::ShardStamp>],
        now_ns: i64,
    ) -> Vec<Result<Recorded>> {
        let sending = self.sending();
        let (done, from) = meridian_changes::held::noting(|| {
            self.inner.record_parts(dataset, parts, shards, now_ns)
        });
        if done.iter().any(std::result::Result::is_ok) {
            self.confirmed(sending);
        }
        // Held in the parts' order, as they were numbered.
        self.ended(dataset, done.iter(), &from);
        done
    }

    fn in_stream(&self, identity: i64) {
        self.inner.in_stream(identity)
    }

    fn write_ahead_carried(&self, from: &str, to: &str, made_ns: i64) -> Result<bool> {
        self.inner.write_ahead_carried(from, to, made_ns)
    }

    fn write_ahead_position(
        &self,
        stream: &str,
    ) -> Result<Option<crate::store::WriteAheadPosition>> {
        self.inner.write_ahead_position(stream)
    }

    fn take_shard(
        &self,
        took: meridian_domain::v1::ShardTookOver,
        taking: &meridian_changes::shard_fence::Taking,
    ) -> Result<meridian_domain::v1::ShardTookOver> {
        self.inner.take_shard(took, taking)
    }

    fn record_shard_take(&self, took: &meridian_domain::v1::ShardTookOver) -> Result<()> {
        self.inner.record_shard_take(took)
    }

    fn raise_shard(
        &self,
        instance: &str,
        shard: u32,
        epoch: u64,
        admit: Option<meridian_changes::shard_fence::Admit>,
    ) -> Result<u64> {
        self.inner.raise_shard(instance, shard, epoch, admit)
    }

    fn reseat_shards(&self) -> Result<usize> {
        self.inner.reseat_shards()
    }

    /// The record's: the layer holds no view of the ranges' owners. Left to
    /// the trait's nothing-to-read, a member behind the layer -- every one
    /// the lake's binary builds -- never read a move it had not seen, and
    /// took none of a range's rows that were now its own (PR CI
    /// 43684440785, ha).
    fn read_owners_again(&self) -> Result<()> {
        self.inner.read_owners_again()
    }

    fn answers_as_routed(&self, range: &str, tried: Option<u32>) -> Result<()> {
        self.inner.answers_as_routed(range, tried)
    }

    fn row_of_owner(&self, item: &str) -> Result<Option<Assigned>> {
        self.inner.row_of_owner(item)
    }

    fn says_owner(&self, ranges: &[String]) {
        self.inner.says_owner(ranges)
    }

    fn group_position(
        &self,
        key: &str,
        group: u32,
    ) -> Result<Option<crate::store::WriteAheadPosition>> {
        self.inner.group_position(key, group)
    }

    fn least_point(&self, stream: &str) -> Result<crate::store::LeastPoint> {
        self.inner.least_point(stream)
    }

    fn write_ahead_part(
        &self,
        key: &str,
        group: u32,
        sequence: u64,
    ) -> Result<Option<crate::store::Counts>> {
        self.inner.write_ahead_part(key, group, sequence)
    }

    fn write_ahead_refused(&self, key: &str, group: u32, sequence: u64) -> Result<Option<String>> {
        self.inner.write_ahead_refused(key, group, sequence)
    }

    fn range_between(&self, dataset: &str) -> Result<bool> {
        self.inner.range_between(dataset)
    }

    fn record_write_ahead(
        &self,
        batch: crate::store::WriteAheadBatch,
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        let datasets: Vec<String> = batch.parts.iter().map(|(d, _)| d.clone()).collect();
        let (done, from) =
            meridian_changes::held::noting(|| self.inner.record_write_ahead(batch, now_ns));
        let named: BTreeSet<&String> = datasets.iter().collect();
        for dataset in named {
            match &done {
                Ok(done) => {
                    let parts = datasets.iter().zip(done);
                    let its = parts.filter(|(of, _)| *of == dataset);
                    self.ended(dataset, its.map(|(_, part)| part), &from);
                }
                Err(failed) => self.unanswered(dataset, failed),
            }
        }
        done
    }

    fn write_ahead_found(
        &self,
        stream: &str,
    ) -> Result<(
        Vec<crate::store::Dropped>,
        std::collections::BTreeMap<String, i64>,
    )> {
        self.inner.write_ahead_found(stream)
    }

    fn record_gap(&self, gap: &meridian_domain::v1::DatasetGap) -> Result<()> {
        self.inner.record_gap(gap)
    }

    fn record_assignments(
        &self,
        groups: meridian_changes::groups::Groups,
        at_ns: i64,
    ) -> Result<usize> {
        self.inner.record_assignments(groups, at_ns)
    }

    fn dataset_gaps(&self) -> Result<Vec<meridian_domain::v1::DatasetGap>> {
        self.inner.dataset_gaps()
    }

    fn split_partition(
        &self,
        partition: &str,
        split_by: &str,
        reason: &str,
        now_ns: i64,
    ) -> Result<meridian_domain::v1::PartitionSplit> {
        // Nothing a split changes is what a key answers: its rows stay. Its
        // places do not: a child's numbers go on from its parent's.
        let split = self
            .inner
            .split_partition(partition, split_by, reason, now_ns);
        self.evict_dataset(crate::range::dataset_of(partition));
        split
    }

    fn splits(&self) -> Result<Vec<meridian_domain::v1::PartitionSplit>> {
        self.inner.splits()
    }

    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        let found = self.inner.follow_timeline()?;
        // The record lost what this layer may hold (contract v30, stage C):
        // nothing held is kept past it; each key is loaded again.
        if matches!(found, meridian_changes::timeline::Timeline::Moved(_)) {
            self.evict_all();
        }
        Ok(found)
    }

    fn record_switches(&self, switches: &[meridian_domain::v1::SourceSwitched]) -> Result<()> {
        self.inner.record_switches(switches)
    }

    fn source_switches(&self) -> Result<Vec<meridian_domain::v1::SourceSwitched>> {
        self.inner.source_switches()
    }

    fn serve_unkept(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        readers: &[String],
        shard: Option<&crate::store::ShardStamp>,
        now_ns: i64,
    ) -> Result<Recorded> {
        let served = self
            .inner
            .serve_unkept(dataset, rows, readers, shard, now_ns);
        // Kept nowhere, and numbered as any batch is: the place moves over
        // them, or it would stay under them.
        match &served {
            Ok(served) => {
                let kept = self.layer().taken.took(dataset, &[served]);
                if !kept {
                    self.evict_dataset(dataset);
                }
            }
            Err(failed) => self.unanswered(dataset, failed),
        }
        served
    }

    fn read(&self, query: &Query) -> Result<Vec<Observation>> {
        if answers_latest(query) && self.holds(&query.datasets) {
            if let Some((rows, from)) = self.latest_from_memory(query) {
                if self.answers_from_memory(&from) {
                    noted::memory("latest");
                    return Ok(rows);
                }
            }
        }
        noted::record();
        self.inner.read(query)
    }

    fn read_each(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        if answers_latest(query) && self.holds(&query.datasets) {
            if let Some((rows, from)) = self.latest_from_memory(query) {
                if self.answers_from_memory(&from) {
                    noted::memory("latest");
                    for row in rows {
                        each(row)?;
                    }
                    return Ok(());
                }
            }
        }
        noted::record();
        self.inner.read_each(query, each)
    }

    /// A held answer's rows, from the record: what a read answered from
    /// memory holds its rows itself.
    fn rows_at(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        self.inner.rows_at(data_type, places, as_of_ns)
    }

    fn listing(
        &self,
        datasets: &[String],
        subjects: &[String],
        as_of_ns: i64,
    ) -> Result<Vec<Listed>> {
        if as_of_ns == 0 && self.holds(datasets) {
            if let Some((listed, from)) = self.listing_from_memory(datasets, subjects) {
                if self.answers_from_memory(&from) {
                    noted::memory("listings");
                    return Ok(listed);
                }
            }
        }
        noted::record();
        self.inner.listing(datasets, subjects, as_of_ns)
    }

    fn unconverted_counts(&self) -> Result<BTreeMap<String, u64>> {
        let inner = self.inner.clone();
        self.unconverted.asked(
            &self.counts_turn,
            waits_until(),
            COUNTS_BEHIND_AT_MOST,
            move || inner.unconverted_counts(),
        )
    }

    fn remove_before(
        &self,
        dataset: &str,
        recorded_before_ns: i64,
        why: &str,
        now_ns: i64,
    ) -> Result<u64> {
        let removed = self
            .inner
            .remove_before(dataset, recorded_before_ns, why, now_ns);
        self.evict_dataset(dataset);
        removed
    }

    fn amend_closed_day(&self, amendments: &[ClosedDayAmendment]) -> Result<()> {
        let amended = self.inner.amend_closed_day(amendments);
        let datasets: BTreeSet<&str> = amendments.iter().map(|a| a.dataset.as_str()).collect();
        for dataset in datasets {
            self.evict_dataset(dataset);
        }
        amended
    }

    fn closed_day_counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        let inner = self.inner.clone();
        self.closed_day.asked(
            &self.counts_turn,
            waits_until(),
            COUNTS_BEHIND_AT_MOST,
            move || inner.closed_day_counts(),
        )
    }

    fn quality_counts(&self) -> Result<BTreeMap<String, (u64, u64, u64)>> {
        let inner = self.inner.clone();
        self.quality.asked(
            &self.counts_turn,
            waits_until(),
            COUNTS_BEHIND_AT_MOST,
            move || inner.quality_counts(),
        )
    }

    fn assess(&self, assessments: &[Assessment]) -> Result<()> {
        let assessed = self.inner.assess(assessments);
        let datasets: BTreeSet<&str> = assessments.iter().map(|a| a.dataset.as_str()).collect();
        for dataset in datasets {
            self.evict_dataset(dataset);
        }
        assessed
    }

    fn heads(&self) -> Result<BTreeMap<String, u64>> {
        self.inner.heads()
    }

    fn heads_of(&self, datasets: &[String]) -> Result<BTreeMap<String, u64>> {
        self.inner.heads_of(datasets)
    }

    fn heads_apart(
        &self,
        datasets: &[String],
    ) -> (BTreeMap<String, u64>, BTreeMap<String, String>) {
        // Of the latest, each dataset where memory stands: it reads no head,
        // and a row committed and not taken yet is past the mark. Those
        // memory has no place of are the store's to say.
        let latest = !crate::reader::marks_the_past();
        let (mut heads, mut asked) = (BTreeMap::new(), Vec::new());
        for of in datasets.chunks(1) {
            let held = (latest && self.holds(of)).then(|| self.layer().taken.heads_of(of));
            match held.flatten() {
                Some(places) => heads.extend(places),
                None => asked.extend_from_slice(of),
            }
        }
        let mut unread = BTreeMap::new();
        if !asked.is_empty() {
            let (rest, silent) = self.inner.heads_apart(&asked);
            heads.extend(rest);
            unread = silent;
        }
        taken::marked_at(heads.clone());
        (heads, unread)
    }

    fn counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        self.inner.counts()
    }

    fn rows_in_force(&self) -> Result<BTreeMap<String, u64>> {
        self.inner.rows_in_force()
    }

    fn lowest_kept(&self, dataset: &str) -> Result<Option<u64>> {
        self.inner.lowest_kept(dataset)
    }

    fn set_priority(
        &self,
        priority: &SourcePriority,
        against_updated_at_ns: i64,
    ) -> Result<std::result::Result<SourcePriority, Stale>> {
        self.inner.set_priority(priority, against_updated_at_ns)
    }

    fn priorities(&self) -> Result<Vec<SourcePriority>> {
        self.inner.priorities()
    }

    fn priority_changes(&self) -> Result<Vec<SourcePriority>> {
        self.inner.priority_changes()
    }

    fn record_want(&self, change: &WantChange) -> Result<()> {
        self.inner.record_want(change)
    }

    fn want_changes(&self) -> Result<Vec<WantChange>> {
        self.inner.want_changes()
    }

    fn served(&self) -> Result<Vec<Served>> {
        self.inner.served()
    }

    fn removals(&self) -> Result<Vec<Removal>> {
        self.inner.removals()
    }

    fn count_miss(&self, instance: &str, at_ns: i64) -> Result<()> {
        self.inner.count_miss(instance, at_ns)
    }

    fn miss_counts(&self) -> Result<BTreeMap<String, u64>> {
        self.inner.miss_counts()
    }

    fn keep_alias(&self, replaced: &str, stays: &str, at_ns: i64) -> Result<()> {
        self.inner.keep_alias(replaced, stays, at_ns)
    }

    fn anchors(
        &self,
        dataset: &str,
        keys: &[(i16, String)],
    ) -> Result<BTreeMap<(i16, String), u16>> {
        self.inner.anchors(dataset, keys)
    }

    fn aliases(&self) -> Result<BTreeMap<String, String>> {
        self.inner.aliases()
    }

    fn keep_configuration(&self, event: &EntitlementsChangedEvent) -> Result<()> {
        self.inner.keep_configuration(event)
    }

    fn dated_range(&self, dataset: &str) -> Result<Option<(String, String)>> {
        self.inner.dated_range(dataset)
    }

    fn dated_on(
        &self,
        dataset: &str,
        dates: &[String],
        after: u64,
        most: usize,
    ) -> Result<Vec<Observation>> {
        self.inner.dated_on(dataset, dates, after, most)
    }

    fn closed_day_amendments(&self) -> Result<Vec<ClosedDayAmendment>> {
        self.inner.closed_day_amendments()
    }

    fn configuration(&self) -> Result<Option<EntitlementsChangedEvent>> {
        self.inner.configuration()
    }

    fn read_dataset(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        published_as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        self.inner
            .read_dataset(dataset, data_type, as_of_ns, published_as_of_ns)
    }

    fn read_dataset_each(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        self.inner
            .read_dataset_each(dataset, data_type, as_of_ns, each)
    }

    fn read_dataset_versions(
        &self,
        dataset: &str,
        data_type: DataType,
    ) -> Result<Vec<Observation>> {
        self.inner.read_dataset_versions(dataset, data_type)
    }

    fn row_version(&self, dataset: &str, row_key: &str, version: u64) -> Result<Vec<Observation>> {
        self.inner.row_version(dataset, row_key, version)
    }

    fn assessments(&self) -> Result<Vec<Assessment>> {
        self.inner.assessments()
    }

    fn adopt(&self) -> Result<u64> {
        self.inner.adopt()
    }

    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        self.inner.take_over(by)
    }

    fn forget_taken(&self) {
        self.inner.forget_taken();
    }

    fn head_epoch(&self) -> Result<u64> {
        self.inner.head_epoch()
    }

    fn token(&self) -> meridian_changes::token::Token {
        self.inner.token()
    }

    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        self.inner.head_shows(held)
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<ReadChangesReply, ReadError> {
        self.inner.read_changes(partition, after, most_bytes)
    }
}
