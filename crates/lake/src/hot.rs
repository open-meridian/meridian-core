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
//! **Same answer.** Only a read of the latest now (no `as_of_ns`, no valid
//! time, no published-time cut, not every version) or a listing as of now is
//! answered from memory, and only when every key it names is held; any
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
use std::time::{Duration, Instant};

use meridian_changes::{ReadChangesReply, ReadError};
use meridian_domain::v1::{EntitlementsChangedEvent, SourcePriority};

use crate::row::{DataType, Observation};
use crate::store::{
    invalid, Assessment, ClosedDayAmendment, Listed, Query, Recorded, Removal, Result, Served,
    Stale, Store, StoreError, WantChange, When,
};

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

/// A key's rows held, least recently read evicted first past a bound.
struct Lru<K: Ord + Clone, V> {
    held: BTreeMap<K, (V, usize, u64)>,
    by_use: BTreeMap<u64, K>,
    bytes: usize,
    bound: usize,
    tick: u64,
}

impl<K: Ord + Clone, V> Lru<K, V> {
    fn new(bound: usize) -> Self {
        Self {
            held: BTreeMap::new(),
            by_use: BTreeMap::new(),
            bytes: 0,
            bound,
            tick: 0,
        }
    }

    fn get(&mut self, key: &K) -> Option<&V> {
        self.tick += 1;
        let tick = self.tick;
        let (_, _, used) = self.held.get_mut(key)?;
        self.by_use.remove(used);
        *used = tick;
        self.by_use.insert(tick, key.clone());
        self.held.get(key).map(|(value, _, _)| value)
    }

    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.held.get_mut(key).map(|(value, _, _)| value)
    }

    fn contains(&self, key: &K) -> bool {
        self.held.contains_key(key)
    }

    fn put(&mut self, key: K, value: V, size: usize) {
        self.remove(&key);
        self.tick += 1;
        self.bytes += size;
        self.by_use.insert(self.tick, key.clone());
        self.held.insert(key, (value, size, self.tick));
        self.trim();
    }

    /// A held value's size changed.
    fn resize(&mut self, key: &K, size: usize) {
        if let Some((_, held, _)) = self.held.get_mut(key) {
            self.bytes = self.bytes - *held + size;
            *held = size;
        }
        self.trim();
    }

    fn remove(&mut self, key: &K) {
        if let Some((_, size, used)) = self.held.remove(key) {
            self.bytes -= size;
            self.by_use.remove(&used);
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(&K) -> bool) {
        let gone: Vec<K> = self.held.keys().filter(|k| !keep(k)).cloned().collect();
        for key in gone {
            self.remove(&key);
        }
    }

    fn trim(&mut self) {
        while self.bytes > self.bound {
            let Some((_, key)) = self.by_use.pop_first() else {
                break;
            };
            if let Some((_, size, _)) = self.held.remove(&key) {
                self.bytes -= size;
            }
        }
    }

    fn len(&self) -> usize {
        self.held.len()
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
}

/// How far behind a committed batch one of the listing's counts may be
/// answered from memory while one read, off the asker's path, brings it up
/// to date. A minute: the counts are figures for a page and for a plugin's
/// read of its licences, never a record, and each data plugin asks about
/// once a minute, so no asker is answered figures older than one of its own
/// askings; and it is several times what one read took on the development
/// deployment (seconds), so a read under way is nearly always answered
/// around, not waited for.
pub const COUNTS_BEHIND_AT_MOST: Duration = Duration::from_secs(60);

/// The first pause after a count's read failed before another is begun:
/// what [`pause_after`] doubles.
pub const COUNT_PAUSE_FIRST: Duration = Duration::from_secs(10);

/// After a count's `failed`th failed read in a row, how long before the
/// next ask begins another: `first` doubled each time, at most
/// [`COUNTS_BEHIND_AT_MOST`] -- the shape of the scrub's back-off
/// (`meridian_member::scrub::next_run_after`), at a count's scale. Without
/// it a count that could not be read within the serving session's bound was
/// read again by every ask, back to back, at the record (review finding
/// F10).
pub(crate) fn pause_after(first: Duration, failed: u32) -> Duration {
    first
        .saturating_mul(1u32 << failed.saturating_sub(1).min(16))
        .min(COUNTS_BEHIND_AT_MOST)
}

/// The one read there is at a time of any of the listing's counts: each
/// count's one read ([`Count`]) waits its turn here, so a lake process has
/// at most one counting statement at the record at any time (dev,
/// 2026-11-28: about 750 MB of the database's memory a copy against the
/// database's 3 GiB, and a commit left all three counts behind at once, so
/// three askers each read a different one).
#[derive(Default)]
struct Turn {
    taken: Mutex<bool>,
    freed: Condvar,
}

/// The turn, taken: freed where it is dropped, a panic in the store too.
struct Taken<'a>(&'a Turn);

impl Turn {
    /// The turn, waited for: a count's read waits no request's while.
    fn take(&self) -> Taken<'_> {
        let mut taken = self.taken.lock().expect("the counts' turn is poisoned");
        while *taken {
            taken = self
                .freed
                .wait(taken)
                .expect("the counts' turn is poisoned");
        }
        *taken = true;
        Taken(self)
    }
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        *self.0.taken.lock().expect("the counts' turn is poisoned") = false;
        self.0.freed.notify_one();
    }
}

/// One of the listing's counts, as the record last answered it, and the one
/// read of it there is at a time (dev, 2026-11-28: a count's statement names
/// no month, so it opens every month table, about 750 MB of the database's
/// memory a copy; each asker read its own, 2 to 8 at once, since every
/// committed batch let the held answer go and a failed read kept nothing).
///
/// A commit leaves what is held, behind, and reads nothing: with commits
/// every few seconds, a read begun by each would keep a counting statement
/// at the record without end. The next to ask is answered what is held,
/// while that is no further behind than it may be, and its asking begins
/// one read of it on a thread of its own, off the asker's path (dev,
/// 2026-12-09: the asker that read it itself waited 5 s on average, 9 s at
/// most, and some were refused). That read waits its [`Turn`] behind a read
/// of another count, with no request's wait to end it, and runs under the
/// serving session's statement_timeout. Whoever finds nothing to be
/// answered -- nothing held, or what is held further behind than it may be
/// -- begins that read where none is under way, and waits for its answer to
/// the end of its request's wait, then is refused for load with a
/// retry-after, as it is where the read fails. Never a second read. A read
/// that fails keeps what is held, and how far behind it is.
///
/// INTERIM(v32): the read off the asker's path, with [`Count`] and [`Turn`], is deleted by M4 stage 2, whose catalogue keeps the counts bounded by keys and answers them.
struct Count<T> {
    what: &'static str,
    now: Mutex<Counted<T>>,
    landed: Condvar,
}

struct Counted<T> {
    held: Option<T>,
    /// Since when a commit may have changed what is held; none while none
    /// has.
    behind_since: Option<Instant>,
    /// The commits that may have changed it, counted: a read whose count
    /// moved while it read brings an answer already behind.
    changes: u64,
    /// Whether one read of it is under way.
    reading: bool,
    /// The reads ended, and why the last failed, where it did.
    ended: u64,
    failed: Option<String>,
    /// The reads failed in a row, and until when none is begun again after
    /// the last of them ([`pause_after`]).
    failed_in_a_row: u32,
    paused_until: Option<Instant>,
    /// The first pause: [`COUNT_PAUSE_FIRST`], shorter for a test.
    first_pause: Duration,
}

impl<T> Counted<T> {
    /// A read ended without an answer: why, and the pause before the next.
    fn failed(&mut self, why: String) {
        self.failed = Some(why);
        self.failed_in_a_row = self.failed_in_a_row.saturating_add(1);
        self.paused_until =
            Some(Instant::now() + pause_after(self.first_pause, self.failed_in_a_row));
    }

    /// Whether a read of it may be begun now: none under way, and no pause
    /// after a failed one.
    fn may_begin(&self) -> bool {
        !self.reading
            && self
                .paused_until
                .is_none_or(|until| Instant::now() >= until)
    }
}

/// The one read of a count under way: ended as failed where it is dropped
/// without an answer (a panic in the store), so no asker waits on for it.
struct Reading<T> {
    of: Arc<Count<T>>,
    changes: u64,
    began: Instant,
    ended: bool,
}

impl<T> Reading<T> {
    fn end(&mut self, read: std::result::Result<T, String>) {
        self.ended = true;
        let mut now = self.of.now.lock().expect("a count is poisoned");
        now.reading = false;
        now.ended += 1;
        match read {
            Ok(read) => {
                now.failed = None;
                now.failed_in_a_row = 0;
                now.paused_until = None;
                // Behind already where a batch committed while it was read.
                now.behind_since = (now.changes != self.changes).then_some(self.began);
                now.held = Some(read);
            }
            Err(why) => now.failed(why),
        }
        self.of.landed.notify_all();
    }
}

impl<T> Drop for Reading<T> {
    fn drop(&mut self) {
        if !self.ended {
            self.end(Err("its read ended without an answer".into()));
        }
    }
}

impl<T: Clone> Count<T> {
    fn new(what: &'static str) -> Self {
        Count {
            what,
            now: Mutex::new(Counted {
                held: None,
                behind_since: None,
                changes: 0,
                reading: false,
                ended: 0,
                failed: None,
                failed_in_a_row: 0,
                paused_until: None,
                first_pause: COUNT_PAUSE_FIRST,
            }),
            landed: Condvar::new(),
        }
    }

    /// A commit may have changed it: what is held is behind from now.
    fn changed(&self) {
        let mut now = self.now.lock().expect("a count is poisoned");
        now.changes += 1;
        if now.held.is_some() && now.behind_since.is_none() {
            now.behind_since = Some(Instant::now());
        }
    }

    /// Refused for load, to be asked again: the retry-after a write held
    /// past its hold is answered with ([`StoreError::on_the_bus`]).
    fn again(&self, why: &str) -> StoreError {
        StoreError::Held(format!(
            "overloaded: the datasets' listing's {} counts {why}",
            self.what
        ))
    }

    /// The count: what is held, while no further behind than
    /// `behind_at_most`, or the answer of the one read of it from the
    /// record, `read`, begun here where none is under way and run off this
    /// asker's path, in its `turn` among the counts. A wait for that answer
    /// ends at `until`, where the asker's request has an end to its wait.
    fn asked(
        self: &Arc<Self>,
        turn: &Arc<Turn>,
        until: Option<Instant>,
        behind_at_most: Duration,
        read: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
    {
        let mut now = self.now.lock().expect("a count is poisoned");
        if let Some(held) = &now.held {
            let behind = now.behind_since;
            if behind.is_none_or(|since| since.elapsed() <= behind_at_most) {
                let held = held.clone();
                if behind.is_some() && now.may_begin() {
                    self.read_off_the_askers_path(&mut now, turn, read);
                }
                noted::memory("catalogue");
                return Ok(held);
            }
        }
        // Nothing to be answered: the one read's answer, never a second read.
        // Which read's end it waits for is marked before one is begun, so a
        // read that could not begin -- no thread for it -- has ended it
        // already, and it is refused at once, saying why.
        let ended = now.ended;
        if !now.reading {
            if !now.may_begin() {
                // Its last read failed a moment ago: none is begun again
                // until its pause is over (review finding F10).
                return Err(self.again(&format!(
                    "could not be read, and are read again after a pause: {}",
                    now.failed.as_deref().unwrap_or("its last read failed")
                )));
            }
            self.read_off_the_askers_path(&mut now, turn, read);
        }
        while now.ended == ended {
            now = match until {
                None => self.landed.wait(now).expect("a count is poisoned"),
                Some(until) => {
                    let left = until.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(self
                            .again("are being read, and this request waited its while for them"));
                    }
                    self.landed
                        .wait_timeout(now, left)
                        .expect("a count is poisoned")
                        .0
                }
            };
        }
        if let Some(why) = &now.failed {
            return Err(self.again(&format!(
                "could not be read by the read this request waited for: {why}"
            )));
        }
        match &now.held {
            Some(held) => {
                noted::record();
                Ok(held.clone())
            }
            None => Err(self.again("could not be read by the read this request waited for")),
        }
    }

    /// Begin the one read of it, on a thread of its own: it waits its `turn`
    /// with no request's wait to end it, and lands what it read, or why it
    /// failed, for whoever waits.
    fn read_off_the_askers_path(
        self: &Arc<Self>,
        now: &mut Counted<T>,
        turn: &Arc<Turn>,
        read: impl FnOnce() -> Result<T> + Send + 'static,
    ) where
        T: Send + 'static,
    {
        now.reading = true;
        let (count, turn) = (self.clone(), turn.clone());
        let begun = begin_thread(
            std::thread::Builder::new().name(format!("lake-count-{}", self.what)),
            move || {
                let mut reading = Reading {
                    of: count.clone(),
                    changes: 0,
                    began: Instant::now(),
                    ended: false,
                };
                let _turn = turn.take();
                // What it reads holds every batch committed before its turn
                // came.
                reading.changes = count.now.lock().expect("a count is poisoned").changes;
                reading.began = Instant::now();
                reading.end(read().map_err(|failed| failed.to_string()));
            },
        );
        if let Err(failed) = begun {
            now.reading = false;
            now.ended += 1;
            now.failed(format!("no thread to read it on: {failed}"));
            self.landed.notify_all();
        }
    }
}

/// A count's read begun on a thread of its own, or why none could be made.
fn begin_thread(
    builder: std::thread::Builder,
    read: impl FnOnce() + Send + 'static,
) -> std::io::Result<()> {
    #[cfg(test)]
    if NO_THREAD_FOR_A_COUNT.get() {
        return Err(std::io::Error::other("none made, for a test"));
    }
    builder.spawn(read).map(drop)
}

#[cfg(test)]
thread_local! {
    /// For a test: no thread can be made for a count's read begun by this
    /// thread's asking, as in a process at its limit of threads.
    pub(crate) static NO_THREAD_FOR_A_COUNT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

struct Layer {
    latest: Lru<LatestKey, Held>,
    listings: Lru<ListingKey, Vec<Listed>>,
    loading_latest: HashMap<LatestKey, Loading>,
    loading_listings: HashMap<ListingKey, Loading>,
    /// Keys asked and not held, waiting for the loader.
    wanted_latest: BTreeSet<LatestKey>,
    wanted_listings: BTreeSet<ListingKey>,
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
/// latest valid time, as recorded by now or by a cut-off at or after every
/// row each key held reflects (checked key by key).
pub(crate) fn answers_latest(query: &Query) -> bool {
    query.latest_only
        && matches!(query.when, When::Latest { at_ns: 0 })
        && query.published_as_of_ns == 0
        && !crate::store::every_version(query)
}

/// A key's latest rows, and the latest time any row it has seen was
/// recorded: a read cut off before it is the record's to answer.
#[derive(Default)]
struct Held {
    rows: Vec<Observation>,
    newest_ns: i64,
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
            }),
            wake: Condvar::new(),
            groups: std::sync::RwLock::new(meridian_changes::groups::Groups::one()),
            held_at: Mutex::new(HashMap::new()),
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

    fn load_latest(&self, key: LatestKey) {
        let (dataset, code, subject) = key.clone();
        let read = DataType::from_code(code).ok_or(()).and_then(|data_type| {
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
        let held: HashSet<u64> = rows.iter().map(|row| row.meta().sequence).collect();
        rows.extend(
            loading
                .rows
                .into_iter()
                .filter(|row| !held.contains(&row.meta().sequence)),
        );
        let newest_ns = newest(&rows);
        let rows = pruned(rows);
        let size = cost_of(&rows);
        layer.latest.put(key, Held { rows, newest_ns }, size);
    }

    fn load_listing(&self, key: ListingKey) {
        let (dataset, subject) = key.clone();
        let read = self.inner.listing(&[dataset], &[subject], 0);
        let mut layer = self.layer();
        let Some(loading) = layer.loading_listings.remove(&key) else {
            return;
        };
        let Ok(listed) = read else {
            return;
        };
        if loading.spoiled || !loading.rows.is_empty() {
            // A series committed while it loaded: loaded again when asked.
            return;
        }
        let size = listed_cost(&listed);
        layer.listings.put(key, listed, size);
    }

    /// A batch committed: its rows applied to what each key holds.
    fn committed(&self, dataset: &str, rows: &[Observation]) {
        let mut layer = self.layer();
        if !rows.is_empty() {
            self.counts_changed();
        }
        for row in rows {
            let code = row.data_type().code();
            for subject in row.subjects() {
                let key = (dataset.to_string(), code, subject.clone());
                if let Some(loading) = layer.loading_latest.get_mut(&key) {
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
        self.committed(partition, &rows);
    }

    /// Everything held of a dataset dropped: a reader's partition whose
    /// changes it did not follow.
    pub fn forget_dataset(&self, dataset: &str) {
        self.evict_dataset(crate::range::dataset_of(dataset));
    }

    fn evict_all(&self) {
        let mut layer = self.layer();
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

    /// The latest now, from memory where every key asked is held.
    ///
    /// INTERIM(v32): a deposed writer that none of M2 section 5 rule 5's signals has reached answers latest reads from its held copy, stamped with its old token, to callers whose `read_after` is not ahead of it, until a write, the feed, the Lease or a routed token tells it. It gets there idle at its database and cut off from the record and the Lease, or woken from a freeze and answering what was delivered to it before its first Lease or feed read (M2 6.3). Read-your-writes and monotonic reads hold; the bound is M2's open line 11, at v32.
    fn latest_from_memory(&self, query: &Query) -> Option<Vec<Observation>> {
        let code = query.data_type.code();
        let mut layer = self.layer();
        let subjects: BTreeSet<&String> = query.subjects.iter().collect();
        let datasets: BTreeSet<&String> = query.datasets.iter().collect();
        let mut missing = Vec::new();
        let mut out = Vec::new();
        let mut seen: HashSet<(String, u64)> = HashSet::new();
        for dataset in &datasets {
            for subject in &subjects {
                let key = ((*dataset).clone(), code, (*subject).clone());
                match layer.latest.get(&key) {
                    // Cut off before what the key has seen: the record's.
                    Some(held) if query.as_of_ns != 0 && held.newest_ns > query.as_of_ns => {
                        return None;
                    }
                    Some(held) => {
                        for row in &held.rows {
                            let wanted = (query.kinds.is_empty()
                                || query.kinds.contains(&row.kind()))
                                && (query.interval_ns == 0
                                    || row.interval_ns() == query.interval_ns);
                            if wanted
                                && seen.insert((row.dataset().to_string(), row.meta().sequence))
                            {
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
        out.sort_by(|a, b| (a.dataset(), a.meta().sequence).cmp(&(b.dataset(), b.meta().sequence)));
        Some(out)
    }

    fn listing_from_memory(&self, datasets: &[String], subjects: &[String]) -> Option<Vec<Listed>> {
        let mut layer = self.layer();
        let subjects: BTreeSet<&String> = subjects.iter().collect();
        let datasets: BTreeSet<&String> = datasets.iter().collect();
        let mut missing = Vec::new();
        let mut out = Vec::new();
        for dataset in &datasets {
            for subject in &subjects {
                let key = ((*dataset).clone(), (*subject).clone());
                match layer.listings.get(&key) {
                    Some(listed) => out.extend(listed.iter().cloned()),
                    None => missing.push(key),
                }
            }
        }
        if !missing.is_empty() {
            layer.wanted_listings.extend(missing);
            self.wake.notify_one();
            return None;
        }
        Some(out)
    }
}

impl Store for HotStore {
    fn record(&self, dataset: &str, rows: Vec<Observation>, now_ns: i64) -> Result<Recorded> {
        let done = self.inner.record(dataset, rows, now_ns)?;
        self.committed(dataset, &done.rows);
        Ok(done)
    }

    fn record_parts(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<crate::store::ShardStamp>],
        now_ns: i64,
    ) -> Vec<Result<Recorded>> {
        let done = self.inner.record_parts(dataset, parts, shards, now_ns);
        // Held in the parts' order, as they were numbered.
        for part in done.iter().flatten() {
            self.committed(dataset, &part.rows);
        }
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

    fn group_position(
        &self,
        key: &str,
        group: u32,
    ) -> Result<Option<crate::store::WriteAheadPosition>> {
        self.inner.group_position(key, group)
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
        let done = self.inner.record_write_ahead(batch, now_ns)?;
        for (dataset, part) in datasets.iter().zip(&done) {
            if let Ok(part) = part {
                self.committed(dataset, &part.rows);
            }
        }
        Ok(done)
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
        // Nothing a split changes is what a key answers: its rows stay.
        self.inner
            .split_partition(partition, split_by, reason, now_ns)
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
        self.inner
            .serve_unkept(dataset, rows, readers, shard, now_ns)
    }

    fn read(&self, query: &Query) -> Result<Vec<Observation>> {
        if answers_latest(query) && self.holds(&query.datasets) {
            if let Some(rows) = self.latest_from_memory(query) {
                noted::memory("latest");
                return Ok(rows);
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
            if let Some(rows) = self.latest_from_memory(query) {
                noted::memory("latest");
                for row in rows {
                    each(row)?;
                }
                return Ok(());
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
            if let Some(listed) = self.listing_from_memory(datasets, subjects) {
                noted::memory("listings");
                return Ok(listed);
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

    fn head_epoch(&self) -> Result<u64> {
        self.inner.head_epoch()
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
