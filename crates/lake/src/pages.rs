//! A read's answer held for its next pages (rulings 798, 808).
//!
//! A read answers in pages at one cut-off, the cursor carrying it, so every
//! page reads as one. Each page used to answer the whole read again and cut
//! its page from it: a chain of 1,440 series read 100 at a time was fifteen
//! reads of the whole chain, and its open interest fifteen more (found on
//! dev, chart 0.1.325: a chain page's first byte at 4 to 12 s, the lake at
//! 690 to 830 MiB). The answer is now made once, at the first page, and the
//! rows the pages after it cut are held here until the last is read, for
//! [`HELD_FOR`] at most, within [`MOST_BYTES`] in all.
//!
//! What is held is exactly what the read would answer again: the rows at
//! the cursor's cut-off, read by the same reader with the same request, and
//! the configuration it was answered under -- a change to the entitlements,
//! the licences or the priorities is a new generation, and an answer held
//! from before it is read again, never served. A cursor whose answer is not
//! held (expired, evicted, another replica's, a restart) is answered as
//! before, by the whole read again, and that answer is held in turn. An
//! answer of another count of rows than the cursor's first page had answers
//! none of its pages: the cursor's place counts rows.
//!
//! A whole answer is built a few at a time ([`Building`]; rulings 957, 958):
//! building one copies its rows through several vectors on the way, about
//! three times what the answer holds at the end, and eight readers' chain
//! loads at once took the lake past its 1 GiB on dev (2026-10-31). A read
//! past the most waits for one being built to finish; its rows are read
//! when it starts building, so it answers as of its own cut-off as before.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use meridian_changes::timeline::raised;
use meridian_clock::Deadline;
use meridian_domain::v1::SourceChoice;
use meridian_pb::v1::Watermark;

use crate::config::{DataConfig, Reader};
use crate::read::{NotServed, Place};
use crate::row::{DataType, Observation};
use crate::service::ReadRequest;
use crate::store::When;

/// How long an answer is held for its next page.
pub const HELD_FOR: Duration = Duration::from_secs(30);

/// The most every held answer may take together, by what each holds in
/// memory ([`Placed::held_bytes`]). 64 MiB (ruling 957): a chain's
/// statistics, about 23,000 to 25,000 rows, hold 34 to 37 MiB counted so,
/// and were held under the 32 MiB before only because each was counted at
/// its encoded length.
pub const MOST_BYTES: usize = 64 * 1024 * 1024;

/// How many whole answers are built at once where the chart says nothing
/// (`lake.maxConcurrentAnswers`; ruling 958).
pub const ANSWERS_AT_ONCE: usize = 2;

/// The fewest and the most `lake.maxConcurrentAnswers` may be (ruling 958).
pub const ANSWERS_AT_ONCE_RANGE: std::ops::RangeInclusive<usize> = 1..=8;

/// The chart's `lake.maxConcurrentAnswers`, as the lake's process reads it
/// from its environment: [`ANSWERS_AT_ONCE`] where it is not set, refused
/// outside [`ANSWERS_AT_ONCE_RANGE`] rather than read as something else.
pub fn answers_at_once(value: Option<&str>) -> Result<usize, String> {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(ANSWERS_AT_ONCE);
    };
    value
        .parse::<usize>()
        .ok()
        .filter(|n| ANSWERS_AT_ONCE_RANGE.contains(n))
        .ok_or_else(|| {
            format!(
                "lake.maxConcurrentAnswers is {value:?}; a whole number from {} to {}",
                ANSWERS_AT_ONCE_RANGE.start(),
                ANSWERS_AT_ONCE_RANGE.end()
            )
        })
}

/// Rows held whole: how a row held is counted ([`Whole::held_bytes`],
/// [`row_bytes`]), measured against the allocator (tests/postgres.rs).
#[derive(Debug, Clone, Default)]
pub struct Whole {
    pub rows: Vec<Observation>,
    pub not_served: Vec<NotServed>,
}

/// A read's answer held for its next pages: each row by its [`Place`] --
/// past [`crate::read::HELD_INLINE_MOST`] a few dozen bytes a row, never the
/// rows -- so each page reads its own rows alone (found on dev 2026-11-09: a
/// chain's statistics over its dates, 49,412 rows, too large to hold whole,
/// answered again whole at each of its hundred pages, and two readers at
/// once took the lake past its 1 GiB).
#[derive(Debug, Clone, Default)]
pub struct Placed {
    pub rows: Vec<Place>,
    pub not_served: Vec<NotServed>,
    /// The sources it was chosen from, for its later pages' cursors.
    pub choice: Option<i64>,
    /// Where each dataset it may be of stood before its rows were chosen.
    pub marks: Marks,
    /// Whether a row of it was served and is not kept: no page made again
    /// has that row, so the answer is held for its later pages.
    pub unkept: bool,
}

/// The heads an answer is marked at, read before its rows are chosen: a row
/// written meanwhile is past the mark, and a catch-up from it is given that
/// row, never misses it (M2 section 5 rule 3; DL 2026-12-25 03:56, 2).
// INTERIM(v32): a read whose caller names no time is cut off at its member's clock and its rows are stamped by their writer's, so where the writer's is ahead by more than the time from a row's stamp to the cut-off, a row the mark counts is left out and no catch-up from that mark gives it: at a reader, with a read replica or none, at a writer for rows another member stamped, and at one whose clock was set back; ended by a PR of its own after rows PR 1c, whose cursors carry the mark: such a read is then cut off by it, by sequence, and not by the clock
#[derive(Debug, Clone, Default)]
pub struct Marks {
    pub heads: BTreeMap<String, u64>,
    /// The datasets asked.
    of: BTreeSet<String>,
    /// Those of them whose heads were not read, and why: an answer of one is
    /// refused by it, and no other.
    unread: BTreeMap<String, String>,
    /// The raises on a new database timeline counted before they were read.
    /// One come since may be of a failover that lost what they count: a row
    /// recorded after it is at or below them, and no catch-up gives it.
    raised: u64,
}

/// The datasets a read's answer may name, which its mark is of: those it
/// chooses from, those it names that the lake knows, and those it catches up
/// on.
pub fn marked(
    config: &DataConfig,
    reader: &Reader,
    data_type: DataType,
    sources: &SourceChoice,
    when: &When,
) -> Vec<String> {
    let mut of = if sources.named_datasets.is_empty() {
        config.readable(reader, data_type)
    } else {
        let known = |dataset: &&String| config.datasets.contains_key(*dataset);
        sources
            .named_datasets
            .iter()
            .filter(known)
            .cloned()
            .collect()
    };
    if let When::After(watermark) = when {
        let named = crate::range::datasets_of(watermark.keys());
        of.extend(
            named
                .into_iter()
                .filter(|dataset| config.datasets.contains_key(dataset)),
        );
    }
    of.sort_unstable();
    of.dedup();
    of
}

/// An answer's rows are chosen, of `datasets`: a test records one more here.
pub fn chosen<'a>(datasets: impl IntoIterator<Item = &'a str>) -> Result<(), String> {
    if cfg!(debug_assertions) {
        for dataset in datasets {
            meridian_changes::moves::points::reached("lake.read.chosen", dataset)?;
        }
    }
    Ok(())
}

/// Whether a read is of the record's past, its cut-off not yet fixed: a
/// first page, no row of it a reader's hot layer's to answer
/// ([`crate::hot::answers_latest`]). A later page's cut-off is its first's;
/// and which rows a window keeps is asked of the latest listing.
pub fn of_the_past(request: &ReadRequest, when: &When) -> bool {
    let latest = matches!(when, When::Latest { at_ns: 0 })
        && request.published_as_of_ns == 0
        && request.dates.is_none()
        && request.subjects.iter().all(|subject| subject.role == 0);
    let named = request.as_of_ns != 0;
    request.cursor.is_empty() && (named || !(latest || request.window.is_set()))
}

/// Refused, to be asked again, where a store of the lake's counted a raise
/// past `counted`, those before a read's heads were read: its rows may be of
/// a record that lost what the heads count.
pub fn stand(counted: u64) -> Result<(), String> {
    if counted == raised() {
        return Ok(());
    }
    Err(meridian_bus::refusal_status_retrying(
        meridian_bus::RefusalStatus::Unavailable,
        1,
        "a database of the lake's was found failed over as this was read: ask again",
    ))
}

impl Marks {
    /// The heads of `of`, for a read `of_the_past` or of the latest: asked
    /// before its cut-off is fixed, and never raised after.
    pub fn before(store: &dyn crate::store::Store, of: Vec<String>, of_the_past: bool) -> Marks {
        let raised = raised();
        crate::reader::marking(of_the_past);
        let (heads, unread) = store.heads_apart(&of);
        let of = of.into_iter().collect();
        Marks {
            heads,
            of,
            unread,
            raised,
        }
    }

    /// Those a cursor carries, of a read of `of`. One of them it says nothing
    /// of is marked at 0, from where a catch-up is given every row.
    pub fn carried(heads: BTreeMap<String, u64>, of: Vec<String>) -> Marks {
        Marks {
            heads,
            of: of.into_iter().collect(),
            unread: BTreeMap::new(),
            raised: raised(),
        }
    }

    /// The heads, once each of `datasets` was read, asked after the answer's
    /// rows too: refused where they stand no more ([`stand`]).
    // A stated limit: while the control database does not answer, a list of
    // outcomes, of expirations or of an instance's latest trades is refused to
    // a reader of a dataset declared and never written, which the ownership
    // record's map lacks. Its place is not known, and a reply says that as 0.
    pub fn of<'a>(
        &self,
        datasets: impl IntoIterator<Item = &'a String>,
    ) -> Result<&BTreeMap<String, u64>, String> {
        stand(self.raised)?;
        for dataset in datasets {
            if let Some(failed) = self.unread.get(dataset) {
                return Err(failed.clone());
            }
            if !self.of.contains(dataset) {
                return Err(format!(
                    "{dataset}'s place was not read before its rows were: ask again"
                ));
            }
        }
        Ok(&self.heads)
    }

    /// What they hold in memory, about.
    fn held_bytes(&self) -> usize {
        let named = self
            .heads
            .keys()
            .chain(&self.of)
            .chain(self.unread.values());
        named.map(|name| name.len() + 48).sum()
    }
}

/// `mark` held to `next` as well, the mark of another part of one answer:
/// each partition at the lower of the two, and at the one that says it.
pub fn held_to(mark: &mut Watermark, next: Watermark) {
    for at in next.partitions {
        let held = mark.partitions.iter_mut();
        match held.into_iter().find(|held| held.partition == at.partition) {
            Some(held) => held.sequence = held.sequence.min(at.sequence),
            None => mark.partitions.push(at),
        }
    }
}

impl Placed {
    /// What it holds in memory: each row's place, a row held as
    /// [`Whole::held_bytes`] counts a row, and each dataset's name once.
    pub fn held_bytes(&self) -> usize {
        let mut names: Vec<u32> = Vec::new();
        let mut bytes = self.marks.held_bytes()
            + self.rows.capacity() * std::mem::size_of::<Place>()
            + self.not_served.capacity() * std::mem::size_of::<NotServed>();
        for place in &self.rows {
            match place {
                Place::Kept(name, _, _) => {
                    if !names.contains(name) {
                        names.push(*name);
                        bytes += crate::read::dataset_named(*name).len() + 16;
                    }
                }
                Place::Held(row) => bytes += row_bytes(row),
            }
        }
        bytes
    }
}

impl Whole {
    /// What the answer holds in memory: every row's place in the vector,
    /// at its capacity, and what each row holds beyond it. A row's own
    /// strings and lists are counted at what the allocator gives them, not
    /// at their encoded length: each is an allocation of its own, rounded
    /// up and carrying the allocator's header (measured against a counting
    /// allocator in tests/postgres.rs, `a_held_answer_is_counted_at_what_it_holds`).
    pub fn held_bytes(&self) -> usize {
        self.rows.capacity() * std::mem::size_of::<Observation>()
            + self
                .rows
                .iter()
                .map(|row| row.encoded_len() * heap_per_encoded_byte(row) + row.boxed_bytes())
                .sum::<usize>()
            + self.not_served.capacity() * std::mem::size_of::<NotServed>()
    }
}

/// What one row costs held whole, as [`Whole::held_bytes`] counts each.
pub fn row_bytes(row: &Observation) -> usize {
    std::mem::size_of::<Observation>()
        + row.encoded_len() * heap_per_encoded_byte(row)
        + row.boxed_bytes()
}

/// A row's heap per byte of its encoding, at least (see
/// [`Whole::held_bytes`]). Measured on a chain read back from Postgres
/// (2026-10-31): a quote 544 bytes of heap to 299 encoded, a statistic 512
/// to 262 -- short strings, each its own allocation of 32 bytes or more --
/// and a listed series 3,184 to 486, its template's fields a list of
/// messages each far larger in memory than encoded. A row of a kind that
/// holds lists of messages is counted as the series is.
fn heap_per_encoded_byte(row: &Observation) -> usize {
    match row {
        Observation::Series(_)
        | Observation::Derived(_)
        | Observation::Scenario(_)
        | Observation::ReportedFact(_)
        | Observation::Rate(_) => 7,
        _ => 3,
    }
}

/// Whole answers built at once, at most so many (rulings 957, 958).
///
/// A read past the most waits for a place, in its caller's turn among the
/// callers waiting, as at the component's gate (the resilience spec's
/// section 10a, fair shares): one caller's reads wait behind each other,
/// and every other caller's next read is built after at most one of its.
/// A read answered for an admitted request waits no longer than that
/// request's own wait ([`Building::enter_by`]): then it is refused for load
/// with a retry-after, where it waited with no end before.
pub struct Building {
    most: AtomicUsize,
    now: Mutex<Line>,
    freed: Condvar,
    /// How long one took to build, smoothed, in nanoseconds: what a
    /// retry-after is estimated from.
    built_ns: AtomicU64,
}

/// Those being built and those waiting for a place.
#[derive(Default)]
struct Line {
    building: usize,
    /// The most there have been built at once.
    peak: usize,
    /// The next read's number in the line.
    next: u64,
    /// Callers with a read waiting, in the order their turn comes.
    turn: VecDeque<String>,
    by_caller: HashMap<String, VecDeque<u64>>,
}

impl Line {
    fn join(&mut self, caller: &str) -> u64 {
        let number = self.next;
        self.next += 1;
        if !self.by_caller.contains_key(caller) {
            self.turn.push_back(caller.to_string());
        }
        self.by_caller
            .entry(caller.to_string())
            .or_default()
            .push_back(number);
        number
    }

    /// Whose turn it is: the first read of the first caller waiting.
    fn first(&self) -> Option<u64> {
        let caller = self.turn.front()?;
        self.by_caller.get(caller)?.front().copied()
    }

    /// The first takes its place: its caller goes to the back of the turn
    /// while it has more waiting.
    fn take_first(&mut self) {
        let Some(caller) = self.turn.pop_front() else {
            return;
        };
        let more = self.by_caller.get_mut(&caller).is_some_and(|waiting| {
            waiting.pop_front();
            !waiting.is_empty()
        });
        if more {
            self.turn.push_back(caller);
        } else {
            self.by_caller.remove(&caller);
        }
    }

    /// A read that gave up leaves the line, its caller's turn kept for the
    /// rest of its reads.
    fn leave(&mut self, caller: &str, number: u64) {
        let Some(waiting) = self.by_caller.get_mut(caller) else {
            return;
        };
        waiting.retain(|other| *other != number);
        if waiting.is_empty() {
            self.by_caller.remove(caller);
            self.turn.retain(|other| other != caller);
        }
    }

    fn waiting(&self) -> usize {
        self.by_caller.values().map(VecDeque::len).sum()
    }
}

/// One whole answer being built; the next waiting may start once it drops.
pub struct Permit<'a> {
    of: &'a Building,
    began: Instant,
}

impl Building {
    pub fn new(most: usize) -> Self {
        Building {
            most: AtomicUsize::new(most.max(1)),
            now: Mutex::new(Line::default()),
            freed: Condvar::new(),
            built_ns: AtomicU64::new(50_000_000),
        }
    }

    /// How many may be built at once from now.
    pub fn build_at_most(&self, most: usize) {
        self.most.store(most.max(1), Ordering::SeqCst);
        let _now = self.now.lock().expect("building poisoned");
        self.freed.notify_all();
    }

    pub fn most(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }

    /// Wait for a place, however long, then hold it until the permit drops:
    /// the lake's own work, which answers no request.
    pub fn enter(&self) -> Permit<'_> {
        match self.wait("", None) {
            Ok(permit) => permit,
            Err(_) => unreachable!("a wait with no end is never refused"),
        }
    }

    /// `caller`'s place, in its turn among the callers waiting, by `until`
    /// at the latest, held until the permit drops; refused for load with a
    /// retry-after where none comes by then, the read leaving the line.
    pub fn enter_by(
        &self,
        caller: &str,
        until: Deadline,
    ) -> Result<Permit<'_>, meridian_budget::Overloaded> {
        self.wait(caller, Some(until))
    }

    fn wait(
        &self,
        caller: &str,
        until: Option<Deadline>,
    ) -> Result<Permit<'_>, meridian_budget::Overloaded> {
        let mut now = self.now.lock().expect("building poisoned");
        let number = now.join(caller);
        loop {
            if now.building < self.most() && now.first() == Some(number) {
                now.take_first();
                now.building += 1;
                now.peak = now.peak.max(now.building);
                // Another place may be free, for the next in turn.
                self.freed.notify_all();
                return Ok(Permit {
                    of: self,
                    began: Instant::now(),
                });
            }
            now = match until {
                None => self.freed.wait(now).expect("building poisoned"),
                Some(until) => {
                    let left = until.left();
                    if left.is_zero() {
                        now.leave(caller, number);
                        let waiting = now.waiting();
                        let most = self.most();
                        // Whose turn it is may have changed.
                        self.freed.notify_all();
                        let built = self.built_ns.load(Ordering::Relaxed) as f64 / 1e9;
                        let seconds = ((waiting + 1) as f64 * built / most as f64).ceil() as u32;
                        return Err(meridian_budget::Overloaded {
                            retry_after_seconds: seconds
                                .clamp(1, meridian_budget::MOST_RETRY_AFTER_SECONDS),
                            words: format!(
                                "overloaded: {caller} waited its while and no place came to \
                                 build its answer, {waiting} waiting for the {most} built at once"
                            ),
                        });
                    }
                    self.freed
                        .wait_timeout(now, left)
                        .expect("building poisoned")
                        .0
                }
            };
        }
    }

    /// Run `then` only while nothing is being built, none starting until it
    /// returns; None, without running it, while anything is.
    pub fn when_idle<R>(&self, then: impl FnOnce() -> R) -> Option<R> {
        let now = self.now.lock().expect("building poisoned");
        let ran = (now.building == 0).then(then);
        drop(now);
        ran
    }

    /// The most that have been built at once.
    pub fn peak(&self) -> usize {
        self.now.lock().expect("building poisoned").peak
    }
}

impl Default for Building {
    fn default() -> Self {
        Building::new(ANSWERS_AT_ONCE)
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let took = self.began.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let before = self.of.built_ns.load(Ordering::Relaxed);
        self.of
            .built_ns
            .store(before - before / 8 + took / 8, Ordering::Relaxed);
        let mut now = self.of.now.lock().expect("building poisoned");
        now.building -= 1;
        drop(now);
        // Every one waiting looks again: only the first in turn takes it.
        self.of.freed.notify_all();
    }
}

struct Entry {
    key: String,
    whole: Arc<Placed>,
    bytes: usize,
    held_at: Instant,
}

/// The answers held, oldest first, within [`MOST_BYTES`].
pub struct Held {
    entries: VecDeque<Entry>,
    bytes: usize,
    most: usize,
}

impl Default for Held {
    fn default() -> Self {
        Held::within(MOST_BYTES)
    }
}

impl Held {
    /// Answers held within so many bytes in all.
    pub fn within(most: usize) -> Self {
        Held {
            entries: VecDeque::new(),
            bytes: 0,
            most,
        }
    }

    fn expire(&mut self, now: Instant) {
        while let Some(oldest) = self.entries.front() {
            if now.duration_since(oldest.held_at) < HELD_FOR {
                break;
            }
            let gone = self.entries.pop_front().expect("looked at");
            self.bytes -= gone.bytes;
        }
    }

    /// Hold a read's answer for its next pages; an answer past the budget
    /// alone is not held. The oldest make room.
    pub fn hold(&mut self, key: String, whole: Arc<Placed>, now: Instant) {
        self.expire(now);
        let bytes = whole.held_bytes();
        if bytes > self.most {
            return;
        }
        self.forget(&key);
        while self.bytes + bytes > self.most {
            let Some(gone) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= gone.bytes;
        }
        self.bytes += bytes;
        self.entries.push_back(Entry {
            key,
            whole,
            bytes,
            held_at: now,
        });
    }

    /// The answer held for this read, if it is and its marks stand: one
    /// they don't is made again, at or past them, as one not held.
    pub fn find(&mut self, key: &str, now: Instant) -> Option<Arc<Placed>> {
        self.expire(now);
        self.entries
            .iter()
            .find(|entry| entry.key == key && stand(entry.whole.marks.raised).is_ok())
            .map(|entry| Arc::clone(&entry.whole))
    }

    /// Its last page read: no longer held.
    pub fn forget(&mut self, key: &str) {
        if let Some(at) = self.entries.iter().position(|entry| entry.key == key) {
            let gone = self.entries.remove(at).expect("found");
            self.bytes -= gone.bytes;
        }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_of_two_answers_is_the_lower_of_each_partition() {
        let mark = |at: &[(&str, u64)]| Watermark {
            partitions: at
                .iter()
                .map(|(partition, sequence)| meridian_pb::v1::PartitionSequence {
                    partition: partition.to_string(),
                    sequence: *sequence,
                    epoch: 0,
                    generation: 0,
                })
                .collect(),
        };
        let mut both = mark(&[("a", 5), ("b", 3)]);
        held_to(&mut both, mark(&[("b", 4), ("a", 2), ("c", 9)]));
        assert_eq!(both, mark(&[("a", 2), ("b", 3), ("c", 9)]));
    }
    use meridian_domain::v1::{ObservationMeta, Quote};

    fn whole(rows: usize) -> Whole {
        Whole {
            rows: (0..rows)
                .map(|i| {
                    Observation::Quote(Box::new(Quote {
                        meta: Some(ObservationMeta {
                            row_key: format!("q{i}"),
                            sequence: i as u64 + 1,
                            source: Some(meridian_domain::v1::Source {
                                dataset: "tradier:options".into(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }))
                })
                .collect(),
            not_served: Vec::new(),
        }
    }

    /// An answer of `rows` rows the lake keeps, held by their places.
    fn placed(rows: usize) -> Arc<Placed> {
        let dataset: Arc<str> = Arc::from("tradier:options");
        Arc::new(Placed {
            choice: None,
            marks: Marks::default(),
            unkept: false,
            rows: (0..rows)
                .map(|i| Place::Kept(crate::read::dataset_id(&dataset), 0, i as u64 + 1))
                .collect(),
            not_served: Vec::new(),
        })
    }

    /// The same rows held as they are.
    fn held(whole: &Whole) -> Placed {
        Placed {
            choice: None,
            marks: Marks::default(),
            unkept: false,
            rows: whole
                .rows
                .iter()
                .map(|row| Place::Held(Box::new(row.clone())))
                .collect(),
            not_served: Vec::new(),
        }
    }

    #[test]
    fn an_answer_is_held_until_its_last_page_or_its_time() {
        let mut held = Held::default();
        let t0 = Instant::now();
        held.hold("a".into(), placed(3), t0);
        assert_eq!(held.find("a", t0).unwrap().rows.len(), 3);
        assert!(held.find("b", t0).is_none());
        held.forget("a");
        assert!(held.find("a", t0).is_none());
        assert_eq!(held.bytes(), 0);
        held.hold("a".into(), placed(3), t0);
        assert!(held.find("a", t0 + HELD_FOR).is_none(), "expired");
        assert_eq!(held.bytes(), 0);
        assert!(held.is_empty());
    }

    #[test]
    fn the_oldest_make_room_and_none_passes_the_budget() {
        let mut held = Held::default();
        let t0 = Instant::now();
        // About a third of the budget each.
        let per = MOST_BYTES / 3 / std::mem::size_of::<Place>();
        for key in ["a", "b", "c", "d"] {
            held.hold(key.into(), placed(per), t0);
            assert!(held.bytes() <= MOST_BYTES);
        }
        assert!(held.find("a", t0).is_none(), "the oldest made room");
        assert!(held.find("d", t0).is_some());
        held.hold("huge".into(), placed(per * 4), t0);
        assert!(held.find("huge", t0).is_none(), "past the budget alone");
    }

    /// Ruling 957: a held answer is counted at its vector's capacity, not
    /// only at the rows in it, and at more than its rows' encoded length.
    #[test]
    fn a_held_answer_counts_its_capacity_and_its_rows_heap() {
        let mut rows = whole(10).rows;
        let encoded: usize = rows.iter().map(Observation::encoded_len).sum();
        rows.reserve_exact(90);
        let roomy = Whole {
            rows,
            not_served: Vec::new(),
        };
        assert!(roomy.rows.capacity() >= 100);
        assert!(
            roomy.held_bytes()
                >= roomy.rows.capacity() * std::mem::size_of::<Observation>() + encoded
        );
        // Held by place, a few bytes a row; held as they are, each counted
        // as the whole counts it.
        let kept = placed(10);
        let whole = Arc::new(held(&roomy));
        assert!(kept.held_bytes() < 10 * 64, "{}", kept.held_bytes());
        assert!(whole.held_bytes() >= 10 * std::mem::size_of::<Observation>() + encoded);
        let mut holding = Held::default();
        holding.hold("kept".into(), Arc::clone(&kept), Instant::now());
        holding.hold("whole".into(), Arc::clone(&whole), Instant::now());
        assert_eq!(holding.bytes(), kept.held_bytes() + whole.held_bytes());
    }

    /// Found on dev 2026-11-09: an answer too large to hold whole -- a
    /// chain's statistics over its dates, 49,412 rows -- is held by its
    /// rows' places within the budget, about 24 bytes a row.
    #[test]
    fn a_large_answer_is_held_by_its_places() {
        assert!(whole(50_000).held_bytes() > MOST_BYTES / 2);
        let chain = placed(50_000);
        assert!(chain.held_bytes() <= 50_000 * 32, "{}", chain.held_bytes());
        let mut held = Held::default();
        held.hold("chain".into(), chain, Instant::now());
        assert!(held.find("chain", Instant::now()).is_some());
    }

    /// Rulings 957, 958: lake.maxConcurrentAnswers, 2 where it is not set,
    /// from 1 to 8, and anything else refused rather than read as something.
    #[test]
    fn the_answers_at_once_are_2_unless_the_chart_says_1_to_8() {
        assert_eq!(answers_at_once(None), Ok(2));
        assert_eq!(answers_at_once(Some("")), Ok(2));
        assert_eq!(answers_at_once(Some("1")), Ok(1));
        assert_eq!(answers_at_once(Some(" 8 ")), Ok(8));
        for refused in ["0", "9", "-1", "two", "2.5"] {
            let said = answers_at_once(Some(refused)).unwrap_err();
            assert!(said.contains("lake.maxConcurrentAnswers"), "{said}");
            assert!(said.contains("1 to 8"), "{said}");
        }
    }

    /// Ruling 957 (a): however many ask at once, no more than the most are
    /// built at once, and every one is built.
    #[test]
    fn no_more_than_the_most_are_built_at_once() {
        for most in [1, 2, 3] {
            let building = Arc::new(Building::new(most));
            let at_once = Arc::new(AtomicUsize::new(0));
            let highest = Arc::new(AtomicUsize::new(0));
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let (building, at_once, highest) = (
                        Arc::clone(&building),
                        Arc::clone(&at_once),
                        Arc::clone(&highest),
                    );
                    std::thread::spawn(move || {
                        let _permit = building.enter();
                        let now = at_once.fetch_add(1, Ordering::SeqCst) + 1;
                        highest.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(20));
                        at_once.fetch_sub(1, Ordering::SeqCst);
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
            assert!(highest.load(Ordering::SeqCst) <= most, "at most {most}");
            assert!((1..=most).contains(&building.peak()));
        }
    }

    /// Section 10a, fair shares: a caller's read is built in its turn among
    /// the callers waiting, so a flood's reads wait behind each other and
    /// another caller's read behind at most one of them.
    #[test]
    fn a_read_is_built_in_its_callers_turn_among_the_callers_waiting() {
        let building = Arc::new(Building::new(1));
        let taken = building.enter();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut threads = Vec::new();
        for (n, caller) in ["flood", "flood", "flood", "flood", "other"]
            .into_iter()
            .enumerate()
        {
            let (waits, order) = (Arc::clone(&building), Arc::clone(&order));
            let until = Deadline::after(Duration::from_secs(10));
            threads.push(std::thread::spawn(move || {
                let _permit = waits.enter_by(caller, until).expect("its place comes");
                order.lock().unwrap().push(caller);
            }));
            // Each in the line before the next joins it.
            while building.now.lock().unwrap().waiting() <= n {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(taken);
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(
            *order.lock().unwrap(),
            ["flood", "other", "flood", "flood", "flood"]
        );
    }

    /// Section 10a, overload answered: a read whose place does not come by
    /// the end of its wait is refused with a retry-after and leaves the
    /// line, so the next in turn takes the place when it frees.
    #[test]
    fn a_read_whose_place_does_not_come_by_its_waits_end_is_refused_and_leaves_the_line() {
        let building = Arc::new(Building::new(1));
        let taken = building.enter();
        let began = Instant::now();
        let refused = building
            .enter_by("flood", Deadline::at(began + Duration::from_millis(60)))
            .err()
            .expect("no place came");
        assert!(began.elapsed() >= Duration::from_millis(60));
        assert!(refused.retry_after_seconds >= 1);
        assert!(refused.words.starts_with("overloaded: flood"), "{refused}");
        assert_eq!(building.now.lock().unwrap().waiting(), 0, "it left");
        drop(taken);
        let _next = building
            .enter_by("other", Deadline::after(Duration::from_millis(60)))
            .expect("the place is free");
        assert_eq!(building.peak(), 1);
    }

    /// Ruling 957 (b): what runs when idle runs only while nothing is being
    /// built, and nothing starts building until it is done.
    #[test]
    fn what_runs_when_idle_runs_only_while_nothing_is_built() {
        let building = Arc::new(Building::new(2));
        let permit = building.enter();
        assert_eq!(building.when_idle(|| ()), None, "one being built");
        drop(permit);
        let started = Arc::new(AtomicUsize::new(0));
        let ran = building.when_idle(|| {
            let (building, starting) = (Arc::clone(&building), Arc::clone(&started));
            let waiting = std::thread::spawn(move || {
                let _permit = building.enter();
                starting.store(1, Ordering::SeqCst);
            });
            std::thread::sleep(Duration::from_millis(50));
            let before = started.load(Ordering::SeqCst);
            (before, waiting)
        });
        let (before, waiting) = ran.expect("nothing was being built");
        assert_eq!(before, 0, "no build started while it ran");
        waiting.join().unwrap();
        assert_eq!(started.load(Ordering::SeqCst), 1, "and started after");
    }
}
