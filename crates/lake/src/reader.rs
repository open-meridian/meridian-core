//! A reader member's store (contract v30, step 3c stage B;
//! spec/a-deployment-scales-out-and-fails-over-by-configuration sections 1
//! and 5; the product owner's rulings of 2026-11-10).
//!
//! - **Latest reads** from the hot layer, which the member keeps current by
//!   following the writer's change log ([`HotStore::follow`]); a key not held
//!   is loaded from the primary, so nothing held is older than what it has
//!   applied. A read the lake cut off at its own now, as it cuts every read
//!   its caller did not ([`cut_off_its_own`]), is a latest read: only a
//!   caller's `as_of_ns` is the record's past.
//! - **The record's past** -- a read as of a time, a range, past dates,
//!   versions -- from the read replica (`<store>.database.readExistingSecret`)
//!   where one is set and has reached the read's `read_after`; from the
//!   primary otherwise.
//! - **Past its wait**, a read still behind its `read_after` is answered from
//!   the store's primary database, every part of it
//!   ([`meridian_bus::read_after::answering_from_primary`]).
//! - **Its reply's watermark** is the position it was answered at (section 5,
//!   approved 2026-11-10): the member's own applied position for an answer
//!   from its hot layer, or for a key that did not hold, never the primary's
//!   heads; the primary's for an answer from the primary, past its wait or
//!   the record's past with no read replica reached, asked before the read's
//!   cut-off and never raised after it, so a session's next read is never
//!   answered behind it and a catch-up from it misses no row; and never past
//!   what a read replica that answered part of it had reached.
//! - **Nothing written**: every write is refused, the writer's alone.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use meridian_bus::read_after::{
    answered_by_primary, answering_after, answering_from_primary, behind, primary_answered_part,
};
use meridian_changes::assignment::Assigned;
use meridian_changes::not_begun::NotBegun;
use meridian_changes::{ReadChangesReply, ReadError};
use meridian_domain::v1::{EntitlementsChangedEvent, SourcePriority};

use crate::hot::{answers_latest, HotStore};
use crate::row::{DataType, Observation};
use crate::store::{
    Assessment, ClosedDayAmendment, Listed, Query, Recorded, Removal, Result, Served, Stale, Store,
    StoreError, WantChange,
};

/// A reader member's applied position: each partition's head as far as it
/// has applied the writer's change log.
pub type Applied = Arc<dyn Fn() -> BTreeMap<String, u64> + Send + Sync>;

thread_local! {
    /// Whether the read this thread is about to mark is of the record's past
    /// ([`marking`]).
    static OF_THE_PAST: Cell<bool> = const { Cell::new(false) };
    /// The read replica's heads where it answered part of the read this
    /// thread answers, as it was first looked at for it: the read's
    /// watermark is held to them.
    static REPLICA_ANSWERED: RefCell<Option<BTreeMap<String, u64>>> = const { RefCell::new(None) };

    /// The cut-off the lake set itself for the read this thread answers --
    /// its own now, where the caller named no `as_of_ns` -- which makes it a
    /// latest read, not the record's past.
    static OWN_CUT_OFF: Cell<Option<i64>> = const { Cell::new(None) };
}

/// A read begins on this thread: no replica or primary has answered any of
/// it yet, and the lake has cut it off nowhere.
pub fn begin() {
    REPLICA_ANSWERED.with(|held| held.borrow_mut().take());
    let _ = crate::postgres::snapshot_heads();
    marking(false);
    OWN_CUT_OFF.with(|held| held.set(None));
    crate::hot::noted::begin();
    meridian_bus::read_after::begin_read();
}

/// The heads asked next on this thread ([`Store::heads_apart`]) mark a read
/// `of_the_past`: one no hot layer answers any row of, its cut-off not fixed.
pub fn marking(of_the_past: bool) {
    OF_THE_PAST.with(|held| held.set(of_the_past));
}

/// Whether the heads asked now mark a read of the record's past, taken.
pub(crate) fn marks_the_past() -> bool {
    OF_THE_PAST.with(Cell::take)
}

/// The lake cut the read this thread answers off at `as_of_ns`, its own now,
/// its caller having named no `as_of_ns`: a latest read, which the hot layer
/// answers (contract v30, stage B; spec section 5, "latest and by-ID reads
/// from its hot layer"). Never a later page's, whose cut-off is its first's
/// and so is past.
pub fn cut_off_its_own(as_of_ns: i64) {
    OWN_CUT_OFF.with(|held| held.set(Some(as_of_ns)));
}

/// What this thread reads next was cut off by its first page: the record's
/// past, though its caller, one query of several pages, named no time.
pub fn cut_off_before() {
    OWN_CUT_OFF.with(|held| held.set(None));
}

/// Whether a read cut off at `as_of_ns` reads the latest: no cut-off, or the
/// lake's own; a caller's is the record's past.
pub(crate) fn latest_cut(as_of_ns: i64) -> bool {
    as_of_ns == 0 || OWN_CUT_OFF.with(Cell::get) == Some(as_of_ns)
}

/// A reader member's store: its hot layer over the primary, the primary, the
/// read replica where one is set, and the position it has applied to.
pub struct ReaderStore {
    hot: Arc<HotStore>,
    primary: Arc<dyn Store>,
    replica: Option<Arc<dyn Store>>,
    applied: Applied,
    not_begun: OnceLock<Arc<NotBegun>>,
}

impl ReaderStore {
    /// `hot` is the hot layer over `primary`; `replica`, the read replica;
    /// `applied`, the member's applied position.
    pub fn new(
        hot: Arc<HotStore>,
        primary: Arc<dyn Store>,
        replica: Option<Arc<dyn Store>>,
        applied: Applied,
    ) -> Arc<Self> {
        hot.followed();
        Arc::new(Self {
            hot,
            primary,
            replica,
            applied,
            not_begun: OnceLock::new(),
        })
    }

    /// Say what `not_begun` holds is not begun, as it stands at each ask of a
    /// head: a reader's of several databases, handed once, before its first
    /// read, as each store it reads is
    /// ([`crate::PostgresStore::refuse_not_begun`]).
    pub fn refuse_not_begun(&self, not_begun: &Arc<NotBegun>) {
        let _ = self.not_begun.set(Arc::clone(not_begun));
    }

    /// Each of `datasets` this member has not begun, or a range of it, with
    /// why its head is not known here. Asked before what is applied: an item
    /// begun between the two has its position by then.
    fn not_begun(&self, datasets: &[String]) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let Some(left) = self.not_begun.get() else {
            return out;
        };
        for item in left.names() {
            let of = |dataset: &&String| crate::range::is_of(&item, dataset);
            for dataset in datasets.iter().filter(of) {
                if let Some(why) = left.refuses(&item) {
                    out.entry(dataset.clone()).or_insert(why);
                }
            }
        }
        out
    }

    /// Where a read of now is answered: the hot layer, or the primary past
    /// the read's wait.
    fn now(&self) -> &dyn Store {
        if answering_from_primary() {
            self.primary.as_ref()
        } else {
            self.hot.as_ref()
        }
    }

    /// A read of the record's past (`read` asked of a store): from the read
    /// replica, where set and at or past the read's `read_after`, its heads
    /// kept for the read's watermark; from the primary otherwise, which the
    /// read's watermark then says. One the replica refuses is the primary's
    /// too: behind a move or a takeover the ownership record names already,
    /// it answers nothing of the range until it has replayed it.
    fn past<T>(&self, read: impl FnMut(&dyn Store) -> Result<T>) -> Result<T> {
        self.past_unless(|| false, read)
    }

    /// [`Self::past`] handing each row on as it is read: refused as the
    /// replica refused it once a row is handed, none ever handed twice.
    fn past_each(
        &self,
        each: &mut dyn FnMut(Observation) -> Result<()>,
        mut read: impl FnMut(&dyn Store, &mut dyn FnMut(Observation) -> Result<()>) -> Result<()>,
    ) -> Result<()> {
        let handed = Cell::new(false);
        self.past_unless(
            || handed.get(),
            |store| {
                read(store, &mut |row| {
                    handed.set(true);
                    each(row)
                })
            },
        )
    }

    /// [`Self::past`], a read the replica refuses never made again once
    /// `spent`.
    fn past_unless<T>(
        &self,
        spent: impl Fn() -> bool,
        mut read: impl FnMut(&dyn Store) -> Result<T>,
    ) -> Result<T> {
        if let Some((replica, heads)) = self.replica_reached() {
            // Stamped from the snapshot it answers from (contract v30, stage
            // C): the heads read in the same repeatable-read transaction as
            // its rows ([`stamp`]).
            crate::postgres::stamp_from_snapshot();
            let answered = read(replica);
            let snapshot = crate::postgres::snapshot_heads();
            match answered {
                Err(failed) if !spent() => {
                    tracing::warn!(%failed, "the read replica refused a read; the primary answers")
                }
                answered => {
                    stamp(heads, snapshot);
                    return answered;
                }
            }
        }
        // Its reply's watermark isn't raised to the primary's here: the
        // read's cut-off is fixed, and a row recorded since is past it.
        primary_answered_part();
        read(self.primary.as_ref())
    }

    /// The read replica and its heads, where the record's past is read from
    /// it now: one is set, answers, and has reached the read's `read_after`.
    fn replica_reached(&self) -> Option<(&dyn Store, BTreeMap<String, u64>)> {
        let replica = self.replica.as_ref()?;
        if answering_from_primary() {
            return None;
        }
        match replica.heads() {
            Ok(heads) => reached(&heads).then_some((replica.as_ref(), heads)),
            Err(failed) => {
                tracing::warn!(%failed, "the read replica could not be read; the primary answers");
                None
            }
        }
    }

    /// The position the read this thread answers was answered at
    /// ([`Store::heads`] of a reader): the primary's by `primary`, or what
    /// this member has applied of each partition `asked`.
    fn answered_at(
        &self,
        primary: impl Fn(&dyn Store) -> Result<BTreeMap<String, u64>>,
        asked: impl Fn(&str) -> bool,
    ) -> Result<BTreeMap<String, u64>> {
        if answering_from_primary() {
            return primary(self.primary.as_ref());
        }
        let from_record = crate::hot::noted::peek().1 == "record";
        let mut at = if answered_by_primary() || from_record {
            primary(self.primary.as_ref())?
        } else {
            let mut applied = (self.applied)();
            applied.retain(|partition, _| asked(partition));
            applied
        };
        answered(&mut at);
        Ok(at)
    }
}

/// `heads`, read before the cut-off and the rows of the read this thread
/// answers: lowered to a read replica's where one answered part of it, and
/// never raised.
pub fn answered(heads: &mut BTreeMap<String, u64>) {
    REPLICA_ANSWERED.with(|held| {
        if let Some(replica) = held.borrow().as_ref() {
            for (partition, sequence) in heads.iter_mut() {
                *sequence = (*sequence).min(replica.get(partition).copied().unwrap_or(0));
            }
        }
    });
}

/// `read`, a part of the read this thread answers: where it gives nothing,
/// a read replica that answered it holds the read's mark to nothing.
pub(crate) fn noted_if_given<T, E>(
    read: impl FnOnce() -> std::result::Result<Option<T>, E>,
) -> std::result::Result<Option<T>, E> {
    let before = REPLICA_ANSWERED.with(|held| held.borrow().clone());
    let given = read();
    if matches!(given, Ok(None)) {
        REPLICA_ANSWERED.with(|held| *held.borrow_mut() = before);
    }
    given
}

/// Whether the replica, at `heads`, has reached the read's `read_after`:
/// always, for a read naming none.
fn reached(heads: &BTreeMap<String, u64>) -> bool {
    let Some(asked) = answering_after() else {
        return true;
    };
    let heads: HashMap<String, u64> = heads.iter().map(|(p, s)| (p.clone(), *s)).collect();
    behind(&asked, &heads).is_empty()
}

/// A record read answered by the read replica, its watermark stamped from
/// the snapshot it answered from (contract v30, stage C; the resilience
/// spec's section 5): the head rows read in the same repeatable-read
/// transaction as its rows, each partition it read held to them -- exact,
/// with no write position mapped, since the head row replicates with the
/// rows; every other, to the replica's `heads` as first looked at for the
/// read. A read made of several asked of the store is held to the lowest
/// snapshot any of them answered from: a row recorded between two of them
/// is not in the first's. The first look is of all the replica's heads, so a
/// partition it did not name appeared during the read, and is marked at
/// nothing: an earlier part may have read its dataset without it. Nothing
/// depends on Postgres 19's WAIT FOR LSN.
fn stamp(heads: BTreeMap<String, u64>, snapshot: Option<BTreeMap<String, u64>>) {
    let snapshot = snapshot.unwrap_or_default();
    REPLICA_ANSWERED.with(|held| {
        let mut held = held.borrow_mut();
        let first = held.is_none();
        let held = held.get_or_insert(heads);
        for (partition, head) in snapshot {
            if let Some(at) = held.get_mut(&partition) {
                *at = if first { head } else { head.min(*at) };
            }
        }
    });
}

fn written() -> StoreError {
    StoreError::Unavailable("a reader member writes nothing: the writer does".into())
}

impl Store for ReaderStore {
    /// A reader takes no write, and keeps no part of one.
    fn write_ahead_refused(&self, _: &str, _: u32, _: u64) -> Result<Option<String>> {
        Ok(None)
    }

    /// A reader takes no write, so it holds no view of who writes a range.
    fn read_owners_again(&self) -> Result<()> {
        Ok(())
    }

    /// A reader brings no stream to its bounds, and knows of no point.
    fn least_point(&self, _: &str) -> Result<crate::store::LeastPoint> {
        Err(written())
    }

    /// A reader writes no range, whatever a write was addressed.
    fn answers_as_routed(&self, _: &str, _: Option<u32>) -> Result<()> {
        Err(written())
    }

    fn row_of_owner(&self, item: &str) -> Result<Option<Assigned>> {
        self.primary.row_of_owner(item)
    }

    fn says_owner(&self, _: &[String]) {}

    fn record(&self, _: &str, _: Vec<Observation>, _: i64) -> Result<Recorded> {
        Err(written())
    }

    fn record_parts(
        &self,
        _: &str,
        parts: Vec<Vec<Observation>>,
        _: &[Option<crate::store::ShardStamp>],
        _: i64,
    ) -> Vec<Result<Recorded>> {
        parts.iter().map(|_| Err(written())).collect()
    }

    fn serve_unkept(
        &self,
        _: &str,
        _: Vec<Observation>,
        _: &[String],
        _: Option<&crate::store::ShardStamp>,
        _: i64,
    ) -> Result<Recorded> {
        Err(written())
    }

    fn read(&self, query: &Query) -> Result<Vec<Observation>> {
        if answers_latest(query) {
            self.now().read(query)
        } else {
            self.past(|store| store.read(query))
        }
    }

    fn read_each(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        if answers_latest(query) {
            self.now().read_each(query, each)
        } else {
            self.past_each(each, |store, each| store.read_each(query, each))
        }
    }

    fn rows_at(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        if latest_cut(as_of_ns) {
            self.now().rows_at(data_type, places, as_of_ns)
        } else {
            self.past(|store| store.rows_at(data_type, places, as_of_ns))
        }
    }

    fn listing(
        &self,
        datasets: &[String],
        subjects: &[String],
        as_of_ns: i64,
    ) -> Result<Vec<Listed>> {
        if as_of_ns == 0 {
            self.now().listing(datasets, subjects, as_of_ns)
        } else {
            self.past(|store| store.listing(datasets, subjects, as_of_ns))
        }
    }

    /// The position a read is answered at or past, asked before its rows,
    /// which its reply's watermark says ([`answered`] after them): the
    /// primary's past the read's wait; otherwise what this member has
    /// applied, which its hot layer and the primary are both at or past.
    /// Asked after some of the rows, the primary's where it answered any of
    /// them, and lowered to a read replica's where one did.
    fn heads(&self) -> Result<BTreeMap<String, u64>> {
        self.answered_at(|store| store.heads(), |_| true)
    }

    /// Refused where one is not begun, by name: with no head, it would read
    /// as one never written (M2 section 5 rule 8).
    fn heads_of(&self, datasets: &[String]) -> Result<BTreeMap<String, u64>> {
        if let Some((_, why)) = self.not_begun(datasets).pop_first() {
            return Err(StoreError::Unavailable(why));
        }
        self.answered_at(
            |store| store.heads_of(datasets),
            |partition| crate::range::is_of_any(partition, datasets),
        )
    }

    /// What this member has applied; and for a read of the record's past no
    /// replica will answer, the primary's, so a session's next read is not
    /// answered behind it. Asked before the read's cut-off: what is recorded
    /// after them is past the mark, and what they count is not cut off. One
    /// not begun, or whose head the primary could not read, is said unread.
    fn heads_apart(
        &self,
        datasets: &[String],
    ) -> (BTreeMap<String, u64>, BTreeMap<String, String>) {
        let of_the_past = marks_the_past();
        if answering_from_primary() {
            return self.primary.heads_apart(datasets);
        }
        let not_begun = self.not_begun(datasets).into_iter();
        let mut unread: BTreeMap<String, String> = not_begun
            .map(|(dataset, why)| (dataset, StoreError::Unavailable(why).to_string()))
            .collect();
        // INTERIM(v32): after a failover of the lake's database that lost its last commits, a latest read a reader member answers before it has read the lost partition back, about a second, can be marked above the record, so a catch-up from that mark misses the rows recorded next, and a later page of an answer begun before the failover is given from the rows as they were; ended in ha by A2, the lake's synchronous commit, but for a commit whose wait for the standby was cancelled, and what is left then, that and a mark or cursor taken before a restore, gets a v33 row in this one's place
        let mut heads = (self.applied)();
        heads.retain(|partition, _| crate::range::is_of_any(partition, datasets));
        if of_the_past && self.replica_reached().is_none() {
            let (said, silent) = self.primary.heads_apart(datasets);
            heads.extend(said);
            for (dataset, why) in silent {
                unread.entry(dataset).or_insert(why);
            }
        }
        (heads, unread)
    }

    fn counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        self.now().counts()
    }

    fn rows_in_force(&self) -> Result<BTreeMap<String, u64>> {
        self.now().rows_in_force()
    }

    fn unconverted_counts(&self) -> Result<BTreeMap<String, u64>> {
        self.now().unconverted_counts()
    }

    fn lowest_kept(&self, dataset: &str) -> Result<Option<u64>> {
        self.now().lowest_kept(dataset)
    }

    fn set_priority(
        &self,
        _: &SourcePriority,
        _: i64,
    ) -> Result<std::result::Result<SourcePriority, Stale>> {
        Err(written())
    }

    fn priorities(&self) -> Result<Vec<SourcePriority>> {
        self.now().priorities()
    }

    fn priority_changes(&self) -> Result<Vec<SourcePriority>> {
        self.past(|store| store.priority_changes())
    }

    fn record_want(&self, _: &WantChange) -> Result<()> {
        Err(written())
    }

    fn want_changes(&self) -> Result<Vec<WantChange>> {
        self.past(|store| store.want_changes())
    }

    /// A dataset's gaps, as the record keeps them (W10.14).
    fn dataset_gaps(&self) -> Result<Vec<meridian_domain::v1::DatasetGap>> {
        self.past(|store| store.dataset_gaps())
    }

    fn source_switches(&self) -> Result<Vec<meridian_domain::v1::SourceSwitched>> {
        self.past(|store| store.source_switches())
    }

    fn served(&self) -> Result<Vec<Served>> {
        self.past(|store| store.served())
    }

    fn remove_past(
        &self,
        _: &str,
        _: &dyn Fn() -> Option<crate::store::Past>,
        _: i64,
    ) -> Result<u64> {
        Err(written())
    }

    fn removals(&self) -> Result<Vec<Removal>> {
        self.past(|store| store.removals())
    }

    fn count_miss(&self, _: &str, _: i64) -> Result<()> {
        Err(written())
    }

    fn miss_counts(&self) -> Result<BTreeMap<String, u64>> {
        self.now().miss_counts()
    }

    fn keep_alias(&self, _: &str, _: &str, _: i64) -> Result<()> {
        Err(written())
    }

    fn aliases(&self) -> Result<BTreeMap<String, String>> {
        self.now().aliases()
    }

    fn keep_configuration(&self, _: &EntitlementsChangedEvent) -> Result<()> {
        Err(written())
    }

    fn dated_range(&self, dataset: &str) -> Result<Option<(String, String)>> {
        self.past(|store| store.dated_range(dataset))
    }

    fn dated_on(
        &self,
        dataset: &str,
        dates: &[String],
        after: u64,
        most: usize,
    ) -> Result<Vec<Observation>> {
        self.past(|store| store.dated_on(dataset, dates, after, most))
    }

    fn amend_closed_day(&self, _: &[ClosedDayAmendment]) -> Result<()> {
        Err(written())
    }

    fn closed_day_amendments(&self) -> Result<Vec<ClosedDayAmendment>> {
        self.past(|store| store.closed_day_amendments())
    }

    fn closed_day_counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        self.now().closed_day_counts()
    }

    fn quality_counts(&self) -> Result<BTreeMap<String, (u64, u64, u64)>> {
        self.now().quality_counts()
    }

    fn configuration(&self) -> Result<Option<EntitlementsChangedEvent>> {
        self.now().configuration()
    }

    fn read_dataset(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        published_as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        if latest_cut(as_of_ns) && published_as_of_ns == 0 {
            self.now()
                .read_dataset(dataset, data_type, as_of_ns, published_as_of_ns)
        } else {
            self.past(|store| store.read_dataset(dataset, data_type, as_of_ns, published_as_of_ns))
        }
    }

    fn read_dataset_each(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        if latest_cut(as_of_ns) {
            self.now()
                .read_dataset_each(dataset, data_type, as_of_ns, each)
        } else {
            self.past_each(each, |store, each| {
                store.read_dataset_each(dataset, data_type, as_of_ns, each)
            })
        }
    }

    fn read_dataset_versions(
        &self,
        dataset: &str,
        data_type: DataType,
    ) -> Result<Vec<Observation>> {
        self.past(|store| store.read_dataset_versions(dataset, data_type))
    }

    fn row_version(&self, dataset: &str, row_key: &str, version: u64) -> Result<Vec<Observation>> {
        self.past(|store| store.row_version(dataset, row_key, version))
    }

    fn assess(&self, _: &[Assessment]) -> Result<()> {
        Err(written())
    }

    fn assessments(&self) -> Result<Vec<Assessment>> {
        self.past(|store| store.assessments())
    }

    fn adopt(&self) -> Result<u64> {
        Err(written())
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn take_over(&self, _: &meridian_changes::TookOver) -> Result<u64> {
        Err(written())
    }

    /// It takes nothing over, so it holds nothing to forget.
    fn forget_taken(&self) {}

    fn head_epoch(&self) -> Result<u64> {
        self.primary.head_epoch()
    }

    /// A reader holds no token (rules 6 and 7): absent, and its head
    /// confirms nothing (review-b2-part1 F10).
    fn token(&self) -> meridian_changes::token::Token {
        meridian_changes::token::Token::default()
    }

    fn head_shows(
        &self,
        _held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        Ok(meridian_changes::held::Shown::Other)
    }

    fn standing_ranges(&self, dataset: &str) -> Result<Vec<(String, usize)>> {
        self.primary.standing_ranges(dataset)
    }

    fn range_token(&self, _: &str, _: usize) -> meridian_changes::token::Token {
        self.token()
    }

    fn range_shows(
        &self,
        _: &str,
        _: usize,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        self.head_shows(held)
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<ReadChangesReply, ReadError> {
        self.primary.read_changes(partition, after, most_bytes)
    }
}
