//! The lake's store in memory, for tests: the same rules as the Postgres
//! store, one lock across each batch.

use std::collections::BTreeMap;
use std::sync::Mutex;

use meridian_domain::v1::{EntitlementsChangedEvent, SourcePriority};

use meridian_changes::assignment::Assigned;

use crate::row::{DataType, Observation};
use crate::store::{
    as_assessed, as_flagged, closed_reason, counted, force_order, matches, Assessment,
    ClosedDayAmendment, Query, Recorded, Removal, Result, Served, Stale, Store, StoreError,
    WantChange, WriteAheadBatch, WriteAheadPosition,
};

#[derive(Default)]
struct Held {
    heads: BTreeMap<String, u64>,
    rows: Vec<Observation>,
    priorities: Vec<SourcePriority>,
    wants: Vec<WantChange>,
    served: Vec<Served>,
    removals: Vec<Removal>,
    misses: BTreeMap<String, u64>,
    aliases: BTreeMap<String, String>,
    configuration: Option<EntitlementsChangedEvent>,
    amendments: Vec<ClosedDayAmendment>,
    assessments: Vec<Assessment>,
    /// The `control` partition's epoch, every dataset's with it (step 3a).
    epoch: u64,
    /// Each dataset's lowest sequence its log still reaches.
    kept_from: BTreeMap<String, u64>,
    /// The epoch each row and range served was written under.
    epochs: BTreeMap<(String, u64), u64>,
    /// The `control` partition's log (step 3b): assessments, amendments,
    /// priorities and aliases, in the order committed.
    control: Vec<meridian_changes::Change>,
    /// The write-ahead stream's position, by stream (the `ha` profile).
    write_ahead: BTreeMap<String, WriteAheadPosition>,
    /// What each stream dropped and each dataset's latest valid time from
    /// it (W10.14).
    dropped: BTreeMap<String, Vec<crate::store::Dropped>>,
    valid: BTreeMap<(String, String), i64>,
    /// Every dataset gap's every state, in order (W10.14).
    gaps: Vec<meridian_domain::v1::DatasetGap>,
    /// Every switch of a default read's source, in order (W10.6).
    switches: Vec<meridian_domain::v1::SourceSwitched>,
}

#[derive(Default)]
pub struct MemoryStore {
    held: Mutex<Held>,
    fence: meridian_changes::Fence,
    /// Each plugin shard's highest epoch seen (step 3d, checkpoint 5, item
    /// 32): `lake_shard_fence`, as Postgres keeps it.
    shards: meridian_changes::shard_fence::Memory,
    /// A dataset whose next write is refused as another writer group's,
    /// once, as a store whose view of a range was stale refuses it.
    #[cfg(test)]
    said_moved: Mutex<Option<(String, u32, bool)>>,
    /// The read of the aliases that fails, counted down to it.
    #[cfg(test)]
    aliases_fail_in: Mutex<Option<usize>>,
    /// Whether an alias is refused, as a store whose database does not
    /// answer refuses it.
    #[cfg(test)]
    aliases_refused: std::sync::atomic::AtomicBool,
    /// A dataset whose writes are refused as held until a time, as a store
    /// refuses a range a move is switching.
    #[cfg(test)]
    held_until: Mutex<Option<(String, std::time::Instant)>>,
    /// What each write does first, told its dataset, which fails where it
    /// does.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    written: Mutex<Option<std::sync::Arc<dyn Fn(&str) -> Result<()> + Send + Sync>>>,
    /// What reading the ranges' owners again does, as a store's record
    /// corrects a member's view.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    owners_read: Mutex<Option<Box<dyn Fn() + Send>>>,
    /// What a write addressed to an owner value is answered of a range, told
    /// what a try of it met.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    as_routed: Mutex<Option<std::sync::Arc<dyn Fn(&str, Option<u32>) -> Result<()> + Send + Sync>>>,
    /// What the ownership record answers of an item's row.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    in_record: Mutex<Option<Box<dyn Fn(&str) -> Result<Option<Assigned>> + Send>>>,
    /// Whether every write-ahead batch is refused, as a store that cannot
    /// be reached refuses it.
    #[cfg(test)]
    write_ahead_refused: std::sync::atomic::AtomicBool,
    /// What reading one of the listing's counts does first, told which: as
    /// a store whose count is slow, or fails, does.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    counts_read: Mutex<Option<std::sync::Arc<dyn Fn(&'static str) -> Result<()> + Send + Sync>>>,
    /// What a test does as a read of rows begins.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    rows_read: Mutex<Option<std::sync::Arc<dyn Fn() + Send + Sync>>>,
    /// And as a read of its heads begins.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    heads_read: Mutex<Option<std::sync::Arc<dyn Fn() + Send + Sync>>>,
    /// Whether the next batch's answer is lost, the batch committed.
    #[cfg(test)]
    answer_lost: std::sync::atomic::AtomicBool,
}

impl MemoryStore {
    /// Refuse `dataset`'s next write, once, as writer group `group`'s: what
    /// a store does that finds its view of a range stale under the range's
    /// lock, the request marked to be handed to that group.
    #[cfg(test)]
    pub(crate) fn say_moved_once(&self, dataset: &str, group: u32) {
        *self.said_moved.lock().unwrap() = Some((dataset.to_string(), group, true));
    }

    /// [`Self::say_moved_once`], the request not marked: what a store says
    /// of a part it refuses alone, out of a batch.
    #[cfg(test)]
    pub(crate) fn say_moved_unmarked_once(&self, dataset: &str, group: u32) {
        *self.said_moved.lock().unwrap() = Some((dataset.to_string(), group, false));
    }

    /// Fail the `nth` read of the aliases from now, that one alone: what a
    /// store does whose database stops answering between two rounds.
    #[cfg(test)]
    pub(crate) fn fail_aliases_read(&self, nth: usize) {
        *self.aliases_fail_in.lock().unwrap() = Some(nth);
    }

    /// Refuse every alias from now (`refused`), or keep them again.
    #[cfg(test)]
    pub(crate) fn refuse_aliases(&self, refused: bool) {
        self.aliases_refused
            .store(refused, std::sync::atomic::Ordering::SeqCst);
    }

    /// Refuse `dataset`'s writes as held for `long` from now: what a store
    /// does while a move switches a range of it.
    #[cfg(test)]
    pub(crate) fn hold_for(&self, dataset: &str, long: std::time::Duration) {
        *self.held_until.lock().unwrap() =
            Some((dataset.to_string(), std::time::Instant::now() + long));
    }

    /// `write` run first by each write, told its dataset, which fails where
    /// it does: a store that refuses a write, or is slow to.
    #[cfg(test)]
    pub(crate) fn on_write(&self, write: impl Fn(&str) -> Result<()> + Send + Sync + 'static) {
        *self.written.lock().unwrap() = Some(std::sync::Arc::new(write));
    }

    /// `read` run whenever the ranges' owners are read again: the record
    /// correcting a member's stale view.
    #[cfg(test)]
    pub(crate) fn on_owners_read(&self, read: impl Fn() + Send + 'static) {
        *self.owners_read.lock().unwrap() = Some(Box::new(read));
    }

    /// `answer` what each write addressed to an owner value is answered of
    /// a range: a store holding tokens, stood in.
    #[cfg(test)]
    pub(crate) fn answer_as_routed(
        &self,
        answer: impl Fn(&str, Option<u32>) -> Result<()> + Send + Sync + 'static,
    ) {
        *self.as_routed.lock().unwrap() = Some(std::sync::Arc::new(answer));
    }

    /// `read` what the ownership record answers of an item's row.
    #[cfg(test)]
    pub(crate) fn answer_in_record(
        &self,
        read: impl Fn(&str) -> Result<Option<Assigned>> + Send + 'static,
    ) {
        *self.in_record.lock().unwrap() = Some(Box::new(read));
    }

    /// Refuse every write-ahead batch from now (`refused`), or take them
    /// again: what a store that cannot be reached does, and then can.
    ///
    /// INTERIM(v32): the lost stream's test's, gone with the stream on the
    /// write path.
    #[cfg(test)]
    pub(crate) fn refuse_write_ahead_for_test(&self, refused: bool) {
        self.write_ahead_refused
            .store(refused, std::sync::atomic::Ordering::SeqCst);
    }

    /// `read` run first by each read of the listing's counts
    /// (`unconverted`, `closed_day`, `quality`), which fails where it does:
    /// a store whose counting is slow, or cannot be done.
    #[cfg(test)]
    pub(crate) fn on_counts_read(
        &self,
        read: impl Fn(&'static str) -> Result<()> + Send + Sync + 'static,
    ) {
        *self.counts_read.lock().unwrap() = Some(std::sync::Arc::new(read));
    }

    #[cfg(test)]
    fn counts_read(&self, which: &'static str) -> Result<()> {
        let read = self.counts_read.lock().unwrap().clone();
        read.map_or(Ok(()), |read| read(which))
    }

    /// Do `read` as each read of rows begins, before it reads: what a test
    /// does to commit a batch while a read is under way.
    #[cfg(test)]
    pub(crate) fn on_rows_read(&self, read: impl Fn() + Send + Sync + 'static) {
        *self.rows_read.lock().unwrap() = Some(std::sync::Arc::new(read));
    }

    /// The same as each read of its heads begins.
    #[cfg(test)]
    pub(crate) fn on_heads_read(&self, read: impl Fn() + Send + Sync + 'static) {
        *self.heads_read.lock().unwrap() = Some(std::sync::Arc::new(read));
    }

    /// Commit the next batch [`Store::record`] is given, and lose its answer.
    #[cfg(test)]
    pub(crate) fn lose_the_next_answer(&self) {
        self.answer_lost
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Hold this store's writer at `epoch`, as a deposed writer holds the
    /// one it had: what a test of the fence does.
    #[cfg(test)]
    pub(crate) fn fence_for_test(&self, epoch: u64) {
        self.fence.adopt(epoch);
    }

    /// Commit nothing more, as a writer told to stop does
    /// ([`meridian_changes::Fence::stop`]): what a test of a stopped
    /// writer does.
    #[cfg(test)]
    pub(crate) fn stop_for_test(&self) {
        self.fence.stop();
    }

    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held.lock().expect("lake store poisoned")
    }

    /// Log what is not a dataset's row in the `control` partition (step
    /// 3b), under the writer's epoch as Postgres checks it.
    fn log_control(&self, held: &mut Held, entries: Vec<(&str, Vec<u8>, i64)>) -> Result<()> {
        let epoch = self.fenced(held)?;
        for (kind, body, at_ns) in entries {
            let sequence = held.control.len() as u64 + 1;
            held.control.push(crate::store::control_change(
                sequence, epoch, at_ns, kind, body,
            ));
        }
        Ok(())
    }

    /// The batch's epoch, checked against the partitions' as Postgres
    /// checks it under the head's lock.
    fn fenced(&self, held: &mut Held) -> Result<u64> {
        if held.epoch == 0 {
            held.epoch = 1;
        }
        let epoch = self.fence.adopt_once(held.epoch);
        // The compare (M2 3.3): lower refused, equal passes, higher raises.
        if let meridian_changes::Admitted::Raises(to) = self.fence.compare(held.epoch)? {
            held.epoch = to.epoch;
        }
        Ok(epoch)
    }
}

/// Number a batch and decide each row's version against what is held
/// (and what the batch has numbered before it): the one rule both stores
/// apply, given the latest of a row key and the last sequence of a subject.
pub(crate) fn number(
    rows: Vec<Observation>,
    head: &mut u64,
    now_ns: i64,
    latest: impl FnMut(&Observation) -> Option<Observation>,
    previous: impl FnMut(&Observation) -> u64,
) -> Recorded {
    number_parts(vec![rows], head, now_ns, latest, previous)
        .pop()
        .unwrap_or_default()
}

/// The-lake rule 5 (step 3d; ruled 2026-11-12): a row key fixes its valid
/// time and its first subject. A part restating a key held -- or one an
/// earlier part of the batch keeps -- under another valid time, or another
/// first subject that is another record's, not one replaced by or merged
/// into the same (`same_record`, which follows the alias), is refused
/// whole, naming the field. A key's every new version keeps it, a confirmation's too (a fact
/// a later filing repeats or restates carries its own published time in
/// its source times, under the key's first valid time). `None` for a part
/// that keeps the rule; a refused part's keys are not held for the parts
/// after it.
pub(crate) fn rule_five(
    parts: &[Vec<Observation>],
    mut latest: impl FnMut(&Observation) -> Option<Observation>,
    mut same_record: impl FnMut(&str, &str) -> bool,
) -> Vec<Option<StoreError>> {
    // Each key's last row in the parts before, and in this part so far: by
    // reference, one look a row (step 3d).
    let mut kept: std::collections::HashMap<(i16, &str), &Observation> =
        std::collections::HashMap::new();
    parts
        .iter()
        .map(|rows| {
            let mut mine: std::collections::HashMap<(i16, &str), &Observation> =
                std::collections::HashMap::new();
            for row in rows {
                let key = (row.data_type().code(), row.meta().row_key.as_str());
                let fetched;
                let held = match mine.get(&key).or_else(|| kept.get(&key)) {
                    Some(held) => Some(*held),
                    None => {
                        fetched = latest(row);
                        fetched.as_ref()
                    }
                };
                if let Some(held) = held {
                    let (was, is) = (held.meta().valid_from_ns, row.meta().valid_from_ns);
                    if was != is {
                        return Some(StoreError::KeyFixed {
                            data_type: row.data_type(),
                            row_key: key.1.to_string(),
                            field: crate::store::VALID_TIME_FIELD,
                            words: format!(
                                "row key {:?} was recorded valid from {was} and is restated valid from {is}: a row key fixes its valid time; cancel the old key and record a new one",
                                row.meta().row_key
                            ),
                        });
                    }
                    let (was, is) = (held.subject(), row.subject());
                    if was != is && !same_record(was, is) {
                        return Some(StoreError::KeyFixed {
                            data_type: row.data_type(),
                            row_key: key.1.to_string(),
                            field: crate::store::FIRST_SUBJECT_FIELD,
                            words: format!(
                                "row key {:?} was recorded about {was} and is restated about {is}: a row key fixes its first subject; cancel the old key and record a new one",
                                row.meta().row_key
                            ),
                        });
                    }
                }
                mine.insert(key, row);
            }
            kept.extend(mine);
            None
        })
        .collect()
}

/// Whether two subjects name one record: replaced by, or merged into, one
/// another or one that stays, each followed through `aliases` (replaced to
/// the one that stays) as the lake follows a placeholder's replacement. A
/// record is replaced by one other, so two that meet stay as the same.
pub(crate) fn same_record(aliases: &BTreeMap<String, String>, was: &str, is: &str) -> bool {
    let followed = |from| {
        std::iter::successors(Some(from), |at: &&str| aliases.get(*at).map(String::as_str)).take(65)
    };
    let of_was: Vec<&str> = followed(was).collect();
    followed(is).any(|at| of_was.contains(&at))
}

/// [`number`], for several batches of one dataset numbered in turn as one
/// (the write-ahead stream's, the resilience spec's section 4): each part is
/// decided against what is held and what every part before it numbered, and
/// answered with what it did itself.
pub(crate) fn number_parts(
    parts: Vec<Vec<Observation>>,
    head: &mut u64,
    now_ns: i64,
    mut latest: impl FnMut(&Observation) -> Option<Observation>,
    mut previous: impl FnMut(&Observation) -> u64,
) -> Vec<Recorded> {
    // What the parts have numbered so far: each row key's last version, and
    // each subject's last sequence, of the rows numbered.
    let mut keys: std::collections::HashMap<(i16, String), Observation> =
        std::collections::HashMap::new();
    let mut subjects: std::collections::HashMap<(i16, String), u64> =
        std::collections::HashMap::new();
    let mut answered = Vec::with_capacity(parts.len());
    for rows in parts {
        let mut done = Recorded::default();
        for mut row in rows {
            let key = (row.data_type().code(), row.meta().row_key.clone());
            let earlier = keys.get(&key).cloned().or_else(|| latest(&row));
            let version = match &earlier {
                Some(held) if held.same_value(&row) => {
                    done.unchanged += 1;
                    continue;
                }
                // A rate's confirmation (contract v27, W10.4): only its raw
                // reference changed. Recorded, as the next version keeping the
                // reference, and counted unchanged, never a restatement.
                Some(held) if held.confirms(&row) => {
                    done.unchanged += 1;
                    held.meta().version + 1
                }
                Some(held) => {
                    done.restated += 1;
                    held.meta().version + 1
                }
                None => {
                    done.recorded += 1;
                    1
                }
            };
            let subject = (row.data_type().code(), row.subject().to_string());
            let previous_sequence = subjects
                .get(&subject)
                .copied()
                .unwrap_or_else(|| previous(&row));
            *head += 1;
            let meta = row.meta_mut();
            meta.version = version;
            meta.sequence = *head;
            meta.previous_sequence = previous_sequence;
            meta.recorded_at_ns = now_ns;
            keys.insert(key, row.clone());
            subjects.insert(subject, *head);
            done.rows.push(row);
        }
        done.head = *head;
        answered.push(done);
    }
    answered
}

/// Each row key at its version in force among those recorded by `as_of_ns`
/// (0 for now): its latest version, a rate's by published time (ruling
/// 1006 (b); [`crate::store::force_order`]).
pub(crate) fn as_of(
    rows: impl IntoIterator<Item = Observation>,
    as_of_ns: i64,
) -> Vec<Observation> {
    let mut latest: BTreeMap<(String, i16, String), Observation> = BTreeMap::new();
    for row in rows {
        let meta = row.meta();
        if as_of_ns != 0 && meta.recorded_at_ns > as_of_ns {
            continue;
        }
        let key = (
            row.dataset().to_string(),
            row.data_type().code(),
            meta.row_key.clone(),
        );
        match latest.get(&key) {
            Some(held) if force_order(held) >= force_order(&row) => {}
            _ => {
                latest.insert(key, row);
            }
        }
    }
    let mut out: Vec<Observation> = latest.into_values().collect();
    out.sort_by_key(|row| (row.dataset().to_string(), row.meta().sequence));
    out
}

impl Store for MemoryStore {
    /// One group's store: no part of a write is another group's.
    fn write_ahead_refused(&self, _: &str, _: u32, _: u64) -> Result<Option<String>> {
        Ok(None)
    }

    fn read_owners_again(&self) -> Result<()> {
        // One store, no ranges' rows to read: a test's stand-in for them.
        #[cfg(test)]
        if let Some(read) = self.owners_read.lock().unwrap().as_ref() {
            read();
        }
        Ok(())
    }

    /// One store and one group: every range is its own.
    fn answers_as_routed(&self, _range: &str, _tried: Option<u32>) -> Result<()> {
        #[cfg(test)]
        if let Some(answer) = self.as_routed.lock().unwrap().clone() {
            return answer(_range, _tried);
        }
        Ok(())
    }

    /// No record: its rows are a test's stand-in.
    fn row_of_owner(&self, _item: &str) -> Result<Option<Assigned>> {
        #[cfg(test)]
        if let Some(read) = self.in_record.lock().unwrap().as_ref() {
            return read(_item);
        }
        Ok(None)
    }

    fn says_owner(&self, _: &[String]) {}

    fn record(&self, dataset: &str, rows: Vec<Observation>, now_ns: i64) -> Result<Recorded> {
        #[cfg(test)]
        {
            let written = self.written.lock().unwrap().clone();
            written.map_or(Ok(()), |write| write(dataset))?;
            let mut said = self.said_moved.lock().unwrap();
            if said.as_ref().is_some_and(|(moved, ..)| moved == dataset) {
                let (partition, group, marked) = said.take().unwrap();
                if marked {
                    // INTERIM(v32): a write of rows is marked to be handed on, as the lake's Postgres store marks one, until A2 (v32.2).
                    meridian_bus::owners::hand_to(group);
                }
                return Err(StoreError::NotOwned { partition, group });
            }
            let held = self.held_until.lock().unwrap();
            if held.as_ref().is_some_and(|(moving, until)| {
                moving == dataset && std::time::Instant::now() < *until
            }) {
                return Err(StoreError::Held(format!(
                    "range {dataset} is switching to another writer group: ask again in a moment"
                )));
            }
        }
        let mut held = self.lock();
        let epoch = self.fenced(&mut held)?;
        let mut head = held.heads.get(dataset).copied().unwrap_or(0);
        let stored = held.rows.clone();
        let latest_held = |row: &Observation| {
            stored
                .iter()
                .filter(|h| {
                    h.dataset() == dataset
                        && h.data_type() == row.data_type()
                        && h.meta().row_key == row.meta().row_key
                })
                .max_by_key(|h| h.meta().version)
                .cloned()
        };
        let aliases = held.aliases.clone();
        if let Some(Some(refused)) =
            rule_five(std::slice::from_ref(&rows), latest_held, |was, is| {
                same_record(&aliases, was, is)
            })
            .pop()
        {
            return Err(refused);
        }
        let done = number(
            rows,
            &mut head,
            now_ns,
            |row| {
                stored
                    .iter()
                    .filter(|h| {
                        h.dataset() == dataset
                            && h.data_type() == row.data_type()
                            && h.meta().row_key == row.meta().row_key
                    })
                    .max_by_key(|h| h.meta().version)
                    .cloned()
            },
            |row| {
                stored
                    .iter()
                    .filter(|h| {
                        h.dataset() == dataset
                            && h.data_type() == row.data_type()
                            && h.subject() == row.subject()
                    })
                    .map(|h| h.meta().sequence)
                    .max()
                    .unwrap_or(0)
            },
        );
        held.heads.insert(dataset.to_string(), head);
        for row in &done.rows {
            held.epochs
                .insert((dataset.to_string(), row.meta().sequence), epoch);
        }
        held.rows.extend(done.rows.iter().cloned());
        let mut done = done;
        done.committed_under(dataset, epoch);
        #[cfg(test)]
        if (self.answer_lost).swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(StoreError::Unavailable("the answer was lost".into()));
        }
        Ok(done)
    }

    fn record_parts(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<crate::store::ShardStamp>],
        now_ns: i64,
    ) -> Vec<Result<Recorded>> {
        // Each part's plugin shard's epoch checked first, as Postgres checks
        // it in the parts' transaction (step 3d, checkpoint 5, item 32).
        let stamps: Vec<_> = (0..parts.len())
            .map(|at| crate::store::shard_at(shards, at))
            .collect();
        let fenced = self.shards.check(&stamps);
        parts
            .into_iter()
            .zip(fenced)
            .map(|(rows, fenced)| match fenced {
                Err(fenced) => Err(StoreError::ShardFenced(fenced)),
                Ok(()) => self.record(dataset, rows, now_ns),
            })
            .collect()
    }

    fn write_ahead_position(&self, stream: &str) -> Result<Option<WriteAheadPosition>> {
        Ok(self.lock().write_ahead.get(stream).copied())
    }

    /// None: nothing moves between databases here.
    fn least_point(&self, _: &str) -> Result<crate::store::LeastPoint> {
        Ok(crate::store::LeastPoint::default())
    }

    fn write_ahead_carried(&self, from: &str, to: &str, made_ns: i64) -> Result<bool> {
        let mut held = self.lock();
        if held.write_ahead.contains_key(to) {
            return Ok(false);
        }
        let Some(at) = held.write_ahead.get(from).copied() else {
            return Ok(false);
        };
        if at.at_ns < made_ns {
            return Ok(false);
        }
        held.write_ahead.insert(to.to_string(), at);
        if let Some(runs) = held.dropped.get(from).cloned() {
            held.dropped.insert(to.to_string(), runs);
        }
        let times: Vec<(String, i64)> = held
            .valid
            .iter()
            .filter(|((stream, _), _)| stream == from)
            .map(|((_, dataset), valid)| (dataset.clone(), *valid))
            .collect();
        for (dataset, valid) in times {
            held.valid.insert((to.to_string(), dataset), valid);
        }
        Ok(true)
    }

    fn take_shard(
        &self,
        mut took: meridian_domain::v1::ShardTookOver,
        taking: &meridian_changes::shard_fence::Taking,
    ) -> Result<meridian_domain::v1::ShardTookOver> {
        let mut held = self.lock();
        // Checked before anything is raised, as Postgres checks it.
        self.fenced(&mut held)?;
        took.epoch = self
            .shards
            .take(&took.instance, took.shard, taking)
            .map_err(|refused| crate::postgres::take_refused(&took, taking, refused))?;
        Ok(took)
    }

    fn record_shard_take(&self, took: &meridian_domain::v1::ShardTookOver) -> Result<()> {
        use prost::Message as _;
        let mut held = self.lock();
        let entry = (
            crate::store::CONTROL_SHARD_TOOK_OVER,
            took.encode_to_vec(),
            took.took_over_at_ns,
        );
        self.log_control(&mut held, vec![entry])
    }

    fn raise_shard(
        &self,
        instance: &str,
        shard: u32,
        epoch: u64,
        admit: Option<meridian_changes::shard_fence::Admit>,
    ) -> Result<u64> {
        Ok(self
            .shards
            .raise_admitting(instance, shard, epoch, admit.unwrap_or_default()))
    }

    fn reseat_shards(&self) -> Result<usize> {
        // One store, which numbers the takes itself: its own epochs.
        Ok(0)
    }

    fn record_write_ahead(
        &self,
        batch: WriteAheadBatch,
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        #[cfg(test)]
        if self
            .write_ahead_refused
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(StoreError::Unavailable(
                "a test's store, refusing every write-ahead batch".into(),
            ));
        }
        let mut held = self.lock();
        let epoch = self.fenced(&mut held)?;
        let at = held.write_ahead.get(&batch.stream).copied();
        if at != batch.after {
            return Err(StoreError::PositionMoved(format!(
                "the lake's place in {} is {at:?}, not {:?}",
                batch.stream, batch.after
            )));
        }
        let mut answered: Vec<Result<Recorded>> = batch
            .parts
            .iter()
            .map(|_| Ok(Recorded::default()))
            .collect();
        let mut by_dataset: BTreeMap<String, Vec<(usize, Vec<Observation>)>> = BTreeMap::new();
        // Each part's plugin shard's epoch checked first (step 3d,
        // checkpoint 5, item 32): a part under a lower one refused alone.
        let stamps: Vec<_> = (0..batch.parts.len())
            .map(|at| crate::store::shard_at(&batch.shards, at))
            .collect();
        let fenced = self.shards.check(&stamps);
        for (at, ((dataset, rows), fenced)) in batch.parts.into_iter().zip(fenced).enumerate() {
            if let Err(fenced) = fenced {
                answered[at] = Err(StoreError::ShardFenced(fenced));
                continue;
            }
            by_dataset.entry(dataset).or_default().push((at, rows));
        }
        for (dataset, parts) in by_dataset {
            let mut head = held.heads.get(&dataset).copied().unwrap_or(0);
            let stored = &held.rows;
            let (places, rows): (Vec<usize>, Vec<Vec<Observation>>) = parts.into_iter().unzip();
            // The-lake rule 5: a part restating a key's valid time or first
            // subject refused alone (step 3d).
            let refused = rule_five(
                &rows,
                |row| {
                    stored
                        .iter()
                        .filter(|h| {
                            h.dataset() == dataset
                                && h.data_type() == row.data_type()
                                && h.meta().row_key == row.meta().row_key
                        })
                        .max_by_key(|h| h.meta().version)
                        .cloned()
                },
                |was, is| same_record(&held.aliases, was, is),
            );
            let (places, rows): (Vec<usize>, Vec<Vec<Observation>>) = places
                .into_iter()
                .zip(rows)
                .zip(refused)
                .filter_map(|((place, rows), refused)| match refused {
                    Some(refused) => {
                        answered[place] = Err(refused);
                        None
                    }
                    None => Some((place, rows)),
                })
                .unzip();
            let done = number_parts(
                rows,
                &mut head,
                now_ns,
                |row| {
                    stored
                        .iter()
                        .filter(|h| {
                            h.dataset() == dataset
                                && h.data_type() == row.data_type()
                                && h.meta().row_key == row.meta().row_key
                        })
                        .max_by_key(|h| h.meta().version)
                        .cloned()
                },
                |row| {
                    stored
                        .iter()
                        .filter(|h| {
                            h.dataset() == dataset
                                && h.data_type() == row.data_type()
                                && h.subject() == row.subject()
                        })
                        .map(|h| h.meta().sequence)
                        .max()
                        .unwrap_or(0)
                },
            );
            held.heads.insert(dataset.clone(), head);
            for (place, done) in places.into_iter().zip(done) {
                for row in &done.rows {
                    held.epochs
                        .insert((dataset.clone(), row.meta().sequence), epoch);
                }
                held.rows.extend(done.rows.iter().cloned());
                let mut done = done;
                done.committed_under(&dataset, epoch);
                answered[place] = Ok(done);
            }
        }
        held.dropped
            .entry(batch.stream.clone())
            .or_default()
            .extend(batch.dropped);
        for (dataset, valid_ns) in batch.valid {
            let at = held
                .valid
                .entry((batch.stream.clone(), dataset))
                .or_insert(valid_ns);
            *at = (*at).max(valid_ns);
        }
        let logged: Vec<(&str, Vec<u8>, i64)> = batch
            .gaps
            .iter()
            .map(|gap| {
                use prost::Message as _;
                (
                    crate::store::CONTROL_GAP,
                    gap.encode_to_vec(),
                    gap.recorded_at_ns,
                )
            })
            .collect();
        self.log_control(&mut held, logged)?;
        held.gaps.extend(batch.gaps);
        held.write_ahead.insert(batch.stream, batch.through);
        Ok(answered)
    }

    fn write_ahead_found(
        &self,
        stream: &str,
    ) -> Result<(Vec<crate::store::Dropped>, BTreeMap<String, i64>)> {
        let held = self.lock();
        Ok((
            held.dropped.get(stream).cloned().unwrap_or_default(),
            held.valid
                .iter()
                .filter(|((at, _), _)| at == stream)
                .map(|((_, dataset), valid)| (dataset.clone(), *valid))
                .collect(),
        ))
    }

    fn record_gap(&self, gap: &meridian_domain::v1::DatasetGap) -> Result<()> {
        use prost::Message as _;
        let mut held = self.lock();
        self.log_control(
            &mut held,
            vec![(
                crate::store::CONTROL_GAP,
                gap.encode_to_vec(),
                gap.recorded_at_ns,
            )],
        )?;
        held.gaps.push(gap.clone());
        Ok(())
    }

    fn dataset_gaps(&self) -> Result<Vec<meridian_domain::v1::DatasetGap>> {
        Ok(self.lock().gaps.clone())
    }

    fn record_switches(&self, switches: &[meridian_domain::v1::SourceSwitched]) -> Result<()> {
        use prost::Message as _;
        let mut held = self.lock();
        let logged = switches
            .iter()
            .map(|switch| {
                (
                    crate::store::CONTROL_SWITCH,
                    switch.encode_to_vec(),
                    switch.switched_at_ns,
                )
            })
            .collect();
        self.log_control(&mut held, logged)?;
        held.switches.extend(switches.iter().cloned());
        Ok(())
    }

    fn source_switches(&self) -> Result<Vec<meridian_domain::v1::SourceSwitched>> {
        Ok(self.lock().switches.clone())
    }

    fn serve_unkept(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        readers: &[String],
        shard: Option<&crate::store::ShardStamp>,
        now_ns: i64,
    ) -> Result<Recorded> {
        if let Some(Err(fenced)) = self.shards.check(&[shard]).pop() {
            return Err(StoreError::ShardFenced(fenced));
        }
        let mut held = self.lock();
        let epoch = self.fenced(&mut held)?;
        let mut head = held.heads.get(dataset).copied().unwrap_or(0);
        let first = head + 1;
        let done = number(rows, &mut head, now_ns, |_| None, |_| 0);
        held.heads.insert(dataset.to_string(), head);
        if !done.rows.is_empty() {
            held.epochs.insert((dataset.to_string(), head), epoch);
            let served = served_of(dataset, &done.rows, first, head, readers, now_ns);
            held.served.push(served);
        }
        let mut done = done;
        done.committed_under(dataset, epoch);
        Ok(done)
    }

    fn read(&self, query: &Query) -> Result<Vec<Observation>> {
        #[cfg(test)]
        if let Some(read) = self.rows_read.lock().unwrap().clone() {
            read();
        }
        let held = self.lock();
        let rows = held
            .rows
            .iter()
            .filter(|row| {
                query.datasets.iter().any(|d| d == row.dataset())
                    && row.subjects().iter().any(|s| query.subjects.contains(s))
                    && matches(row, query)
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut out = if crate::store::every_version(query) {
            crate::store::recorded_by(rows, query.as_of_ns)
        } else {
            as_of(rows, query.as_of_ns)
        };
        if query.published_as_of_ns != 0 {
            out = crate::read::as_published(out, query.published_as_of_ns);
        }
        as_flagged(&mut out, &held.amendments, query.as_of_ns);
        as_assessed(&mut out, &held.assessments, query.as_of_ns);
        Ok(out)
    }

    fn rows_at(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        let held = self.lock();
        let by_place: BTreeMap<(&str, u64, u32), &Observation> = held
            .rows
            .iter()
            .filter(|row| row.data_type() == data_type)
            .map(|row| {
                (
                    (
                        row.dataset(),
                        row.meta().sequence,
                        crate::range::key_hash(&row.meta().row_key),
                    ),
                    row,
                )
            })
            .collect();
        let mut out: Vec<Observation> = places
            .iter()
            .filter_map(|(dataset, sequence, key_hash)| {
                by_place.get(&(dataset.as_str(), *sequence, *key_hash))
            })
            .map(|row| (*row).clone())
            .collect();
        as_flagged(&mut out, &held.amendments, as_of_ns);
        as_assessed(&mut out, &held.assessments, as_of_ns);
        Ok(out)
    }

    fn heads(&self) -> Result<BTreeMap<String, u64>> {
        #[cfg(test)]
        {
            // Let go before it runs: what it does may read them too.
            let read = self.heads_read.lock().unwrap().clone();
            if let Some(read) = read {
                read();
            }
        }
        Ok(self.lock().heads.clone())
    }

    fn counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        let held = self.lock();
        let mut counts: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        for row in &held.rows {
            let count = counts.entry(row.dataset().to_string()).or_default();
            count.0 += 1;
            if !row.meta().unconverted.is_empty() {
                count.1 += 1;
            }
        }
        Ok(counts)
    }

    fn lowest_kept(&self, dataset: &str) -> Result<Option<u64>> {
        Ok(self
            .lock()
            .rows
            .iter()
            .filter(|row| row.dataset() == dataset)
            .map(|row| row.meta().sequence)
            .min())
    }

    fn set_priority(
        &self,
        priority: &SourcePriority,
        against_updated_at_ns: i64,
    ) -> Result<std::result::Result<SourcePriority, Stale>> {
        let mut held = self.lock();
        let standing = held
            .priorities
            .iter()
            .rev()
            .find(|p| p.data_type == priority.data_type && p.kind == priority.kind)
            .map_or(0, |p| p.updated_at_ns);
        if standing != against_updated_at_ns {
            return Ok(Err(Stale {
                standing_at_ns: standing,
            }));
        }
        self.log_control(
            &mut held,
            vec![(
                crate::store::CONTROL_PRIORITY,
                prost::Message::encode_to_vec(priority),
                priority.updated_at_ns,
            )],
        )?;
        held.priorities.push(priority.clone());
        Ok(Ok(priority.clone()))
    }

    fn priorities(&self) -> Result<Vec<SourcePriority>> {
        let held = self.lock();
        let mut latest: BTreeMap<(String, i32), SourcePriority> = BTreeMap::new();
        for p in &held.priorities {
            latest.insert((p.data_type.clone(), p.kind), p.clone());
        }
        Ok(latest.into_values().collect())
    }

    fn priority_changes(&self) -> Result<Vec<SourcePriority>> {
        Ok(self.lock().priorities.clone())
    }

    fn record_want(&self, change: &WantChange) -> Result<()> {
        self.lock().wants.push(change.clone());
        Ok(())
    }

    fn want_changes(&self) -> Result<Vec<WantChange>> {
        Ok(self.lock().wants.clone())
    }

    fn served(&self) -> Result<Vec<Served>> {
        Ok(self.lock().served.clone())
    }

    fn remove_before(
        &self,
        dataset: &str,
        recorded_before_ns: i64,
        why: &str,
        now_ns: i64,
    ) -> Result<u64> {
        let mut held = self.lock();
        self.fenced(&mut held)?;
        let last_gone = held
            .rows
            .iter()
            .filter(|row| {
                row.dataset() == dataset && row.meta().recorded_at_ns < recorded_before_ns
            })
            .map(|row| row.meta().sequence)
            .max();
        let before = held.rows.len();
        held.rows.retain(|row| {
            row.dataset() != dataset || row.meta().recorded_at_ns >= recorded_before_ns
        });
        let removed = (before - held.rows.len()) as u64;
        if let Some(last) = last_gone {
            let kept = held.kept_from.entry(dataset.to_string()).or_insert(1);
            *kept = (*kept).max(last + 1);
        }
        if removed > 0 {
            held.removals.push(Removal {
                dataset: dataset.to_string(),
                rows: removed,
                recorded_before_ns,
                why: why.to_string(),
                at_ns: now_ns,
            });
        }
        Ok(removed)
    }

    fn removals(&self) -> Result<Vec<Removal>> {
        Ok(self.lock().removals.clone())
    }

    fn count_miss(&self, instance: &str, _at_ns: i64) -> Result<()> {
        *self.lock().misses.entry(instance.to_string()).or_default() += 1;
        Ok(())
    }

    fn miss_counts(&self) -> Result<BTreeMap<String, u64>> {
        Ok(self.lock().misses.clone())
    }

    fn keep_alias(&self, replaced: &str, stays: &str, at_ns: i64) -> Result<()> {
        #[cfg(test)]
        if self
            .aliases_refused
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(StoreError::Unavailable("the alias is not kept".into()));
        }
        let mut held = self.lock();
        if held.aliases.contains_key(replaced) {
            return Ok(());
        }
        self.log_control(
            &mut held,
            vec![(
                crate::store::CONTROL_ALIAS,
                crate::store::alias_body(replaced, stays, at_ns),
                at_ns,
            )],
        )?;
        held.aliases.insert(replaced.to_string(), stays.to_string());
        Ok(())
    }

    fn aliases(&self) -> Result<BTreeMap<String, String>> {
        #[cfg(test)]
        {
            let mut left = self.aliases_fail_in.lock().unwrap();
            *left = left.map(|reads| reads - 1);
            if left.take_if(|reads| *reads == 0).is_some() {
                return Err(StoreError::Unavailable("the aliases are unread".into()));
            }
        }
        Ok(self.lock().aliases.clone())
    }

    fn keep_configuration(&self, event: &EntitlementsChangedEvent) -> Result<()> {
        self.lock().configuration = Some(event.clone());
        Ok(())
    }

    fn configuration(&self) -> Result<Option<EntitlementsChangedEvent>> {
        Ok(self.lock().configuration.clone())
    }

    fn dated_range(&self, dataset: &str) -> Result<Option<(String, String)>> {
        let held = self.lock();
        let dates: Vec<&str> = held
            .rows
            .iter()
            .filter(|row| row.dataset() == dataset && !row.meta().business_date.is_empty())
            .map(|row| row.meta().business_date.as_str())
            .collect();
        Ok(match (dates.iter().min(), dates.iter().max()) {
            (Some(first), Some(last)) => Some((first.to_string(), last.to_string())),
            _ => None,
        })
    }

    fn read_dataset(
        &self,
        dataset: &str,
        data_type: crate::row::DataType,
        as_of_ns: i64,
        published_as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        let held = self.lock();
        let rows = held
            .rows
            .iter()
            .filter(|row| row.dataset() == dataset && row.data_type() == data_type)
            .cloned()
            .collect::<Vec<_>>();
        let mut out = if published_as_of_ns != 0 {
            crate::read::as_published(
                crate::store::recorded_by(rows, as_of_ns),
                published_as_of_ns,
            )
        } else {
            as_of(rows, as_of_ns)
        };
        as_assessed(&mut out, &held.assessments, as_of_ns);
        Ok(out)
    }

    fn read_dataset_versions(
        &self,
        dataset: &str,
        data_type: crate::row::DataType,
    ) -> Result<Vec<Observation>> {
        let held = self.lock();
        let mut rows: Vec<Observation> = held
            .rows
            .iter()
            .filter(|row| row.dataset() == dataset && row.data_type() == data_type)
            .cloned()
            .collect();
        rows.sort_by_key(|row| row.meta().sequence);
        as_assessed(&mut rows, &held.assessments, 0);
        Ok(rows)
    }

    fn dated_on(
        &self,
        dataset: &str,
        dates: &[String],
        after: u64,
        most: usize,
    ) -> Result<Vec<Observation>> {
        let held = self.lock();
        let mut rows: Vec<Observation> = held
            .rows
            .iter()
            .filter(|row| {
                row.dataset() == dataset
                    && row.meta().sequence > after
                    && dates.contains(&row.meta().business_date)
            })
            .cloned()
            .collect();
        rows.sort_by_key(|row| row.meta().sequence);
        rows.truncate(most);
        as_flagged(&mut rows, &held.amendments, 0);
        Ok(rows)
    }

    fn amend_closed_day(&self, amendments: &[ClosedDayAmendment]) -> Result<()> {
        let mut held = self.lock();
        let logged = amendments
            .iter()
            .map(|a| {
                (
                    crate::store::CONTROL_CLOSED_DAY,
                    crate::store::amendment_body(a),
                    a.at_ns,
                )
            })
            .collect();
        self.log_control(&mut held, logged)?;
        held.amendments.extend(amendments.iter().cloned());
        Ok(())
    }

    fn closed_day_amendments(&self) -> Result<Vec<ClosedDayAmendment>> {
        Ok(self.lock().amendments.clone())
    }

    fn quality_counts(&self) -> Result<BTreeMap<String, (u64, u64, u64)>> {
        #[cfg(test)]
        self.counts_read("quality")?;
        use meridian_domain::v1::QualityState;
        let held = self.lock();
        // The rows in force: each row key at its version in force, as a
        // default read takes it (ruling 1006 (b)).
        let mut rows = as_of(held.rows.iter().cloned(), 0);
        as_assessed(&mut rows, &held.assessments, 0);
        let mut counts: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
        for row in &rows {
            let count = counts.entry(row.dataset().to_string()).or_default();
            match crate::store::rank(row.meta().quality) {
                state if state == QualityState::Invalid as i32 => count.2 += 1,
                state if state == QualityState::Suspicious as i32 => count.1 += 1,
                _ => count.0 += 1,
            }
        }
        Ok(counts)
    }

    fn unconverted_counts(&self) -> Result<BTreeMap<String, u64>> {
        #[cfg(test)]
        self.counts_read("unconverted")?;
        // The rows in force (ruling 1006 (c)).
        let held = self.lock();
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for row in as_of(held.rows.iter().cloned(), 0) {
            if !row.meta().unconverted.is_empty() {
                *counts.entry(row.dataset().to_string()).or_default() += 1;
            }
        }
        Ok(counts)
    }

    fn closed_day_counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        #[cfg(test)]
        self.counts_read("closed_day")?;
        // The rows in force (ruling 1006 (c)), by the flag as known now.
        let held = self.lock();
        let mut rows = as_of(held.rows.iter().cloned(), 0);
        as_flagged(&mut rows, &held.amendments, 0);
        let mut counts: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        for row in &rows {
            let (closed, outside) = counted(closed_reason(row.meta().closed_day.as_ref()));
            let count = counts.entry(row.dataset().to_string()).or_default();
            count.0 += closed;
            count.1 += outside;
        }
        Ok(counts)
    }

    fn row_version(&self, dataset: &str, row_key: &str, version: u64) -> Result<Vec<Observation>> {
        let held = self.lock();
        let mut rows: Vec<Observation> = held
            .rows
            .iter()
            .filter(|row| {
                row.dataset() == dataset
                    && row.meta().row_key == row_key
                    && row.meta().version == version
            })
            .cloned()
            .collect();
        as_assessed(&mut rows, &held.assessments, 0);
        Ok(rows)
    }

    fn assess(&self, assessments: &[Assessment]) -> Result<()> {
        let mut held = self.lock();
        let logged = assessments
            .iter()
            .map(|a| {
                (
                    crate::store::CONTROL_ASSESSMENT,
                    crate::store::assessment_body(a),
                    a.at_ns,
                )
            })
            .collect();
        self.log_control(&mut held, logged)?;
        held.assessments.extend(assessments.iter().cloned());
        Ok(())
    }

    fn assessments(&self) -> Result<Vec<Assessment>> {
        Ok(self.lock().assessments.clone())
    }

    fn adopt(&self) -> Result<u64> {
        let mut held = self.lock();
        if held.epoch == 0 {
            held.epoch = 1;
        }
        Ok(self.fence.adopt_once(held.epoch))
    }

    fn epoch(&self) -> u64 {
        self.fence.epoch()
    }

    fn take_over(&self, _by: &meridian_changes::TookOver) -> Result<u64> {
        let mut held = self.lock();
        held.epoch = held.epoch.max(1) + 1;
        self.fence.adopt(held.epoch);
        Ok(held.epoch)
    }

    fn forget_taken(&self) {
        self.fence.forget_taken();
    }

    fn head_epoch(&self) -> Result<u64> {
        Ok(self.lock().epoch.max(1))
    }

    /// No generation and no second member here: its epoch at generation 0,
    /// written out, never a trait default (review-b2-part1 F10).
    fn token(&self) -> meridian_changes::token::Token {
        meridian_changes::token::Token {
            generation: 0,
            epoch: self.epoch(),
        }
    }

    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        Ok(meridian_changes::held::Shown::of(
            meridian_changes::token::Token {
                generation: 0,
                epoch: self.head_epoch()?,
            },
            held,
        ))
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        use meridian_changes::{ReadChangesReply, ReadError};
        let held = self.lock();
        let epoch = held.epoch.max(1);
        if partition == meridian_changes::CONTROL {
            let head = held.control.len() as u64;
            let lowest_kept = u64::from(head > 0);
            meridian_changes::check_kept(after, lowest_kept, head)?;
            let mut page = meridian_changes::Page::new(most_bytes);
            for change in held.control.iter().filter(|c| c.sequence > after) {
                if !page.take(change.clone()) {
                    break;
                }
            }
            return Ok(ReadChangesReply {
                changes: page.changes,
                head,
                lowest_kept,
                epoch,
                after_sequence: 0,
            });
        }
        let head = *held
            .heads
            .get(partition)
            .ok_or_else(|| ReadError::UnknownPartition(partition.to_string()))?;
        let kept_from = held.kept_from.get(partition).copied().unwrap_or(1);
        let lowest_kept = if head >= kept_from { kept_from } else { 0 };
        meridian_changes::check_kept(after, lowest_kept, head)?;
        let origin = meridian_changes::origin();
        let written = |sequence: u64| {
            held.epochs
                .get(&(partition.to_string(), sequence))
                .copied()
                .unwrap_or(epoch)
        };
        let from = after.max(kept_from.saturating_sub(1));
        let mut changes: Vec<meridian_changes::Change> = held
            .rows
            .iter()
            .filter(|row| row.dataset() == partition && row.meta().sequence > from)
            .map(|row| {
                crate::store::row_change(partition, row, written(row.meta().sequence), origin)
            })
            .chain(
                held.served
                    .iter()
                    .filter(|served| served.dataset == partition && served.last_sequence > from)
                    .map(|served| {
                        crate::store::served_change(served, written(served.last_sequence), origin)
                    }),
            )
            .collect();
        changes.sort_by_key(|change| change.sequence);
        let mut page = meridian_changes::Page::new(most_bytes);
        for change in changes {
            if !page.take(change) {
                break;
            }
        }
        Ok(ReadChangesReply {
            changes: page.changes,
            head,
            lowest_kept,
            epoch,
            after_sequence: 0,
        })
    }
}

/// What a served batch leaves: its subjects and the fields it carried.
pub(crate) fn served_of(
    dataset: &str,
    rows: &[Observation],
    first: u64,
    last: u64,
    readers: &[String],
    now_ns: i64,
) -> Served {
    let mut subjects: Vec<String> = rows.iter().flat_map(|r| r.subjects()).collect();
    subjects.sort();
    subjects.dedup();
    let mut fields: Vec<String> = rows
        .iter()
        .flat_map(|r| {
            meridian_domain::lake::fields_of(r.data_type().name())
                .iter()
                .map(|f| f.to_string())
        })
        .collect();
    fields.sort();
    fields.dedup();
    Served {
        dataset: dataset.to_string(),
        first_sequence: first,
        last_sequence: last,
        subjects,
        fields,
        readers: readers.to_vec(),
        at_ns: now_ns,
    }
}
