//! Up to where a writer's memory has taken every row its database committed,
//! by partition: where an answer from memory is marked (the change-record
//! spec's section 5, rule 5). A place too low makes a catch-up longer; one
//! too high would lose its caller a row, so none is moved over a gap.
//!
//! - **It begins** at the head read before a dataset's first key is loaded:
//!   whatever is loaded after holds every row up to it.
//! - **It moves** with what commits told of, over a run with no gap: two
//!   commits can be taken in the other order.
//! - **It stays behind no longer than its dataset is quiet**: a gap that has
//!   outlasted as many later commits as a member runs at once is no commit
//!   still on its way, and the dataset is dropped from memory, place and all,
//!   to load again. One that no later commit follows stays: a commit whose
//!   answer was lost, made once the dataset was loaded again
//!   (`HotStore::unanswered`'s INTERIM).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};

use meridian_bus::read_after::{answering_after, behind};

use super::ranges::Ranges;
use super::{Came, HotStore};
use crate::range::{is_of, is_of_any};
use crate::row::Observation;
use crate::service::met_by_children;
use crate::store::{Recorded, Result, StoreError};

thread_local! {
    /// The heads the read this thread answers is marked at, once asked.
    static MARKED: RefCell<BTreeMap<String, u64>> = const { RefCell::new(BTreeMap::new()) };
}

/// The read this thread answers is marked at `heads`; at none as it begins.
pub(super) fn marked_at(heads: BTreeMap<String, u64>) {
    MARKED.with(|held| held.replace(heads));
}

/// Which row it is of all a dataset keeps: the ranges of a split number
/// apart, and its first subject names the range that numbered it.
pub(crate) fn row_place(row: &Observation) -> (String, String, u64) {
    let (dataset, subject) = (row.dataset(), row.subject());
    (dataset.into(), subject.into(), row.meta().sequence)
}

/// What was taken past a partition's place: each commit's run by its first
/// sequence, with its last.
type Above = BTreeMap<u64, u64>;

#[derive(Default)]
struct Dataset {
    /// Each partition's place; none while the heads they begin at are read.
    /// A partition with none was never written: 0.
    at: Option<BTreeMap<String, u64>>,
    above: BTreeMap<String, Above>,
    /// Its ranges as they stood before its first key was loaded.
    ranges: Ranges,
    /// Which beginning it is: a head read for one dropped since is no other's.
    begun: u64,
}

impl Dataset {
    fn place(&self, partition: &str) -> u64 {
        let at = self.at.as_ref().and_then(|at| at.get(partition));
        at.copied().unwrap_or(0)
    }

    fn holds(&self, partition: &str, sequence: u64) -> bool {
        let above = self.above.get(partition);
        sequence <= self.place(partition)
            || above
                .and_then(|above| above.range(..=sequence).next_back())
                .is_some_and(|(_, last)| sequence <= *last)
    }

    /// Moves each place over what follows it with no gap. False where a gap
    /// has outlasted `at_once` later commits.
    fn moved(&mut self, at_once: usize) -> bool {
        let Some(at) = &mut self.at else {
            return true;
        };
        self.above.retain(|partition, above| {
            let place = at.entry(partition.clone()).or_insert(0);
            while let Some(run) = above.first_entry().filter(|run| *run.key() <= *place + 1) {
                *place = (*place).max(run.remove());
            }
            !above.is_empty()
        });
        self.above.values().all(|above| above.len() < at_once)
    }
}

pub(super) struct Taken {
    /// Kept by nobody here: a reader member's layer, whose place is what its
    /// member has applied.
    pub(super) followed: bool,
    datasets: HashMap<String, Dataset>,
    begun: u64,
    /// How many commits a member runs at once.
    at_once: usize,
}

impl Taken {
    pub(super) fn new(at_once: usize) -> Self {
        Self {
            followed: false,
            datasets: HashMap::new(),
            begun: 0,
            at_once,
        }
    }

    /// Before a key of `dataset` is loaded: which beginning its heads are to
    /// be read for, or none where its places are known.
    pub(super) fn begins(&mut self, dataset: &str) -> Option<u64> {
        if self.followed {
            return None;
        }
        let next = self.begun + 1;
        let held = self.datasets.entry(dataset.into()).or_insert_with(|| {
            self.begun = next;
            Dataset {
                begun: next,
                ..Default::default()
            }
        });
        held.at.is_none().then_some(held.begun)
    }

    /// `read` for `begun`, its ranges and then its heads; none where they
    /// could not be. False where the dataset has no places still.
    pub(super) fn begin(
        &mut self,
        dataset: &str,
        begun: u64,
        read: Option<(Ranges, BTreeMap<String, u64>)>,
    ) -> bool {
        let Some(held) = self.datasets.get_mut(dataset) else {
            return false;
        };
        if held.at.is_none() && held.begun == begun {
            let Some((ranges, heads)) = read else {
                self.datasets.remove(dataset);
                return false;
            };
            held.at = Some(heads);
            held.ranges = ranges;
            // One whose gap is past its bound already is dropped by its next
            // commit.
            held.moved(self.at_once);
        }
        held.at.is_some()
    }

    /// Whether each partition a commit wrote while `dataset`'s places were
    /// read is one of `ranges`.
    fn written_within(&self, dataset: &str, ranges: &Ranges) -> bool {
        let written = self.datasets.get(dataset).map(|held| held.above.keys());
        let is_one = |of: &String| ranges.iter().any(|(range, _)| range == of);
        written.is_none_or(|mut written| written.all(is_one))
    }

    /// Whether memory has row `at` of `done`, a commit to `dataset`: a write
    /// sent again answers rows already recorded.
    pub(super) fn holds(&self, dataset: &str, done: &Recorded, at: usize) -> bool {
        self.datasets.get(dataset).is_some_and(|held| {
            held.holds(
                partition_of(dataset, done, at),
                done.rows[at].meta().sequence,
            )
        })
    }

    /// One commit, `parts` of it, was taken into memory. False where the dataset is to be
    /// dropped from it.
    pub(super) fn took(&mut self, dataset: &str, parts: &[&Recorded]) -> bool {
        let Some(held) = self.datasets.get_mut(dataset) else {
            return true;
        };
        let mut runs: BTreeMap<&str, Above> = BTreeMap::new();
        let rows = parts
            .iter()
            .flat_map(|done| (0..done.rows.len()).map(move |at| (done, at)));
        for (done, at) in rows {
            let row = &done.rows[at];
            let (partition, sequence) = (partition_of(dataset, done, at), row.meta().sequence);
            if held.holds(partition, sequence) {
                continue;
            }
            let runs = runs.entry(partition).or_default();
            match runs.last_entry() {
                Some(mut run) if *run.get() + 1 == sequence => *run.get_mut() = sequence,
                _ => {
                    runs.insert(sequence, sequence);
                }
            }
        }
        for (partition, runs) in runs {
            held.above.entry(partition.into()).or_default().extend(runs);
        }
        held.moved(self.at_once)
    }

    /// The ranges of `dataset` its rows are held under, where it is held.
    pub(super) fn ranges(&self, dataset: &str) -> Option<Ranges> {
        let held = self.datasets.get(dataset).filter(|held| held.at.is_some());
        held.map(|held| Ranges::clone(&held.ranges))
    }

    pub(super) fn drop_dataset(&mut self, dataset: &str) {
        self.datasets.remove(dataset);
    }

    pub(super) fn drop_all(&mut self) {
        self.datasets.clear();
    }

    /// Where memory stands of every one of `datasets`; none where it has no
    /// place of one, or is behind the `read_after` of the read this thread
    /// answers.
    pub(super) fn heads_of(&self, datasets: &[String]) -> Option<BTreeMap<String, u64>> {
        let mut heads = BTreeMap::new();
        for dataset in datasets {
            let at = self.datasets.get(dataset)?.at.as_ref()?;
            heads.extend(
                at.iter()
                    .map(|(partition, place)| (partition.clone(), *place)),
            );
        }
        let Some(mut asked) = answering_after() else {
            return Some(heads);
        };
        asked
            .partitions
            .retain(|asked| is_of_any(&asked.partition, datasets));
        let reached = met_by_children(heads.clone()).into_iter().collect();
        behind(&asked, &reached).is_empty().then_some(heads)
    }

    /// Whether memory may answer a read of `datasets` on this thread: it is
    /// behind neither the read's mark nor its `read_after`.
    pub(super) fn answers(&self, datasets: &[String]) -> bool {
        if self.followed {
            return true;
        }
        let Some(heads) = self.heads_of(datasets) else {
            return false;
        };
        MARKED.with(|marked| {
            marked.borrow().iter().all(|(partition, mark)| {
                !datasets.iter().any(|dataset| is_of(partition, dataset))
                    || heads.get(partition).copied().unwrap_or(0) >= *mark
            })
        })
    }
}

/// The partition row `at` of `done` is in: its dataset's full range where
/// none is said.
pub(super) fn partition_of<'a>(dataset: &'a str, done: &'a Recorded, at: usize) -> &'a str {
    done.partitions.get(at).map_or(dataset, String::as_str)
}

impl HotStore {
    /// Whether memory's places of `dataset` are known, its ranges and heads read now
    /// where they are not: before a key of it is loaded.
    pub(super) fn begun(&self, dataset: &str) -> bool {
        let Some(begun) = self.layer().taken.begins(dataset) else {
            return true;
        };
        let read = self.ranges_now(dataset).and_then(|ranges| {
            let (heads, unread) = self.inner.heads_apart(&[dataset.to_string()]);
            unread.is_empty().then_some((ranges, heads))
        });
        let mut layer = self.layer();
        // First written, or split, since its ranges were read: what it is
        // held to lacks one, and its next load reads them again.
        let read = read.filter(|(ranges, _)| {
            self.ranges.get().is_none() || layer.taken.written_within(dataset, ranges)
        });
        layer.taken.begin(dataset, begun, read)
    }

    /// One commit's batches of a dataset, in the order they were numbered:
    /// their rows applied to what each key holds, but those memory has
    /// already, each key then held to the store databases it came of too,
    /// and its place moved on. One a raise on a new database timeline came
    /// after is not held: the record may have lost it.
    pub(crate) fn committed(&self, dataset: &str, parts: &[&Recorded], came: &Came) {
        let mut layer = self.layer();
        if came.timelines != layer.timelines {
            drop(layer);
            return self.evict_dataset(dataset);
        }
        for done in parts {
            let new = |at: &usize| !layer.taken.holds(dataset, done, *at);
            let new: Vec<usize> = (0..done.rows.len()).filter(new).collect();
            self.apply(
                &mut layer,
                dataset,
                new.iter().map(|at| &done.rows[*at]),
                &came.from,
            );
        }
        let kept = layer.taken.took(dataset, parts);
        let ranges = layer.taken.ranges(dataset);
        drop(layer);
        if !self.confirms(dataset, parts, came, ranges) || !kept {
            self.evict_dataset(dataset);
        }
    }

    /// The parts of one commit to `dataset` ended, each as it did.
    pub(super) fn ended<'a>(
        &self,
        dataset: &str,
        parts: impl Iterator<Item = &'a Result<Recorded>>,
        came: &Came,
    ) {
        let (mut done, mut failed) = (Vec::new(), Vec::new());
        parts.for_each(|part| match part {
            Ok(part) => done.push(part),
            Err(why) => failed.push(why),
        });
        self.committed(dataset, &done, came);
        for failed in failed {
            self.unanswered(dataset, failed);
        }
    }

    /// A write of `dataset` ended `failed`: where its answer was lost, what
    /// it committed is not known, and nothing of it is kept in memory.
    ///
    /// INTERIM(v33): a write whose answer was lost and which commits only after its dataset was loaded into memory again leaves memory short of its rows, no one telling it: a latest read naming no `read_after` past them is answered without them, marked below them, so a catch-up from its mark gives them. It lasts until the write is sent again, as many later commits to the dataset as a member runs at once, or the eviction of the key or the dataset, and so has no bound in a dataset written no more; ended by comparing the dataset's place with the record's head once the write's time is over
    pub(super) fn unanswered(&self, dataset: &str, failed: &StoreError) {
        if matches!(
            failed,
            StoreError::Unavailable(_)
                | StoreError::RecordUnread(_)
                | StoreError::MayBeRecorded { .. }
        ) {
            self.evict_dataset(dataset);
        }
    }
}
