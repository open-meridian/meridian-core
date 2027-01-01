//! M2 section 5 rule 5's bound on what a writer's hot layer answers from
//! memory: what each read and commit came of, what a commit confirms, and
//! the last check before an answer.

use std::collections::BTreeSet;
use std::sync::Arc;

use meridian_changes::timeline::raised;

use super::{ranges, HotStore};

/// What a read or a commit came of: the store databases, and the raises on
/// a new database timeline counted before it began. One a raise came after
/// may hold what the record lost.
#[derive(Default)]
pub(crate) struct Came {
    pub(super) from: BTreeSet<usize>,
    pub(super) timelines: u64,
    /// A read's datasets, each with the ranges its answer is held to.
    pub(super) ranges: Vec<(String, ranges::Ranges)>,
    /// What a commit was sent under.
    pub(super) sent: Option<meridian_changes::held::items::Sent>,
}

impl Came {
    /// `done`, a commit to `datasets` through `hot`, and what it came of.
    pub(super) fn of<T>(hot: &HotStore, datasets: &[&str], done: impl FnOnce() -> T) -> (T, Self) {
        let timelines = raised();
        let sent = hot.sent(datasets);
        let (done, from) = meridian_changes::held::noting(done);
        let came = Self {
            from,
            timelines,
            sent,
            ..Self::default()
        };
        (done, came)
    }
}

impl HotStore {
    /// Hold this writer's copy to M2 section 5 rule 5's bound, its seat's
    /// per store database: its latest rows and listings answer from memory
    /// only while those databases confirmed its token within one lease
    /// duration ([`meridian_changes::held::Seat`]). Over one database each
    /// commit through it confirms; over several, the spread confirms the
    /// database that admitted each (review-b2-part1 F5), given the same
    /// seat. And to each of their ranges' own heads beside it ([`super::ranges`]). A
    /// reader member's layer is never held to one (rules 6 and 7). Set once;
    /// a second is ignored.
    pub fn held_to(&self, seat: Arc<meridian_changes::held::Seat>) {
        let _ = self.ranges.set(ranges::items_of(&seat, &self.inner));
        let _ = self.bound.set(seat);
    }

    /// How many reads of its seat's head the bound made.
    pub fn head_reads(&self) -> u64 {
        self.bound.get().map_or(0, |seat| seat.head_reads())
    }

    /// Taken before a commit is sent: what it confirms if it is admitted,
    /// where the seat is over one database (over several, the spread's).
    pub(super) fn sending(&self) -> Option<meridian_changes::held::Sending> {
        let seat = self.bound.get().filter(|seat| !seat.several())?;
        seat.sending(seat.own())
    }

    /// A commit sent at `sending` was admitted at this writer's database.
    pub(super) fn confirmed(&self, sending: Option<meridian_changes::held::Sending>) {
        if let (Some(seat), Some(sending)) = (self.bound.get(), sending) {
            seat.confirmed(seat.own(), sending);
        }
    }

    /// The last check before an answer from memory of what `came` says it
    /// came of: within the bound of each of its store databases and of each
    /// range of its datasets, if held to one. A head showing a higher token drops everything held
    /// first (review-b2-part1 F3). The bound's own read of the head can
    /// meet a new database timeline: nothing taken before it is answered.
    pub(super) fn answers_from_memory(&self, came: &Came) -> bool {
        use meridian_changes::held::Answer;
        match self.bound.get().map(|seat| seat.answers_for(&came.from)) {
            None => came.timelines == raised(),
            Some(Answer::Memory) => {
                self.ranges_answer(came) && came.timelines == raised() && self.windows_hold(came)
            }
            Some(Answer::Record) => false,
            Some(Answer::Dropped) => {
                self.evict_all();
                false
            }
        }
    }
}
