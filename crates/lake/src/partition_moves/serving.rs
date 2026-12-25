//! The mover's part in its process: the sweep's moves toward the count now,
//! and how each ended logged. One asked over the bus is [`super::request`]'s.

use super::*;

/// A dataset [`Mover::begin`] marked as under way, freed as this is
/// dropped: however its move ended, or stopped before it began.
pub(super) struct UnderWay<'a>(&'a Mover, &'a str);

impl<'a> UnderWay<'a> {
    pub(super) fn until_dropped(mover: &'a Mover, partition: &'a str) -> Self {
        Self(mover, crate::range::dataset_of(partition))
    }
}

impl Drop for UnderWay<'_> {
    fn drop(&mut self) {
        let marked = self.0.under_way.lock();
        let mut marked = marked.unwrap_or_else(std::sync::PoisonError::into_inner);
        marked.remove(self.1);
    }
}

impl Mover {
    /// The moves a changed count of writer groups calls for (section 6.8,
    /// Triggers; question 10): each open range whose row names another
    /// group than its dataset's rendezvous owner at the count now, moved to
    /// it one at a time, by_hand false; each record logged. A range a move
    /// is under way in is left to it. Says what each move ended as.
    pub fn rebalance(&self) -> Vec<Ended> {
        // Each move the record holds `moving` that no mover is under way of
        // -- its mover stopped, or its abort not made -- finished or undone
        // from the record first (M2 4.2, Crashes).
        let (mut ended, held, mut silent) = self.finished_or_held();
        // A range left as it is just now, held or not read, is not moved by
        // the count in the same sweep.
        let mut seen = held;
        for (d, store) in self.stores.iter().enumerate() {
            if silent.contains(&d) {
                continue;
            }
            let ranges = match store.ranges() {
                Ok(ranges) => ranges,
                Err(failed) => {
                    silent.insert(d);
                    tracing::warn!(%failed, "the lake's ranges were not read");
                    continue;
                }
            };
            for (partition, closed, _) in ranges {
                if closed || !seen.insert(partition.clone()) || !self.begin(&partition) {
                    continue;
                }
                // Decided and run under the one-at-a-time lock, the moves by
                // hand read then, so a move by hand that ended a moment ago
                // is never undone (the review's C8).
                let under_way = UnderWay::until_dropped(self, &partition);
                let alone = self.one.lock().expect("moves poisoned");
                let done = self.rebalance_one(&partition, &mut silent);
                if let Some(Ok(done)) = &done {
                    self.log(done);
                }
                drop(alone);
                drop(under_way);
                match done {
                    Some(Ok(done)) => ended.push(done),
                    Some(Err(failed)) => tracing::warn!(
                        partition,
                        %failed,
                        "a range's move by the changed count stopped: the source still owns it"
                    ),
                    None => {}
                }
            }
        }
        let _alone = self.one.lock().expect("moves poisoned");
        self.let_go_by_rows();
        ended
    }

    /// `partition` moved where the count now places it, or opened in its
    /// owner's home: its move's ending, or none where it stays, as it does
    /// while a database that may hold it is in `silent`.
    fn rebalance_one(&self, partition: &str, silent: &mut Silent) -> Option<Result<Ended>> {
        if silent.contains(&0) {
            return None;
        }
        // Where a deployment admin moved a range by hand, it stays (section
        // 6.8), and so do the ranges split from it since (C8): only a count
        // lowered past its group moves it again.
        let by_hand = match self.stores[0].moved_by_hand() {
            Ok(by_hand) => by_hand,
            Err(failed) => {
                silent.insert(0);
                tracing::warn!(%failed, "the moves by hand were not read: no range moved by the count");
                return None;
            }
        };
        let away = match self.misplaced(partition, silent) {
            Ok(away) => away,
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's databases were not read");
                return None;
            }
        };
        // Its owner's database holds it behind another, or a move's open is
        // owed there: moved there, its group kept.
        if let Some(away) = away {
            // Home from a database it is still written in -- the count of
            // databases raised -- only once every member reads both (ruled
            // 2026-11-15). A move that let it go there already, its open
            // owed, is finished.
            let written_there = self.stores[away.1]
                .range_tip(partition)
                .ok()
                .flatten()
                .is_some_and(|tip| !tip.let_go);
            if written_there && (self.left_away(partition, away) || !self.rolled_out(partition)) {
                return None;
            }
            if !self.target_ready(partition, away.0) {
                return None;
            }
            return Some(self.run_alone(partition, away.0, &Asked::default(), Some(away)));
        }
        let now = match self.owner_now(partition) {
            Ok(Some((now, _))) => now,
            Ok(None) => return None,
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's owner was not read");
                return None;
            }
        };
        let wanted = meridian_changes::groups::owner(
            crate::range::dataset_of(partition),
            self.groups.count(),
        );
        // Its lineage may be in a silent database alone, and with it that an
        // admin placed it by hand: it stays until that database answers.
        if !silent.is_empty() && super::held::of_a_split(partition) {
            return None;
        }
        // Its lineage as the database it was split in holds it: the longest.
        let lineage = self
            .stores
            .iter()
            .filter_map(|store| store.lineage_of(partition).ok())
            .max_by_key(Vec::len)
            .unwrap_or_else(|| vec![partition.to_string()]);
        let placed = lineage
            .iter()
            .find_map(|range| by_hand.get(range))
            .is_some_and(|group| *group == now && *group < self.groups.count());
        let at = self.number_of(self.database_of(now)) as u32;
        if now == wanted
            || placed
            || self.left_where_it_is(partition, (now, at), wanted)
            || !self.target_ready(partition, wanted)
        {
            return None;
        }
        Some(self.run_alone(partition, wanted, &Asked::default(), None))
    }

    /// Whether writer group `target`'s writer has taken over in its
    /// database: else a range is left to a later sweep -- the count raised,
    /// its writer not started -- never moved under an epoch no takeover
    /// recorded (the book's CI 43820357549).
    pub(super) fn target_ready(&self, partition: &str, target: u32) -> bool {
        match self.database_of(target).group_ready(target) {
            Ok(true) => true,
            Ok(false) => {
                tracing::info!(
                    partition,
                    target,
                    "a range is not moved yet: its writer group's writer has not taken over"
                );
                false
            }
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's target group was not read");
                false
            }
        }
    }

    /// How a move ended logged in the lake's `control` (database 0's), its
    /// finding beside an abort for a digest.
    pub fn log(&self, ended: &Ended) {
        let (records, at_ns) = match ended {
            Ended::Moved(moved) => (vec![(MOVED, moved.encode_to_vec())], moved.moved_at_ns),
            Ended::Aborted(aborted, finding) => {
                let mut records = vec![(ABORTED, aborted.encode_to_vec())];
                if let Some(finding) = finding {
                    records.push((meridian_changes::records::FINDING, finding.encode_to_vec()));
                }
                (records, aborted.aborted_at_ns)
            }
        };
        if let Err(failed) = self.stores[0].log_move(&records, at_ns) {
            tracing::warn!(%failed, "a move's record was not logged in the lake's control");
        }
    }
}
