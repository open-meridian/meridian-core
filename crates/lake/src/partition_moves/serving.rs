//! The mover's part in its process: the sweep's moves toward the count now,
//! and how each ended logged. One asked over the bus is [`super::request`]'s.

use super::*;

impl Mover {
    /// [`Self::look`], what each move ended as alone.
    pub fn sweep(&self) -> Vec<Ended> {
        self.look().ended
    }

    /// The control group's sweep, at start and again as
    /// [`looks::next_look`] says: each move the record holds `moving`
    /// finished or undone, and each open it owes made, whatever the count of
    /// writer groups (M2 4.2, Crashes); with several, the moves a changed
    /// count calls for after ([`Self::rebalance`]). Says what each move
    /// ended as, and how many it left standing.
    pub fn look(&self) -> Swept<Ended> {
        in_one_sweep(|| {
            if self.groups.several() {
                return self.rebalanced();
            }
            let (ended, _, silent, unfinished) = self.finished_or_held();
            let standing = self.left_standing(unfinished, &silent);
            Swept { ended, standing }
        })
    }

    /// How many of `left`, the ranges a sweep did not finish the moves of,
    /// it leaves standing ([`looks::left_standing`]): asked under the lock
    /// every move takes, so none of this mover's own is under way. Where the
    /// record did not answer the sweep it is asked no more: all of them
    /// stand, and with none seen left, how many do is not known.
    fn left_standing(&self, left: Option<BTreeSet<String>>, silent: &Silent) -> Option<usize> {
        let left = left?;
        let Some((open, seated)) = self.record.as_ref() else {
            return Some(0);
        };
        if silent.record {
            return (!left.is_empty()).then_some(left.len());
        }
        if left.is_empty() {
            return Some(0);
        }
        let _alone = self.one.lock().expect("moves poisoned");
        let item = |item| Item {
            store: "lake".into(),
            item,
        };
        let seat = Seat {
            store: "lake".into(),
            writer_group: 0,
            writer_groups: self.groups.count(),
        };
        let left = left.into_iter().map(item).collect();
        Some(looks::left_standing(open, seat, seated(), left))
    }

    /// What [`looks::sweep_forever`] is given to be woken by this mover.
    pub fn wake(&self) -> looks::Wake {
        self.wake.clone()
    }

    /// The sweep woken after a move by hand of `partition` that ended in an
    /// error, or whose abort the record does not hold yet.
    pub(super) fn wake_after(&self, partition: &str, ran: &Result<Ended>) {
        let stands = match ran {
            Ok(Ended::Moved(_)) => false,
            Ok(Ended::Aborted(..)) => {
                let left = Some([partition.to_string()].into());
                self.left_standing(left, &Silent::default()) != Some(0)
            }
            Err(_) => true,
        };
        if stands {
            self.wake.wake();
        }
    }

    /// [`Self::look`]'s with several writer groups, what each move ended as
    /// alone.
    pub fn rebalance(&self) -> Vec<Ended> {
        in_one_sweep(|| self.rebalanced()).ended
    }

    /// The moves a changed count of writer groups calls for (section 6.8,
    /// Triggers; question 10): each open range whose row names another
    /// group than its dataset's rendezvous owner at the count now, moved to
    /// it one at a time, by_hand false; each record logged. A range a move
    /// is under way in is left to it.
    fn rebalanced(&self) -> Swept<Ended> {
        // Each move the record holds `moving` that no mover is under way of
        // -- its mover stopped, or its abort not made -- finished or undone
        // from the record first (M2 4.2, Crashes).
        let (mut ended, held, mut silent, mut left) = self.finished_or_held();
        // A range left as it is just now, held or not read, is not moved by
        // the count in the same sweep.
        let mut seen = held;
        for (d, store) in self.stores.iter().enumerate() {
            if silent.holds(d) {
                continue;
            }
            let ranges = match store.ranges() {
                Ok(ranges) => ranges,
                Err(failed) => {
                    silent.databases.insert(d);
                    tracing::warn!(%failed, "the lake's ranges were not read");
                    continue;
                }
            };
            for (partition, closed, _) in ranges {
                if closed || !seen.insert(partition.clone()) {
                    continue;
                }
                let Some(under_way) = self.mark(&partition) else {
                    continue;
                };
                // Decided and run under the one-at-a-time lock, the moves by
                // hand read then, so a move by hand that ended a moment ago
                // is never undone (the review's C8).
                let alone = self.one.lock().expect("moves poisoned");
                let done = self.rebalance_one(&partition, &mut silent);
                if let Some(Ok(done)) = &done {
                    self.log(done);
                }
                drop(alone);
                drop(under_way);
                // One of the count's that did not move may stand too.
                let moved = matches!(done, None | Some(Ok(Ended::Moved(_))));
                if let Some(left) = left.as_mut().filter(|_| !moved) {
                    left.insert(partition.clone());
                }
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
        let alone = self.one.lock().expect("moves poisoned");
        self.let_go_by_rows();
        drop(alone);
        let standing = self.left_standing(left, &silent);
        Swept { ended, standing }
    }

    /// `partition` moved where the count now places it, or opened in its
    /// owner's home: its move's ending, or none where it stays, as it does
    /// while a database that may hold it is in `silent`.
    fn rebalance_one(&self, partition: &str, silent: &mut Silent) -> Option<Result<Ended>> {
        if silent.holds(0) {
            return None;
        }
        // Where a deployment admin moved a range by hand, it stays (section
        // 6.8), and so do the ranges split from it since (C8): only a count
        // lowered past its group moves it again.
        let by_hand = match self.stores[0].moved_by_hand() {
            Ok(by_hand) => by_hand,
            Err(failed) => {
                silent.databases.insert(0);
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
            if written_there
                && (self.left_away(partition, away, silent) || !self.rolled_out(partition))
            {
                return None;
            }
            if !self.target_ready(partition, away.0, silent) {
                return None;
            }
            return self.run_by_count(partition, away.0, Some(away), silent);
        }
        let now = match self.owner_now(partition, silent) {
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
        // A split's range alone came of another: its lineage as the database
        // it was split in holds it, the longest. That may be a silent one
        // alone, and with it that an admin placed the range by hand: it
        // stays until every database answers.
        let mut lineage = vec![partition.to_string()];
        if super::held::of_a_split(partition) {
            for (d, store) in self.stores.iter().enumerate() {
                match silent.ask(d, store, || store.lineage_of(partition)) {
                    Ok(held) if held.len() > lineage.len() => lineage = held,
                    Ok(_) => {}
                    Err(_) => return None,
                }
            }
        }
        let placed = lineage
            .iter()
            .find_map(|range| by_hand.get(range))
            .is_some_and(|group| *group == now && *group < self.groups.count());
        let at = self.number_of(self.database_of(now)) as u32;
        if now == wanted
            || placed
            || self.left_where_it_is(partition, (now, at), wanted)
            || !self.target_ready(partition, wanted, silent)
        {
            return None;
        }
        self.run_by_count(partition, wanted, None, silent)
    }

    /// [`Self::run_alone`] by the count, once the record answers for the
    /// range: one silent stops the sweep's moves at the first, not at each.
    fn run_by_count(
        &self,
        partition: &str,
        target: u32,
        away: Option<(u32, usize)>,
        silent: &mut Silent,
    ) -> Option<Result<Ended>> {
        if let Err(failed) = silent.ask_record(|| self.assigned_now(partition)) {
            tracing::warn!(partition, %failed, "a range is not moved by the count yet");
            return None;
        }
        Some(self.run_alone(partition, target, &Asked::default(), away))
    }

    /// Whether writer group `target`'s writer has taken over in its
    /// database: else a range is left to a later sweep -- the count raised,
    /// its writer not started -- never moved under an epoch no takeover
    /// recorded (the book's CI 43820357549).
    pub(super) fn target_ready(&self, partition: &str, target: u32, silent: &mut Silent) -> bool {
        let to = self.database_of(target);
        match silent.ask(self.number_of(to), to, || to.group_ready(target)) {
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
