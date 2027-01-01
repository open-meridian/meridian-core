//! A request addressed to this member's owner value (M5 5.2, 5.3): the
//! store says of each range it names whether this member serves it
//! ([`Store::answers_as_routed`]), before any work; a range let go is held
//! for its move's hold, and nothing is passed to another member.

use meridian_bus::routing::{self, asked};
use meridian_changes::owning::facts;

use super::*;
use crate::store::{unmarked, Result as StoreResult, ShardStamp, StoreError};

/// A write's rows as its request names them, for its refusals.
pub(super) struct AsSent<'a> {
    /// The request's field holding them, and each row's key, in order.
    pub(super) field: &'a str,
    pub(super) keys: &'a [(i16, String)],
    /// The place of each dataset's first row.
    pub(super) first: BTreeMap<String, usize>,
    /// The write as it was sent.
    pub(super) envelope: &'a Envelope,
}

/// The place of each dataset's first row in `rows`.
pub(super) fn first_rows(rows: &[Observation]) -> BTreeMap<String, usize> {
    let mut first = BTreeMap::new();
    for (at, row) in rows.iter().enumerate() {
        if let Some(source) = &row.meta().source {
            first.entry(source.dataset.clone()).or_insert(at);
        }
    }
    first
}

/// What a write is answered with that recorded its other datasets' rows and
/// not all of those `left`: each dataset left named where its first row
/// names it, so those rows alone are sent again, with a fixed key's own
/// field beside its. UNAVAILABLE; INVALID_ARGUMENT where every one left is a
/// fixed key's; or SHARD_FENCED where any is, by which a sidecar stands
/// down. With no retry-after, which says that nothing was recorded, and
/// never "not the owner", by which its asker would send the whole write
/// elsewhere.
fn left_to_ask(left: &[(String, StoreError)], said: &Said, sent: &AsSent) -> String {
    let mut named = Vec::new();
    let mut why = Vec::new();
    let mut fixed = 0;
    for (dataset, failed) in left {
        if let Some(at) = sent.first.get(dataset) {
            named.push(format!("{}[{at}].meta.source.dataset", sent.field));
        }
        if let Some(refused) = crate::store::key_fixed_refusal(failed, sent.field, sent.keys) {
            fixed += 1;
            let own = meridian_bus::read_refusal_status(&refused).map(|(_, fields, _)| fields);
            named.extend(own.unwrap_or_default());
        }
        why.push(format!("dataset {dataset}: {}", unmarked(failed)));
    }
    let done = said.reply.recorded + said.reply.restated + said.reply.unchanged;
    let words = format!(
        "{}. Ask again for these datasets' rows alone: the write's {done} other rows are \
         recorded, or served where nothing is kept",
        why.join("; ")
    );
    let shard_fenced = |(_, failed): &(_, _)| matches!(failed, StoreError::ShardFenced(_));
    if left.iter().any(shard_fenced) {
        let reason = meridian_pb::v1::RefusalReason::ShardFenced as i32;
        return meridian_bus::refusal_naming(reason, &named, words);
    }
    let status = match fixed == left.len() {
        true => meridian_bus::RefusalStatus::InvalidArgument,
        false => meridian_bus::RefusalStatus::Unavailable,
    };
    meridian_bus::refusal_with_status(status, &named, words)
}

/// `refused`, what a write not addressed to an owner value is answered with,
/// as it is said once some of its rows are recorded, here or by the group
/// they were handed to: a retry-after with no reason says that nothing was,
/// so it is left out, and the words say that some are. A reason's own figure
/// stays: OVERLOADED is sent again whole (ruled 2026-11-15). One refused as
/// past its deadline says that its attempt recorded nothing, true of the rows
/// it was given and not of the write: in words of the write's own. `unknown`:
/// whether a transaction of some of them ended with no answer.
pub(super) fn in_part(refused: String, said: &Said, unknown: bool) -> String {
    let recorded = !said.datasets.is_empty() || said.taken_short;
    let some = match (recorded, unknown) {
        (true, _) => "are recorded, and others not",
        (false, true) => "may be recorded",
        (false, false) => return refused,
    };
    let past = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
    if meridian_bus::read_refusal(&refused).is_some_and(|(reason, _)| reason == past) {
        return meridian_bus::refusal_with_status(
            meridian_bus::RefusalStatus::Unavailable,
            &meridian_bus::refusal_fields(&refused),
            format!(
                "some of this write's rows {some}: the rest were refused as past their \
                 caller's deadline"
            ),
        );
    }
    match meridian_bus::read_refusal_status(&refused) {
        Some((status, fields, why)) if meridian_bus::refusal_retry_after(&refused).is_some() => {
            let words = format!("some of this write's rows {some}: {why}");
            meridian_bus::refusal_with_status(status, &fields, words)
        }
        _ => refused,
    }
}

/// `write`, a write of rows delivered on `any`, as an act of this process's
/// own: answered as ever, never as a routed one. One addressed to an owner
/// value keeps its route.
// INTERIM(v32): a write of rows on `any` keeps its live path and the record hand-on, until the lake's record write is routed (A2)
pub(super) fn unrouted<T>(write: impl FnOnce() -> T) -> T {
    match asked::now() {
        Some(_) => write(),
        None => asked::within_own(write),
    }
}

/// Whether this request's caller waits no longer than its answer needs to
/// get back.
fn callers_time_is_over() -> bool {
    meridian_bus::read_after::deadline().is_some_and(|deadline| {
        let waits = deadline.saturating_duration_since(meridian_clock::steady_moment());
        routing::hold_budget(waits).is_zero()
    })
}

impl Lake {
    /// Record a checked batch addressed to this member's owner value into
    /// `said`: every row's range is this member's before any is written, or
    /// the whole write is refused. A range that leaves, or is held past the
    /// write's hold, while the write is made: with nothing recorded yet the
    /// whole write is refused as that says, naming where it went. Once a
    /// dataset is recorded, one that fails, whatever refused it, is left and
    /// the others are written still, until the caller's time is over; the
    /// refusal names those left ([`left_to_ask`]).
    // INTERIM(v32): a write naming a want, addressed to another group than 0, records its rows and leaves the want open, since wants are group 0's; until the spec says who settles it
    pub(super) fn record_as_routed(
        &self,
        by_dataset: BTreeMap<String, Vec<Observation>>,
        want_id: &str,
        shard: Option<&ShardStamp>,
        now: i64,
        said: &mut Said,
        sent: &AsSent,
    ) -> Result<(), String> {
        let refused = |failed| refusal_of(failed, sent.field, sent.keys);
        let hold = Hold::begun();
        for (dataset, rows) in &by_dataset {
            let ranges = self.ranges(dataset, rows).map_err(refused)?;
            self.first_look(&hold, &ranges).map_err(refused)?;
        }
        let mut left: Vec<(String, StoreError)> = Vec::new();
        for (dataset, rows) in by_dataset {
            if !said.datasets.is_empty() && callers_time_is_over() {
                let untried = "not tried: its caller's time is over".to_string();
                left.push((dataset, StoreError::Unavailable(untried)));
                continue;
            }
            let done = self.held_as_routed(
                &hold,
                || self.ranges(&dataset, &rows),
                || self.write_one(&dataset, rows.clone(), want_id, shard, now),
            );
            match done {
                Ok(done) => self.published(&dataset, &done, said),
                Err(failed) if !said.datasets.is_empty() => left.push((dataset, failed)),
                Err(failed) => return Err(refused(failed)),
            }
        }
        match left.is_empty() {
            true => Ok(()),
            false => {
                self.settle_own(want_id, said, sent, now);
                Err(left_to_ask(&left, said, sent))
            }
        }
    }

    /// The want a write recorded in part names, answered where the want's
    /// own dataset is among those `said` recorded, each whole: its rows are
    /// not asked for again. One whose dataset was left stays open.
    fn settle_own(&self, want_id: &str, said: &Said, sent: &AsSent, now: i64) {
        let own = |open: &OpenWant| said.datasets.contains_key(&open.event.dataset);
        let wants = self.wants.lock().expect("wants poisoned");
        let recorded = wants.open.get(want_id).is_some_and(own);
        drop(wants);
        if recorded {
            let (kind, by) = (WantChangeKind::Answered, publisher(sent.envelope));
            self.settle(want_id, &said.subjects, kind, 0, &by, now);
        }
    }

    /// `act` on `range` alone, a split's: checked, and held, as a routed
    /// write is, where the broker delivered the request.
    pub(super) fn of_range_as_routed<T>(
        &self,
        range: &str,
        mut act: impl FnMut() -> StoreResult<T>,
    ) -> StoreResult<T> {
        if !asked::delivered() {
            return act();
        }
        let ranges = [range.to_string()];
        let hold = Hold::begun();
        self.first_look(&hold, &ranges)?;
        self.held_as_routed(&hold, || Ok(ranges.to_vec()), act)
    }

    /// A request about no dataset, whose owner is the control partition's,
    /// where the broker delivered it. A read addressed to its group's
    /// readers is any member's that serves reads from that group's database,
    /// the writer's too (4.2): no token is asked of it, nor of a read on
    /// `any`.
    pub(super) fn control_as_routed(&self, topic: &str) -> Result<(), String> {
        let Some(row) = routing::row(topic).filter(|_| asked::delivered()) else {
            return Ok(());
        };
        let readers = routing::readers(self.groups.mine());
        let read_here = row.answerer == routing::Answerer::Readers
            && asked::now().is_none_or(|asked| asked.owner == readers);
        if row.key != routing::Key::Control || read_here {
            return Ok(());
        }
        self.store
            .answers_as_routed(meridian_changes::CONTROL, None)
            .map_err(StoreError::on_the_bus)
    }

    /// What a reader answers a read that needs the writer's own acts or
    /// memory (M5 5.3): "not the owner", naming the control partition's
    /// writer, which its asker asks next.
    ///
    /// One addressed to an owner value is named under the token it was
    /// routed by, which its asker follows to the segment beside it (5.4: "an
    /// equal token with another segment is the reader's answer"). One on
    /// `any` was routed by none: the writer and its token are the record's
    /// row's, since an asker follows no token below its map's; or the rule's
    /// group with no token where the record holds no row, and the read is to
    /// be asked again where the row is not read.
    pub(super) fn writers_to_answer(&self, topic: &str) -> String {
        let control = meridian_changes::CONTROL;
        let facts = match asked::now() {
            Some(asked) => {
                let routed = asked.routed(control).unwrap_or_default();
                asked::OwnershipFacts {
                    owner_generation: routed.generation,
                    owner_epoch: routed.epoch,
                    ..facts(control, None, None, Some(self.groups.mine()))
                }
            }
            None => match self.store.row_of_owner(control) {
                Ok(row) => {
                    let rule = meridian_changes::groups::owner(control, self.groups.count());
                    facts(control, None, row.as_ref(), Some(rule))
                }
                Err(unread) => return unread.on_the_bus(),
            },
        };
        asked::note(facts);
        asked::not_the_owner(format!(
            "{topic} needs the lake writer's own acts, and this member serves reads alone"
        ))
    }

    /// `act` on `ranges` tried until it is done, refused, or the hold is
    /// over: where a range is held, or the store's row of it says
    /// another group's, the store says whose it is by now -- the record's
    /// word, so a range its row has not caught up with is held until its
    /// head opens. A try whose outcome is not known is said in what refuses
    /// it after ([`StoreError::after_unknown`]).
    fn held_as_routed<T>(
        &self,
        hold: &Hold,
        ranges: impl Fn() -> StoreResult<Vec<String>>,
        mut act: impl FnMut() -> StoreResult<T>,
    ) -> StoreResult<T> {
        let mut unknown = None;
        self.tried_as_routed(hold, ranges, || {
            let tried = act();
            if let Err(StoreError::MayBeRecorded { failed, .. }) = &tried {
                unknown = Some(failed.clone());
            }
            tried
        })
        .map_err(|refused| match &unknown {
            Some(failed) => refused.after_unknown(failed),
            None => refused,
        })
    }

    fn tried_as_routed<T>(
        &self,
        hold: &Hold,
        ranges: impl Fn() -> StoreResult<Vec<String>>,
        mut act: impl FnMut() -> StoreResult<T>,
    ) -> StoreResult<T> {
        loop {
            let failed = match act() {
                Err(failed) if failed.is_held() => failed,
                Err(fenced @ StoreError::Fenced(_)) => {
                    self.store.says_owner(&ranges().unwrap_or_default());
                    return Err(fenced);
                }
                ended => return ended,
            };
            if let Err(unread) = self.read_owners_again() {
                tracing::debug!(%unread, "the ranges' owners were not read again");
            }
            match self.answers_ranges(&ranges()?, Some(&failed)) {
                Ok(()) | Err(StoreError::Held(_)) => {}
                Err(refused) => return Err(refused),
            }
            if !hold.lasts() {
                return Err(match failed {
                    StoreError::NotOwned { partition, .. } => StoreError::Held(format!(
                        "range {partition} is moving to this writer group and not open here yet: \
                         ask again in a moment"
                    )),
                    held => held,
                });
            }
            tracing::debug!(%failed, "a routed write held: tried again");
            hold.wait();
        }
    }

    /// The ranges `rows` of `dataset` go to, each once. Refused where one is
    /// not read ([`ranges_of_rows`]).
    fn ranges(&self, dataset: &str, rows: &[Observation]) -> StoreResult<Vec<String>> {
        let ranges = ranges_of_rows(self.groups, self.store.as_ref(), dataset, rows)?;
        let once: BTreeSet<_> = ranges.into_iter().collect();
        Ok(once.into_iter().collect())
    }

    /// Each of `ranges` this member's, before any work: one held -- between
    /// two of its group's databases -- is looked at again within `hold`, as
    /// one held at a try is.
    fn first_look(&self, hold: &Hold, ranges: &[String]) -> StoreResult<()> {
        loop {
            match self.answers_ranges(ranges, None) {
                Err(StoreError::Held(words)) if hold.lasts() => {
                    tracing::debug!(%words, "a routed write held: looked at again");
                    hold.wait();
                }
                answered => return answered,
            }
        }
    }

    fn answers_ranges(&self, ranges: &[String], tried: Option<&StoreError>) -> StoreResult<()> {
        for range in ranges {
            let tried = tried.map(|failed| match failed {
                StoreError::NotOwned { partition, group } if partition == range => *group,
                _ => self.groups.mine(),
            });
            self.store.answers_as_routed(range, tried)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A write of several datasets, one of which may be recorded, refused
    /// for another: no retry-after, which says that nothing was recorded.
    #[test]
    fn a_write_some_of_whose_rows_may_be_recorded_is_not_said_recorded_nowhere() {
        let status = meridian_bus::RefusalStatus::Unavailable;
        let refused = || meridian_bus::refusal_status_retrying(status, 1, "its owner is not read");
        let nothing = Said::default();
        assert_eq!(in_part(refused(), &nothing, false), refused());
        let said = in_part(refused(), &nothing, true);
        assert!(said.contains("rows may be recorded"), "{said}");
        assert_eq!(meridian_bus::refusal_retry_after(&said), None, "{said}");
        // Nor as past its deadline, whose words are of one attempt.
        let past = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
        let past = || meridian_bus::refusal(past, "this attempt recorded nothing");
        assert_eq!(in_part(past(), &nothing, false), past());
        let said = in_part(past(), &nothing, true);
        assert!(said.contains("rows may be recorded"), "{said}");
        assert!(!said.contains("recorded nothing"), "{said}");
    }
}
