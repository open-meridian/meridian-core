//! A range's split in the ownership record (M2 2.2; section 6.1 of the
//! resilience spec; DL 2026-12-22, "a split range in the ownership record",
//! and "three follow-ups to the split ruling"). The store's split is one
//! transaction and cannot abort, so it is made first and the record's after
//! it: the range's row there deleted and one made for each child, by the
//! holder of the seat of the group that writes it
//! ([`meridian_changes::assignment::Change::Split`]).
//!
//! - **Before the store's split** the range's row is read
//!   ([`PostgresStore::split_read`]): a range the record does not place
//!   here is not split.
//! - **Between the two** -- its writer stopped, the store's commit not
//!   answered, the record silent, the row under a move -- the split is
//!   *owed*: the next write to the range's dataset, its next split or the
//!   next take of the seat makes it, the store asked whether it has the
//!   split and the row read afresh each time, and after it each split of
//!   its children the store has. None of those fails for it. Until then a
//!   child is written on as its parent was
//!   ([`PostgresStore::learn_from_record`]), and neither moves nor splits.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use meridian_changes::as_read::in_time;
use meridian_changes::assignment::{self, Assigned, Change, Item, Mover, NotSet};
use meridian_changes::moves::points;
use meridian_changes::seat::silent;
use meridian_clock::Deadline;

use super::placing::{Placing, LAKE};
use super::*;
use crate::partition_moves::{held, OpenRecord};

/// How long an owed split tried and not made is left before a write tries
/// it again: a record that does not answer costs one write in that long its
/// wait, never every write.
const TRIED_AGAIN_AFTER_NS: i64 = 3_000_000_000;

/// The ranges whose split the record does not hold yet, each with when it
/// may be tried again.
#[derive(Default)]
pub(super) struct OwedSplits(std::sync::Mutex<BTreeMap<String, i64>>);

impl OwedSplits {
    fn held(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, i64>> {
        self.0.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// `parent`'s split owed, said once however often it is tried.
    fn owe(&self, parent: &str, tried: bool, why: &str) {
        let at = meridian_changes::now_ns() + if tried { TRIED_AGAIN_AFTER_NS } else { 0 };
        if self.held().insert(parent.to_string(), at).is_none() {
            tracing::warn!(
                range = parent,
                why,
                "a range's split is not in the ownership record yet: a write to one of its \
                 ranges, or the next take of the seat, records it"
            );
        }
    }
}

/// When a write's asks of the record end: what is left of its deadline
/// ([`meridian_changes::moves::hold_now`]), read on the write's own thread.
fn the_writes_end() -> Deadline {
    Deadline::after(meridian_changes::moves::hold_now())
}

/// A session `open` makes on the record, its statements bounded by what is
/// left until `end`, never past the bound the session has; none once
/// nothing is left. Its connect is bounded by its own timeout.
fn ending_by(open: &OpenRecord, end: Deadline) -> std::result::Result<postgres::Client, String> {
    let left = || match end.left().as_millis() as i64 {
        0 => Err("the write's deadline is too near to ask it".to_string()),
        left => Ok(left),
    };
    left()?;
    let mut client = open()?;
    client
        .execute(
            "SELECT set_config('statement_timeout',
                    CASE WHEN setting::bigint = 0 THEN $1::bigint
                         ELSE least(setting::bigint, $1::bigint) END::text, false)
               FROM pg_settings WHERE name = 'statement_timeout'",
            &[&left()?],
        )
        .map_err(|failed| format!("the session's statement_timeout: {failed}"))?;
    Ok(client)
}

fn item(name: &str) -> Item {
    Item {
        store: LAKE.into(),
        item: name.to_string(),
    }
}

/// The two ranges a split of `parent` makes; none where it holds one hash
/// value.
fn children_of(parent: &str) -> Option<[String; 2]> {
    let (dataset, lo, hi) = crate::range::parse(parent);
    let ((lo_a, hi_a), (lo_b, hi_b)) = crate::range::halves(lo, hi)?;
    Some([
        crate::range::id(dataset, lo_a, hi_a),
        crate::range::id(dataset, lo_b, hi_b),
    ])
}

/// The nearest range `partition` was split from that the record still holds
/// a row of, with that row: its split is owed there.
pub(crate) fn owed_above(
    client: &mut postgres::Client,
    partition: &str,
) -> std::result::Result<Option<(String, Assigned)>, String> {
    for above in crate::range::lineage(partition).into_iter().skip(1) {
        if let Some(row) = assignment::now(client, &item(&above))? {
            return Ok(Some((above, row)));
        }
    }
    Ok(None)
}

impl PostgresStore {
    /// `partition`'s row in the record, read before its split; none where
    /// there is nothing to record: no record wired, or a lake of one writer
    /// group whose dataset a release that placed none there began since the
    /// seed.
    /// Refused, nothing split, where the record holds no row of it, or one
    /// under a move or naming another group or database; to be asked again
    /// where the record does not answer, or still owes the split that made
    /// it.
    pub(super) fn split_read(&self, partition: &str) -> Result<Option<Assigned>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let dataset = crate::range::dataset_of(partition);
        self.finish_owed_splits(&mut self.conn()?, &[dataset]);
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "{partition} is not split: the control database's row of it cannot be read \
                 ({words}): ask again"
            ))
        };
        let (open, of) = (Arc::clone(&placing.open), partition.to_string());
        let (above, read) = in_time(move || {
            let mut client = open().map_err(|failed| silent(&failed))?;
            let above = owed_above(&mut client, &of)?;
            Ok((above, assignment::now(&mut client, &item(&of))?))
        })
        .map_err(unread)?;
        if let Some((above, _)) = above {
            return Err(StoreError::Unavailable(format!(
                "{partition} is not split: the ownership record does not hold the split of \
                 {above} that made it yet: ask again in a moment"
            )));
        }
        let refused = |words: String| StoreError::FailedPrecondition {
            field: "partition",
            words: format!("{partition} is not split: the ownership record {words}"),
        };
        match &read {
            None if self.groups.several() => {
                return Err(refused(
                    "holds no row for it, and only a range it places is split. Next: run the \
                     lake's migrate again, as an upgrade does, which seeds a row for each range \
                     the lake holds, then split it"
                        .into(),
                ))
            }
            None => {}
            Some(row) => {
                if let Some((group, database)) = row.moving_to {
                    return Err(refused(format!(
                        "holds it moving to writer group {group} in database {database}: ask \
                         again once its move has ended"
                    )));
                }
                if (row.writer_group, row.database) != (self.groups.mine(), Some(self.database)) {
                    let databases = self.linked.get().map_or(1, Vec::len) as u32;
                    let next = row
                        .database
                        .filter(|d| *d != self.database)
                        .map_or_else(String::new, |d| {
                            held::split_where_it_is(partition, d, self.groups.count(), databases)
                        });
                    return Err(refused(format!(
                        "places it in writer group {} in database {}, not in group {} in \
                         database {}{next}",
                        row.writer_group,
                        row.database
                            .map_or_else(|| "none".to_string(), |d| d.to_string()),
                        self.groups.mine(),
                        self.database
                    )));
                }
            }
        }
        // What a test arms to change the row between this read and the split.
        points::reached("lake.split.read", partition).map_err(StoreError::Unavailable)?;
        Ok(read)
    }

    /// `parent`'s split, committed in this database, made in the record from
    /// its row as `read` before it. The split stands whatever this meets,
    /// its commit having waited for the standby: not made, it is owed.
    pub(super) fn split_recorded(&self, parent: &str, children: &[String; 2], read: Assigned) {
        let Some(placing) = self.placing.get() else {
            return;
        };
        // What a test arms to stop a writer between the two.
        if let Err(stopped) = points::reached("lake.split.committed", parent) {
            return self.owed_splits.owe(parent, false, &stopped);
        }
        let Some(by) = (placing.seated)() else {
            return self
                .owed_splits
                .owe(parent, false, "this writer holds no seat there");
        };
        let split = Change::Split {
            read,
            children: children.clone(),
        };
        if let Err(not) = assignment::set(&placing.asks, &placing.open, &item(parent), &split, &by)
        {
            self.owed_splits.owe(parent, true, &not.to_string());
        }
    }

    /// `parent`'s split whose commit here was not answered, owed as one that
    /// landed is: whether it did is read before the record is written
    /// ([`Self::split_here`]).
    pub(super) fn split_unanswered(&self, parent: &str, why: &StoreError) {
        self.owed_splits.owe(parent, false, &why.to_string());
    }

    /// The ranges this database holds split. Refused while another session
    /// holds the row of one of `due`, as a split does whose commit is under
    /// way, its connection lost.
    fn split_here(
        &self,
        conn: &mut Connection,
        due: &[String],
    ) -> std::result::Result<BTreeSet<String>, postgres::Error> {
        if !due.is_empty() {
            conn.execute(
                "SELECT 1 FROM lake_partition WHERE dataset = ANY($1) FOR KEY SHARE NOWAIT",
                &[&due],
            )?;
        }
        let split = conn.query(
            "SELECT dataset FROM lake_partition WHERE closed_at IS NOT NULL",
            &[],
        )?;
        Ok(split.iter().map(|row| row.get(0)).collect())
    }

    /// Each split owed of a range of `datasets`, due again, made in the
    /// record under this writer's seat, where this database, asked on
    /// `conn`, holds it; one it does not is owed no more. One not made stays
    /// owed, and its caller goes on.
    pub(super) fn finish_owed_splits(&self, conn: &mut Connection, datasets: &[&str]) {
        // Within the write's own deadline ([`ending_by`]).
        if self.owed_splits.held().is_empty() || meridian_changes::moves::hold_now().is_zero() {
            return;
        }
        let now = meridian_changes::now_ns();
        let next = now + TRIED_AGAIN_AFTER_NS;
        let due: Vec<String> = {
            let mut owed = self.owed_splits.held();
            // Each taken by one write alone: those beside it go on. One due
            // later than it could have been put off to was so before the
            // clock went back, and is due.
            owed.iter_mut()
                .filter(|(parent, at)| {
                    (**at <= now || **at > next)
                        && datasets.contains(&crate::range::dataset_of(parent))
                })
                .map(|(parent, at)| {
                    *at = next;
                    parent.clone()
                })
                .collect()
        };
        if due.is_empty() {
            return;
        }
        let Some(placing) = self.placing.get() else {
            return;
        };
        let split = match self.split_here(conn, &due) {
            Ok(split) => split,
            Err(failed) => {
                tracing::debug!(?due, %failed, "splits owed still: not read here");
                return;
            }
        };
        let (made, never): (Vec<_>, Vec<_>) = due.into_iter().partition(|at| split.contains(at));
        for parent in never {
            tracing::info!(range = parent, "a range's split was not made: none is owed");
            // But one owed again since it was read.
            self.owed_splits
                .held()
                .retain(|owed, at| *owed != parent || *at != next);
        }
        if let Some(by) = (placing.seated)() {
            self.finish(placing, made, &split, &by);
        }
    }

    /// The ranges split in this database whose row the take `by` still
    /// answered with, beside every one split here: the ownership record owes
    /// the split of each, whoever made it. Asked of this database alone.
    fn taken_unsplit(
        &self,
        conn: &mut Connection,
        by: &meridian_changes::TookOver,
    ) -> Result<(Vec<String>, BTreeSet<String>)> {
        let held: BTreeSet<&str> = by
            .items
            .iter()
            .filter(|held| held.assigned.database == Some(self.database))
            .map(|held| held.item.as_str())
            .collect();
        if held.is_empty() {
            return Ok(Default::default());
        }
        let split = self.split_here(conn, &[]).map_err(unavailable)?;
        let owed = split.iter().filter(|range| held.contains(range.as_str()));
        Ok((owed.cloned().collect(), split))
    }

    /// Each split `by`'s raise here found owed ([`Self::taken_unsplit`])
    /// left for the next write of its dataset, on the look's own connection
    /// and with the record not asked: every writer waits for the look (DL
    /// 2026-12-24 22:37, 4).
    pub(super) fn owe_taken_splits(
        &self,
        conn: &mut Connection,
        by: &meridian_changes::TookOver,
    ) -> Result<()> {
        for parent in self.taken_unsplit(conn, by)?.0 {
            self.owed_splits
                .owe(&parent, false, "found at this writer's raise");
        }
        Ok(())
    }

    /// At this writer's take of its seat, `by`: each split owed
    /// ([`Self::taken_unsplit`]) made now under the seat as this take holds
    /// it. Where this writer's seat is not `by`'s to the token, or nothing
    /// is wired, it is left owed for the next write. The take never fails
    /// for it.
    pub(super) fn finish_taken_splits(
        &self,
        mut conn: Connection,
        by: &meridian_changes::TookOver,
    ) {
        // Not read: owed already, by its raise.
        let (owed, split) = self.taken_unsplit(&mut conn, by).unwrap_or_else(|failed| {
            tracing::warn!(%failed, "the ranges split here were not read at the take");
            Default::default()
        });
        // Not held while the record is asked.
        drop(conn);
        if owed.is_empty() {
            return;
        }
        let seated = self
            .placing
            .get()
            .and_then(|placing| Some((placing, (placing.seated)()?)))
            .filter(|(_, seated)| by.token == Some(seated.seat));
        match seated {
            Some((placing, seated)) => self.finish(placing, owed, &split, &seated),
            None => {
                for parent in owed {
                    self.owed_splits.owe(
                        &parent,
                        false,
                        "this writer's seat is not wired as it took it",
                    );
                }
            }
        }
    }

    /// Each of `parents`' splits made in the record by `by`, and after each
    /// that of a range it made which is in `split`, those split here, until
    /// none is: a record restored to before several splits holds the
    /// outermost range alone. Those not made are left owed: every one after
    /// a record that did not answer, untried.
    fn finish(
        &self,
        placing: &Placing,
        parents: Vec<String>,
        split: &BTreeSet<String>,
        by: &Mover,
    ) {
        let mut unanswered: Option<String> = None;
        let mut left = VecDeque::from(parents);
        while let Some(parent) = left.pop_front() {
            if let Some(why) = &unanswered {
                self.owed_splits.owe(&parent, true, why);
                continue;
            }
            match self.finish_one(placing, &parent, by) {
                Ok(()) => {
                    self.owed_splits.held().remove(&parent);
                    tracing::info!(range = parent, "a range's split is in the ownership record");
                    for child in children_of(&parent).into_iter().flatten() {
                        if split.contains(&child) && !left.contains(&child) {
                            left.push_back(child);
                        }
                    }
                    // What a test arms to silence the record between two.
                    if let Err(silenced) = points::reached("lake.split.recorded", &parent) {
                        unanswered = Some(silenced);
                    }
                }
                Err(not) => {
                    let why = not.to_string();
                    tracing::debug!(range = parent, why, "a range's split is owed still");
                    self.owed_splits.owe(&parent, true, &why);
                    unanswered = (!not.refused()).then_some(why);
                }
            }
        }
    }

    /// `parent`'s split made in the record from its row as it is now; made
    /// already where there is none.
    fn finish_one(
        &self,
        placing: &Placing,
        parent: &str,
        by: &Mover,
    ) -> std::result::Result<(), NotSet> {
        let end = the_writes_end();
        let (asked, of) = (Arc::clone(&placing.open), item(parent));
        let read = in_time(move || {
            let mut client = ending_by(&*asked, end).map_err(|failed| silent(&failed))?;
            assignment::now(&mut client, &of)
        })
        .map_err(NotSet::Failed)?;
        let (Some(read), Some(children)) = (read, children_of(parent)) else {
            return Ok(());
        };
        if read.moving_to.is_some() {
            return Err(NotSet::Refused(format!(
                "the ownership record holds {parent} moving: its move ends first"
            )));
        }
        // Its row as this member's group and database hold it: another's is
        // refused by the record, compared as read here.
        let read = Assigned {
            writer_group: self.groups.mine(),
            database: Some(self.database),
            ..read
        };
        let split = Change::Split { read, children };
        let asked = Arc::clone(&placing.open);
        let open: Arc<OpenRecord> = Arc::new(move || ending_by(&*asked, end));
        // No later than the write's own end, a record that does not answer
        // with it.
        meridian_changes::answering::until(end, || {
            assignment::set(&placing.asks, &open, &item(parent), &split, by).map(|_| ())
        })
    }
}
