//! The mover's part in its process: a move asked over the bus, checked and
//! run, the sweep's moves toward the count now, and how each ended
//! journalled.

use super::*;

/// How a move ended journalled on `~control`, the book's own act, each
/// record once by its key.
pub fn journal(bus: &meridian_bus::Bus, store: &dyn Store, ended: &Ended) {
    let mut owed = Vec::new();
    match ended {
        Ended::Moved(moved) => owed.push(crate::control::Owed {
            // Keyed by when it moved, so a move back and forth is recorded
            // each time (the review's C8).
            key: format!(
                "control-record:partition-moved:{}:{}",
                moved.partition, moved.moved_at_ns
            ),
            kind: MOVED,
            body: moved.encode_to_vec(),
            reason: format!(
                "partition {} moved from writer group {} to {}",
                moved.partition, moved.from_group, moved.to_group
            ),
        }),
        Ended::Aborted(aborted, finding) => {
            owed.push(crate::control::Owed {
                key: format!(
                    "control-record:partition-move-aborted:{}:{}",
                    aborted.partition, aborted.aborted_at_ns
                ),
                kind: ABORTED,
                body: aborted.encode_to_vec(),
                reason: format!(
                    "a move of partition {} to writer group {} did not switch",
                    aborted.partition, aborted.target_group
                ),
            });
            if let Some(finding) = finding {
                owed.push(crate::control::Owed {
                    key: format!(
                        "control-record:finding:move:{}:{}",
                        finding.partition, aborted.aborted_at_ns
                    ),
                    kind: meridian_changes::records::FINDING,
                    body: finding.encode_to_vec(),
                    reason: format!("an integrity finding: {}", finding.detail),
                });
            }
        }
    }
    let at_ns = match ended {
        Ended::Moved(moved) => moved.moved_at_ns,
        Ended::Aborted(aborted, _) => aborted.aborted_at_ns,
    };
    for record in &owed {
        match crate::control::journal_one(bus, store, record) {
            Ok(_) => {}
            // A member of a group past the first (an account's move aborted
            // there): kept where it writes, for the control partition's
            // group to journal (step 3d; `book_control_owed`).
            Err(StoreError::NotOwned { .. }) => {
                if let Err(failed) = store.owe_control(record, at_ns) {
                    tracing::warn!(key = record.key, %failed, "a move's record was not kept for control");
                }
            }
            Err(failed) => {
                tracing::warn!(key = record.key, %failed, "a move's record was not journalled on control")
            }
        }
    }
}

/// Serve [`MOVE_PARTITION`] (the control partition's group's member):
/// checked and answered at once, then run in the background, its record
/// journalled when it ends.
pub fn serve(bus: &Arc<meridian_bus::Bus>, store: &Arc<dyn Store>, mover: &Arc<Mover>) {
    let (bus2, store, mover) = (bus.clone(), store.clone(), mover.clone());
    bus.serve(MOVE_PARTITION, move |envelope| {
        let request: MoveBookPartitionRequest =
            crate::service::decode(&envelope, "meridian.v1.MoveBookPartitionRequest")?;
        let meta = envelope.meta.clone().unwrap_or_default();
        if meta.acting_for_subject.is_empty() {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::PermissionDenied,
                &[],
                "a move is a deployment admin's to make, and this is sent for nobody",
            ));
        }
        if request.reason.trim().is_empty() {
            return Err(meridian_bus::refusal_naming(
                meridian_pb::v1::RefusalReason::ReasonRequired as i32,
                &["reason".to_string()],
                "reason: a move says why",
            ));
        }
        if request.reason.chars().count() > 2_000 {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &["reason".to_string()],
                "reason: at most 2,000 characters",
            ));
        }
        let from = store
            .answers_as_routed(crate::store::CONTROL_PARTITION)
            .and_then(|()| mover.check(&request))
            .map_err(|failed| failed.on_the_bus())?;
        if !mover.begin(&request.partition) {
            return Err(StoreError::Precondition {
                field: "partition",
                words: format!(
                    "a move of {} is under way: ask again once it ends",
                    request.partition
                ),
            }
            .on_the_bus());
        }
        let started_at_ns = bus2.clock().now_ns();
        let asked = Asked {
            by_hand: true,
            moved_by: meta.acting_for_subject.clone(),
            reason: request.reason.clone(),
        };
        let (bus3, store, mover) = (bus2.clone(), store.clone(), mover.clone());
        std::thread::spawn(move || {
            match mover.run(&request.partition, request.target_group, &asked) {
                Ok(_) if mover.journalling.is_some() => {}
                Ok(ended) => journal(&bus3, store.as_ref(), &ended),
                Err(failed) => tracing::warn!(
                    partition = request.partition,
                    %failed,
                    "a partition's move stopped: the source still owns it"
                ),
            }
        });
        Ok((
            "meridian.v1.MoveBookPartitionReply".to_string(),
            MoveBookPartitionReply {
                from_group: from,
                started_at_ns,
            }
            .encode_to_vec(),
        ))
    });
}

/// A partition [`Mover::begin`] marked as under way: no more, once this is
/// dropped, whichever way out its move took.
pub(super) struct UnderWay<'a> {
    mover: &'a Mover,
    partition: &'a str,
}

impl Mover {
    pub(super) fn freed_after<'a>(&'a self, partition: &'a str) -> UnderWay<'a> {
        UnderWay {
            mover: self,
            partition,
        }
    }
}

impl Drop for UnderWay<'_> {
    fn drop(&mut self) {
        // A set of names is whole whoever panicked with it.
        let under_way = &self.mover.under_way;
        let mut under_way = under_way.lock().unwrap_or_else(|held| held.into_inner());
        under_way.remove(self.partition);
    }
}

/// The moves a changed count of writer groups calls for (section 6.8,
/// Triggers; question 10): each partition whose head names another group
/// than its rendezvous owner at the count now, moved to it one at a time,
/// warm-up first, by_hand false; each record journalled. A partition a move
/// is under way of is left to it. Says what each move ended as.
pub fn rebalance(bus: &meridian_bus::Bus, store: &dyn Store, mover: &Mover) -> Vec<Ended> {
    let count = mover.stores[0].partition_count().max(1);
    let mut ended = Vec::new();
    // Each head made since the start and not named yet -- a raised
    // `bor.partitions`, made by a member after this group's start -- named
    // its rendezvous owner at the count now, so a write handed for it is
    // handed on by the record's word, never refused as a guess (CI
    // 43636763392: "handed to this writer group, which does not own its
    // partition").
    for database in &mover.stores {
        if let Err(failed) = database.pin_owners() {
            tracing::warn!(%failed, "the partitions not named yet were not named");
        }
    }
    // Each pin reads its own database's heads into the view, the last read
    // winning: an aborted move's copy names the target's group. Read over
    // every database, by the record where it is wired, before the count is
    // compared (DL 2026-12-24 22:30, 3).
    if let Err(failed) = PostgresStore::read_owners_from(&mover.stores) {
        tracing::warn!(%failed, "the partitions' owners were not read");
    }
    // Each move the record holds `moving` that no mover is under way of --
    // its mover stopped, or its abort not made -- finished or undone from
    // the record first (M2 4.2, Crashes).
    let finished = mover.finish_or_undo();
    if mover.journalling.is_none() {
        for done in &finished {
            journal(bus, store, done);
        }
    }
    ended.extend(finished);
    for n in 0..count {
        let partition = crate::store::partition_named(n);
        if !mover.begin(&partition) {
            continue;
        }
        // Decided and run under the one-at-a-time lock, the moves by hand
        // read then, so a move by hand that ended a moment ago is never
        // undone (the review's C8).
        let freed = mover.freed_after(&partition);
        let alone = mover.one.lock().expect("moves poisoned");
        let done = rebalance_one(mover, &partition);
        if let Some(Ok(done)) = &done {
            journal(bus, store, done);
        }
        drop((alone, freed));
        match done {
            Some(Ok(done)) => ended.push(done),
            Some(Err(failed)) => tracing::warn!(
                partition,
                %failed,
                "a partition's move by the changed count stopped: the source still owns it"
            ),
            None => {}
        }
        if let Err(failed) = mover.let_go_copies(&partition) {
            tracing::warn!(partition, %failed, "a moved partition's copies were not let go");
        }
    }
    // Each account's move closed and never opened, opened: a close older
    // than two switches' bound, so a move under way finishes its own.
    let before = mover.clock.now_ns() - 2 * mover.settings.switch.as_nanos() as i64;
    crate::moves::finish_opens(bus, store, &mover.stores, &mover.settings, before);
    ended
}

/// The control group's sweep with one writer group, at start and each
/// minute after: each move the record holds `moving` finished or undone
/// from the record first, whatever the count of groups (M2 4.2, Crashes),
/// each finished one journalled; then each account's move closed and never
/// opened, opened (step 3d). With several groups, [`rebalance`] does both.
/// Answers the moves it finished.
pub fn sweep_one_group(bus: &meridian_bus::Bus, store: &dyn Store, mover: &Mover) -> Vec<Ended> {
    let finished = mover.finish_or_undo();
    if mover.journalling.is_none() {
        for done in &finished {
            journal(bus, store, done);
        }
    }
    let before = mover.clock.now_ns() - 2 * mover.settings.switch.as_nanos() as i64;
    crate::moves::finish_opens(bus, store, &mover.stores, &mover.settings, before);
    finished
}

/// `partition` moved where the count now places it, or opened in its
/// owner's home: its move's ending, or none where it stays.
fn rebalance_one(mover: &Mover, partition: &str) -> Option<Result<Ended>> {
    // Where a deployment admin moved a partition by hand, it stays (section
    // 6.8): only a count lowered past its group moves it again.
    let by_hand = match mover.stores[0].moved_by_hand() {
        Ok(by_hand) => by_hand,
        Err(failed) => {
            tracing::warn!(%failed, "the moves by hand were not read: no partition moved by the count");
            return None;
        }
    };
    let wanted = meridian_changes::groups::owner(partition, mover.groups.count());
    let (now, named) = match mover.placed_now(partition) {
        Ok(placed) => placed,
        Err(failed) => {
            tracing::warn!(partition, %failed, "a partition's owner was not read");
            return None;
        }
    };
    let placed = by_hand
        .get(partition)
        .is_some_and(|group| *group == now && *group < mover.groups.count());
    // Its owner kept, its records in another database than its owner's (a
    // raised database count, or a move's open owed): moved there, its
    // group unchanged.
    let away = match mover.misplaced(partition, now, named) {
        Ok(away) => away,
        Err(failed) => {
            tracing::warn!(partition, %failed, "a partition's databases were not read");
            return None;
        }
    };
    if (now == wanted || placed) && away.is_none() {
        return None;
    }
    // Home from a database it is still written in -- the count of databases
    // raised -- only once every member reads both (ruled 2026-11-15). A
    // move that let it go there already, its open owed, is finished.
    if let Some(d) = away {
        let written_there = mover.stores[d]
            .tip(partition)
            .ok()
            .flatten()
            .is_some_and(|tip| !tip.let_go);
        if written_there && !mover.rolled_out(partition) {
            return None;
        }
    }
    let target = if away.is_some() { now } else { wanted };
    // Its group's writer not taken over in its database yet -- the count
    // raised, and it has not started: left to a later sweep, never moved
    // under an epoch no takeover recorded (CI 43820357549).
    match mover.database_of(target).group_ready(target) {
        Ok(true) => {}
        Ok(false) => {
            tracing::info!(
                partition,
                target,
                "a partition is not moved yet: its writer group's writer has not taken over"
            );
            return None;
        }
        Err(failed) => {
            tracing::warn!(partition, %failed, "a partition's target group was not read");
            return None;
        }
    }
    // Its row's writer group past the count: open, it stands as it is; let
    // go, the sweep moved it on or held it.
    match mover.assigned_now(partition) {
        Ok(Some(row)) if mover.past_the_count(&row) => None,
        Ok(_) => Some(mover.run_alone(partition, target, &Asked::default(), away)),
        Err(failed) => Some(Err(failed)),
    }
}
