//! A move by hand's request (fixtures/lake/move-lake-partition.yaml): checked,
//! refused by name or answered at once, and run in the background.

use super::*;
use crate::store::Store as _;

/// A move's request refused: its status, the field it names, its words.
#[derive(Debug, Clone, PartialEq)]
pub struct Refused {
    pub status: meridian_bus::RefusalStatus,
    pub field: &'static str,
    pub words: String,
    /// Whether it is refused for load: OVERLOADED, whatever `status` is.
    pub load: bool,
}

impl Refused {
    /// As the bus says it. One a database or the record did not answer with a
    /// retry-after: the check only reads, so the whole request is safe to
    /// send again. So has one refused for load.
    pub fn on_the_bus(&self) -> String {
        use meridian_changes::{moves, serving};
        if self.load {
            return StoreError::Overloaded(self.words.clone()).on_the_bus();
        }
        let unread = self.status == meridian_bus::RefusalStatus::Unavailable;
        if unread && serving::is_unanswered(&self.words) {
            return meridian_bus::refusal_status_retrying(
                self.status,
                moves::HELD_RETRY_SECONDS,
                &self.words,
            );
        }
        meridian_bus::refusal_with_status(self.status, &[self.field.to_string()], &self.words)
    }
}

impl Mover {
    /// The move's request checked (fixtures/lake/move-lake-partition.yaml):
    /// answers the group that owns the range now.
    pub fn check(&self, request: &MoveLakePartitionRequest) -> std::result::Result<u32, Refused> {
        let partition = request.partition.as_str();
        let invalid = |field: &'static str, words: String| Refused {
            status: meridian_bus::RefusalStatus::InvalidArgument,
            field,
            words,
            load: false,
        };
        if partition == meridian_changes::CONTROL {
            return Err(invalid(
                "partition",
                "the lake's control partition is group 0's, always: it is never moved".into(),
            ));
        }
        if request.target_group >= self.groups.count() {
            return Err(invalid(
                "target_group",
                format!(
                    "the lake has {} writer group(s), numbered from 0: there is no group {}",
                    self.groups.count(),
                    request.target_group
                ),
            ));
        }
        let unavailable = |failed: StoreError| Refused {
            status: meridian_bus::RefusalStatus::Unavailable,
            field: "partition",
            words: failed.to_string(),
            load: matches!(failed, StoreError::Overloaded(_)),
        };
        let precondition = |words: String| Refused {
            status: meridian_bus::RefusalStatus::FailedPrecondition,
            field: "partition",
            words,
            load: false,
        };
        // Left in a database its group does not write (the hold), it moves
        // by hand to a group that does.
        let (from, at) = match self
            .held_away(partition, &mut Silent::default())
            .map_err(unavailable)?
        {
            Some((group, d)) if group >= self.groups.count() => {
                return Err(precondition(held::past_the_count(
                    partition,
                    (group, d as u32),
                    self.groups.count(),
                    self.stores.len() as u32,
                )));
            }
            Some((group, d)) => (group, d as u32),
            None => {
                let Some((from, tip)) = self
                    .owner_now(partition, &mut Silent::default())
                    .map_err(unavailable)?
                else {
                    return Err(invalid(
                        "partition",
                        format!(
                            "the lake has no range {partition:?}: a dataset's ID, or one of its \
                             ranges"
                        ),
                    ));
                };
                if tip.closed {
                    return Err(invalid(
                        "partition",
                        format!("{partition} was split: each of its ranges moves on its own"),
                    ));
                }
                (from, self.number_of(self.database_of(from)) as u32)
            }
        };
        if let Some(held) = self.not_to_another(partition, (from, at), request.target_group) {
            return Err(precondition(held));
        }
        if from == request.target_group {
            return Err(invalid(
                "target_group",
                format!("writer group {from} owns {partition} already"),
            ));
        }
        if (self.under_way).contains(crate::range::dataset_of(partition)) {
            return Err(precondition(format!(
                "a move in dataset {} is under way: ask again once it ends",
                crate::range::dataset_of(partition)
            )));
        }
        Ok(from)
    }
}

/// Serve [`MOVE_PARTITION`] (the control partition's group's writer):
/// checked and answered at once, then run in the background, its record
/// logged when it ends.
pub fn serve(bus: &Arc<meridian_bus::Bus>, mover: &Arc<Mover>) {
    let (bus2, mover) = (bus.clone(), mover.clone());
    bus.serve(MOVE_PARTITION, move |envelope| {
        if envelope.payload_type != "meridian.v1.MoveLakePartitionRequest" {
            return Err(format!(
                "expected meridian.v1.MoveLakePartitionRequest, got {}",
                envelope.payload_type
            ));
        }
        let request = MoveLakePartitionRequest::decode(envelope.payload.as_slice())
            .map_err(|failed| format!("a MoveLakePartitionRequest did not read: {failed}"))?;
        // The control partition's writer's to make, where it was addressed
        // to an owner value (M5 5.3).
        mover.stores[0]
            .answers_as_routed(meridian_changes::CONTROL, None)
            .map_err(StoreError::on_the_bus)?;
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
        let from = mover
            .check(&request)
            .map_err(|refused| refused.on_the_bus())?;
        let Some(marked) = mover.mark(&request.partition) else {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::FailedPrecondition,
                &["partition".to_string()],
                format!(
                    "a move in dataset {} is under way: ask again once it ends",
                    crate::range::dataset_of(&request.partition)
                ),
            ));
        };
        let started_at_ns = bus2.clock().now_ns();
        let asked = Asked {
            by_hand: true,
            moved_by: meta.acting_for_subject.clone(),
            reason: request.reason.clone(),
        };
        let mover = mover.clone();
        // The mark goes with the thread: not started, it is dropped, and the
        // dataset is free.
        let started = std::thread::Builder::new().spawn(move || {
            let ran = mover.run_marked(&request.partition, request.target_group, &asked, marked);
            mover.wake_after(&request.partition, &ran);
            match ran {
                Ok(_) if mover.logs => {}
                Ok(ended) => mover.log(&ended),
                Err(failed) => tracing::warn!(
                    partition = request.partition,
                    %failed,
                    "a range's move stopped: the source still owns it"
                ),
            }
        });
        if let Err(failed) = started {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::Unavailable,
                &[],
                format!("the move did not start ({failed}): nothing moved, ask again"),
            ));
        }
        Ok((
            "meridian.v1.MoveLakePartitionReply".to_string(),
            MoveLakePartitionReply {
                from_group: from,
                started_at_ns,
            }
            .encode_to_vec(),
        ))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request the record did not answer is told when to ask again; one
    /// its login is refused a right for is told that right in words alone,
    /// for asking again mends no grant (CTO 1228e, 4).
    #[test]
    fn a_right_lacked_is_not_told_when_to_ask_again() {
        let refused = |words: &str| {
            let refused = Refused {
                status: meridian_bus::RefusalStatus::Unavailable,
                field: "partition",
                words: words.into(),
                load: false,
            };
            meridian_bus::refusal_retry_after(&refused.on_the_bus())
        };
        let silent = meridian_changes::seat::silent("no route to host");
        assert!(refused(&silent).is_some());
        let lacks = meridian_changes::serving::LACKS_A_RIGHT;
        for words in [lacks, "permission denied [sqlstate 42501]"] {
            assert_eq!(refused(words), None, "{words}");
        }
        // Delivered, and as a write is told it.
        meridian_bus::routing::asked::within_any(|| {
            let told = |words: &str| {
                let told = StoreError::RecordUnread(words.into()).on_the_bus();
                meridian_bus::refusal_retry_after(&told)
            };
            assert!(told(&silent).is_some());
            assert_eq!(told("permission denied [sqlstate 42501]"), None);
        });
    }
}
