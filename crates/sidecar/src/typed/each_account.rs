//! `ProposeLifecycleEvents` (W9.17), a call that is one book act per account
//! (M5 11.3, P-d). One naming several accounts is asked as one request per
//! account, each with that account's events in their order and the call's
//! idempotency key, and its answer is put together by the events' positions.
//! What the plugin sends and is answered is as if it were one request.
//!
//! How a call ends whose parts end apart (M5 5.4): one part whose outcome is
//! not known makes the call not known, since a refusal would say that nothing
//! was recorded; else the refusal of the account named first answers it. The
//! same key sent again completes either: a part recorded before is found by it
//! and answered as it was, so a refusal keeps its retry-after. A call with an
//! empty key, which the book takes, is not found again: where another part of
//! it was recorded the refusal says so, and names no reason and no retry-after.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use meridian_bus::{Bus, BusError, Stamp};
use meridian_domain::v1::{
    LifecycleEvent, ProposeLifecycleEventsReply, ProposeLifecycleEventsRequest,
};
use meridian_pb::bounds::PROPOSE_LIFECYCLE_EVENTS_REQUEST_EVENTS_COUNT as EVENTS;
use meridian_pb::v1::RefusalReason;
use prost::Message;
use tokio::task::JoinSet;
use tonic::{Code, Status};

use super::{recorded_in_part, refused, refused_with};
use crate::service::Sidecar;

/// The one request a call of several accounts is asked as.
pub(super) const REQUEST: &str = "meridian.v1.ProposeLifecycleEventsRequest";

/// How many of a call's requests are asked at once: half of what a process
/// answers at once (`meridian_budget::HANDLERS_AT_ONCE`), so that one call
/// leaves the book's others their turn.
pub(super) const AT_ONCE: usize = 8;

/// One account's events: where each stood in the call, and its request.
struct Part {
    account: String,
    positions: Vec<usize>,
    request: ProposeLifecycleEventsRequest,
}

/// The call in parts, each account's in the order first named. None for a
/// call asked as it is: one naming one account, and one the book refuses
/// whole, an event of it naming no account or its events past the bound.
fn parts(payload: &[u8]) -> Option<Vec<Part>> {
    let call = ProposeLifecycleEventsRequest::decode(payload).ok()?;
    if !EVENTS.admits(call.events.len()) || call.events.iter().any(|e| e.account_id.is_empty()) {
        return None;
    }
    let mut parts: Vec<Part> = Vec::new();
    for (position, event) in call.events.into_iter().enumerate() {
        let at = parts
            .iter()
            .position(|part| part.account == event.account_id);
        let at = at.unwrap_or_else(|| {
            parts.push(Part {
                account: event.account_id.clone(),
                positions: Vec::new(),
                request: ProposeLifecycleEventsRequest {
                    events: Vec::new(),
                    idempotency_key: call.idempotency_key.clone(),
                },
            });
            parts.len() - 1
        });
        parts[at].positions.push(position);
        parts[at].request.events.push(event);
    }
    (parts.len() > 1).then_some(parts)
}

impl Sidecar {
    /// The call's answer, or None where it is asked as it is. Nothing is sent
    /// where an account of it is outside the scope `stamp` carries.
    pub(super) async fn asked_of_each(
        &self,
        topic: &str,
        payload: &[u8],
        stamp: &Stamp,
    ) -> Option<Result<Vec<u8>, Status>> {
        let parts = parts(payload)?;
        if let Some(refusal) = outside(&parts, stamp) {
            self.note_refusal(refusal.message());
            return Some(Err(refusal));
        }
        Some(each(&self.bus, topic, parts, stamp).await)
    }
}

/// The refusal of the first account outside the write scope, in the words
/// the book has for a request naming it.
fn outside(parts: &[Part], stamp: &Stamp) -> Option<Status> {
    let scope: BTreeSet<&String> = stamp.account_scope.as_ref()?.iter().collect();
    let part = parts.iter().find(|part| !scope.contains(&part.account))?;
    let words = format!(
        "the record is in account {}, which is outside the write scope this command was sent \
         with: nobody may write it through this plugin",
        part.account
    );
    let unspecified = RefusalReason::Unspecified;
    Some(refused_with(
        Code::PermissionDenied,
        words,
        unspecified,
        Vec::new(),
        0,
        None,
    ))
}

/// Each part asked, [`AT_ONCE`] at a time and in order, inside the one wait
/// the call has. Once a part has ended unanswered no other is begun, so the
/// parts before it have all been asked, and the refusal that answers the call
/// is the one its accounts in turn would have met first.
#[allow(clippy::result_large_err)]
async fn each(
    bus: &Arc<Bus>,
    topic: &str,
    parts: Vec<Part>,
    stamp: &Stamp,
) -> Result<Vec<u8>, Status> {
    // The bus's own wait for a request, from now: the call's, as one request.
    let wait = Duration::from_nanos(bus.deadline_from(0).max(0) as u64);
    let until = meridian_clock::moment() + wait;
    let stamp = Arc::new(stamp.clone());
    // Every part carries the call's own key.
    let found_again = parts
        .iter()
        .all(|part| !part.request.idempotency_key.is_empty());
    let mut waiting = parts.into_iter().enumerate();
    let mut asking = JoinSet::new();
    let mut answered = Vec::new();
    let mut ended: Vec<(Ended, usize, Status)> = Vec::new();
    loop {
        while ended.is_empty() && asking.len() < AT_ONCE {
            let Some((n, part)) = waiting.next() else {
                break;
            };
            let left = until.saturating_duration_since(meridian_clock::moment());
            if left.is_zero() {
                let failed = BusError::Timeout {
                    topic: topic.to_string(),
                    timeout_ms: wait.as_millis() as u64,
                };
                ended.push((Ended::of(&failed), n, refused(failed)));
                break;
            }
            let (bus, topic, stamp) = (Arc::clone(bus), topic.to_string(), Arc::clone(&stamp));
            asking.spawn(async move {
                let payload = part.request.encode_to_vec();
                let asked = bus.call_stamped(&topic, REQUEST, payload, None, Some(left), &stamp);
                (n, part.positions, asked.await)
            });
        }
        let Some(done) = asking.join_next().await else {
            break;
        };
        // A part whose asking broke off names no place in the call, so
        // another not known answers before it.
        let (n, positions, asked) = done.unwrap_or_else(|failed| {
            let failed = not_known(topic, &format!("a part of the call ended early: {failed}"));
            (usize::MAX, Vec::new(), Err(failed))
        });
        match asked.and_then(|(_, reply)| events_of(topic, &reply, positions.len())) {
            Ok(events) => answered.extend(positions.into_iter().zip(events)),
            Err(failed) => {
                let failed = in_the_calls_positions(failed, &positions);
                ended.push((Ended::of(&failed), n, refused(failed)));
            }
        }
    }
    if let Some((how, _, answer)) = ended.into_iter().min_by_key(|(how, n, _)| (*how, *n)) {
        let in_part = !answered.is_empty() && !found_again;
        return Err(match how {
            Ended::Failed | Ended::Refused if in_part => recorded_in_part(answer),
            _ => answer,
        });
    }
    answered.sort_by_key(|(position, _)| *position);
    let events = answered.into_iter().map(|(_, event)| event).collect();
    Ok(ProposeLifecycleEventsReply { events }.encode_to_vec())
}

/// The events a part's reply answers, one for each of the `sent`. A reply
/// that can't be read, or answers another number, doesn't say what was
/// recorded: the part's outcome is not known.
fn events_of(topic: &str, reply: &[u8], sent: usize) -> Result<Vec<LifecycleEvent>, BusError> {
    let events = ProposeLifecycleEventsReply::decode(reply)
        .map_err(|failed| not_known(topic, &format!("a reply that can't be read: {failed}")))?
        .events;
    if events.len() != sent {
        let words = format!("a reply of {} events for the {sent} sent", events.len());
        return Err(not_known(topic, &words));
    }
    Ok(events)
}

/// A part that may have been recorded, and `why` that isn't known.
fn not_known(topic: &str, why: &str) -> BusError {
    let words = format!("{why}: whether its events were recorded is not known");
    BusError::HandlerFailed {
        topic: topic.to_string(),
        detail: meridian_bus::refusal(RefusalReason::OutcomeNotKnown as i32, words),
    }
}

/// How a part ended that was not answered, the one that answers the call
/// first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Ended {
    /// Its outcome is not known.
    NotKnown,
    /// It failed in words alone, which don't say that nothing was recorded.
    Failed,
    /// It was refused, or never sent: nothing was recorded.
    Refused,
}

impl Ended {
    fn of(failed: &BusError) -> Self {
        let not_known = RefusalReason::OutcomeNotKnown as i32;
        match failed {
            BusError::HandlerFailed { detail, .. } => {
                match meridian_bus::read_refusal(detail).map(|(reason, _)| reason) {
                    Some(reason) if reason == not_known => Self::NotKnown,
                    Some(_) => Self::Refused,
                    None if meridian_bus::read_refusal_status(detail).is_some() => Self::Refused,
                    None => Self::Failed,
                }
            }
            BusError::NoHandler(_)
            | BusError::NotSent { .. }
            | BusError::TooLarge { .. }
            | BusError::NotPublishable(_) => Self::Refused,
            _ => Self::NotKnown,
        }
    }
}

/// A part's refusal naming an event by its place in the call: `events[0]` of
/// a part is the event that stood first of that account's.
fn in_the_calls_positions(failed: BusError, positions: &[usize]) -> BusError {
    const EVENT: &str = "events[";
    let BusError::HandlerFailed { topic, detail } = failed else {
        return failed;
    };
    let mut said = String::with_capacity(detail.len());
    let mut rest = detail.as_str();
    while let Some(at) = rest.find(EVENT) {
        let (before, after) = rest.split_at(at + EVENT.len());
        said.push_str(before);
        let digits = after.len() - after.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        let named = after[..digits]
            .parse()
            .ok()
            .and_then(|n: usize| positions.get(n));
        match named.filter(|_| after[digits..].starts_with(']')) {
            Some(position) => said.push_str(&position.to_string()),
            None => said.push_str(&after[..digits]),
        }
        rest = &after[digits..];
    }
    said.push_str(rest);
    BusError::HandlerFailed {
        topic,
        detail: said,
    }
}
