//! How much longer a request's caller waits, as its receiver counts it once,
//! at receipt (M3 4.3): from the two times its sender put on it by one clock,
//! never by comparing the sender's deadline with the receiver's own time.

use std::time::Duration;

use meridian_pb::v1::MessageMeta;

/// What is left of the wait of a request received at `now_ns` on this
/// member's clock, counted from its receipt:
///
/// - **its budget** is `deadline_ns` less `published_at_ns`, both the
///   sender's: what it gave;
/// - **its age** is `now_ns` less `published_at_ns`, never below none nor
///   above the budget: a sender's clock ahead of this one gives no age, so
///   the wait is never longer than the budget, and one behind only ends it
///   earlier.
///
/// Nothing is left of a budget no longer than [`ANSWER_BACK`]: no answer
/// would reach its caller in time (M3 4.5, check 1).
///
/// A sender that names no deadline, one before contract 31, says its wait
/// alone (`said_ms`): the whole of it is left, however long the request was
/// on its way. None where neither is said.
///
/// [`ANSWER_BACK`]: crate::constants::ANSWER_BACK
pub(crate) fn at_receipt(
    meta: Option<&MessageMeta>,
    said_ms: Option<u64>,
    now_ns: Option<i64>,
) -> Option<Duration> {
    // INTERIM(v33): a sender before contract 31 names no deadline and says its wait in a header beside the request, counted from its delivery, so one of its requests that is late is served after its caller stopped waiting, until v33 drops the header with the last such sender
    let Some(meta) = meta.filter(|meta| meta.deadline_ns > 0 && meta.published_at_ns > 0) else {
        return said_ms.map(Duration::from_millis);
    };
    let budget = meta.deadline_ns.saturating_sub(meta.published_at_ns);
    if budget <= crate::constants::ANSWER_BACK {
        return Some(Duration::ZERO);
    }
    let age = now_ns.map_or(0, |now| {
        now.saturating_sub(meta.published_at_ns).clamp(0, budget)
    });
    Some(Duration::from_nanos((budget - age).unsigned_abs()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;
    /// When the request below was sent, by its sender's clock.
    const SENT: i64 = 1_900_000_000 * SECOND;

    /// What is left of a request given `budget`, as a member whose clock says
    /// `now` receives it. Its header says a minute: the pair is read first.
    fn left(budget: i64, now: i64) -> Duration {
        let meta = MessageMeta {
            published_at_ns: SENT,
            deadline_ns: SENT + budget,
            ..Default::default()
        };
        at_receipt(Some(&meta), Some(60_000), Some(now)).expect("a deadline is named")
    }

    #[test]
    fn a_requests_time_is_counted_from_its_sending() {
        assert_eq!(left(5 * SECOND, SENT), Duration::from_secs(5));
        assert_eq!(left(5 * SECOND, SENT + 2 * SECOND), Duration::from_secs(3));
        for late in [5, 6, 3_600] {
            assert_eq!(left(5 * SECOND, SENT + late * SECOND), Duration::ZERO);
        }
    }

    /// "A sender's clock ahead of the receiver's gives age 0, so the deadline
    /// counts from receipt and is never longer than the budget."
    #[test]
    fn a_senders_clock_ahead_never_gives_more_than_the_budget() {
        for ahead in [1, 40, 86_400] {
            let now = SENT - ahead * SECOND;
            assert_eq!(left(5 * SECOND, now), Duration::from_secs(5), "{ahead} s");
        }
    }

    /// "A sender's clock behind only brings it earlier": by as much as it is
    /// behind, and to nothing once that is the whole budget.
    #[test]
    fn a_senders_clock_behind_only_ends_the_wait_earlier() {
        assert_eq!(left(5 * SECOND, SENT + SECOND), Duration::from_secs(4));
        assert_eq!(left(5 * SECOND, SENT + 40 * SECOND), Duration::ZERO);
    }

    #[test]
    fn a_budget_no_longer_than_an_answers_way_back_leaves_nothing() {
        let back = crate::constants::ANSWER_BACK;
        assert_eq!(left(back, SENT), Duration::ZERO);
        assert_eq!(left(-SECOND, SENT), Duration::ZERO, "before its sending");
        assert_eq!(left(back + 1, SENT), Duration::from_nanos(back as u64 + 1));
    }

    /// A sender before contract 31 names no deadline: its wait is counted
    /// from the delivery, however old its sending, as it was.
    #[test]
    fn a_sender_that_names_no_deadline_is_waited_for_from_the_delivery() {
        let older = MessageMeta {
            published_at_ns: SENT,
            ..Default::default()
        };
        let now = Some(SENT + 3_600 * SECOND);
        for meta in [Some(&older), None] {
            let said = at_receipt(meta, Some(5_000), now);
            assert_eq!(said, Some(Duration::from_secs(5)));
            assert_eq!(at_receipt(meta, None, now), None);
        }
    }

    /// A member with no clock given it knows no age: the budget is left.
    #[test]
    fn a_member_with_no_clock_counts_the_budget_from_receipt() {
        let meta = MessageMeta {
            published_at_ns: SENT,
            deadline_ns: SENT + 5 * SECOND,
            ..Default::default()
        };
        let left = at_receipt(Some(&meta), None, None);
        assert_eq!(left, Some(Duration::from_secs(5)));
    }
}
