//! How much longer a request's caller waits: the pair of times its asker
//! stamps by its own clock ([`stamp`], M3 4.4), and what its receiver counts
//! from them once, at receipt ([`at_receipt`], M3 4.3), never by comparing
//! the sender's deadline with the receiver's own time. A lake write passed or
//! handed on keeps its first sender's pair, which its owner records of each
//! row, and says what is left of it in the header beside it.

use std::time::{Duration, Instant};

use meridian_pb::v1::MessageMeta;

/// The wait of a request whose caller names none: a bus's own as it asks,
/// and a receiver's of one that says neither (M3 4.2, 4.4). Never unbounded.
pub(crate) const DEFAULT_WAIT: Duration = Duration::from_secs(5);

/// The pair of a request sent at `now_ns` by this hop's clock, whose own
/// deadline leaves it `left`: every send's and a re-send's.
pub(crate) fn stamp(meta: &mut MessageMeta, now_ns: i64, left: Duration) {
    meta.published_at_ns = now_ns;
    meta.deadline_ns = crate::router::deadline_after(now_ns, left);
}

/// A request's wait as its receiver counted it, once, at its receipt.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Wait {
    received: Instant,
    /// What was left of it at the receipt.
    left: Duration,
    /// What its caller gave it.
    pub(crate) budget: Duration,
    /// How long it had been on its way by this member's clock: past its
    /// budget where it came later than that; none where its sender names no
    /// deadline.
    pub(crate) age: Duration,
}

/// How a request's wait came to be over by its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Over {
    /// By the clocks its caller had stopped waiting when it came.
    AtReceipt,
    /// It ended while the request waited for its turn.
    AwaitingItsTurn,
    /// It was given no longer than an answer's way back.
    TooShort,
}

impl Wait {
    /// One of `budget` counted from the delivery, `received`.
    pub(crate) fn from_delivery(received: Instant, budget: Duration) -> Self {
        Self {
            received,
            left: budget,
            budget,
            age: Duration::ZERO,
        }
    }

    /// When it ends, this process's own moment.
    pub(crate) fn ends(&self) -> Instant {
        self.received + self.left
    }

    /// Which case one that is over is.
    pub(crate) fn over(&self) -> Over {
        if !self.left.is_zero() {
            Over::AwaitingItsTurn
        } else if self.budget > nanoseconds(crate::constants::ANSWER_BACK) {
            Over::AtReceipt
        } else {
            Over::TooShort
        }
    }
}

/// `ns` as a duration, none where it is below none.
fn nanoseconds(ns: i64) -> Duration {
    Duration::from_nanos(ns.try_into().unwrap_or(0))
}

/// The wait of a request `received` now, at `now_ns` on this member's clock,
/// counted from its receipt:
///
/// - **its budget** is `deadline_ns` less `published_at_ns`, both the
///   sender's: what it gave;
/// - **its age** is `now_ns` less `published_at_ns`, never below none: a
///   sender's clock ahead of this one gives no age, so the wait is never
///   longer than the budget, and one behind only ends it earlier.
///
/// Nothing is left of a budget no longer than [`ANSWER_BACK`]: no answer
/// would reach its caller in time (M3 4.5, check 1).
///
/// The wait said beside it (`said_ms`) is what the hop before this one had
/// left, by its own clock: where it is the smaller it is what is left, so a
/// write handed on is never given more than that, whatever its first sender's
/// clock. That hop has kept its answer's way back already, so [`ANSWER_BACK`]
/// is asked of the budget alone.
///
/// A sender that names no deadline, one before contract 31, says its wait
/// there alone: the whole of it is left, however long the request was on its
/// way. [`DEFAULT_WAIT`] where neither is said.
///
/// [`ANSWER_BACK`]: crate::constants::ANSWER_BACK
pub(crate) fn at_receipt(
    received: Instant,
    meta: Option<&MessageMeta>,
    said_ms: Option<u64>,
    now_ns: Option<i64>,
) -> Wait {
    // INTERIM(v33): a sender before contract 31 names no deadline and says its wait in a header beside the request, counted from its delivery, so one of its requests that is late is served after its caller stopped waiting, until v33 drops the header with the last such sender
    let Some(meta) = meta.filter(|meta| meta.deadline_ns > 0 && meta.published_at_ns > 0) else {
        let budget = said_ms.map_or(DEFAULT_WAIT, Duration::from_millis);
        return Wait::from_delivery(received, budget);
    };
    let given = meta.deadline_ns.saturating_sub(meta.published_at_ns);
    let budget = nanoseconds(given);
    let age = nanoseconds(now_ns.map_or(0, |now| now.saturating_sub(meta.published_at_ns)));
    let left = if given <= crate::constants::ANSWER_BACK {
        Duration::ZERO
    } else {
        let said = said_ms.map_or(budget, Duration::from_millis);
        budget.saturating_sub(age).min(said)
    };
    Wait {
        received,
        left,
        budget,
        age,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;
    /// When the request below was sent, by its sender's clock.
    const SENT: i64 = 1_900_000_000 * SECOND;

    /// What is left of a request given `budget`, as a member whose clock says
    /// `now` receives it. Its header says a minute, which is more.
    fn left(budget: i64, now: i64) -> Duration {
        let meta = MessageMeta {
            published_at_ns: SENT,
            deadline_ns: SENT + budget,
            ..Default::default()
        };
        at_receipt(Instant::now(), Some(&meta), Some(60_000), Some(now)).left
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

    /// What is left of a request given 5 s and passed on with 2 s left, its
    /// first sender's pair kept, as an owner whose clock says `now` has it.
    fn passed_on(now: i64) -> Duration {
        let meta = MessageMeta {
            published_at_ns: SENT,
            deadline_ns: SENT + 5 * SECOND,
            ..Default::default()
        };
        at_receipt(Instant::now(), Some(&meta), Some(2_000), Some(now)).left
    }

    /// The owner gives it no more than the passing member had left, whatever
    /// its first sender's clock: one 10 s ahead, held 3 s on its way.
    #[test]
    fn a_request_passed_on_is_given_no_more_than_was_left_of_it() {
        assert_eq!(passed_on(SENT + 3 * SECOND), Duration::from_secs(2));
        assert_eq!(passed_on(SENT - 7 * SECOND), Duration::from_secs(2));
    }

    /// One whose first sender's clock is behind is given less, never more.
    #[test]
    fn a_request_passed_on_by_a_sender_behind_is_given_less() {
        assert_eq!(passed_on(SENT + 4 * SECOND), Duration::from_secs(1));
        assert_eq!(passed_on(SENT + 13 * SECOND), Duration::ZERO);
    }

    /// A first hop says the same wait twice, so its pair decides, as it did
    /// before the header was read beside it.
    #[test]
    fn a_first_hop_that_says_its_wait_twice_is_counted_by_its_pair() {
        let meta = MessageMeta {
            published_at_ns: SENT,
            deadline_ns: SENT + 5 * SECOND,
            ..Default::default()
        };
        for (now, left) in [(-SECOND, 5), (0, 5), (2 * SECOND, 3), (5 * SECOND, 0)] {
            let now = Some(SENT + now);
            let wait = at_receipt(Instant::now(), Some(&meta), Some(5_000), now);
            assert_eq!(wait.left, Duration::from_secs(left));
        }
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
            let said = at_receipt(Instant::now(), meta, Some(5_000), now).left;
            assert_eq!(said, Duration::from_secs(5));
        }
    }

    /// "An N-1 sender's request with neither gets the 5 s default" (M3 4.4),
    /// "never unbounded" (4.1), from its delivery, however old its sending.
    #[test]
    fn a_request_that_names_no_wait_is_given_the_bus_default_from_its_delivery() {
        let older = MessageMeta {
            published_at_ns: SENT,
            ..Default::default()
        };
        for meta in [Some(&older), None] {
            for now in [Some(SENT + 3_600 * SECOND), None] {
                let left = at_receipt(Instant::now(), meta, None, now).left;
                assert_eq!(left, Duration::from_secs(5));
            }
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
        let left = at_receipt(Instant::now(), Some(&meta), None, None).left;
        assert_eq!(left, Duration::from_secs(5));
    }
}
