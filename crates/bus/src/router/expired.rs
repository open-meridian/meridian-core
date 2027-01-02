//! A request whose caller's time was over by its turn (M3 4.5, check 1):
//! counted, said in the log, and refused.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::time_left::{Over, Wait};

/// Requests refused because their caller's deadline had passed by their
/// turn, on their way or waiting for it, since the process started: counted
/// apart from the refusals for load (the research batch's item 5).
static EXPIRED: AtomicU64 = AtomicU64::new(0);

/// [`EXPIRED`]'s count.
pub fn expired_requests() -> u64 {
    EXPIRED.load(Ordering::Relaxed)
}

/// What this process has said of them in its log.
static LOGGED: Logged = Logged(Mutex::new([None; 3]));

/// How long after a case's line is logged its next may be.
const LOGGED_EVERY: Duration = Duration::from_secs(60);

/// A request whose caller's time was over by its turn, or left too little
/// for an answer: counted and said, and refused as final (M3 4.5, check 1).
/// No retry-after: its caller has stopped waiting, or a clock behind this one
/// would be told to ask again without end.
pub(super) fn expired(topic: &str, caller: &str, wait: &Wait) -> String {
    let refused = EXPIRED.fetch_add(1, Ordering::Relaxed) + 1;
    let now = meridian_clock::moment().into_std();
    LOGGED.log(topic, caller, wait, refused, now);
    crate::backend::refusal(
        meridian_pb::v1::RefusalReason::DeadlinePassed as i32,
        words(topic, wait),
    )
}

/// What its caller is told: which case it was, and of this attempt alone,
/// since an earlier one of the same act may be recorded.
// INTERIM(v32): the SDK raises this refusal of a later attempt as the act's own answer, though an earlier attempt ended with no answer and may be recorded, so a plugin may send the act again under a new key and record it twice, until the SDK's behaviour case, in every SDK through the contract 32 batch, raises "not known" with the key once any attempt ended so (M5 5.4, N1); it gates the v32 release
fn words(topic: &str, wait: &Wait) -> String {
    let (age, budget) = (wait.age.as_secs_f64(), wait.budget.as_secs_f64());
    let why = match wait.over() {
        Over::AtReceipt => format!(
            "by this member's clock it was sent {age:.1} s ago with a wait of {budget:.1} s; if \
             its caller is still waiting, the two hosts' clocks differ"
        ),
        Over::AwaitingItsTurn => {
            format!("its wait of {budget:.1} s ended while it waited for its turn")
        }
        Over::TooShort => format!(
            "its wait of {} ms leaves no time for an answer to reach its caller",
            wait.budget.as_millis()
        ),
    };
    format!(
        "{topic} was refused at admission: {why}; this attempt was not run and recorded nothing"
    )
}

/// When each case's line was last written: at most one each [`LOGGED_EVERY`],
/// so a member that refuses every request sent to it says so without a line
/// for each.
struct Logged(Mutex<[Option<Instant>; 3]>);

impl Logged {
    /// `refused` is how many this process has refused, this one included,
    /// and `now` when it is: the lines are counted by when they are written,
    /// never by the requests' own ends, which lie anywhere.
    // INTERIM(v33): a member whose clock is ahead of its askers' by a request's whole wait refuses every one of theirs, and only this line and the refusal's words say that the clocks differ; one ahead by less shortens every wait and nothing says so; until v33.5's clock-skew notice (M3 4.3)
    fn log(&self, topic: &str, caller: &str, wait: &Wait, refused: u64, now: Instant) {
        let over = wait.over();
        {
            let mut logged = self.0.lock().unwrap_or_else(|held| held.into_inner());
            let last = &mut logged[over as usize];
            if last.is_some_and(|last| now.saturating_duration_since(last) < LOGGED_EVERY) {
                return;
            }
            *last = Some(now);
        }
        let case = match over {
            Over::AtReceipt => "past at receipt",
            Over::AwaitingItsTurn => "past while waiting for its turn",
            Over::TooShort => "too short for an answer",
        };
        let age_ms = wait.age.as_millis() as u64;
        let budget_ms = wait.budget.as_millis() as u64;
        // A warning where the hosts' clocks may differ: nothing else says it.
        if over == Over::AtReceipt {
            tracing::warn!(topic, caller, case, age_ms, budget_ms, refused, "{REFUSED}");
        } else {
            tracing::info!(topic, caller, case, age_ms, budget_ms, refused, "{REFUSED}");
        }
    }
}

const REFUSED: &str = "a request refused at admission: its caller's time was over by its turn";

#[cfg(test)]
#[path = "expired_tests.rs"]
mod tests;
