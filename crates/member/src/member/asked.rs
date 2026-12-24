//! What a standby's look at its Lease and its following of its writer's
//! change log tell each other (DL 2026-12-23, "A leased component's roll
//! across a grammar change"; M2 2.5).
//!
//! **Ready by the Lease's holder.** A standby is ready while the member
//! now holding the Lease has never answered it; once that holder has
//! answered, only while its lag is under `<store>.readyLagMs`. Across the
//! bus's grammar change (M5 3.1) a writer of the release before cannot be
//! asked, and a standby ready only while answered was never ready beside
//! one: the Deployment kept the old writer for good (PR 254, run
//! 51472980591). Keyed on the holder, not on the standby's start: a standby
//! answered by one holder is ready again when the Lease passes to one that
//! cannot answer it.
//!
//! What it is ready on while unanswered: its database answered before it
//! stood by (its schema verified at its start), and the broker held the
//! tail's subscription once ([`held`]). What readiness no longer says of a
//! standby: that it has heard its writer. Its lag still says it, in its
//! report and `member.json`, and its log says it once a holder.
//!
//! An answer is counted the holder's: the reply names no member. Where
//! another member answers the ask -- a writer that lost its Lease and has
//! not ended yet, or with several writer groups another group's writer --
//! the holder seen then is held to have answered.
//!
//! A reader keeps the lag's rule alone: it serves from what it applied, so
//! unanswered is not fresh.

use std::sync::Mutex;
use std::time::Duration;

use meridian_bus::Bus;

/// A standby's look at its Lease and its following, each telling the
/// other: one for each time it stands by.
#[derive(Default)]
pub(crate) struct Asked {
    said: Mutex<Said>,
}

#[derive(Default)]
struct Said {
    /// The Lease's holder as the standby last saw it: empty where nobody
    /// holds it, or it has not been seen.
    holder: String,
    /// The holder seen when the writer's change log last answered: none
    /// before any answer.
    answered: Option<String>,
    /// The holder it last said it was ready beside, unanswered: said once
    /// for each.
    said_unanswered: Option<String>,
    /// Whether its following last said ready.
    ready: bool,
}

impl Asked {
    fn said(&self) -> std::sync::MutexGuard<'_, Said> {
        self.said
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The Lease names `holder` at this look: empty where it names nobody.
    pub(crate) fn see(&self, holder: &str) {
        let mut said = self.said();
        if said.holder != holder {
            said.holder = holder.to_string();
        }
    }

    /// Whether the member following is ready, at one ask of its writer:
    /// `answered` whether that ask was, `within` whether its lag is under
    /// its bound, `tail_held` whether the broker has held the tail's
    /// subscription. A `reader` is ready by its lag alone.
    pub(crate) fn ready(&self, [answered, within, tail_held]: [bool; 3], reader: bool) -> bool {
        let mut said = self.said();
        if answered {
            said.answered = Some(said.holder.clone());
        }
        let by_this_holder = said.answered.as_deref() == Some(said.holder.as_str());
        let ready = if reader || by_this_holder {
            within
        } else {
            tail_held
        };
        if ready
            && !reader
            && !by_this_holder
            && said.said_unanswered.as_deref() != Some(&said.holder)
        {
            tracing::info!(
                writer = %said.holder,
                "a standby: ready, its writer has not answered it"
            );
            said.said_unanswered = Some(said.holder.clone());
        }
        said.ready = ready;
        ready
    }

    /// Whether its following last said ready: what a test reads, the
    /// process's own readiness being every test's.
    #[cfg(test)]
    pub(crate) fn is_ready(&self) -> bool {
        self.said().ready
    }
}

/// Returns once the broker holds `topic`'s subscription on `bus`
/// ([`Bus::subscribed_to`]), asked again every second until it does.
pub(crate) async fn held(bus: &Bus, topic: &str) {
    while bus.subscribed_to(topic).await.is_err() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
#[path = "asked_tests.rs"]
mod tests;
