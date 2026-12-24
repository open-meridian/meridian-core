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
//!
//! **The gate on the Lease** (M2 4.1.2, with `refused.rs`: never one
//! without the other). A standby whose ask the broker refused on its
//! present connection doesn't take the Lease. Its following tells its look
//! what became of each ask ([`Asked::asked`]): the publish taken by its
//! server, or refused, by the bus's count of refused publishes on that
//! connection read before and after it ([`Bus::refused`]). The look takes
//! the Lease only where the last ask was taken on the connection the
//! member has now ([`Asked::not_taking`]): on a connection on which nothing
//! has been asked yet it waits for the ask, a second away. A writer that
//! stepped down refused comes back as this standby, on a new connection,
//! and would otherwise take its own released Lease at its first look,
//! before its first ask was refused, and step down again, for ever. With
//! every member refused the Lease stays free: no seat moves and no
//! `change` row is written, and the first member whose connection reaches
//! a server that takes its ask takes it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Bus, Refusals};

/// A standby's look at its Lease and its following, each telling the
/// other: one for each time it stands by.
#[derive(Default)]
pub(crate) struct Asked {
    said: Mutex<Said>,
    /// The bus it asks on and the topic it asks, its writer's change log:
    /// none where a test tells it each ask itself, on connection 0.
    asks: Option<(Arc<Bus>, String)>,
}

/// What became of a standby's last ask of its writer, by the connection it
/// was made on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Ask {
    /// Nothing asked yet, or the connection was made again while it was.
    #[default]
    NotYet,
    /// Its server took the publish: answered, or heard by nobody.
    Taken(u64),
    /// Its server refused the publish.
    Refused(u64),
}

/// Why a standby takes no free Lease at this look.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotTaking {
    /// Nothing has been asked on the connection it has now.
    NotAskedYet,
    /// The broker refused its ask on the connection it has now.
    Refused,
}

/// What a standby says, once, while the broker refuses its ask and its
/// Lease is free.
pub(crate) const NOT_ASKING: &str =
    "not asking for the lease: the broker refuses this member on its connection";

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
    /// What became of its last ask.
    ask: Ask,
    /// Whether its following last said ready.
    ready: bool,
}

impl Asked {
    /// A standby asking `domain`'s change log on `bus`.
    pub(crate) fn asking(bus: &Arc<Bus>, domain: &str) -> Self {
        Self {
            said: Mutex::default(),
            asks: Some((
                Arc::clone(bus),
                meridian_changes::read_changes_topic(domain),
            )),
        }
    }

    /// What the broker has refused this member of the topic it asks, on
    /// the connection it has now.
    pub(crate) fn refusals(&self) -> Refusals {
        match &self.asks {
            Some((bus, topic)) => bus.refused(topic),
            None => Refusals::default(),
        }
    }

    /// An ask of the writer was made, `before` and `after` what
    /// [`Self::refusals`] read on each side of it, and `answered` or not.
    pub(crate) fn asked(&self, before: Refusals, after: Refusals, answered: bool) {
        self.said().ask = if before.connection != after.connection {
            Ask::NotYet
        } else if !answered && after.publishes > before.publishes {
            Ask::Refused(after.connection)
        } else {
            Ask::Taken(after.connection)
        };
    }

    /// Why this standby takes no free Lease now: none where its last ask
    /// was taken by its server on the connection it has now.
    pub(crate) fn not_taking(&self) -> Option<NotTaking> {
        let now = self.refusals().connection;
        match self.said().ask {
            Ask::Taken(on) if on == now => None,
            Ask::Refused(on) if on == now => Some(NotTaking::Refused),
            _ => Some(NotTaking::NotAskedYet),
        }
    }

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
