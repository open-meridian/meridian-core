//! What a standby's look at its Lease and its following of its writer's
//! change log tell each other (M2 2.5, 4.1.2; DL 2026-12-23, "The roll
//! across the grammar, third round").
//!
//! **One predicate, used twice.** A standby may take the Lease, and is
//! ready, where the broker took its last ask of its writer on the
//! connection it has now ([`Asked::not_taking`]); with no connection now,
//! neither. A connection that drops turns it not ready from its next ask
//! until the first ask taken on the connection made, about a second after
//! it, and moves no seat: its writer's Lease is not its to take, a free
//! one waits for a member the broker takes, and a writer keeps its own
//! through the gap (M5 7.2). With the broker down for every member and
//! the writer gone, the Lease stays free until a member's connection is
//! made and its ask taken. Both need the broker to hold the tail's
//! subscription on that connection too ([`held`]; the review of
//! ebbdb1e5..c2c7e322, F5: ready needed it and the take did not, so a
//! standby whose tail was refused was never ready and took a free Lease),
//! and rest on its database having answered before it stood by (its
//! schema verified at its start).
//!
//! **Whether the writer answers is no part of it.** A standby applies
//! nothing it hears, and its following is dropped when it takes the Lease:
//! its lag says nothing of its take. Across the bus's grammar change (M5
//! 3.1) a writer of the release before cannot be asked, and a standby
//! ready only while answered was never ready beside one: the Deployment
//! kept the old writer for good (PR 254, run 51472980591). Its lag is
//! reported as before, in its report and `member.json`, and not judged. A
//! reader keeps the lag's rule alone: it serves from what it applied.
//!
//! **The verdict** ([`Asked::asked`]). Its following tells its look what
//! became of each ask: the publish taken by its server, or refused, by the
//! bus's count of refused publishes on that connection read before and
//! after it ([`Bus::refused`]); only an answer, or nobody serving the
//! topic, clears a refusal there. On a connection on which nothing has been
//! asked yet it waits for the ask, a second away: a writer that stepped
//! down refused (`refused.rs`: never one without the other) comes back as
//! this standby, on a new connection, and would otherwise take its own
//! released Lease at its first look, before its first ask was refused, and
//! step down again, for ever. With every member refused the Lease stays
//! free: no seat moves and no `change` row is written, and the first
//! member whose connection reaches a server that takes its ask takes it.
//!
//! **A refused standby makes its connection again** once a lease duration
//! ([`Asked::move_if_refused`]), until a server takes its ask: nothing
//! else moves a member from a server that answers its heartbeats and
//! refuses it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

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
    /// Its server took the publish, or has never refused one on this
    /// connection.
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
    /// It has no connection to the broker now.
    NoConnection,
    /// The broker does not hold its change log's tail on the connection it
    /// has now, or has not said so yet.
    TailNotHeld,
}

/// What a standby says, once, while the broker refuses its ask and its
/// Lease is free.
pub(crate) const NOT_ASKING: &str =
    "not asking for the lease: the broker refuses this member on its connection";

/// What a standby's log says, once each time it changes, of why it is or
/// is not ready, with the number of the connection it has
/// (`connection`): what reads a pod's log holds a standby not ready to one
/// of these.
pub(crate) const READY: &str = "a standby: ready, it could take the lease";
/// What it says instead while it leaves a free Lease to a member at the
/// ownership record's writer-group count ([`Asked::defers`]).
pub(crate) const READY_DEFERRING: &str =
    "a standby: ready, leaving a free lease to a member at the record's writer-group count";
pub(crate) const NOT_READY_REFUSED: &str =
    "a standby: not ready, the broker refused its ask on this connection";
pub(crate) const NOT_READY_NOT_ASKED: &str =
    "a standby: not ready, nothing asked yet on this connection";
pub(crate) const NOT_READY_NO_CONNECTION: &str =
    "a standby: not ready, it has no connection to the broker now";
pub(crate) const NOT_READY_TAIL: &str =
    "a standby: not ready, the broker does not hold its change log's tail yet";

#[derive(Default)]
struct Said {
    /// What became of its last ask.
    ask: Ask,
    /// Whether its following last said ready.
    ready: bool,
    /// What its log last said of its readiness, on which connection.
    logged: Option<(&'static str, u64)>,
    /// Since when it has been refused on the connection it has.
    refused: super::refused::RefusedSince,
    /// The connection the broker held its change log's tail on.
    tail: Option<u64>,
    /// Whether its look defers to a member at the record's count.
    defers: bool,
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
    /// [`Self::refusals`] read on each side of it, and `taken` whether it
    /// showed its server took it ([`taken`]).
    ///
    /// On one connection only an ask shown taken clears a refusal. One
    /// that heard nothing leaves the last verdict standing, and with a
    /// refusal counted on this connection it is refused: a connection
    /// dropped under a refused member clears the count and keeps its
    /// number until the next is made, and a server may say its refusal
    /// after the ask stopped waiting. A member never refused keeps "taken"
    /// through asks that hear nothing, so a frozen writer blocks no
    /// takeover. An ask made with no connection ([`Refusals::lost`]) is no
    /// ask on any: the verdict before it does not stand through the gap.
    /// What is left: one ask's second in which a first refusal said late
    /// reads as taken.
    // INTERIM(v33): a server's first refusal of an ask counted after the ask stopped waiting reads as taken for that one ask's second; a seat taken in it ends by the refused writer's step-down (M2 4.1.2)
    pub(crate) fn asked(&self, before: Refusals, after: Refusals, taken: bool) {
        let on = after.connection;
        let mut said = self.said();
        said.ask = if before.connection != on || before.lost || after.lost {
            Ask::NotYet
        } else if !taken && (after.publishes > 0 || said.ask == Ask::Refused(on)) {
            Ask::Refused(on)
        } else {
            Ask::Taken(on)
        };
    }

    /// Why this standby takes no free Lease now: none where its last ask
    /// was taken by its server on the connection it has now. With no
    /// connection now it takes none, whatever its last ask said: the
    /// broker takes its traffic on none (the coordinator, 2026-12-23).
    pub(crate) fn not_taking(&self) -> Option<NotTaking> {
        let now = self.refusals();
        if now.lost {
            return Some(NotTaking::NoConnection);
        }
        let said = self.said();
        match said.ask {
            Ask::Taken(on) if on == now.connection => {
                (said.tail != Some(on)).then_some(NotTaking::TailNotHeld)
            }
            Ask::Refused(on) if on == now.connection => Some(NotTaking::Refused),
            _ => Some(NotTaking::NotAskedYet),
        }
    }

    /// The broker held the tail's subscription, asked with `before` and
    /// `after` what [`Self::refusals`] read on each side: held on that
    /// connection where it was one throughout, and on none otherwise.
    /// Whether it was.
    pub(crate) fn tail_held(&self, before: Refusals, after: Refusals) -> bool {
        let one = before.connection == after.connection && !before.lost && !after.lost;
        if one {
            self.said().tail = Some(after.connection);
        }
        one
    }

    /// Its look defers, or no longer does, to a member at the ownership
    /// record's writer-group count (`standing.rs`): it leaves a free Lease
    /// alone, and its log does not say it could take it.
    // INTERIM(v33): a standby whose writer-group count is not the ownership record's leaves a free Lease alone and stays ready, so "ready exactly when it could take the seat" does not hold for it; not ready, a roll that changes the count may never remove the members at the record's count (not traced); its log says which (the review of ebbdb1e5..c2c7e322, F6)
    pub(crate) fn defers(&self, defers: bool) {
        self.said().defers = defers;
    }

    /// Whether the broker held the tail on the connection it has now.
    pub(crate) fn tail_is_held(&self) -> bool {
        let now = self.refusals();
        !now.lost && self.said().tail == Some(now.connection)
    }

    /// A standby's look, made `at`: refused on the connection it has for
    /// `duration`, a lease's, it makes its connection again, for a server
    /// that takes its ask (M2 4.1.2) -- once a lease duration, the count
    /// beginning again with each.
    pub(crate) async fn move_if_refused(&self, component: &str, at: Instant, duration: Duration) {
        let refused = self.not_taking() == Some(NotTaking::Refused);
        let on = self.refusals().connection;
        let due = {
            let mut said = self.said();
            let due = said.refused.look(refused, on, at, duration);
            if due {
                said.refused = Default::default();
            }
            due
        };
        if due {
            self.connect_again(component).await;
        }
    }

    /// A member refused for a lease duration makes its connection again,
    /// as the bus's heartbeat does on a server that stopped answering: at
    /// a broker of several servers, maybe at one that takes what this one
    /// refuses. The connection it gave up; none where it could not.
    pub(crate) async fn connect_again(&self, component: &str) -> Option<u64> {
        let (bus, topic) = self.asks.as_ref()?;
        let left = bus.refused(topic).connection;
        tracing::warn!(
            component,
            connection = left,
            "the broker has refused this member on this connection for a lease duration: making \
             its connection again"
        );
        bus.reconnect(topic).await.ok()?;
        Some(left)
    }

    /// Whether the change log's subscription is refused on the connection
    /// made after `left`, waited for up to `within`, as the broker settles
    /// it there. None is no verdict: no connection made in time, or the
    /// subscription not settled on it (the connection gone again).
    pub(crate) async fn refused_past(&self, left: u64, within: Duration) -> Option<bool> {
        let (bus, topic) = self.asks.as_ref()?;
        let made = async {
            while bus.refused(topic).connection == left {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(within, made).await.ok()?;
        match bus.subscribed_to(topic).await {
            Ok(()) => Some(false),
            Err(meridian_bus::BusError::Unsettled { .. }) => None,
            Err(_) => (bus.refused(topic).subscriptions > 0).then_some(true),
        }
    }

    fn said(&self) -> std::sync::MutexGuard<'_, Said> {
        self.said
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether the member following is ready, at one ask of its writer:
    /// `within` whether its lag is under its bound. A standby is ready
    /// where it could take the Lease ([`Self::not_taking`]); a `reader` by
    /// its lag alone.
    // INTERIM(v33): a node lost with a store's writer and its standby's broker server on it has never been run: the standby takes the Lease only once its connection is made again and an ask taken there, by reading about 2 s more beside a lapse of 6 s; no 10 s is claimed for the node class before the case runs (DL 2026-12-23, "PR 254's last points", 1)
    // INTERIM(v33): neither `meridian status` nor `doctor` names a store whose Lease is free because no member has a connection to the broker ("no writer: no member has a connection to the broker"); the member's log and its readiness reason say it, until the CLI's next release
    // INTERIM(v33): a standby beside a live writer of its own release that has stopped answering reads ready, its lag reported and not judged; a roll then replaces the frozen writer (DL 2026-12-23, third round)
    pub(crate) fn ready(&self, within: bool, reader: bool) -> bool {
        if reader {
            self.said().ready = within;
            return within;
        }
        let connection = self.refusals().connection;
        let why = match self.not_taking() {
            Some(NotTaking::NoConnection) => NOT_READY_NO_CONNECTION,
            Some(NotTaking::Refused) => NOT_READY_REFUSED,
            Some(NotTaking::NotAskedYet) => NOT_READY_NOT_ASKED,
            Some(NotTaking::TailNotHeld) => NOT_READY_TAIL,
            None if self.said().defers => READY_DEFERRING,
            None => READY,
        };
        let mut said = self.said();
        said.ready = why == READY || why == READY_DEFERRING;
        if said.logged != Some((why, connection)) {
            said.logged = Some((why, connection));
            if why == NOT_READY_REFUSED {
                tracing::warn!(connection, "{why}");
            } else {
                tracing::info!(connection, "{why}");
            }
        }
        said.ready
    }

    /// Whether its following last said ready: what a test reads, the
    /// process's own readiness being every test's.
    #[cfg(test)]
    pub(crate) fn is_ready(&self) -> bool {
        self.said().ready
    }
}

/// Whether an ask shows its server took it: answered, or the broker said
/// nobody serves the topic. A server that refuses the publish drops it,
/// and its asker hears nothing.
pub(crate) fn taken<T>(asked: &Result<T, meridian_bus::BusError>) -> bool {
    matches!(asked, Ok(_) | Err(meridian_bus::BusError::NoHandler(_)))
}

/// Returns once the broker holds `topic`'s subscription on `bus`
/// ([`Bus::subscribed_to`]), asked again every second until it does: for a
/// standby, on one connection, told to `seen` ([`Asked::tail_held`]).
pub(crate) async fn held(bus: &Bus, topic: &str, seen: Option<&Asked>) {
    loop {
        let before = seen.map(Asked::refusals);
        let held = bus.subscribed_to(topic).await.is_ok();
        match seen.zip(before) {
            Some((seen, before)) if held && seen.tail_held(before, seen.refusals()) => return,
            None if held => return,
            _ => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

#[cfg(test)]
#[path = "asked_tests.rs"]
mod tests;
