//! A writer the broker refuses releases its Lease (M2 4.1.2; DL
//! 2026-12-23, "A leased component's roll across a grammar change", point
//! 2): 4.1.1's release with a new cause, by the step-down a writer has.
//!
//! A leased writer whose change log's subscription a server of the broker
//! refuses, on the connection it has now, for one lease duration
//! (`leases.durationSeconds`) makes its connection again; refused on that
//! one too, as the subscription settles, it gives its Lease up and ends
//! its process ([`super::step_down`]), and its pod restarts it as a
//! standby. Held there, it writes on and no seat has moved: the count it
//! left was stale, or of one server of several. Not settled -- the
//! connection gone again -- is no verdict. About 7 to 8 s from the
//! refusal to the release. A writer of
//! one release kept by a roll to another across the bus's grammar change
//! is refused every request subscription once its broker's server has
//! rolled, serves nobody, and kept its Lease: its Deployment waited on
//! standbys that could not hear it, for good (PR 254, run 51472980591).
//!
//! **Refused at the login**, a writer has no connection for anything to be
//! refused on. Where a server has refused its login since its connection
//! was lost, for one lease duration, every server is asked of it once
//! more: it gives its Lease up only if one answered and each that answered
//! refused. That is 11 to 15 s from the loss to the release, by its parts:
//! the lease duration (6 s), up to 1 s to the next look, up to 2 s of
//! round, the drain's 5 s, which with no connection always runs out, and up
//! to 1 s to release. With one server, a reload in the very moment of that round can
//! refuse a right login: the writer then steps down once, nothing wrong.
//!
//! **Its gate is `asked.rs`'s, and neither lands without the other.** The
//! subscription counted is the one its standbys ask -- the change log's
//! `read-changes` -- because that is the refusal a standby sees from its
//! own side, as its ask's publish refused: the member that steps down
//! comes back as a standby the same server refuses, and takes nothing.
//! Stepping down on any other refused subscription, one its standby may
//! still publish to, would have the member take its own Lease back and
//! step down again, for ever, a `change` row each time. So:
//!
//! - **Only a member with a Lease, of a store.** A writer with no Lease has
//!   no standby to release to. The launcher's standby asks nobody, so no
//!   gate could hold it back, and its writer is not stepped down here: its
//!   roll never waited on a standby hearing its writer.
//! - **On one connection.** The count is the bus's, of the connection it
//!   has now ([`meridian_bus::Bus::refused`]): a refusal said on an
//!   earlier connection is not in it, and the lease duration begins again
//!   with each connection made. A refusal of the connection before read
//!   late, the client's events dropped, is counted on this one: the
//!   connection made again begins the count afresh, so it steps no writer
//!   down unless both events are dropped twice running.
//! - **A broker that is down or restarting is no refusal** (M5 7.2: no
//!   seat changes because the broker restarted): nothing is refused on no
//!   connection, and the count begins again on the next. A login refused
//!   is the case above.
//! - **A drain at the same moment** ends the writer by its stop: told to
//!   stop and serving on, or its Lease already given up, it is not stepped
//!   down. Looked for before its connection is made again, after its
//!   verdict, and once more after its Lease is given up.
//!
//! Readiness stays said once: this says nothing of it but what the
//! step-down itself does.

use std::sync::Arc;
use std::time::Duration;

use meridian_bus::LoginAnswer;
use tokio::time::Instant;

use super::{let_go_stepping_down, Asked, ServingOn};
use crate::lease::{Elector, Leases};

/// Why a writer the broker refuses steps down: the step-down's cause, as
/// its log says it.
pub const REFUSED_BY_THE_BROKER: &str = "the broker refuses this writer's subscriptions";

/// And why one whose login every server that answers refuses does.
pub const REFUSED_AT_THE_LOGIN: &str = "the broker refuses this writer's login";

/// Since when a member has been refused, on which connection.
#[derive(Default)]
pub(crate) struct RefusedSince(Option<(u64, Instant)>);

impl RefusedSince {
    /// One look made `at`, the member `refused` or not on `connection`,
    /// the one it has now: whether it has been refused on that one
    /// connection for `duration`.
    pub(crate) fn look(
        &mut self,
        refused: bool,
        connection: u64,
        at: Instant,
        duration: Duration,
    ) -> bool {
        if !refused {
            self.0 = None;
            return false;
        }
        match self.0 {
            Some((on, since)) if on == connection => at.duration_since(since) >= duration,
            _ => {
                self.0 = Some((connection, at));
                false
            }
        }
    }
}

/// A leased writer's look at what the broker refuses it, twice a renew,
/// from when it writes until it steps down with `down`
/// ([`super::kept::leased`]'s third loop). Refused its change log's
/// subscription on one connection for its lease's duration, it makes its
/// connection again ([`Asked::connect_again`]); refused there too, it
/// gives its Lease up and steps down. With no connection and its login
/// refused for as long, it has every server asked of it
/// ([`Asked::login_refused`]); refused by each that answers, the same.
// INTERIM(v33): a refusal of the connection just left, counted on the one made again with the client's connection events dropped both times, still steps a healthy writer down once
pub(crate) async fn while_writing<L, D>(
    asks: Asked,
    elector: Arc<tokio::sync::Mutex<Elector<L>>>,
    (component, serving_on): (&'static str, ServingOn),
    down: D,
) where
    L: Leases + 'static,
    D: Fn(&'static str, &str) + Send + Sync + 'static,
{
    let (every, duration) = {
        let elector = elector.lock().await;
        (elector.settings().look_every(), elector.settings().duration)
    };
    let (mut refused, mut at_the_login) = (RefusedSince::default(), RefusedSince::default());
    loop {
        meridian_clock::wait(every).await;
        let (now, at) = (asks.refusals(), meridian_clock::moment());
        let subscription = refused.look(now.subscriptions > 0, now.connection, at, duration);
        let login = at_the_login.look(now.lost && now.login, now.connection, at, duration);
        if !subscription && !login {
            continue;
        }
        // A drain at the same moment: it ends by its stop.
        let stopping = || *serving_on.0.at.borrow() != super::NOT_SERVING_ON;
        if stopping() || elector.lock().await.gave_up() {
            continue;
        }
        let (why, said) = if login {
            // Any other answer, and the duration is counted again from it.
            at_the_login = RefusedSince::default();
            if asks.login_refused().await != LoginAnswer::Refused {
                continue;
            }
            (
                REFUSED_AT_THE_LOGIN,
                "every server of the broker that answers refuses this writer's login: \
                 giving its lease up, for a member the broker does not refuse",
            )
        } else {
            // Held on the connection made, or no verdict: it writes on, and
            // the duration is counted again from that connection.
            let Some(left) = asks.connect_again(component).await else {
                continue;
            };
            if asks.refused_past(left, duration).await != Some(true) {
                continue;
            }
            (
                REFUSED_BY_THE_BROKER,
                "the broker refuses this writer's change log on the connection it made again too: \
                 giving its lease up, for a member the broker does not refuse",
            )
        };
        // A connection made since ends a refused login, lost again or not.
        let made = || {
            let since = asks.refusals();
            login && !(since.lost && since.connection == now.connection)
        };
        // Told to stop while it waited on the broker: its stop ends it, and
        // releases its Lease.
        if stopping() || elector.lock().await.gave_up() || made() {
            continue;
        }
        tracing::warn!(component, refused_s = duration.as_secs(), "{said}");
        // INTERIM(v33): with no connection the drain waits its whole 5 s for the word of a broker that is not there, so a writer refused at its login gives its Lease up that much later; not skipped, for the write-ahead stream's other client may have delivered a write that is not yet committed; until a drain with no connection waits for its running handlers alone, such a write among them
        let_go_stepping_down(&serving_on, &elector, component).await;
        if stopping() {
            return;
        }
        return down(component, why);
    }
}
