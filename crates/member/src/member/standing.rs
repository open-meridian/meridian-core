//! How a member stands by on its lease: the first time, as it starts, and
//! again, where it gave the lease back because the record refused its seat
//! for what time settles (M2 2.5: "v32 members come up and stand by").

use std::sync::Arc;
use std::time::Duration;

use meridian_bus::Bus;

use super::{follow, member_name, report_forever, said, stand_by, Mode, NewerLook};
use crate::lease::{Elector, Leases};

/// How a member stands by on its lease, each time it does.
#[derive(Clone)]
pub(crate) struct StandingBy {
    pub(crate) bus: Arc<Bus>,
    pub(crate) component: &'static str,
    /// The change log's domain it follows; none for the launcher, which
    /// keeps no store.
    pub(crate) domain: Option<&'static str>,
    /// The lag it is ready under.
    pub(crate) ready_lag: Duration,
    /// How often it looks at the lease.
    pub(crate) look_every: Duration,
    /// Its look at the record's count ([`super::Member::deferring_to_newer`]).
    pub(crate) newer: Option<Arc<NewerLook>>,
}

impl StandingBy {
    /// Stand by until this member holds its lease, or is told to stop:
    /// whether it holds it. Meanwhile it reports as a standby and follows
    /// its writer's change log, ready while its lag is under its bound;
    /// holding the lease, it is a writer not yet ready, and follows nobody.
    pub(crate) async fn until_held<L: Leases>(
        &self,
        elector: &mut Elector<L>,
        told: &mut tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        said().set_mode(Mode::Standby);
        let reporting = tokio::spawn(report_forever(Arc::clone(&self.bus), self.component));
        let following = self.domain.map(|domain| {
            tokio::spawn(follow(Arc::clone(&self.bus), domain, self.ready_lag, None))
        });
        if following.is_none() {
            // Nothing to follow: a standby of the launcher is ready while it
            // waits.
            crate::mark_ready(true);
        }
        let holds = stand_by(
            elector,
            self.look_every,
            self.component,
            told,
            self.newer.clone(),
        )
        .await;
        // Stopped, and waited for: a follower aborted mid-poll on another
        // thread still finished that poll, and its readiness written then
        // -- mode "standby", maybe not ready -- landed after the writer's
        // own (a local run: the street's writer served, said "standby"
        // and the takeover's member set never settled). Its report as a
        // standby too: one left running each time it stood by would report
        // beside the next.
        for task in following.into_iter().chain([reporting]) {
            task.abort();
            let _ = task.await;
        }
        if !holds {
            return false;
        }
        crate::mark_ready(false);
        said().set_lag_ms(0);
        said().set_mode(Mode::Writer);
        tracing::info!(
            component = self.component,
            member = %member_name(),
            "this member holds the lease: taking the writer's partitions over"
        );
        true
    }
}
