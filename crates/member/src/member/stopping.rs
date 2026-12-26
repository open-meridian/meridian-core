//! What a store's writer does as it lets its seat go (M5 5.5: it is a
//! drain): the owner values it answers left first, so what is addressed to
//! its writer group from then on is its replacement's; what was delivered
//! already answered by the tokens it holds, bounded; then its fence stopped,
//! and only then its lease let go. One a newer epoch refuses stops its fence
//! at once and lets its lease go: what was delivered is answered "fenced"
//! before it ends.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Once, OnceLock};
use std::time::Duration;

use meridian_bus::{read_after, routing, Bus};
use meridian_changes::moves;

use super::{Holding, ServingOn, SERVES_ON_AT_MOST, STEP_DOWN_RELEASE};

/// How long a writer letting its seat go waits, in all, for its leaving to
/// reach the broker and for what was delivered to it to be answered: less
/// than its lease lasts unrenewed (`leases.durationSeconds`, 6), so a
/// planned stop is no slower than a crash.
pub const DRAINS_AT_MOST: Duration = Duration::from_secs(5);

/// What Kubernetes gives a pod told to stop, the chart naming no other: a
/// serving-on, a drain and one try at letting the lease go are within it.
/// The tries after it, up to the lease's duration
/// ([`super::release_on_stop`]), may be cut: the lease then lapses.
const KILLED_AFTER: Duration = Duration::from_secs(30);
const _: () = assert!(
    SERVES_ON_AT_MOST.as_secs() + DRAINS_AT_MOST.as_secs() + STEP_DOWN_RELEASE.as_secs()
        < KILLED_AFTER.as_secs()
);

/// What a writer lets go of, told as it takes its seat.
pub(super) struct Drain {
    /// The bus its owner values are answered on ([`Holding::on`]).
    bus: OnceLock<Arc<Bus>>,
    /// Its fence, every database's ([`Holding::stops_by`]).
    fence: OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// The fence stopped, once: a second task that drains goes on only when
    /// it is, so neither lets the lease go before.
    stopped: Once,
    /// Whether it leaves `any` too, at its last drain.
    any: AtomicBool,
    /// What is left of [`DRAINS_AT_MOST`], one for every drain of a stop.
    /// Held as one waits: a second waits on the first.
    left: tokio::sync::Mutex<Duration>,
}

impl Default for Drain {
    fn default() -> Self {
        Self {
            bus: OnceLock::new(),
            fence: OnceLock::new(),
            stopped: Once::new(),
            any: AtomicBool::new(false),
            left: tokio::sync::Mutex::new(DRAINS_AT_MOST),
        }
    }
}

impl Drain {
    fn leave_owners(&self) {
        if let Some(bus) = self.bus.get() {
            bus.leave_owners();
        }
    }

    /// Commit nothing more, through any database.
    fn stop(&self) {
        if let Some(fence) = self.fence.get() {
            self.stopped.call_once(fence);
        }
    }

    /// Leave, answer what was delivered, stop the fence. `last`: before the
    /// lease is let go or the process ends, `any` left too by a store that
    /// leaves it. Before that it is served on, so no caller finds nobody.
    async fn drain(&self, last: bool) {
        self.leave_owners();
        if let Some(bus) = self.bus.get() {
            if last && self.any.load(Ordering::SeqCst) {
                bus.leave_owner(routing::ANY);
            }
            let mut left = self.left.lock().await;
            let began = meridian_clock::moment();
            moves::draining(Some(meridian_clock::steady_moment() + *left));
            let unanswered = bus.answered(*left).await;
            moves::draining(None);
            *left = left.saturating_sub(began.elapsed());
            if unanswered > 0 {
                tracing::warn!(
                    unanswered,
                    "requests delivered to this writer were not answered within its drain: \
                     nothing they write commits from here"
                );
            }
        }
        self.stop();
    }
}

/// A writer fenced while it serves on, told to stop: `any` refused before
/// its fence stops, so a request admitted meanwhile has its commit refused,
/// answered "ask again" as a refused one is (review-c5n5 F1).
pub(super) fn stop_fenced(bus: &Bus, stop_committing: impl FnOnce()) {
    bus.leave_owners();
    bus.refuse_from_here();
    stop_committing();
}

impl Holding {
    /// This hold, its owner values answered on `bus`.
    pub(super) fn on(self, bus: &Arc<Bus>) -> Self {
        self.serving_on.answers_on(bus);
        self
    }

    /// What this writer's fence stops by: `stop_committing`, every
    /// database's ([`meridian_changes::Fence::stop`]). Said beside
    /// [`Holding::keep`], before it serves: its lease is never let go before
    /// it has run. `leaves_any`: its last drain leaves `any` too (M5 5.5).
    // INTERIM(v32): the book leaves any subscribed after its drain, to pass on what comes there, so a request delivered to it between the drain and the process's end may go unanswered, its caller told nothing until its deadline; ended by B2 part 4's session 5, which deletes the book's hand-on and has it leave any as the lake does
    pub fn stops_by(&self, leaves_any: bool, stop_committing: impl Fn() + Send + Sync + 'static) {
        let drain = &self.serving_on.0.drain;
        let _ = drain.fence.set(Box::new(stop_committing));
        drain.any.store(leaves_any, Ordering::SeqCst);
    }

    /// This writer, no lease fencing it, told to stop: drained, it commits
    /// nothing more, and every write it receives is handed on
    /// ([`Bus::stop_writing_here`]) while it serves on.
    ///
    /// Its fence stops before the hand-on begins: a write of `any` between
    /// the two is refused as a fenced one is, to be asked again, and never
    /// commits.
    pub async fn stop_writing(&self, bus: &Arc<Bus>) {
        self.serving_on.answers_on(bus);
        self.serving_on.0.drain.drain(false).await;
        bus.stop_writing_here(read_after::is_read);
    }
}

impl ServingOn {
    pub(super) fn answers_on(&self, bus: &Arc<Bus>) {
        let _ = self.0.drain.bus.set(Arc::clone(bus));
    }

    /// A writer another epoch, or another holder of its lease, has passed:
    /// it is in its writer group's queue no longer, so no request is shared
    /// between it and its replacement (M5 5.5), and commits nothing more.
    /// `refuse` runs between the two.
    pub(super) fn stop_at_once(&self, refuse: impl FnOnce()) {
        self.0.drain.leave_owners();
        refuse();
        self.0.drain.stop();
    }

    /// The drain a writer ends with, whatever ended it ([`Drain::drain`]).
    /// Drained already, nothing but what came to it since.
    pub(super) async fn drain(&self) {
        self.0.drain.drain(true).await;
    }
}

#[cfg(test)]
#[path = "stopping_tests.rs"]
mod tests;
