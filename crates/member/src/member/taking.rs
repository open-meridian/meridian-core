//! Between its Lease and its first serve (M2 4.1 step 1, 4.1.1; DL
//! 2026-12-24, "PR 254, a take-over while the database changes its
//! primary"): how a member that took its Lease takes its seat through the
//! record and raises its store, and what becomes of its Lease meanwhile.

use std::sync::Arc;

use super::{
    release_on_stop, renew_while_writing, said, taking_over_by_its_lease, Mode, ServingOn,
    StandingBy,
};
use crate::lease::{Elector, Leases};

/// Why a writer that took its lease was not seated: its words, and whether
/// the record refused its seat
/// ([`meridian_changes::seat::NotTaken::Refused`]) -- typed where the take
/// came back, never read out of the words (review-b1-pr2-r2-b L1).
#[derive(Debug)]
pub(crate) struct NotSeated {
    pub(crate) words: String,
    pub(crate) refused: bool,
    /// Another member took the seat since this take read it
    /// ([`meridian_changes::seat::NotTaken::AnotherTook`]).
    pub(crate) another: bool,
    /// The record refused it for what time settles
    /// ([`meridian_changes::seat::NotTaken::NotYet`]).
    pub(crate) not_yet: bool,
    /// The take was not made, for what no other try settles: its login
    /// may not call it ([`meridian_changes::seat::NotTaken::NoRight`]), or
    /// no record is named to a seat holder with a lease. Nothing the record
    /// said of the seat.
    pub(crate) no_right: bool,
}

impl NotSeated {
    /// Not seated, and nothing the record said of the seat: its store's
    /// database or the record not reached, or the take's outcome not known.
    pub(crate) fn unsettled(words: String) -> Self {
        Self {
            words,
            refused: false,
            another: false,
            not_yet: false,
            no_right: false,
        }
    }

    /// Not seated, the take never made ([`Self::no_right`]).
    pub(crate) fn no_right(words: String) -> Self {
        Self {
            no_right: true,
            ..Self::unsettled(words)
        }
    }
}

/// How a leased writer steps down: [`super::step_down`], or a test's own.
type Down = dyn Fn(&'static str, &str) + Send + Sync;

/// A leased member's renewals of its Lease, from its take
/// ([`super::renew_while_writing`]): begun as it takes its seat, stopped
/// where it gives the Lease back, and running on as it serves
/// ([`super::Holding::keep`] begins none beside them).
pub(crate) struct Renewals {
    component: &'static str,
    serving_on: ServingOn,
    down: Arc<Down>,
    running: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Renewals {
    /// `component`'s renewals, not begun, stepping down with `down` where
    /// one reads another holder.
    pub(crate) fn stepping_down_with<D>(
        component: &'static str,
        serving_on: ServingOn,
        down: D,
    ) -> Self
    where
        D: Fn(&'static str, &str) + Send + Sync + 'static,
    {
        Self {
            component,
            serving_on,
            down: Arc::new(down),
            running: std::sync::Mutex::new(None),
        }
    }

    /// Renew `elector`'s Lease from now, every renew, where no renewals
    /// of it run already.
    pub(crate) fn begin<L: Leases + 'static>(&self, elector: &Arc<tokio::sync::Mutex<Elector<L>>>) {
        let mut running = self.running.lock().unwrap_or_else(|held| held.into_inner());
        if running.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let down = Arc::clone(&self.down);
        *running = Some(tokio::spawn(renew_while_writing(
            Arc::clone(elector),
            self.component,
            self.serving_on.clone(),
            move |component, why| down(component, why),
        )));
    }

    /// `component`'s renewals, not begun, stepping down as a writer does
    /// ([`super::step_down`]).
    pub(crate) fn of(component: &'static str, serving_on: &ServingOn) -> Self {
        Self::stepping_down_with(component, serving_on.clone(), |component, why| {
            super::step_down(component, why)
        })
    }

    /// Whether they run.
    pub(crate) fn running(&self) -> bool {
        self.running
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    }

    /// Stopped, and waited for: this member writes its Lease no more by
    /// them. A renewal out is cut where it stands, as one past its bound
    /// is; the release that follows reads the Lease again.
    pub(crate) async fn stop(&self) {
        let task = self
            .running
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }
}

/// A taker whose seat take the record refused gives its lease back before
/// it ends (the coordinator's ruling, 2026-12-13).
/// Only a refusal ([`NotSeated::refused`]: the record answered, and the
/// seat is not this member's to take -- its count is not the record's, or
/// another took it): holding the lease on, it would take nothing while its
/// standby waited the lease out (PR CI 49106160552, reconfigure "ha groups
/// raised": the lake's group 1 taken as lapsed 7 s later). Not here for a
/// take that did not reach its store's database or the record: that one is
/// tried again, and its lease given back only after one lease duration
/// ([`seated_and_raised`]). Nor for one whose login may not call the take:
/// every member of the store has that login, and none would take what
/// this one gave back.
pub(crate) async fn given_back_where_refused<L: Leases>(
    elector: Option<&tokio::sync::Mutex<Elector<L>>>,
    component: &str,
    not: &NotSeated,
) {
    if let (Some(elector), true) = (elector, not.refused) {
        tracing::warn!(
            component,
            "its seat take was refused: giving its lease back before it ends"
        );
        release_on_stop(elector, component).await;
    }
}

/// A writer that took its lease, seated through the record by `seat` (M2
/// 4.1 step 1) and its store raised by `raise` (step 2): from its Lease to
/// its first serve it is 4.1.1's writer (DL 2026-12-24, "PR 254, a
/// take-over while the database changes its primary", R1 to R4).
///
/// - **Its Lease is renewed from its take** (`renewals`), through its seat
///   take and its raise, and on as it serves. Before, nothing renewed it
///   until the take-over was done and one renew had passed, and a take the
///   database's failover held 4 s lost the Lease to a ready standby (PR
///   254's ha upgrade job 159299486607: l4x8f and 294qt).
/// - **One attempt is `seat`, then `raise`.** One that ends with nothing
///   the record said of the seat -- its store's database or the record not
///   reached, the take's outcome not known, the raise failed -- is tried
///   again in place every [`crate::WAIT_AGAIN_AFTER`], the seat taken
///   again by a new compare-and-set (M2 E4). The process does not end: it
///   is a writer not ready. Before, it ended holding its Lease, and its
///   store had no writer until the Lease lapsed (the same job: zlmhh).
/// - **After one lease duration from its take with no attempt through, it
///   gives its Lease back and stands by again** (4.1.1), as below. Only
///   between attempts, never under one in flight: a take that commits
///   under the next taker's read ends that taker refused. So a standby
///   that can reach the database has the Lease within one lease duration
///   and one attempt's own bound of the take.
/// - **Refused for what time settles** -- the store's seed not passed, its
///   shape not seeded, no raise named for the control database's identity
///   (M2 2.5: "v32 members come up and stand by") -- it gives its lease
///   back at once and, at the earliest [`crate::WAIT_AGAIN_AFTER`] later,
///   stands by again as it did the first time
///   ([`StandingBy::until_held`]) until it takes the lease again; then it
///   tries again (review rows PR 1 R4 F4).
/// - **Each new Lease grant is told to `granted`** before its first
///   attempt: 4.1 step 4 bars a deposed member under the same grant only.
/// - Each try is handed the takeover of the lease as it holds it then: why
///   it last took it, and from whom, which the store records (M2 2.4).
/// - Its renewals stop before its Lease is given back, and before it ends:
///   a renewal is a look, and a look takes a free Lease, outside the gate
///   its standing-by takes it through (M2 4.1.2).
///
/// Every other refusal ends it as before, its lease given back
/// ([`given_back_where_refused`]); a take never made
/// ([`NotSeated::no_right`]) ends it keeping its lease; another holder
/// read at a renewal steps it down. None where `told` -- to stop -- says so
/// before it is seated, heard between attempts: it holds no lease then, one
/// it still held given up as on any planned stop ([`release_on_stop`];
/// ruled 2026-11-15). Blocking: for a caller off the runtime's threads
/// (`block_in_place`).
pub(crate) fn seated_and_raised<L: Leases + 'static>(
    elector: &Arc<tokio::sync::Mutex<Elector<L>>>,
    (standing_by, renewals): (&StandingBy, &Arc<Renewals>),
    told: &tokio::sync::watch::Receiver<bool>,
    mut granted: impl FnMut(),
    mut reach: impl FnMut() -> Result<(), String>,
    mut seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
    mut raise: impl FnMut(&meridian_changes::TookOver) -> Result<u64, String>,
) -> Result<Option<(meridian_changes::TookOver, u64)>, String> {
    let component = standing_by.component;
    // Blocking, as the take is: the caller is off the runtime's threads
    // (`block_in_place`).
    let runtime = tokio::runtime::Handle::current();
    let duration = runtime.block_on(async { elector.lock().await.settings().duration });
    renewals.begin(elector);
    // When it took the Lease it holds, and what its last attempt under it
    // reached nothing with.
    let mut taken = meridian_clock::moment();
    let mut unreached: Option<String> = None;
    let mut given_back = false;
    let seated = crate::wait_within_unless(
        &format!("{component}'s seat in the ownership record"),
        None,
        crate::WAIT_AGAIN_AFTER,
        Some(told),
        || {
            if given_back {
                let held = runtime.block_on(async {
                    let mut held = elector.lock().await;
                    held.stand_by_again();
                    standing_by.until_held(&mut held, &mut told.clone()).await
                });
                if !held {
                    return Err(crate::Wait::NotYet(format!(
                        "{component} stood by and holds no lease"
                    )));
                }
                given_back = false;
                renewals.begin(elector);
                taken = meridian_clock::moment();
                granted();
            }
            // One lease duration from its take, and no attempt through.
            if let Some(why) = unreached.take_if(|_| taken.elapsed() >= duration) {
                runtime.block_on(given_back_unreached(elector, renewals, component, &why));
                given_back = true;
                return Err(crate::Wait::NotYet(why));
            }
            let by = runtime.block_on(async { taking_over_by_its_lease(&*elector.lock().await) });
            let not = match reach()
                .map_err(NotSeated::unsettled)
                .and_then(|()| seat(by))
            {
                Ok(by) => match raise(&by) {
                    Ok(epoch) => return Ok((by, epoch)),
                    Err(failed) => NotSeated::unsettled(failed),
                },
                Err(not) => not,
            };
            if !not.refused && !not.no_right {
                if taken.elapsed() < duration {
                    unreached = Some(not.words.clone());
                } else {
                    runtime.block_on(given_back_unreached(
                        elector, renewals, component, &not.words,
                    ));
                    given_back = true;
                }
                return Err(crate::Wait::NotYet(not.words));
            }
            runtime.block_on(async {
                renewals.stop().await;
                given_back_where_refused(Some(elector), component, &not).await;
            });
            if !not.not_yet {
                return Err(crate::Wait::Refused(not.words));
            }
            tracing::warn!(
                component,
                why = %not.words,
                "a standby again: its seat take waits on what time settles; it takes the lease again later"
            );
            said().set_mode(Mode::Standby);
            given_back = true;
            Err(crate::Wait::NotYet(not.words))
        },
    )?;
    if seated.is_none() && !given_back {
        runtime.block_on(async {
            renewals.stop().await;
            release_on_stop(elector, component).await;
        });
    }
    Ok(seated)
}

/// A member whose attempts reached nothing for one lease duration from its
/// take gives its Lease back, its renewals stopped first, and is a standby
/// again (M2 4.1.1): a member that can reach the store's database takes
/// it. With the database down for everyone the Lease passes from member to
/// member; no seat moves and no `change` row is written (4.1.1(a)).
// INTERIM(v33): with a store's database down for every member, the store's Lease passes from member to member about every 7 s (one lease duration, then the next member's look), each pod turning not ready as it takes it and ready again as it stands by; no seat moves and no `change` row is written (M2 4.1.1(a)); 4.1.1(d)'s limit, whose proposal is owed (DL 2026-12-24, "PR 254, a take-over while the database changes its primary")
// INTERIM(v33): nothing bounds one attempt as a whole, and its Lease is given back only between attempts: by reading, reach and the raise each wait up to 30 s for a connection of the store's pool (r2d2's default; `meridian_changes::pool` sets none) and 5 s a statement, and the seat take 5 s to connect and up to eight statements of 5 s, with a read-back of up to 30 s where its answer was lost; so a holder cut off from its database beside a standby that reaches it keeps its Lease one lease duration and up to that sum; a seat take or a raise in flight is never released under (the coordinator and the CTO, 2026-12-24)
async fn given_back_unreached<L: Leases>(
    elector: &tokio::sync::Mutex<Elector<L>>,
    renewals: &Renewals,
    component: &str,
    why: &str,
) {
    tracing::warn!(
        component,
        why,
        "a standby again: no attempt at its seat and its raise came through for one lease \
         duration; giving its lease back to a member that reaches the store's database"
    );
    renewals.stop().await;
    release_on_stop(elector, component).await;
    said().set_mode(Mode::Standby);
}
