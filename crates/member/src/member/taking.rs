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
    /// When they last began: the moment of the grant they renew.
    begun: std::sync::Mutex<Option<tokio::time::Instant>>,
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
            begun: std::sync::Mutex::new(None),
        }
    }

    /// Renew `elector`'s Lease from now, every renew, where no renewals
    /// of it run already: called where the Lease is taken
    /// ([`super::Member::wait_to_write_unless`]'s return, and each grant
    /// after a stand-by), so nothing a member does between its Lease and
    /// its seat lets the Lease lapse under it.
    pub(crate) fn begin<L: Leases + 'static>(&self, elector: &Arc<tokio::sync::Mutex<Elector<L>>>) {
        let mut running = self.running.lock().unwrap_or_else(|held| held.into_inner());
        if running.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        *self.begun.lock().unwrap_or_else(|held| held.into_inner()) =
            Some(meridian_clock::moment());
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

    /// When the grant they renew was taken: when they began, or now where
    /// none began.
    fn since(&self) -> tokio::time::Instant {
        self.begun
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .unwrap_or_else(meridian_clock::moment)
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

/// A writer that took its lease, its store's database reached by `reach`,
/// seated through the record by `seat` (M2 4.1 step 1) and its store
/// raised by `raise` (step 2), or made to hold nothing by `forget` where
/// that failed: from its Lease to its first serve it is
/// 4.1.1's writer (DL 2026-12-24, "PR 254, a take-over while the database
/// changes its primary", R1 to R4, and "R3 while an attempt is only
/// reaching its database").
///
/// - **Its Lease is renewed from its take** (`renewals`), through its seat
///   take and its raise, and on as it serves. Before, nothing renewed it
///   until the take-over was done and one renew had passed, and a take the
///   database's failover held 4 s lost the Lease to a ready standby (PR
///   254's ha upgrade job 159299486607: l4x8f and 294qt).
/// - **One attempt is `reach`, then `seat`, then `raise`.** One that ends
///   with nothing the record said of the seat -- its store's database or
///   the record not reached, its Lease not read, the take's outcome not
///   known, the raise failed -- is tried again in place every
///   [`crate::WAIT_AGAIN_AFTER`], the seat taken again by a new
///   compare-and-set (M2 E4). The process does not end: it is a writer not
///   ready. Before, it ended holding its Lease, and its store had no
///   writer until the Lease lapsed (the same job: zlmhh).
/// - **After one lease duration from its grant with no attempt through,
///   it gives its Lease back and stands by again** (4.1.1), as below.
///   Between attempts, never under a seat take or a raise in flight: a
///   take that commits under the next taker's read ends that taker
///   refused.
/// - **`reach` is no take in flight:** it takes nothing in the record. It
///   is the store's own work before its seat: the read that proves its
///   database answers and, for the book and the lake, each partition's or
///   range's writer group named and read ([`super::Holding::epoch_naming`]),
///   run again at every attempt and every new grant, so no raise goes by
///   owners read under an earlier grant. One
///   lease duration from the grant with `reach` still out, the renewals
///   end and the Lease is released while it waits ([`let_go_reaching`]),
///   as it is at once where `told` says to stop meanwhile. Nothing is
///   sent to the record when that `reach` returns, whatever it answers,
///   and only then does the member stand by again: until it has returned
///   it is not ready and takes no Lease.
/// - **Its Lease is read, never assumed, before every `reach` and every
///   `seat`** ([`its_own_still`]), a retry's included. Another's, or
///   nobody's: nothing is written to its store, nothing is sent to the
///   record, and it stands by again. Before, a retry after a raise that
///   failed took the seat from a successor its renewal had not read yet.
/// - **An attempt that got nothing through sets `waiting`**, in the words
///   of its last such attempt, whichever step failed -- its Lease not read,
///   the reach, the naming, the seat take, the raise -- from the first
///   until it serves or stands by again (the CTO, 2026-12-24, rule C); not
///   where its Lease was given back under its reach. No report carries it
///   until v33: none is sent between the Lease and the first serve, so the
///   reason is in its log alone (registered at [`given_back_unreached`]).
///   Set in one place and cleared in one ([`no_longer_said`]).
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
/// What an attempt that did not come through leaves in the process (the
/// take-over's rule A, CTO 2026-12-24: review 2's findings 1 and 2 came
/// from state nobody had listed):
///
/// | State | After such an attempt |
/// |---|---|
/// | each store's fence (token, items, where placed, unserved) | none, for a store of one database as of several: a raise that failed keeps its take in the store, one sent and not answered being raised again on the same identity (M2 4.6), and one database's may have committed though another's failed; so the attempt has the store forget it, here and nowhere else (`forget`: `Store::forget_taken`, `captured::Writer::forget_taken`) |
/// | each store's watch (identity seen, moved) | kept: set by connections and by a look that settled, never by the attempt; with no token nothing follows it |
/// | the spread's databases not raised | untouched: kept only by a raise that answered |
/// | the seat its lost take read (`Seats`, `first`) | kept until a take wins or a new grant (`granted`) |
/// | the member's last token (`Seats`, `taken`) | kept from a take that won though its raise failed: what a re-take holds |
/// | the registered re-take | kept for the process: called only by a store holding a token, on a new timeline |
/// | renewals | running until its Lease is given back or it ends |
/// | `waiting` | the words of its last attempt that got nothing through: set, read by no report until v33 |
///
/// Every other refusal ends it as before, its lease given back
/// ([`given_back_where_refused`]); a take never made
/// ([`NotSeated::no_right`]) ends it keeping its lease; another holder
/// read at a renewal steps it down. None where `told` -- to stop -- says so
/// before it is seated, heard between attempts and while `reach` is out:
/// it holds no lease then, one it still held given up as on any planned
/// stop ([`release_on_stop`]; ruled 2026-11-15). Blocking: for a caller
/// off the runtime's threads (`block_in_place`).
pub(crate) fn seated_and_raised<L: Leases + 'static>(
    elector: &Arc<tokio::sync::Mutex<Elector<L>>>,
    (standing_by, renewals): (&StandingBy, &Arc<Renewals>),
    told: &tokio::sync::watch::Receiver<bool>,
    mut granted: impl FnMut(),
    mut reach: impl FnMut() -> Result<(), String>,
    mut seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
    (mut raise, mut forget): (
        impl FnMut(&meridian_changes::TookOver) -> Result<u64, String>,
        impl FnMut(),
    ),
) -> Result<Option<(meridian_changes::TookOver, u64)>, String> {
    let component = standing_by.component;
    // Blocking, as the take is: the caller is off the runtime's threads
    // (`block_in_place`).
    let runtime = tokio::runtime::Handle::current();
    let duration = runtime.block_on(async { elector.lock().await.settings().duration });
    // Begun where the Lease was taken, by a binary's member: nothing new
    // begins here then.
    renewals.begin(elector);
    // When it took the Lease it holds, and what its last attempt under it
    // reached nothing with.
    let mut taken = renewals.since();
    let mut unreached: Option<String> = None;
    let mut given_back = false;
    // Whether `waiting` says why its last attempt got nothing through.
    let mut attempt_said = false;
    let held = || runtime.block_on(its_own_still(elector, component));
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
                no_longer_said(&mut attempt_said);
                return Err(crate::Wait::NotYet(why));
            }
            // Its Lease read first: `reach` writes its store's owners, and
            // a member that knows its Lease has gone writes nothing.
            let reached = match held() {
                Ok(true) => {
                    // Reached, its Lease let go of where that outlasts it.
                    let (returned, returns) = tokio::sync::oneshot::channel();
                    let letting_go = runtime.spawn(let_go_reaching(
                        (Arc::clone(elector), Arc::clone(renewals)),
                        component,
                        duration.saturating_sub(taken.elapsed()),
                        told.clone(),
                        returns,
                    ));
                    let reached = reach();
                    let _ = returned.send(());
                    if runtime.block_on(letting_go).unwrap_or(false) {
                        given_back = true;
                        no_longer_said(&mut attempt_said);
                        return Err(crate::Wait::NotYet(reached.err().unwrap_or_else(|| {
                            format!(
                                "{component} reached its store's database only once its lease was given back"
                            )
                        })));
                    }
                    // And again before its seat: `reach` may have been long.
                    reached.and_then(|()| held())
                }
                unheld => unheld,
            };
            let not = match reached {
                Err(failed) => NotSeated::unsettled(failed),
                Ok(false) => {
                    let why = format!(
                        "{component} took nothing: its lease is not its own any more, and a seat \
                         is taken only on a lease read as its own"
                    );
                    tracing::warn!(
                        component,
                        "a standby again: its lease is not its own any more; nothing is sent to \
                         the ownership record"
                    );
                    // Released where it names this member still, unrenewed
                    // a lease duration as this member saw it.
                    runtime.block_on(async {
                        renewals.stop().await;
                        release_on_stop(elector, component).await;
                    });
                    said().set_mode(Mode::Standby);
                    given_back = true;
                    no_longer_said(&mut attempt_said);
                    return Err(crate::Wait::NotYet(why));
                }
                Ok(true) => {
                    let by = runtime
                        .block_on(async { taking_over_by_its_lease(&*elector.lock().await) });
                    match seat(by) {
                        Ok(by) => match raise(&by) {
                            Ok(epoch) => {
                                no_longer_said(&mut attempt_said);
                                return Ok((by, epoch));
                            }
                            // The one place a store forgets (rule A): its
                            // attempt is given up, and until the next one's
                            // seat no reach, pin or look re-takes by it.
                            Err(failed) => {
                                forget();
                                NotSeated::unsettled(failed)
                            }
                        },
                        Err(not) => not,
                    }
                }
            };
            if !not.refused && !not.no_right {
                // The one place `waiting` is told why (rule C): an attempt
                // that got nothing through ends here, whichever step failed,
                // but for one whose Lease was given back under its reach.
                said().set_waiting(not.words.clone());
                attempt_said = true;
                if taken.elapsed() < duration {
                    unreached = Some(not.words.clone());
                } else {
                    runtime.block_on(given_back_unreached(
                        elector, renewals, component, &not.words,
                    ));
                    given_back = true;
                    no_longer_said(&mut attempt_said);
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
            no_longer_said(&mut attempt_said);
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

/// A member whose `waiting` said why its last attempt got nothing through
/// says it no more: it serves, or stands by again. The one place that
/// clears what [`seated_and_raised`] set.
fn no_longer_said(attempt_said: &mut bool) {
    if std::mem::take(attempt_said) {
        said().done_waiting();
    }
}

/// Whether the Lease is this member's still, read now and never assumed
/// from its last renewal: what every `reach` and every seat take waits on. Not read, it is
/// not known, and no take is sent on it.
// INTERIM(v33): between the read of its Lease and its seat take a member is not told that another took the Lease and seated: its take then deposes that successor, which steps down fenced; the record's compare-and-set cannot close it, being on the seat as this same take reads it, and a take that landed has forgotten the seat it first read (seat.rs, `first`); the stretch is one read of the Lease and the take's own connect, up to 5 s, and needs the Lease to pass and the successor to seat within it (the read-only review's point 1; the coordinator, 2026-12-24)
async fn its_own_still<L: Leases>(
    elector: &tokio::sync::Mutex<Elector<L>>,
    component: &str,
) -> Result<bool, String> {
    let mut elector = elector.lock().await;
    match elector.watch(meridian_clock::steady_moment()).await {
        Ok(holder) => Ok(holder.as_deref() == Some(elector.settings().holder.as_str())),
        Err(failed) => Err(format!(
            "{component} took nothing: its lease could not be read, and a seat is taken only on \
             a lease read as its own: {failed}"
        )),
    }
}

/// A member's Lease let go of while its `reach` is out (R3 while an
/// attempt is only reaching its database): `reach` takes nothing in the
/// record, so the Lease is given back under it. It takes no seat, item or
/// shape for this member (the CTO, 2026-12-24, on the take-over's reviews);
/// a generation raised by a look on a new timeline (M2 6.4) is any
/// connector's, and asks for no Lease. That holds of all it does: its read
/// of its store's head epoch; the book's pin, in its own databases alone,
/// and its read of its partitions' writer groups, which *reads* the
/// record's items on a session looked at first; and the lake's, whose pin
/// *reads* the record's rows of its unnamed ranges on such a session too
/// -- reads, and no seat, item or shape changed by them -- and writes
/// its own database only `SET writer_group WHERE writer_group IS NULL`, a
/// value fixed by the range and the record's row or the count: a member
/// whose Lease has gone writes there what its successor would, and the
/// first write stands. Given back once `left`, what is
/// left of one lease duration from its grant, has passed, or at once where
/// `told` says to stop. Whether it was, said once `returns` says that
/// `reach` has returned: a give-back begun is finished first, never cut.
async fn let_go_reaching<L: Leases>(
    (elector, renewals): (Arc<tokio::sync::Mutex<Elector<L>>>, Arc<Renewals>),
    component: &'static str,
    left: std::time::Duration,
    mut told: tokio::sync::watch::Receiver<bool>,
    mut returns: tokio::sync::oneshot::Receiver<()>,
) -> bool {
    tokio::select! {
        biased;
        _ = &mut returns => false,
        _ = meridian_clock::wait(left) => {
            let why = "its store's database has not said whether it is reached";
            given_back_unreached(&elector, &renewals, component, why).await;
            true
        }
        // Nobody left to tell it: `left` decides.
        true = async { told.wait_for(|stop| *stop).await.is_ok() } => {
            tracing::info!(
                component,
                "told to stop while it reaches its store's database: giving its lease up"
            );
            renewals.stop().await;
            release_on_stop(&elector, component).await;
            true
        }
    }
}

/// A member whose attempts reached nothing for one lease duration from its
/// take gives its Lease back, its renewals stopped first, and is a standby
/// again (M2 4.1.1): a member that can reach the store's database takes
/// it. With the database down for everyone the Lease passes from member to
/// member; no seat moves and no `change` row is written (4.1.1(a)).
// INTERIM(v33): with a store's database down for every member, the store's Lease passes from member to member, about every 7 s where the reach fails at once (one lease duration, then the next member's look) and lying free between where each waits up to 30 s for a pooled connection (r2d2's default) after giving it back, each pod turning not ready as it takes it and ready again as it stands by; no seat moves and no `change` row is written (M2 4.1.1(a)); 4.1.1(d)'s limit, whose proposal is owed (DL 2026-12-24, "PR 254, a take-over while the database changes its primary")
// INTERIM(v33): an attempt that fails for a reason that lasts and no type tells -- a right its login is not granted yet (SQLSTATE 42501) among them -- at its store's reach, the pin, the pin's read of the record, the owners' read, the list of its items inside the take or the raise, is tried again for as long as it lasts, the member saying why in its log alone, and is seated with no restart once the cause goes; only a failing raise, its seat take succeeding, writes rows: each such attempt takes the seat again, so the record gains an ownership `change` row about every 2 s, about 43,000 a day for each store failing so; a failing reach, pin, owners' read or list writes none; one refused so at the raise in a database that is not its home is not tried again: the member serves without that database's items, refused by name, until a request for one, refused as not served, raises it once more; either way the store's Lease gains a transition about every 7 s where the reach fails at once; no cap and no backoff (a backoff inside one grant saves about three takes in 6 s, and a bound across grants needs something members share); ended by the proposal owed for M2 4.1.1(d), which also asks whether a member that reads the seat as its own at its epoch under the same grant need take it again (the CTO, 2026-12-24, batch d point 3, and rule B's second ruling)
// INTERIM(v33): one cause, a right its login is not granted yet (SQLSTATE 42501: a migration's grant lands in a second step, after the schema a member waited for), has two outcomes: at the seat take's own call, at the first read of the seat, at the connect itself and at its session's look it ends the member (`NotSeated::no_right`; DL 2026-12-24 05:17 point 1), and everywhere else in an attempt it is waited out, so the same window can restart a member there today; ended by a ruling that makes the two one, taken with the proposal owed for M2 4.1.1(d), or sooner if the roll count (rolls.py) ever shows a restart from it (the CTO, 2026-12-24, rule B's second ruling, condition 1)
// INTERIM(v33): no report is sent between a member's taking its store's Lease and its first serve, so why it does not get through is in its log alone: `waiting` is set and nothing reads it, and a reach that outlasts the Lease does not set it; what is seen meanwhile is no writer for the store, its standbys' reports healthy with no reason, and the Lease's transitions, where before the container's restarts showed it; rule 1051's "recovers by itself" is met and its "explained" is not; ended by a report from the Lease to the first serve, with its owner and its mode, in the proposal owed for M2 4.1.1(d), which also rules whether the words outlive a stand-by (the CTO, 2026-12-24, the take-over's third look, findings 1 and 2)
// INTERIM(v33): nothing bounds a seat take or a raise as a whole, and a Lease is never released under one in flight, a raise waiting for a connection of the store's pool included: by reading, the seat take is 5 s to connect and up to eight statements of 5 s (45 s), with a read-back of up to 30 s more where its answer was lost, and the raise up to 30 s for a pooled connection (r2d2's default; `meridian_changes::pool` sets none) and 5 s a statement; so a holder whose take or raise hangs beside a standby that reaches the database keeps its Lease one lease duration and up to that sum, 6 s + 75 s at the take's worst (the coordinator and the CTO, 2026-12-24)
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

impl super::Holding {
    /// Sessions on the record as [`Self::mover`] opens them, one refused
    /// for a right its login lacks told by its type
    /// ([`crate::record::Seats::session_by_type`]): what the lake's pin and
    /// the book's owners' read read the record on. None where it takes no
    /// seat.
    pub fn sessions_by_type(&self) -> Option<Arc<crate::record::Opening>> {
        let seats = self.seats.clone()?;
        Some(Arc::new(move || seats.session_by_type()))
    }
}
