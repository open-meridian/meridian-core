//! How a member stands by on its lease: the first time, as it starts, and
//! again, where it gave the lease back because the record refused its seat
//! for what time settles (M2 2.5: "v32 members come up and stand by").

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use meridian_bus::Bus;

use super::asked::{verdict, Defers, NotTaking, NOT_ASKING};
use super::{
    follow_tail, give_up_if_mine, member_name, report_forever, said, Asked, Count, Mode, NewerLook,
    RELEASE_TRIED_EVERY, STEP_DOWN_RELEASE,
};
use crate::lease::{Elector, Leases, Standing};
use crate::now_ns;

/// How a member stands by on its lease, each time it does.
#[derive(Clone)]
pub(crate) struct StandingBy {
    pub(crate) bus: Arc<Bus>,
    pub(crate) component: &'static str,
    /// The change log's domain it follows; none for the launcher, which
    /// keeps no store.
    pub(crate) domain: Option<&'static str>,
    /// The lag it reports, and a reader's readiness bound: a standby is
    /// not judged by it.
    pub(crate) ready_lag: Duration,
    /// How often it looks at the lease.
    pub(crate) look_every: Duration,
    /// Its look at the record's count ([`super::Member::deferring_to_newer`]).
    pub(crate) newer: Option<Arc<NewerLook>>,
}

impl StandingBy {
    /// Stand by until this member holds its lease, or is told to stop:
    /// whether it holds it. Meanwhile it reports as a standby and follows
    /// its writer's change log, ready while it could take the Lease (M2
    /// 2.5; `asked.rs`); holding the lease, it is a writer not yet ready,
    /// and follows nobody.
    pub(crate) async fn until_held<L: Leases>(
        &self,
        elector: &mut Elector<L>,
        told: &mut tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        // What its verdict tells its look at the Lease: what became of
        // its ask and of its tail (`asked.rs`). The
        // launcher's standby follows and asks nobody: no gate is on its
        // Lease, and its writer is never stepped down refused.
        let seen = self
            .domain
            .map(|domain| Arc::new(Asked::asking(&self.bus, domain)));
        self.until_held_seeing(elector, told, seen).await
    }

    /// [`Self::until_held`], its look and its verdict telling each other
    /// by `seen`: its own, or one a test reads.
    ///
    /// A store's standby runs two tasks beside its look, for as long as it
    /// stands by: its verdict, which alone says its readiness
    /// ([`verdict`]), and its following, which says its lag. Neither ends
    /// by itself; one that did -- the tail's subscription ended, a panic
    /// -- would leave a verdict nobody makes, or a lag nobody says, with
    /// the last word standing. So the end of either ends the standing-by,
    /// as a stop does: not ready, the look finished and a Lease it took
    /// given up, and false.
    pub(crate) async fn until_held_seeing<L: Leases>(
        &self,
        elector: &mut Elector<L>,
        told: &mut tokio::sync::watch::Receiver<bool>,
        seen: Option<Arc<Asked>>,
    ) -> bool {
        said().set_mode(Mode::Standby);
        let reporting = tokio::spawn(report_forever(Arc::clone(&self.bus), self.component));
        let mut tasks = Vec::new();
        if let Some((domain, seen)) = self.domain.zip(seen.clone()) {
            // Not ready before its look first reads the record's count.
            if self.newer.is_some() {
                seen.defers(Defers::NotLooked);
            }
            // Subscribed before its verdict first asks the broker for it:
            // the broker answers "held" of a subject nobody subscribed to.
            let tail = self
                .bus
                .subscribe_every(&meridian_changes::every_changes_topic(domain));
            let verdict = verdict(Arc::clone(&self.bus), domain, seen);
            let following = follow_tail(
                Arc::clone(&self.bus),
                domain,
                self.ready_lag,
                None,
                false,
                tail,
            );
            tasks.push(("verdict", tokio::spawn(verdict)));
            tasks.push(("following", tokio::spawn(following)));
        } else {
            // Nothing to follow: a standby of the launcher is ready while it
            // waits.
            crate::mark_ready(true);
        }
        // The look hears a stop, or the end of a task, between looks, and
        // is never dropped where it stands ([`stand_by_seeing`]).
        let (stop, mut stopped) = tokio::sync::watch::channel(*told.borrow());
        let holds = {
            let look = stand_by_seeing(
                elector,
                self.look_every,
                self.component,
                &mut stopped,
                self.newer.clone(),
                seen.as_deref(),
            );
            tokio::pin!(look);
            let mut telling = true;
            loop {
                tokio::select! {
                    biased;
                    heard = told.changed(), if telling => match heard {
                        Ok(()) => {
                            stop.send_if_modified(|stop| {
                                let before = *stop;
                                *stop |= *told.borrow();
                                *stop != before
                            });
                        }
                        // Nobody left to tell it.
                        Err(_) => telling = false,
                    },
                    ended = ended_first(&mut tasks), if !tasks.is_empty() => {
                        tracing::error!(
                            component = self.component,
                            ended,
                            "a standby: a task of its standing-by ended by itself: not ready, and \
                             standing by no longer"
                        );
                        stopped_and_waited_for(std::mem::take(&mut tasks)).await;
                        crate::mark_ready(false);
                        stop.send_replace(true);
                    }
                    holds = &mut look => break holds,
                }
            }
        };
        // Stopped, and waited for: a task aborted mid-poll on another
        // thread still finished that poll, and its readiness written then
        // -- mode "standby", maybe not ready -- landed after the writer's
        // own (a local run: the street's writer served, said "standby"
        // and the takeover's member set never settled). The verdict's
        // task is the one that writes it now. Its report as a standby too:
        // one left running each time it stood by would report beside the
        // next.
        tasks.push(("report", reporting));
        stopped_and_waited_for(tasks).await;
        // Not ready either way, said once its tasks have stopped: holding
        // nothing -- told to stop, or a task of its own ended -- nothing
        // else says so before the process ends, and the verdict's last
        // word stood; holding the Lease, it is a writer not yet serving.
        crate::mark_ready(false);
        if !holds {
            return false;
        }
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

/// What the ownership record has answered a standby of its store's
/// writer-group count: all its look keeps, from one look to the next, of
/// why it defers. Two facts, and [`Defers`] is worked out of them afresh
/// at each look; carried from look to look and patched, it was cleared by
/// a failed read and by "none yet", each saying ready early (DL
/// 2026-12-24, "PR 254: what the fourth review found, ruled").
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Answered {
    /// Its last answer, and when.
    last: Option<(Count, tokio::time::Instant)>,
    /// When it last answered another count than this member's, and whether
    /// it has answered this member's own since. Forgotten once it has, and
    /// one lease duration has passed since that "another".
    another: Option<(tokio::time::Instant, bool)>,
}

impl Answered {
    /// The two facts after a look made `at` that `found` an answer, or
    /// none where it failed.
    pub(super) fn after(
        self,
        found: Option<Count>,
        at: tokio::time::Instant,
        duration: Duration,
    ) -> Self {
        let another = match found {
            Some(Count::Another) => Some((at, false)),
            Some(Count::Own) => self.another.map(|(told, _)| (told, true)),
            Some(Count::NoneYet) | None => self.another,
        };
        Self {
            last: found.map(|count| (count, at)).or(self.last),
            another: another.filter(|(told, own_since)| !own_since || at - *told < duration),
        }
    }

    /// Why this standby defers, for its readiness, at the look made `at`.
    pub(super) fn defers(self, at: tokio::time::Instant) -> Defers {
        match (self.last, self.another) {
            (None, _) => Defers::NotLooked,
            (Some(_), Some(_)) => Defers::AnotherCount,
            // An answer of an earlier look: this one failed.
            (Some((_, answered)), None) if answered != at => Defers::NotRead,
            (Some((Count::NoneYet, _)), None) => Defers::NoCountYet,
            (Some(_), None) => Defers::No,
        }
    }
}

type Task = (&'static str, tokio::task::JoinHandle<()>);

/// The name of the first of `tasks` to end, which is taken out of them.
async fn ended_first(tasks: &mut Vec<Task>) -> &'static str {
    let ended = std::future::poll_fn(|context| {
        for (at, (_, task)) in tasks.iter_mut().enumerate() {
            if std::pin::Pin::new(task).poll(context).is_ready() {
                return std::task::Poll::Ready(at);
            }
        }
        std::task::Poll::Pending
    })
    .await;
    tasks.remove(ended).0
}

/// Each of `tasks` stopped, and waited for until it has.
async fn stopped_and_waited_for(tasks: Vec<Task>) {
    for (_, task) in tasks {
        task.abort();
        let _ = task.await;
    }
}

/// Stand by on a lease until this member holds it, or is told to stop:
/// whether it holds it.
///
/// A look that is out is always finished, never dropped where it stands:
/// the write that takes the lease may have landed before its answer is
/// read, and a member that stopped there would end holding a lease nobody
/// renews, its store unwritten until the lapse (step 3d, ruled 2026-11-15).
/// Told to stop, it is heard between looks; where the look just finished
/// took the lease, the lease is given up before this returns.
///
/// `seen` is what this standby's verdict says became of its ask and its
/// tail: the gate on its take (`asked.rs`).
pub(crate) async fn stand_by_seeing<L: Leases>(
    elector: &mut Elector<L>,
    look_every: Duration,
    component: &'static str,
    told: &mut tokio::sync::watch::Receiver<bool>,
    newer: Option<Arc<NewerLook>>,
    seen: Option<&Asked>,
) -> bool {
    let mut said_waiting = false;
    let mut said_refused = false;
    let mut said_deferring = false;
    // When a newer member of its group was last found there, and since
    // when the lease has been free while this member deferred, each by its
    // own clock (ruled 2026-11-16).
    let mut newer_seen: Option<tokio::time::Instant> = None;
    let mut free_since: Option<tokio::time::Instant> = None;
    // What the record has answered it. A look that fails defers for one
    // lease duration from the last answer, or before any from when it
    // began to stand by; and for as long as the record has not answered
    // its own count since another (DL 2026-12-24, "what the third review
    // found, ruled", 2, and "what the fourth review found, ruled", 3).
    let mut answered = Answered::default();
    let began = meridian_clock::moment();
    let duration = elector.settings().duration;
    // A look that failed may have taken the lease: its write landed and
    // its answer was lost (the review's L2).
    let mut may_hold = false;
    loop {
        if *told.borrow() {
            if may_hold {
                give_up_if_mine(elector, component).await;
            }
            return false;
        }
        // Refused for a lease duration, it makes its connection again
        // (`asked.rs`).
        if let Some(seen) = seen {
            seen.move_if_refused(component, meridian_clock::moment(), duration)
                .await;
        }
        // Whether the record answered a count other than this member's at
        // this look: the deferral never falls through to a take then (the
        // coordinator's ruling, 2026-12-13; PR CI 49106160552). Or none
        // yet: no newer member is found by that, and nothing is its to
        // take at this look (DL 2026-12-24, "what the third review found,
        // ruled", 1).
        let mut found = None;
        let mut defers = Defers::No;
        if let Some(look) = &newer {
            let look = Arc::clone(look);
            // A look that fails or does not come back defers, as one that
            // finds a newer member does (the coordinator's ruling,
            // 2026-12-13): fails closed. A take at a count not the
            // record's is refused, and its taker would hold the lease
            // taking nothing.
            let looked =
                meridian_clock::within(look_every, tokio::task::spawn_blocking(move || look()))
                    .await;
            found = match looked {
                Ok(Ok(Ok(count))) => Some(count),
                _ => None,
            };
            let at = meridian_clock::moment();
            if !matches!(found, Some(Count::Own | Count::NoneYet)) {
                newer_seen = Some(at);
            }
            answered = answered.after(found, at, duration);
            // Its own count again, and nothing told of another: a look
            // that failed defers no longer (the take-over's handover, (a)).
            if found == Some(Count::Own) && answered.another.is_none() {
                newer_seen = None;
            }
            defers = answered.defers(at);
        }
        let no_count_yet = found == Some(Count::NoneYet);
        let deferring = no_count_yet || newer_seen.is_some_and(|at| at.elapsed() < duration);
        if let Some(seen) = seen {
            seen.defers(defers);
        }
        if !deferring {
            free_since = None;
        } else {
            // Watched, never taken, while the newer member may take it.
            match elector.watch(meridian_clock::steady_moment()).await {
                Ok(Some(_)) => free_since = None,
                Ok(None) => {
                    let since = *free_since.get_or_insert_with(meridian_clock::moment);
                    if !said_deferring && !no_count_yet {
                        tracing::info!(
                            component,
                            "a standby: its writer-group count is not the ownership record's, or the record was not read; the free lease is left to a member at the record's count"
                        );
                        said_deferring = true;
                    }
                    match found {
                        // Its own count, and the Lease left a lease
                        // duration to a member the record no longer
                        // answers for.
                        Some(Count::Own) if since.elapsed() >= duration => {
                            tracing::info!(
                                component,
                                "a standby: the ownership record answers this member's count, and nobody took the lease left free one lease duration; taking it"
                            );
                            newer_seen = None;
                        }
                        // Not read for one lease duration since it last
                        // answered, however long the Lease has been free;
                        // and never where it answered another count and
                        // not this member's own since, whatever came
                        // between: not ready, it takes nothing until the
                        // record answers its own.
                        None if answered.another.is_none()
                            && answered.last.map_or(began, |(_, at)| at).elapsed() >= duration =>
                        {
                            tracing::warn!(
                                component,
                                "a standby: the ownership record has not been read for one lease duration; taking the free lease at this member's count"
                            );
                            newer_seen = None;
                        }
                        _ => {}
                    }
                }
                Err(_) => {}
            }
            if newer_seen.is_some() || no_count_yet {
                tokio::select! {
                    _ = meridian_clock::wait(look_every) => {}
                    heard = told.changed() => {
                        if heard.is_err() {
                            meridian_clock::wait(look_every).await;
                        }
                    }
                }
                continue;
            }
        }
        // The gate (M2 4.1.2; `asked.rs`): a standby whose ask or whose
        // tail the broker refused on its present connection, that has asked nothing on it
        // yet, whose tail the broker does not hold there, or that has no
        // connection now, watches the Lease and takes nothing. One that names this member already, by a take whose
        // answer was lost or as it stands by again in the one process, is released where the member is refused -- no
        // seat is held on a connection that refuses its change log -- and
        // looked at as its own otherwise: no refusal is shown, and a seat
        // does not move for a connection lost or just made (M5 7.2).
        // INTERIM(v33): a Lease that names a member on a connection where nothing is asked yet, the tail is not held yet, or with none, is kept as its own with no ask taken first; safe because the take that named it passed this gate, and a writer the broker refuses there gives the Lease up within a lease duration and its reconnect (refused.rs)
        // INTERIM(v33): a writer whose release failed at its step-down ends its process all the same, and its Lease names a process that has ended until it lapses: the store has no writer for up to one lease duration longer; the process that comes back has another name (`<pod>_<start>`), is never found the Lease's own, and takes it through this gate once it lapses (DL 2026-12-23, "PR 254, a standby's verdict on a task of its own", 4)
        // INTERIM(v33): the gate is read once, before a take that may last two requests of the API server: a connection lost, or made again at a server that refuses this member, while the look reads or writes the Lease is not read again as the look returns holding it, and the seat is then taken on that connection; refused there, it ends only by the writer's step-down, within a lease duration and its reconnect (refused.rs); read again after the take, only a refusal would give the Lease up, a lost connection keeping it (M5 7.2) (the review of b925dfdd..19d5d6f6, finding 5; DL 2026-12-24, "PR 254: what the third review found, ruled", 4)
        if let Some(why) = seen.and_then(Asked::not_taking) {
            let watched = elector.watch(meridian_clock::steady_moment()).await;
            let mine = matches!(&watched, Ok(Some(holder)) if *holder == elector.settings().holder);
            if mine && why == NotTaking::Refused {
                tracing::warn!(
                    component,
                    "a standby: its lease names it, and the broker refuses this member on its \
                     connection: giving the lease up"
                );
                // Given up as a member stepping down gives its own up, and
                // stood by on again: it may take it once its ask is taken.
                let until = meridian_clock::moment() + STEP_DOWN_RELEASE;
                let release = elector.release_if_mine_by(now_ns(), until, RELEASE_TRIED_EVERY);
                let _ = meridian_clock::by(until, release).await;
                elector.stand_by_again();
            }
            if !mine || why == NotTaking::Refused {
                match watched {
                    Ok(Some(holder)) => {
                        if !said_waiting {
                            tracing::info!(
                                component,
                                writer = %holder,
                                "a standby: following the writer until its lease lapses"
                            );
                            said_waiting = true;
                        }
                    }
                    Ok(None) => {
                        if why == NotTaking::Refused && !said_refused {
                            tracing::warn!(component, "a standby: {NOT_ASKING}");
                            said_refused = true;
                        }
                    }
                    Err(_) => {}
                }
                tokio::select! {
                    _ = meridian_clock::wait(look_every) => {}
                    heard = told.changed() => {
                        if heard.is_err() {
                            meridian_clock::wait(look_every).await;
                        }
                    }
                }
                continue;
            }
        }
        match elector
            .look(meridian_clock::steady_moment(), now_ns())
            .await
        {
            Ok(Standing::Held) => {
                if *told.borrow() {
                    tracing::info!(component, "told to stop as it took the lease: giving it up");
                    give_up_if_mine(elector, component).await;
                    return false;
                }
                return true;
            }
            Ok(Standing::HeldBy(holder)) => {
                if !said_waiting {
                    tracing::info!(
                        component,
                        writer = %holder,
                        "a standby: following the writer until its lease lapses"
                    );
                    said_waiting = true;
                }
            }
            Err(failed) => {
                may_hold = true;
                tracing::warn!(component, %failed, "the lease could not be read; looking again");
            }
        }
        tokio::select! {
            _ = meridian_clock::wait(look_every) => {}
            heard = told.changed() => {
                // Nobody left to tell it: it waits its look out as before.
                if heard.is_err() {
                    meridian_clock::wait(look_every).await;
                }
            }
        }
    }
}
