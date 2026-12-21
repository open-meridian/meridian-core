//! The access records the dashboard evaluates from, and how fresh they are.
//!
//! Read from the conductor's configuration store at least every 30 seconds,
//! so a change to a permission reaches every live session within that. A
//! dashboard that has not read them for 10 minutes refuses every request
//! rather than serving what it last knew. Both are ADR 006's bounds, reused
//! for people (decisions/015), and neither is configuration.
//!
//! Each replica also reads them again at once when the store announces a
//! change (v32 item 13; the dashboard event stream spec's ruling 6, by the
//! CTO's consensus of 2026-12-11): the store's tail publishes one event, with
//! no row, for each transaction it commits, whoever made it
//! (`platform.config.event.access-changed`, contract 32 row 28). So a grant
//! or a withdrawal made through one replica is held by every other within a
//! bus hop and a read. An event the bus loses is found by the 30-second
//! read: at once on an event heard, within 30 seconds of one lost. Where the
//! store is held in memory, with no tail (a deployment before its first run),
//! nothing is announced and the 30-second read is all.
//!
//! A replica also reads them again at once when its subscription to the
//! announcements says some were lost -- its connection to the broker was
//! lost and made again, or its queue was full -- and when a subscription
//! that ended is made again: an announcement made meanwhile was never
//! heard. It is tried again until one is answered -- a second after the
//! first fails, then at twice the wait, up to five seconds -- so a loss
//! while the conductor does not answer waits for it, not for the 30-second
//! read. A subscription the broker would not make, or that ended, is said
//! in the dashboard's health: until it is made, access changes reach this
//! replica at the 30-second read. The broker's refusal is judged of this
//! subscription alone, when it is made and again at each 30-second read
//! while it is held, both ways: a subscription judged heard that a server
//! refuses once the connection is made again -- one whose grants are behind
//! the others' while an upgrade rolls -- is said not heard; one judged not
//! heard that a server holding the grants took on a connection made again
//! is said heard (the third review of C1 part 3, F7). Either within 30
//! seconds. A judgment that cannot be made now -- the subscription still
//! being made, the connection made again while it was asked -- is no
//! judgment, and is not said: the next 30-second read judges it again.
//!
//! A read made on a change that finds the records as they were is not a
//! read tried for what is checked again on each ([`RecordsCache::reads`]):
//! a change of configuration other than access -- most of the store's
//! commits -- rechecks nothing.
//!
//! The conductor answers from a snapshot it reads again on its own writes,
//! else at most every second (`meridian_config::shared::FRESH_FOR`), and
//! none of its reads waits for a sequence: a read at once on a change can be
//! answered from before it -- a change another process made, or one heard
//! before the writer marked it. So each read made on a change is followed by
//! a second, [`READ_AGAIN_NS`] after it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Bus, Subscription};
use meridian_domain::v1::{AccessRecords, ReadAccessRecordsRequest};
use prost::Message;

use crate::clock::{Clock, MINUTE_NS, SECOND_NS};

pub const REFRESH_NS: i64 = 30 * SECOND_NS;
pub const CEILING_NS: i64 = 10 * MINUTE_NS;

pub const ACCESS_RECORDS: &str = "platform.config.query.read-access-records";

/// The configuration store's announcement that the access records may have
/// changed: one for each transaction it commits.
pub const ACCESS_CHANGED: &str = "platform.config.event.access-changed";

/// How long after a read made on a change a replica reads again: past the
/// conductor's `meridian_config::shared::FRESH_FOR` (1 s), the longest its
/// snapshot answers from before a change it did not mark, by a margin.
pub const READ_AGAIN_NS: i64 = 3 * SECOND_NS / 2;

/// How often the loop looks at the time: the 30-second read and the read
/// again each fall on a tick, so one timer serves both.
const TICK_NS: i64 = SECOND_NS / 2;

/// The wait after a read owed that failed, in ticks: a second.
const OWED_WAITS_FIRST: u64 = (SECOND_NS / TICK_NS) as u64;

/// The longest wait between reads owed while the conductor does not answer.
const OWED_WAITS_AT_MOST: i64 = 5 * SECOND_NS;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Stale {
    #[error("the dashboard has not yet read who may do what, and serves nothing until it has")]
    NeverRead,
    #[error(
        "the dashboard has not been able to read who may do what for over 10 minutes, and \
         refuses rather than act on what it last knew"
    )]
    PastCeiling,
}

#[derive(Default)]
pub struct RecordsCache {
    held: Mutex<Option<(AccessRecords, i64)>>,
    /// Why the store's announcements are not heard, where they are not:
    /// said in the dashboard's health. Beside it, the subscription to them
    /// last made, by number: a judgment of one made before it, answered
    /// late, says nothing of the one held now; and how many judgments of it
    /// running could not be made.
    unheard: Mutex<(u64, Option<String>, u32)>,
    /// How many reads have been tried, answered or not: what a response
    /// still open through a plugin's host is checked again on, as the reads
    /// are -- every 30 seconds, and at once on each change that alters the
    /// records -- with no timer of its own.
    tried: tokio::sync::watch::Sender<u64>,
}

impl RecordsCache {
    pub fn store(&self, records: AccessRecords, read_at_ns: i64) {
        self.keep(records, read_at_ns);
    }

    /// Hold `records`, read at `read_at_ns`: whether they differ from those
    /// held before, the conductor's stamp of when it read them aside (it
    /// stamps every answer).
    fn keep(&self, mut records: AccessRecords, read_at_ns: i64) -> bool {
        let mut held = self.held.lock().expect("records lock poisoned");
        let differ = held.as_ref().is_none_or(|(before, _)| {
            let stamped = std::mem::replace(&mut records.read_at_ns, before.read_at_ns);
            let differ = *before != records;
            records.read_at_ns = stamped;
            differ
        });
        *held = Some((records, read_at_ns));
        differ
    }

    /// The store's announcements are not heard, for `why`: said in health
    /// until they are again. Whatever subscription was held is no longer:
    /// a judgment of it still to come is not said.
    pub fn not_heard(&self, why: impl Into<String>) {
        let mut unheard = self.unheard.lock().expect("records lock poisoned");
        unheard.0 += 1;
        unheard.1 = Some(why.into());
        unheard.2 = 0;
    }

    /// The store's announcements are heard again.
    pub fn heard(&self) {
        self.unheard.lock().expect("records lock poisoned").1 = None;
    }

    /// A subscription to the announcements made: its number, which its
    /// judgment is said by ([`RecordsCache::judged`]).
    fn subscribing(&self) -> u64 {
        let mut unheard = self.unheard.lock().expect("records lock poisoned");
        unheard.0 += 1;
        unheard.2 = 0;
        unheard.0
    }

    /// The judgment of the subscription numbered `made`: said where it is
    /// still the one held, and not where it was made again since. Whether
    /// it changed what is said.
    fn judged(&self, made: u64, why: Option<String>) -> bool {
        let mut unheard = self.unheard.lock().expect("records lock poisoned");
        if unheard.0 != made {
            return false;
        }
        unheard.2 = 0;
        if unheard.1 == why {
            return false;
        }
        unheard.1 = why;
        true
    }

    /// A judgment of the subscription numbered `made` that could not be
    /// made: at the [`UNSETTLED_SAID`]th running, `why` is said (the fourth
    /// review of C1 part 3, G4); before it, and after it until a judgment is
    /// made, nothing changes. Whether it was said.
    fn unsettled(&self, made: u64, why: String) -> bool {
        let mut unheard = self.unheard.lock().expect("records lock poisoned");
        if unheard.0 != made {
            return false;
        }
        unheard.2 += 1;
        if unheard.2 != UNSETTLED_SAID {
            return false;
        }
        unheard.1 = Some(why);
        true
    }

    /// Why the store's announcements are not heard, or none where they are.
    pub fn unheard(&self) -> Option<String> {
        self.unheard
            .lock()
            .expect("records lock poisoned")
            .1
            .clone()
    }

    /// What access is evaluated from now, or a refusal naming why not.
    pub fn current(&self, now_ns: i64) -> Result<AccessRecords, Stale> {
        match &*self.held.lock().expect("records lock poisoned") {
            None => Err(Stale::NeverRead),
            Some((_, read_at)) if now_ns - read_at > CEILING_NS => Err(Stale::PastCeiling),
            Some((records, _)) => Ok(records.clone()),
        }
    }

    /// A read was tried, whether or not it was answered.
    pub fn tried(&self) {
        self.tried
            .send_modify(|reads| *reads = reads.wrapping_add(1));
    }

    /// Each read tried from now on, as it is.
    pub fn reads(&self) -> tokio::sync::watch::Receiver<u64> {
        self.tried.subscribe()
    }
}

/// Ask the conductor once, and keep the answer when there is one; said as
/// tried either way.
pub async fn refresh(bus: &Bus, cache: &RecordsCache, clock: &dyn Clock) -> Result<(), String> {
    let read = read(bus, cache, clock).await;
    cache.tried();
    read.map(|_| ())
}

/// Ask the conductor once, and keep the answer when there is one: whether
/// it differs from the records held before.
async fn read(bus: &Bus, cache: &RecordsCache, clock: &dyn Clock) -> Result<bool, String> {
    let (_, bytes) = bus
        .call(
            ACCESS_RECORDS,
            "meridian.v1.ReadAccessRecordsRequest",
            ReadAccessRecordsRequest {}.encode_to_vec(),
            None,
            Some(Duration::from_secs(5)),
        )
        .await
        .map_err(|failed| failed.to_string())?;
    let records = AccessRecords::decode(&bytes[..])
        .map_err(|failed| format!("undecodable records: {failed}"))?;
    // Timed by this process's clock at receipt, not the store's reply: the
    // ceiling is about how long this dashboard has gone without hearing, and
    // two clocks would make it about their difference.
    Ok(cache.keep(records, clock.now_ns()))
}

/// For as long as the process runs: a read at once on each change the
/// configuration store announces, a second [`READ_AGAIN_NS`] after it, and
/// every 30 seconds whatever. A failed read is logged and retried; the
/// ceiling, not this loop, decides when that becomes a refusal.
pub async fn refresh_forever(bus: Arc<Bus>, cache: Arc<RecordsCache>, clock: Arc<dyn Clock>) {
    refresh_counting(bus, cache, clock, |changed: &Subscription| {
        changed.dropped()
    })
    .await
}

/// [`refresh_forever`], what the announcements' subscription has lost read
/// by `lost`: the subscription's own count ([`Subscription::dropped`]), or a
/// test's.
async fn refresh_counting(
    bus: Arc<Bus>,
    cache: Arc<RecordsCache>,
    clock: Arc<dyn Clock>,
    lost: impl Fn(&Subscription) -> u64,
) {
    // The subscription held, its number, and its judgment while it is
    // being made: one at a time.
    let (subscription, mut made, judgment) = subscribe(&bus, &cache);
    let mut changed = Some(subscription);
    let mut judging = judgment;
    // What the subscription had lost when last looked at.
    let mut losses = changed.as_ref().map(&lost).unwrap_or_default();
    let mut every = tokio::time::interval(Duration::from_nanos(TICK_NS as u64));
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let reads_every = (REFRESH_NS / TICK_NS) as u64;
    // Whole ticks, so the read again is never sooner than READ_AGAIN_NS:
    // ticks are never closer than TICK_NS, and the first counted may come
    // at once.
    let again_after = (READ_AGAIN_NS / TICK_NS) as u64;
    // The next tick's number, and the tick a read made on a change is read
    // again at.
    let mut ticks: u64 = 0;
    let mut again: Option<u64> = None;
    // Subscriptions ended with nothing heard between, nor a 30-second read
    // held through: the first made again at the next tick, any after it at
    // the 30-second read, so one the broker keeps ending is not made, and
    // read on, twice a second.
    let mut ended: u32 = 0;
    // Announcements missed -- lost, or made while no subscription was
    // held -- and not read since: owed a read until one is answered, so a
    // loss while the conductor does not answer is not spent on a read that
    // fails (the re-review of C1 part 3's fixes, N3). Read at once, then a
    // second after a read that failed, and at twice the wait after each
    // since, up to [`OWED_WAITS_AT_MOST`]: a conductor that is down is not
    // asked twice a second by every replica (the third review of C1 part 3,
    // F9). The tick the next is due at, and the wait after it, in ticks.
    let mut owed = false;
    let mut owed_at: u64 = 0;
    let mut owed_wait = OWED_WAITS_FIRST;
    // Reads failed one after another: the first said, then one at each
    // 30-second read.
    let mut failing: u32 = 0;
    loop {
        let came = tokio::select! {
            heard = heard(&mut changed) => Came::Heard(heard.is_some()),
            _ = every.tick() => Came::Tick,
        };
        // Whether to read, whether it is the 30-second read, whether a
        // change is why, and whether it is the read owed: only that one's
        // failure moves the next owed read on.
        let (to_read, every_30_seconds, on_a_change, owed_read) = match came {
            Came::Heard(false) => {
                // The subscription ended: made again, and the 30-second
                // reads go on meanwhile.
                ended += 1;
                if ended == 1 {
                    tracing::warn!(
                        "the configuration store's changes are no longer heard; subscribing again"
                    );
                }
                cache.not_heard(
                    "the configuration store's announcements are not heard (its subscription \
                     ended): access changes reach this replica at the 30-second read",
                );
                changed = None;
                (false, false, false, false)
            }
            Came::Heard(true) => {
                ended = 0;
                // One read for every change waiting, not one each.
                if let Some(changed) = changed.as_mut() {
                    while changed.try_recv().is_some() {}
                }
                (true, false, true, false)
            }
            Came::Tick => {
                let tick = ticks;
                ticks += 1;
                let read_again = again.is_some_and(|at| tick >= at);
                if read_again {
                    again = None;
                }
                // The first tick, at once, and each 30 seconds after.
                let every_30_seconds = tick.is_multiple_of(reads_every);
                // A subscription that ended, made again; and announcements
                // lost -- the connection to the broker lost and made again,
                // or a queue full: either is read at once, as a change is,
                // since what was announced meanwhile was never heard.
                let missed = match changed.as_ref() {
                    None if ended <= 1 || every_30_seconds => {
                        let (subscription, number, judgment) = subscribe(&bus, &cache);
                        (made, judging) = (number, judgment);
                        losses = lost(&subscription);
                        changed = Some(subscription);
                        true
                    }
                    None => false,
                    Some(subscription) => {
                        if every_30_seconds {
                            // Held since a tick before this read: the next
                            // to end is the first again, in a quiet
                            // deployment too.
                            ended = 0;
                            // And judged again, as the connection it is
                            // held on may have been made again since.
                            if judging.is_finished() {
                                judging = judge(&bus, &cache, made);
                            }
                        }
                        let now = lost(subscription);
                        let rose = now != losses;
                        losses = now;
                        rose
                    }
                };
                owed |= missed;
                let owed_read = missed || (owed && tick >= owed_at);
                (
                    every_30_seconds || read_again || owed_read,
                    every_30_seconds,
                    missed,
                    owed_read,
                )
            }
        };
        if to_read {
            let read = read(&bus, &cache, clock.as_ref()).await;
            if read.is_ok() && std::mem::take(&mut owed) && !on_a_change {
                // What was missed, read at last: read again past the
                // conductor's snapshot, as a change is.
                again = Some(ticks + again_after);
            }
            if read.is_ok() {
                owed_wait = OWED_WAITS_FIRST;
            } else if owed_read {
                // The tick this read was made on is the one before `ticks`.
                owed_at = (ticks + owed_wait).saturating_sub(1);
                owed_wait = (owed_wait * 2).min((OWED_WAITS_AT_MOST / TICK_NS) as u64);
            }
            // What is checked again on each read tried: the 30-second
            // read, answered or not, and a read on a change only where the
            // records changed.
            if every_30_seconds || read.as_ref().is_ok_and(|differ| *differ) {
                cache.tried();
            }
            match read {
                Ok(_) => failing = 0,
                Err(failed) => {
                    failing += 1;
                    if failing == 1 || every_30_seconds {
                        tracing::warn!(
                            reads_failed = failing,
                            "the access records could not be read: {failed}"
                        );
                    }
                }
            }
        }
        if on_a_change {
            // From the last change's read: a later change moves it on.
            again = Some(ticks + again_after);
        }
    }
}

/// The store's announcements, subscribed to, with the subscription's number
/// ([`RecordsCache::subscribing`]); and whether the bus holds it, being
/// judged ([`judge`]).
fn subscribe(
    bus: &Arc<Bus>,
    cache: &Arc<RecordsCache>,
) -> (Subscription, u64, tokio::task::JoinHandle<()>) {
    let changed = bus.subscribe_every(ACCESS_CHANGED);
    let made = cache.subscribing();
    let judging = judge(bus, cache, made);
    (changed, made, judging)
}

/// How many 30-second reads running may find the announcements'
/// subscription not judged before it is said as not known to be heard: 90
/// seconds. One or two are a connection being made again, or a server not
/// holding it yet.
const UNSETTLED_SAID: u32 = 3;

/// Whether the bus holds the subscription numbered `made`, said in health
/// where it does not (a broker that refused it), from a task of its own.
/// Judged alone: a refusal of another of the dashboard's subscriptions is
/// not said as this one's; and a judgment answered after the subscription
/// was made again is not said (the re-review of C1 part 3's fixes, N9). One
/// that cannot be made now is no judgment: what is said stays as it was,
/// and the next 30-second read judges it again -- but at
/// [`UNSETTLED_SAID`] such reads running it is said as not known to be
/// heard, as a server that never holds it would otherwise be heard for
/// good, unsaid (the fourth review of C1 part 3, G4).
fn judge(bus: &Arc<Bus>, cache: &Arc<RecordsCache>, made: u64) -> tokio::task::JoinHandle<()> {
    let (bus, cache) = (Arc::clone(bus), Arc::clone(cache));
    tokio::spawn(async move {
        let failed = match bus.subscribed_to(ACCESS_CHANGED).await {
            Ok(()) => {
                if cache.judged(made, None) {
                    tracing::info!("the configuration store's announcements are heard again");
                }
                return;
            }
            Err(meridian_bus::BusError::Unsettled { detail }) => {
                tracing::debug!(%detail, "the announcements' subscription not judged yet");
                let why = format!(
                    "the configuration store's announcements are not known to be heard: \
                     whether the broker holds their subscription could not be told at \
                     {UNSETTLED_SAID} reads running ({detail}); access changes reach this \
                     replica at the 30-second read"
                );
                if cache.unsettled(made, why) {
                    tracing::warn!(
                        %detail,
                        "the configuration store's announcements are not known to be heard: \
                         access changes reach this replica at the 30-second read"
                    );
                }
                return;
            }
            Err(failed) => failed,
        };
        let said = cache.judged(
            made,
            Some(format!(
                "the configuration store's announcements are not heard ({failed}): access \
                 changes reach this replica at the 30-second read"
            )),
        );
        if said {
            tracing::error!(
                %failed,
                "the configuration store's announcements are not heard: access changes reach \
                 this replica at the 30-second read"
            );
        }
    })
}

enum Came {
    Heard(bool),
    Tick,
}

/// The next announcement, or never once they have ended.
async fn heard(changed: &mut Option<Subscription>) -> Option<meridian_bus::Delivery> {
    match changed {
        Some(changed) => changed.recv().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_790_380_800_000_000_000;

    #[test]
    fn nothing_is_served_before_the_first_read() {
        assert_eq!(RecordsCache::default().current(T0), Err(Stale::NeverRead));
    }

    #[test]
    fn records_serve_up_to_the_ceiling_and_are_refused_past_it() {
        let cache = RecordsCache::default();
        cache.store(AccessRecords::default(), T0);
        assert!(cache.current(T0 + CEILING_NS).is_ok());
        assert_eq!(cache.current(T0 + CEILING_NS + 1), Err(Stale::PastCeiling));
        cache.store(AccessRecords::default(), T0 + CEILING_NS + 1);
        assert!(
            cache.current(T0 + CEILING_NS + 1).is_ok(),
            "a fresh read restores it"
        );
    }

    /// What a response still open through a plugin's host is checked again
    /// on: every read tried, a refused one too, since records unread for
    /// 10 minutes are a reason to end it.
    #[tokio::test]
    async fn a_read_is_said_as_tried_whether_or_not_it_is_answered() {
        let clock = meridian_clock::ManualClock::at(T0);
        let bus = Bus::single(
            "dashboard-1",
            Arc::new(meridian_bus::MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(T0)),
        );
        let cache = RecordsCache::default();
        let mut reads = cache.reads();
        assert!(!reads.has_changed().unwrap());
        assert!(
            refresh(&bus, &cache, &clock).await.is_err(),
            "nobody serves it"
        );
        assert!(
            reads.has_changed().unwrap(),
            "a refused read is a read tried"
        );
        reads.mark_unchanged();
        bus.serve(ACCESS_RECORDS, |_| {
            Ok((
                "meridian.v1.AccessRecords".into(),
                AccessRecords::default().encode_to_vec(),
            ))
        });
        refresh(&bus, &cache, &clock).await.unwrap();
        assert!(reads.has_changed().unwrap());
        assert!(cache.current(T0).is_ok());
    }

    /// The configuration store as the conductor serves it to the replicas
    /// below: its access records, and its announcement of each transaction
    /// it commits, published after commit as the conductor's tail does (at
    /// most once).
    struct Conductor {
        bus: Arc<Bus>,
        records: Arc<Mutex<AccessRecords>>,
        /// The changes committed, by sequence.
        committed: Mutex<u64>,
        /// A snapshot read before the last change and answered for up to
        /// the conductor's `FRESH_FOR` (meridian_config::shared): what its
        /// shared snapshot answers when the change was not marked on it --
        /// made by another process, or heard before the writer marked it.
        snapshot: Arc<Mutex<Option<(AccessRecords, std::time::Instant)>>>,
        /// Whether it has stopped answering.
        silent: Arc<std::sync::atomic::AtomicBool>,
    }

    /// The conductor's `meridian_config::shared::FRESH_FOR`, which this
    /// crate does not link.
    const CONDUCTOR_FRESH_FOR: Duration = Duration::from_secs(1);

    const PERMISSION: &str = "PERM-traders-read";

    impl Conductor {
        fn serving(backend: &Arc<meridian_bus::MemoryBackend>) -> Conductor {
            let bus = Arc::new(Bus::single(
                "conductor-1",
                Arc::clone(backend) as Arc<dyn meridian_bus::Backend>,
                Arc::new(meridian_clock::SystemClock),
            ));
            let records = Arc::new(Mutex::new(AccessRecords {
                permissions: vec![meridian_domain::v1::Permission {
                    permission_id: PERMISSION.into(),
                    user_group_id: "UG-traders".into(),
                    account_group_id: "AG-all".into(),
                    access_group_id: "XG-read".into(),
                }],
                ..Default::default()
            }));
            let answering = Arc::clone(&records);
            let snapshot: Arc<Mutex<Option<(AccessRecords, std::time::Instant)>>> = Arc::default();
            let held = Arc::clone(&snapshot);
            let silent: Arc<std::sync::atomic::AtomicBool> = Arc::default();
            let stopped = Arc::clone(&silent);
            bus.serve(ACCESS_RECORDS, move |_| {
                if stopped.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err("the conductor is not answering".into());
                }
                let mut held = held.lock().unwrap();
                let mut records = match &*held {
                    Some((records, read_at)) if read_at.elapsed() < CONDUCTOR_FRESH_FOR => {
                        records.clone()
                    }
                    _ => {
                        *held = None;
                        answering.lock().unwrap().clone()
                    }
                };
                // As the conductor does (meridian_config's service): each
                // answer stamped with when it was read.
                records.read_at_ns = meridian_clock::SystemClock.now_ns();
                Ok(("meridian.v1.AccessRecords".into(), records.encode_to_vec()))
            });
            Conductor {
                bus,
                records,
                committed: Mutex::new(0),
                snapshot,
                silent,
            }
        }

        /// The withdrawal, announced, while the conductor still answers the
        /// snapshot it read just before it.
        fn withdraw_answering_the_snapshot_before(&self) {
            let before = self.records.lock().unwrap().clone();
            *self.snapshot.lock().unwrap() = Some((before, std::time::Instant::now()));
            self.withdraw(false);
        }

        /// The permission withdrawn and the change committed; announced
        /// unless `lost`, an event the bus dropped.
        fn withdraw(&self, lost: bool) {
            self.records.lock().unwrap().permissions.clear();
            let sequence = {
                let mut committed = self.committed.lock().unwrap();
                *committed += 1;
                *committed
            };
            if !lost {
                let event = meridian_domain::v1::AccessChangedEvent {
                    sequence,
                    committed_at_ns: meridian_clock::SystemClock.now_ns(),
                };
                self.bus
                    .publish(
                        ACCESS_CHANGED,
                        "meridian.v1.AccessChangedEvent",
                        event.encode_to_vec(),
                        None,
                        None,
                    )
                    .unwrap();
            }
        }
    }

    fn holds(cache: &RecordsCache) -> bool {
        cache
            .current(meridian_clock::SystemClock.now_ns())
            .is_ok_and(|records| {
                records
                    .permissions
                    .iter()
                    .any(|permission| permission.permission_id == PERMISSION)
            })
    }

    /// Three replicas, each reading the records as the dashboard does. On
    /// the conductor's own bus: the in-process backend answers a request
    /// only from the bus it is asked on (`Bus::serve`), and each replica's
    /// state -- its cache, its loop, its subscription -- is its own.
    async fn three_replicas(conductor: &Conductor) -> Vec<Arc<RecordsCache>> {
        let mut caches = Vec::new();
        for _ in 1..=3 {
            let cache = Arc::new(RecordsCache::default());
            tokio::spawn(refresh_forever(
                Arc::clone(&conductor.bus),
                Arc::clone(&cache),
                Arc::new(meridian_clock::SystemClock),
            ));
            caches.push(cache);
        }
        within("every replica's first read", Duration::from_secs(5), || {
            caches.iter().all(|cache| holds(cache))
        })
        .await;
        caches
    }

    /// By the runtime's clock, so a test whose time is paused waits as long
    /// in it.
    async fn within(what: &str, bound: Duration, mut held: impl FnMut() -> bool) {
        let started = tokio::time::Instant::now();
        while started.elapsed() < bound {
            if held() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{what}: not within {bound:?}");
    }

    /// v32 item 13 (found by P2's CI, 2026-11-20): a withdrawal took up to
    /// 30 s at a replica other than the one it was made through, as each
    /// re-read the records only every 30 s. Each replica now hears the
    /// configuration store's announcement of each change (the event stream
    /// spec's ruling 6; contract 32 row 28), so the change reaches all three
    /// at once: within a test's 2 s here, a starting value and not a bound.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_withdrawal_reaches_every_replica_at_once() {
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let replicas = three_replicas(&conductor).await;
        conductor.withdraw(false);
        within(
            "the withdrawal at every replica",
            Duration::from_secs(2),
            || replicas.iter().all(|cache| !holds(cache)),
        )
        .await;
    }

    /// The announcement is at most once: a change whose event the bus lost
    /// is held until each replica's 30-second read, which finds it (item
    /// 13's lost-event floor). In the runtime's paused time.
    #[tokio::test(start_paused = true)]
    async fn a_withdrawal_whose_event_was_lost_is_read_at_the_30_second_read() {
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let started = tokio::time::Instant::now();
        let replicas = three_replicas(&conductor).await;
        conductor.withdraw(true);
        let floor = Duration::from_nanos(REFRESH_NS as u64);
        tokio::time::sleep_until(started + floor - Duration::from_secs(2)).await;
        assert!(
            replicas.iter().all(|cache| holds(cache)),
            "nothing but the announcement reads before the 30-second read"
        );
        within(
            "the withdrawal at every replica",
            Duration::from_secs(5),
            || replicas.iter().all(|cache| !holds(cache)),
        )
        .await;
    }

    /// The conductor's snapshot is read again on its own writes, else at
    /// most every `FRESH_FOR` (meridian_config::shared), and none of its
    /// reads honours `read_after`: a replica's read at once on a change can
    /// be answered from before it (the CTO check of 2026-12-12, "what is
    /// missing", 2). Each replica reads again past `FRESH_FOR`, so the
    /// change is held within that and a margin, never left to the 30 s
    /// read. Within a test's 3 s here.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_withdrawal_answered_from_the_snapshot_before_it_is_read_again() {
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let replicas = three_replicas(&conductor).await;
        conductor.withdraw_answering_the_snapshot_before();
        within(
            "the withdrawal at every replica",
            Duration::from_secs(3),
            || replicas.iter().all(|cache| !holds(cache)),
        )
        .await;
    }

    /// The review of C1 part 3, R2: an announcement lost with the
    /// connection to the broker -- the bus counts it on the subscription --
    /// is not left to the 30-second read: each replica reads at once when
    /// its subscription says some were lost. Within a test's 2 s here, in
    /// the runtime's paused time.
    #[tokio::test(start_paused = true)]
    async fn a_withdrawal_whose_event_was_lost_with_the_connection_is_read_at_once() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let lost = Arc::new(AtomicU64::new(0));
        let mut replicas = Vec::new();
        for _ in 1..=3 {
            let cache = Arc::new(RecordsCache::default());
            let losses = Arc::clone(&lost);
            tokio::spawn(refresh_counting(
                Arc::clone(&conductor.bus),
                Arc::clone(&cache),
                Arc::new(meridian_clock::SystemClock),
                move |_: &Subscription| losses.load(Ordering::SeqCst),
            ));
            replicas.push(cache);
        }
        within("every replica's first read", Duration::from_secs(5), || {
            replicas.iter().all(|cache| holds(cache))
        })
        .await;
        // The broker's connection lost and made again: the announcement
        // made meanwhile never heard, and the loss counted.
        conductor.withdraw(true);
        lost.fetch_add(1, Ordering::SeqCst);
        within(
            "the withdrawal at every replica",
            Duration::from_secs(2),
            || replicas.iter().all(|cache| !holds(cache)),
        )
        .await;
    }

    /// The re-review of C1 part 3's fixes, N3: announcements lost while the
    /// conductor does not answer are owed a read until one is answered, not
    /// spent on the first read tried. The connection to the broker is lost
    /// and made again while the conductor is down; it answers again 3 s
    /// later, and the withdrawal made meanwhile is held within a test's 2 s
    /// of that, not left to the 30-second read. In the runtime's paused
    /// time.
    #[tokio::test(start_paused = true)]
    async fn announcements_lost_while_the_conductor_is_down_are_read_when_it_answers() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let lost = Arc::new(AtomicU64::new(0));
        let cache = Arc::new(RecordsCache::default());
        let losses = Arc::clone(&lost);
        tokio::spawn(refresh_counting(
            Arc::clone(&conductor.bus),
            Arc::clone(&cache),
            Arc::new(meridian_clock::SystemClock),
            move |_: &Subscription| losses.load(Ordering::SeqCst),
        ));
        within("the first read", Duration::from_secs(5), || holds(&cache)).await;
        conductor.silent.store(true, Ordering::SeqCst);
        conductor.withdraw(true);
        lost.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(3)).await;
        conductor.silent.store(false, Ordering::SeqCst);
        within("the withdrawal", Duration::from_secs(2), || !holds(&cache)).await;
    }

    /// The review of C1 part 3, M1: a change announced that leaves the
    /// access records as they were -- most of the store's commits change
    /// other configuration -- is not a read tried, so a response still open
    /// through a plugin's host is not checked again on each. A change that
    /// alters them is. The conductor stamps each answer with when it was
    /// read, so that stamp is not a difference (the re-review's N0). In the
    /// runtime's paused time.
    #[tokio::test(start_paused = true)]
    async fn a_change_that_leaves_the_records_as_they_were_is_not_a_read_tried() {
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let cache = Arc::new(RecordsCache::default());
        tokio::spawn(refresh_forever(
            Arc::clone(&conductor.bus),
            Arc::clone(&cache),
            Arc::new(meridian_clock::SystemClock),
        ));
        within("the first read", Duration::from_secs(5), || holds(&cache)).await;
        let mut reads = cache.reads();
        reads.mark_unchanged();
        let event = meridian_domain::v1::AccessChangedEvent {
            sequence: 1,
            committed_at_ns: meridian_clock::SystemClock.now_ns(),
        };
        conductor
            .bus
            .publish(
                ACCESS_CHANGED,
                "meridian.v1.AccessChangedEvent",
                event.encode_to_vec(),
                None,
                None,
            )
            .unwrap();
        // Past the read at once and the read again, before the 30 s read.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            !reads.has_changed().unwrap(),
            "a read that found the records as they were was said as tried"
        );
        conductor.withdraw(false);
        within("the withdrawal", Duration::from_secs(2), || !holds(&cache)).await;
        assert!(reads.has_changed().unwrap(), "a read that changed them is");
    }

    /// The review of C1 part 3, M2: why the store's announcements are not
    /// heard is held until they are again.
    #[test]
    fn announcements_not_heard_are_held_until_heard_again() {
        let cache = RecordsCache::default();
        assert_eq!(cache.unheard(), None);
        cache.not_heard("refused");
        assert_eq!(cache.unheard().as_deref(), Some("refused"));
        cache.heard();
        assert_eq!(cache.unheard(), None);
    }

    #[test]
    fn the_bounds_are_the_ones_decision_015_states() {
        assert_eq!(REFRESH_NS, 30 * SECOND_NS);
        assert_eq!(CEILING_NS, 10 * MINUTE_NS);
    }

    /// The 30-second read and the read again each fall on a tick.
    #[test]
    fn the_read_and_the_read_again_fall_on_a_tick() {
        for on_a_tick in [REFRESH_NS, READ_AGAIN_NS] {
            assert_eq!(on_a_tick % TICK_NS, 0);
        }
    }

    /// The read again falls past the conductor's snapshot's life, and well
    /// before the 30-second read would have read.
    #[test]
    fn the_read_again_is_past_the_conductors_snapshot() {
        assert!(Duration::from_nanos(READ_AGAIN_NS as u64) > CONDUCTOR_FRESH_FOR);
        assert!(
            Duration::from_nanos(READ_AGAIN_NS as u64) < Duration::from_nanos(REFRESH_NS as u64)
        );
    }

    /// A backend over memory whose broker refused one subscription of this
    /// member's: `REFUSED`, never the announcements.
    #[derive(Default)]
    struct RefusedElsewhere {
        inner: meridian_bus::MemoryBackend,
    }

    const REFUSED: &str = "platform.config.event.not-this-members";

    impl meridian_bus::Backend for RefusedElsewhere {
        fn publish(
            &self,
            topic: &str,
            envelope: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            self.inner.publish(topic, envelope)
        }
        fn subscribe(&self, pattern: &str) -> Subscription {
            self.inner.subscribe(pattern)
        }
        fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
            self.inner.subscribe_shared(pattern, group)
        }
        fn dropped(&self) -> u64 {
            self.inner.dropped()
        }
        fn subscribed(&self) -> meridian_bus::Settled<'_> {
            Box::pin(async {
                Err(meridian_bus::BusError::HandlerFailed {
                    topic: "the broker".into(),
                    detail: format!("the broker refused 1 of its subscriptions ({REFUSED})"),
                })
            })
        }
        fn subscribed_to<'a>(&'a self, topic: &'a str) -> meridian_bus::Settled<'a> {
            if topic != REFUSED {
                return Box::pin(async { Ok(()) });
            }
            self.subscribed()
        }
    }

    /// The re-review of C1 part 3's fixes, N9: health says the
    /// announcements are not heard where the broker refused their
    /// subscription, and not where it refused another of the member's.
    #[tokio::test(start_paused = true)]
    async fn another_subscriptions_refusal_is_not_said_as_the_announcements() {
        let bus = Arc::new(Bus::single(
            "dashboard-1",
            Arc::new(RefusedElsewhere::default()) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let cache = Arc::new(RecordsCache::default());
        cache.not_heard("its subscription ended");
        let _changed = subscribe(&bus, &cache);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            cache.unheard(),
            None,
            "another subscription's refusal was said as the announcements'"
        );
    }

    /// A backend over memory whose broker answers the first subscription's
    /// judgment late, and refused, and every later one at once.
    #[derive(Default)]
    struct AnsweredOutOfOrder {
        inner: meridian_bus::MemoryBackend,
        asked: std::sync::atomic::AtomicU32,
    }

    impl meridian_bus::Backend for AnsweredOutOfOrder {
        fn publish(
            &self,
            topic: &str,
            envelope: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            self.inner.publish(topic, envelope)
        }
        fn subscribe(&self, pattern: &str) -> Subscription {
            self.inner.subscribe(pattern)
        }
        fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
            self.inner.subscribe_shared(pattern, group)
        }
        fn dropped(&self) -> u64 {
            self.inner.dropped()
        }
        fn subscribed(&self) -> meridian_bus::Settled<'_> {
            let first = self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            Box::pin(async move {
                if !first {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
                Err(meridian_bus::BusError::HandlerFailed {
                    topic: "the broker".into(),
                    detail: "the broker refused 1 of its subscriptions".into(),
                })
            })
        }
    }

    /// The re-review of C1 part 3's fixes, N9: a subscription's judgment
    /// answered after the subscription was made again is of one no longer
    /// held, and says nothing of the one that is.
    #[tokio::test(start_paused = true)]
    async fn a_judgment_of_a_subscription_since_made_again_is_not_said() {
        let bus = Arc::new(Bus::single(
            "dashboard-1",
            Arc::new(AnsweredOutOfOrder::default()) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let cache = Arc::new(RecordsCache::default());
        drop(subscribe(&bus, &cache));
        let _made_again = subscribe(&bus, &cache);
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(
            cache.unheard(),
            None,
            "a judgment of the subscription before was said over the one held now"
        );
    }

    /// A backend over memory each of whose subscriptions the test can end,
    /// as a broker's connection ends one: each on a memory of its own.
    #[derive(Default)]
    struct Endable {
        made: Mutex<Vec<Option<meridian_bus::MemoryBackend>>>,
    }

    impl Endable {
        fn made(&self) -> usize {
            self.made.lock().unwrap().len()
        }

        fn end(&self, which: usize) {
            self.made.lock().unwrap()[which] = None;
        }
    }

    impl meridian_bus::Backend for Endable {
        fn publish(
            &self,
            _topic: &str,
            _envelope: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            Ok(0)
        }
        fn subscribe(&self, pattern: &str) -> Subscription {
            let memory = meridian_bus::MemoryBackend::new();
            let subscription = memory.subscribe(pattern);
            self.made.lock().unwrap().push(Some(memory));
            subscription
        }
        fn subscribe_shared(&self, pattern: &str, _group: &str) -> Subscription {
            self.subscribe(pattern)
        }
        fn dropped(&self) -> u64 {
            0
        }
    }

    /// The re-review of C1 part 3's fixes: subscriptions that end one after
    /// another are made again only at the 30-second read; once one has been
    /// held through a 30-second read, the next to end is made again at
    /// once, as the first was.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_held_through_a_read_and_ended_is_made_again_at_once() {
        let backend = Arc::new(Endable::default());
        let bus = Arc::new(Bus::single(
            "dashboard-1",
            Arc::clone(&backend) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let cache = Arc::new(RecordsCache::default());
        tokio::spawn(refresh_counting(
            bus,
            Arc::clone(&cache),
            Arc::new(meridian_clock::SystemClock),
            |_: &Subscription| 0,
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(backend.made(), 1);
        // Two ended one after another: the second made again at the
        // 30-second read.
        backend.end(0);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(backend.made(), 2, "the first to end was made again at once");
        backend.end(1);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(backend.made(), 2, "the second waits for the 30-second read");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(backend.made(), 3);
        // Held, quiet, through the next 30-second read; then it ends.
        tokio::time::sleep(Duration::from_secs(35)).await;
        backend.end(2);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            backend.made(),
            4,
            "a subscription held through a 30-second read that ended was made again only at \
             the next one"
        );
    }

    /// A backend over memory whose broker refuses the announcements'
    /// subscription when first asked, and holds it when asked again.
    #[derive(Default)]
    struct HeldWhenAskedAgain {
        inner: meridian_bus::MemoryBackend,
        asked: std::sync::atomic::AtomicU32,
    }

    impl meridian_bus::Backend for HeldWhenAskedAgain {
        fn publish(
            &self,
            topic: &str,
            envelope: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            self.inner.publish(topic, envelope)
        }
        fn subscribe(&self, pattern: &str) -> Subscription {
            self.inner.subscribe(pattern)
        }
        fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
            self.inner.subscribe_shared(pattern, group)
        }
        fn dropped(&self) -> u64 {
            self.inner.dropped()
        }
        fn subscribed(&self) -> meridian_bus::Settled<'_> {
            let first = self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            Box::pin(async move {
                if !first {
                    return Ok(());
                }
                Err(meridian_bus::BusError::HandlerFailed {
                    topic: "the broker".into(),
                    detail: format!(
                        "the broker refused its subscription to {ACCESS_CHANGED} on this \
                         connection; it is heard once the broker holds it"
                    ),
                })
            })
        }
    }

    /// The third review of C1 part 3, F7: a subscription judged not heard
    /// is judged again at each 30-second read while it is held, so health
    /// stops saying so once the broker holds it -- after a server holding
    /// the grants took it on a connection made again, say. In the runtime's
    /// paused time.
    #[tokio::test(start_paused = true)]
    async fn announcements_judged_not_heard_are_judged_again_at_the_30_second_read() {
        let bus = Arc::new(Bus::single(
            "dashboard-1",
            Arc::new(HeldWhenAskedAgain::default()) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let cache = Arc::new(RecordsCache::default());
        tokio::spawn(refresh_counting(
            bus,
            Arc::clone(&cache),
            Arc::new(meridian_clock::SystemClock),
            |_: &Subscription| 0,
        ));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(cache.unheard().is_some(), "the refusal was not said");
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert_eq!(
            cache.unheard(),
            None,
            "a subscription judged not heard once was never judged again"
        );
    }

    /// A backend over memory whose broker cannot yet tell whether it holds
    /// the announcements' subscription, however often it is asked.
    #[derive(Default)]
    struct NeverSettled {
        inner: meridian_bus::MemoryBackend,
    }

    impl meridian_bus::Backend for NeverSettled {
        fn publish(
            &self,
            topic: &str,
            envelope: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            self.inner.publish(topic, envelope)
        }
        fn subscribe(&self, pattern: &str) -> Subscription {
            self.inner.subscribe(pattern)
        }
        fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
            self.inner.subscribe_shared(pattern, group)
        }
        fn dropped(&self) -> u64 {
            self.inner.dropped()
        }
        fn subscribed(&self) -> meridian_bus::Settled<'_> {
            Box::pin(async {
                Err(meridian_bus::BusError::Unsettled {
                    detail: "its connection to the broker was made again while it was asked".into(),
                })
            })
        }
    }

    /// F7's other half: a judgment that cannot be made now is no judgment,
    /// and is not said as one.
    #[tokio::test(start_paused = true)]
    async fn a_judgment_that_cannot_be_made_now_is_not_said() {
        let bus = Arc::new(Bus::single(
            "dashboard-1",
            Arc::new(NeverSettled::default()) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let cache = Arc::new(RecordsCache::default());
        let _changed = subscribe(&bus, &cache);
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(cache.unheard(), None, "a judgment not made was said");
    }

    /// The fourth review of C1 part 3, G4: a subscription whose judgment
    /// cannot be made at three 30-second reads running -- a server that
    /// never holds it, say -- is said as not known to be heard; one or two
    /// such reads say nothing. In the runtime's paused time.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_never_judged_at_three_reads_is_said_as_not_known_to_be_heard() {
        let bus = Arc::new(Bus::single(
            "dashboard-1",
            Arc::new(NeverSettled::default()) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let cache = Arc::new(RecordsCache::default());
        tokio::spawn(refresh_counting(
            bus,
            Arc::clone(&cache),
            Arc::new(meridian_clock::SystemClock),
            |_: &Subscription| 0,
        ));
        tokio::time::sleep(Duration::from_secs(45)).await;
        assert_eq!(cache.unheard(), None, "two judgments not made were said");
        tokio::time::sleep(Duration::from_secs(45)).await;
        assert!(
            cache.unheard().is_some(),
            "a subscription not judged at three reads running was never said"
        );
    }

    /// The third review of C1 part 3, F9: a read owed while the conductor
    /// does not answer is tried again a second after the first, then at
    /// twice the wait each time up to about five seconds, not on every
    /// tick. In the runtime's paused time.
    #[tokio::test(start_paused = true)]
    async fn a_read_owed_while_the_conductor_is_down_backs_off() {
        use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
        let bus = Arc::new(Bus::single(
            "conductor-1",
            Arc::new(meridian_bus::MemoryBackend::new()) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        let asked = Arc::new(AtomicU32::new(0));
        let down = Arc::new(AtomicBool::new(false));
        let (counting, silent) = (Arc::clone(&asked), Arc::clone(&down));
        bus.serve(ACCESS_RECORDS, move |_| {
            counting.fetch_add(1, Ordering::SeqCst);
            if silent.load(Ordering::SeqCst) {
                return Err("the conductor is not answering".into());
            }
            Ok((
                "meridian.v1.AccessRecords".into(),
                AccessRecords::default().encode_to_vec(),
            ))
        });
        let lost = Arc::new(AtomicU64::new(0));
        let losses = Arc::clone(&lost);
        let cache = Arc::new(RecordsCache::default());
        tokio::spawn(refresh_counting(
            Arc::clone(&bus),
            Arc::clone(&cache),
            Arc::new(meridian_clock::SystemClock),
            move |_: &Subscription| losses.load(Ordering::SeqCst),
        ));
        within("the first read", Duration::from_secs(5), || {
            cache.current(meridian_clock::SystemClock.now_ns()).is_ok()
        })
        .await;
        down.store(true, Ordering::SeqCst);
        lost.fetch_add(1, Ordering::SeqCst);
        asked.store(0, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(10)).await;
        let tried = asked.load(Ordering::SeqCst);
        assert!(
            (2..=5).contains(&tried),
            "{tried} reads tried in 10 s while the conductor was down"
        );
    }
}
