//! The access records the dashboard evaluates from, and how fresh they are.
//!
//! Read from the conductor's configuration store at least every 30 seconds,
//! so a change to a permission reaches every live session within that. A
//! dashboard that has not read them for 10 minutes refuses every request
//! rather than serving what it last knew. Both are ADR 006's bounds, reused
//! for people (decisions/015), and neither is configuration.
//!
//! Each replica also reads them again at once on each change the store
//! publishes (v32 item 13; the dashboard event stream spec's ruling 6): it
//! follows the store's change log as any follower does, hearing each page on
//! the log's tail and asking the log's head every few seconds, which is the
//! interest that keeps the tail published (ruling 1062) and how a page the
//! bus lost is found. So a grant or a withdrawal made through one replica is
//! held by every other within a bus hop and a read, not 30 seconds; the
//! 30-second read stays as the catch-up for whatever both miss.
//!
//! The conductor answers from a snapshot it reads again on its own writes,
//! else at most every second (`meridian_config::shared::FRESH_FOR`), and
//! none of its reads waits for a sequence: a read at once on a change can be
//! answered from before it -- a change another process made, or one heard
//! before the writer marked it. So each read made on a change is followed by
//! a second, [`READ_AGAIN_NS`] after it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::Bus;
use meridian_domain::v1::{AccessRecords, ReadAccessRecordsRequest};
use prost::Message;

use crate::clock::{Clock, MINUTE_NS, SECOND_NS};

pub const REFRESH_NS: i64 = 30 * SECOND_NS;
pub const CEILING_NS: i64 = 10 * MINUTE_NS;

pub const ACCESS_RECORDS: &str = "platform.config.query.read-access-records";

/// How often a replica asks the configuration store's change log for its
/// head: under the 10 s a tail stays published after its follower last
/// asked (`meridian_changes::INTEREST_LASTS`), and the longest a change
/// whose page the bus lost waits before it is read. A starting value,
/// measured at item 13's three-replica run, and not a bound.
pub const ASK_EVERY_NS: i64 = 5 * SECOND_NS;

/// How long after a read made on a change a replica reads again: past the
/// conductor's `meridian_config::shared::FRESH_FOR` (1 s), the longest its
/// snapshot answers from before a change it did not mark, by a margin.
pub const READ_AGAIN_NS: i64 = 3 * SECOND_NS / 2;

/// How often the loop looks at the time: the ask, the 30-second read and
/// the read again each fall on a tick, so one timer serves all three.
const TICK_NS: i64 = SECOND_NS / 2;

/// The configuration store's domain, and its log's partition: the one whose
/// tail is followed.
const CONFIG: &str = "config";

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
    /// How many reads have been tried, answered or not: what a response
    /// still open through a plugin's host is checked again on, as the reads
    /// are -- at once on each change, and every 30 seconds -- with no timer
    /// of its own.
    tried: tokio::sync::watch::Sender<u64>,
}

impl RecordsCache {
    pub fn store(&self, records: AccessRecords, read_at_ns: i64) {
        *self.held.lock().expect("records lock poisoned") = Some((records, read_at_ns));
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
    read
}

async fn read(bus: &Bus, cache: &RecordsCache, clock: &dyn Clock) -> Result<(), String> {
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
    cache.store(records, clock.now_ns());
    Ok(())
}

/// For as long as the process runs: a read at once on each change the
/// configuration store publishes, or finds by its head having moved, a
/// second [`READ_AGAIN_NS`] after it, and every 30 seconds whatever. A
/// failed read is logged and retried; the ceiling, not this loop, decides
/// when that becomes a refusal.
pub async fn refresh_forever(bus: Arc<Bus>, cache: Arc<RecordsCache>, clock: Arc<dyn Clock>) {
    let mut tail = Some(bus.subscribe_every(&meridian_changes::changes_topic(CONFIG, CONFIG)));
    let mut every = tokio::time::interval(Duration::from_nanos(TICK_NS as u64));
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let asks_every = (ASK_EVERY_NS / TICK_NS) as u64;
    let reads_every = (REFRESH_NS / TICK_NS) as u64;
    // Whole ticks, so the read again is never sooner than READ_AGAIN_NS:
    // ticks are never closer than TICK_NS, and the first counted may come
    // at once.
    let again_after = (READ_AGAIN_NS / TICK_NS) as u64;
    // The next tick's number, and the tick a read made on a change is read
    // again at.
    let mut ticks: u64 = 0;
    let mut again: Option<u64> = None;
    // The log's head as last heard or asked: None until first known.
    let mut head: Option<u64> = None;
    loop {
        let came = tokio::select! {
            heard = heard(&mut tail) => Came::Heard(heard.map(Box::new)),
            _ = every.tick() => Came::Tick,
        };
        // Whether to read, and whether a change is why.
        let (read, on_a_change) = match came {
            Came::Heard(None) => {
                // The bus is gone: the asks and the 30-second reads go on.
                tracing::warn!(
                    "the configuration store's changes are no longer heard; the access \
                     records are read again every 30 seconds and on each change asked"
                );
                tail = None;
                (false, false)
            }
            Came::Heard(Some(delivery)) => {
                // One read for every page waiting, not one each.
                let mut heads = vec![page_head(&delivery)];
                while let Some(more) = tail.as_mut().and_then(|tail| tail.try_recv()) {
                    heads.push(page_head(&more));
                }
                if let Some(highest) = heads.into_iter().flatten().max() {
                    head = Some(head.map_or(highest, |known| known.max(highest)));
                }
                (true, true)
            }
            Came::Tick => {
                let tick = ticks;
                ticks += 1;
                let read_again = again.is_some_and(|at| tick >= at);
                if read_again {
                    again = None;
                }
                // The first tick, at once, and each 30 seconds after.
                let due = tick.is_multiple_of(reads_every) || read_again;
                if !tick.is_multiple_of(asks_every) {
                    (due, false)
                } else {
                    match ask_head(&bus).await {
                        Ok(now) => {
                            // A head first learned is read for, but is no
                            // change: nothing was read before it.
                            let moved = head != Some(now);
                            let changed = moved && head.is_some();
                            head = Some(now);
                            (due || moved, changed)
                        }
                        Err(failed) => {
                            tracing::debug!(%failed, "the configuration store's head was not answered");
                            (due, false)
                        }
                    }
                }
            }
        };
        if read {
            if let Err(failed) = refresh(&bus, &cache, clock.as_ref()).await {
                tracing::warn!("the access records could not be read: {failed}");
            }
        }
        if on_a_change {
            // From the last change's read: a later change moves it on.
            again = Some(ticks + again_after);
        }
    }
}

enum Came {
    Heard(Option<Box<meridian_bus::Delivery>>),
    Tick,
}

/// The next page on the tail, or never once it has ended.
async fn heard(tail: &mut Option<meridian_bus::Subscription>) -> Option<meridian_bus::Delivery> {
    match tail {
        Some(tail) => tail.recv().await,
        None => std::future::pending().await,
    }
}

/// The head a page on the tail brings the log to; None for one that does not
/// read, which is still a change and read for.
fn page_head(delivery: &meridian_bus::Delivery) -> Option<u64> {
    match meridian_changes::read_tail(&delivery.envelope.payload_type, &delivery.envelope.payload) {
        Ok(page) => Some(page.head),
        Err(failed) => {
            tracing::warn!(%failed, "a page of the configuration store's changes did not read");
            None
        }
    }
}

/// The configuration store's log's head, asked from past it, so no change is
/// read: what a follower asks to hold the tail published (ruling 1062), as a
/// standby asks its writer's control partition.
async fn ask_head(bus: &Bus) -> Result<u64, String> {
    let asked = meridian_domain::v1::ReadChangesRequest {
        partition: CONFIG.to_string(),
        after_sequence: i64::MAX as u64,
        page_size: 1,
    };
    let (_, body) = bus
        .call(
            &meridian_changes::read_changes_topic(CONFIG),
            "meridian.v1.ReadChangesRequest",
            asked.encode_to_vec(),
            None,
            Some(Duration::from_secs(1)),
        )
        .await
        .map_err(|failed| failed.to_string())?;
    meridian_domain::v1::ReadChangesReply::decode(body.as_slice())
        .map(|reply| reply.head)
        .map_err(|failed| failed.to_string())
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
    /// below: its access records, and its change log, each change published
    /// on the log's tail after it commits as the conductor's tail does -- at
    /// most once, and only while a follower holds interest (ruling 1062).
    struct Conductor {
        bus: Arc<Bus>,
        records: Arc<Mutex<AccessRecords>>,
        log: Arc<Log>,
        /// A snapshot read before the last change and answered for up to
        /// the conductor's `FRESH_FOR` (meridian_config::shared): what its
        /// shared snapshot answers when the change was not marked on it --
        /// made by another process, or heard before the writer marked it.
        snapshot: Arc<Mutex<Option<(AccessRecords, std::time::Instant)>>>,
    }

    /// The conductor's `meridian_config::shared::FRESH_FOR`, which this
    /// crate does not link.
    const CONDUCTOR_FRESH_FOR: Duration = Duration::from_secs(1);

    #[derive(Default)]
    struct Log {
        changes: Mutex<Vec<meridian_changes::Change>>,
    }

    impl meridian_changes::ChangeLog for Log {
        fn read_changes(
            &self,
            partition: &str,
            after: u64,
            most: usize,
        ) -> Result<meridian_domain::v1::ReadChangesReply, meridian_changes::ReadError> {
            let changes = self.changes.lock().unwrap();
            let mut page = meridian_changes::Page::new(most);
            if partition == "config" {
                for change in changes.iter().filter(|change| change.sequence > after) {
                    if !page.take(change.clone()) {
                        break;
                    }
                }
            }
            Ok(meridian_domain::v1::ReadChangesReply {
                head: if partition == "config" {
                    changes.len() as u64
                } else {
                    0
                },
                lowest_kept: 1,
                epoch: 1,
                after_sequence: after,
                changes: page.changes,
            })
        }
    }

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
            bus.serve(ACCESS_RECORDS, move |_| {
                let mut held = held.lock().unwrap();
                let records = match &*held {
                    Some((records, read_at)) if read_at.elapsed() < CONDUCTOR_FRESH_FOR => {
                        records.clone()
                    }
                    _ => {
                        *held = None;
                        answering.lock().unwrap().clone()
                    }
                };
                Ok(("meridian.v1.AccessRecords".into(), records.encode_to_vec()))
            });
            let log = Arc::new(Log::default());
            meridian_changes::serve(&bus, "config", Arc::clone(&log) as _);
            Conductor {
                bus,
                records,
                log,
                snapshot,
            }
        }

        /// The withdrawal, published on the tail, while the conductor still
        /// answers the snapshot it read just before it.
        fn withdraw_answering_the_snapshot_before(&self) {
            let before = self.records.lock().unwrap().clone();
            *self.snapshot.lock().unwrap() = Some((before, std::time::Instant::now()));
            self.withdraw(false);
        }

        /// The permission withdrawn and the change committed; published on
        /// the tail unless `lost`, a page the bus dropped.
        fn withdraw(&self, lost: bool) {
            self.records.lock().unwrap().permissions.clear();
            let change = {
                let mut changes = self.log.changes.lock().unwrap();
                let change = meridian_changes::Change {
                    partition: "config".into(),
                    sequence: changes.len() as u64 + 1,
                    epoch: 1,
                    kind: "config_permission.delete".into(),
                    body: format!("{{\"permission_id\":\"{PERMISSION}\"}}").into_bytes(),
                    ..Default::default()
                };
                changes.push(change.clone());
                change
            };
            if !lost {
                meridian_changes::publish(
                    &self.bus,
                    "config",
                    change.sequence - 1,
                    std::slice::from_ref(&change),
                );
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

    async fn within(what: &str, bound: Duration, mut held: impl FnMut() -> bool) {
        let started = std::time::Instant::now();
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
    /// re-read the records only every 30 s. Each replica now follows the
    /// configuration store's change publication (the event stream spec's
    /// ruling 6), so the change reaches all three at once: within a test's
    /// 2 s here, a starting value and not a bound.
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

    /// The tail is at most once: a change whose page the bus lost is read
    /// by each replica's next ask of the log's head, never left to the 30 s
    /// read.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_withdrawal_whose_page_was_lost_is_read_at_the_next_ask() {
        let backend = Arc::new(meridian_bus::MemoryBackend::new());
        let conductor = Conductor::serving(&backend);
        let replicas = three_replicas(&conductor).await;
        conductor.withdraw(true);
        within(
            "the withdrawal at every replica",
            Duration::from_secs(7),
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
    /// read. Within a test's 3 s here: before the next ask of the head.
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

    #[test]
    fn the_bounds_are_the_ones_decision_015_states() {
        assert_eq!(REFRESH_NS, 30 * SECOND_NS);
        assert_eq!(CEILING_NS, 10 * MINUTE_NS);
    }

    /// A replica asks the log's head often enough that the tail stays
    /// published (ruling 1062), and the ask, the 30-second read and the
    /// read again each fall on a tick.
    #[test]
    fn the_ask_holds_the_tail_and_divides_the_read() {
        assert!(Duration::from_nanos(ASK_EVERY_NS as u64) < meridian_changes::INTEREST_LASTS);
        assert_eq!(REFRESH_NS % ASK_EVERY_NS, 0);
        for on_a_tick in [ASK_EVERY_NS, REFRESH_NS, READ_AGAIN_NS] {
            assert_eq!(on_a_tick % TICK_NS, 0);
        }
    }

    /// The read again falls past the conductor's snapshot's life, and well
    /// before the next ask would have read.
    #[test]
    fn the_read_again_is_past_the_conductors_snapshot() {
        assert!(Duration::from_nanos(READ_AGAIN_NS as u64) > CONDUCTOR_FRESH_FOR);
        assert!(
            Duration::from_nanos(READ_AGAIN_NS as u64) < Duration::from_nanos(ASK_EVERY_NS as u64)
        );
    }
}
