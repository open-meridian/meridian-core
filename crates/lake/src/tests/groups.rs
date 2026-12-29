//! The lake at two writer groups (step 3d; the resilience spec's sections
//! 6.1 and 6.7): every member serves the public write in the lake's queue
//! group; a write's datasets of another group are handed to that group's
//! writer, addressed to it, and the write answered once every part has
//! committed, with a watermark naming each dataset. A write answering a want
//! is group 0's to answer, and handed there whole.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use meridian_bus::{Answer, Backend, BusError, Handler, Stamp, Subscription};
use meridian_changes::groups::{owner, Groups};
use meridian_domain::v1::{RecordObservationsReply, RecordPricesRequest};

use super::*;

mod in_part;
mod on_any;
mod routed;

/// The broker, stood in: publishes and subscriptions the in-process
/// backend's; a public request taken by the member `to` names, as the
/// lake's queue group gives it to one; a hand-off answered by the member
/// of the writer group it is addressed to, as each group's own queue group
/// on the internal topic gives it.
struct GroupsBroker {
    inner: MemoryBackend,
    offered: Mutex<BTreeMap<String, Vec<Handler>>>,
    groups: Mutex<BTreeMap<(String, u32), Handler>>,
    to: AtomicUsize,
    handed: Mutex<Vec<u32>>,
}

fn answered(
    topic: &str,
    handler: Option<Handler>,
    envelope: Envelope,
    timeout: Duration,
) -> Answer<'_> {
    Box::pin(async move {
        let Some(handler) = handler else {
            return Err(BusError::NoHandler(topic.to_string()));
        };
        // Its caller's deadline known to the handler, as the broker's path
        // makes it.
        let deadline = std::time::Instant::now() + timeout;
        match tokio::task::spawn_blocking(move || {
            meridian_bus::read_after::within_deadline(Some(deadline), || handler(envelope))
        })
        .await
        .unwrap()
        {
            Ok((payload_type, payload)) => Ok(Envelope {
                meta: None,
                payload_type,
                payload,
            }),
            Err(detail) => Err(BusError::HandlerFailed {
                topic: topic.to_string(),
                detail,
            }),
        }
    })
}

impl Backend for GroupsBroker {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError> {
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

    fn serve(&self, topic: &str, _: &str, handler: Handler) {
        self.offered
            .lock()
            .unwrap()
            .entry(topic.to_string())
            .or_default()
            .push(handler);
    }

    fn serve_group(&self, topic: &str, _: &str, group: u32, handler: Handler) {
        self.groups
            .lock()
            .unwrap()
            .insert((topic.to_string(), group), handler);
    }

    fn request<'a>(&'a self, topic: &'a str, envelope: Envelope, timeout: Duration) -> Answer<'a> {
        let handler = self.offered.lock().unwrap().get(topic).map(|offered| {
            let to = self.to.load(Ordering::SeqCst).min(offered.len() - 1);
            Arc::clone(&offered[to])
        });
        answered(topic, handler, envelope, timeout)
    }

    fn request_to_group<'a>(
        &'a self,
        topic: &'a str,
        envelope: Envelope,
        timeout: Duration,
        group: u32,
    ) -> Answer<'a> {
        self.handed.lock().unwrap().push(group);
        // As an owner's bus admits it: one whose pair gives no more than an
        // answer's way back is refused before its handler.
        let meta = envelope.meta.clone().unwrap_or_default();
        let given = (meta.deadline_ns - meta.published_at_ns).max(0) as u64;
        if meridian_bus::routing::hold_budget(Duration::from_nanos(given)).is_zero() {
            let refused: Handler = Arc::new(|_| Err(past_its_deadline()));
            return answered(topic, Some(refused), envelope, timeout);
        }
        let handler = self
            .groups
            .lock()
            .unwrap()
            .get(&(topic.to_string(), group))
            .cloned();
        answered(topic, handler, envelope, timeout)
    }
}

/// What a member refuses a request with whose caller's time is over.
fn past_its_deadline() -> String {
    meridian_bus::refusal(
        meridian_pb::v1::RefusalReason::DeadlinePassed as i32,
        "refused at admission; this attempt was not run and recorded nothing",
    )
}

/// coinbase-1's daily, hourly and weekly datasets, reporting-1 entitled to
/// the first two.
fn two_datasets() -> EntitlementsChangedEvent {
    let mut configured = configuration(true, &[]);
    configured.datasets[1] = DatasetRef {
        dataset: "coinbase-1:hourly".into(),
        instance_id: "coinbase-1".into(),
        vendor: "Coinbase".into(),
        declaration: Some(declaration("hourly", 0)),
        ..Default::default()
    };
    configured.entitlements[1].dataset = "coinbase-1:hourly".into();
    configured.datasets.push(DatasetRef {
        dataset: "coinbase-1:weekly".into(),
        declaration: Some(declaration("weekly", 0)),
        ..configured.datasets[1].clone()
    });
    configured
}

/// The lake's writers of groups 0 and 1 over one record, each serving the
/// public writes in the lake's queue group (`lake-1`), and coinbase-1's
/// sidecar asking through the broker.
struct Groups2 {
    broker: Arc<GroupsBroker>,
    store: Arc<MemoryStore>,
    client: Arc<Bus>,
    /// Each member's view of the ranges' owners, by its group.
    views: Vec<Groups>,
    /// Each member's bus, by its group.
    members: Vec<Arc<Bus>>,
    /// The time by every process's clock.
    clock: Arc<ManualClock>,
}

fn two_groups() -> Groups2 {
    two_groups_routing(false)
}

/// [`two_groups`]; with `pre_check`, each member decides a write's owner
/// from its request first and hands a write wholly another group's on
/// before its handler runs, as the lake's binary sets it (the ownership
/// pre-check decided 2026-11-13).
fn two_groups_routing(pre_check: bool) -> Groups2 {
    two_groups_built(pre_check, false)
}

/// [`two_groups_routing`]; with `hot`, each member's store is the hot
/// layer in front of the record, as the lake's binary builds it.
fn two_groups_built(pre_check: bool, hot: bool) -> Groups2 {
    two_groups_where(pre_check, hot, true)
}

/// [`two_groups_built`]; without `hands_on`, no member hands on a write it
/// does not own, so what the broker delivers on `any` is answered as that.
fn two_groups_where(pre_check: bool, hot: bool, hands_on: bool) -> Groups2 {
    let clock = Arc::new(ManualClock::at(NOW));
    let broker = Arc::new(GroupsBroker {
        inner: MemoryBackend::new(),
        offered: Mutex::new(BTreeMap::new()),
        groups: Mutex::new(BTreeMap::new()),
        to: AtomicUsize::new(0),
        handed: Mutex::new(Vec::new()),
    });
    let store = Arc::new(MemoryStore::new());
    let mut views = Vec::new();
    let mut members = Vec::new();
    for group in 0..2 {
        let bus = Arc::new(Bus::single("lake-1", broker.clone(), clock.clone()));
        stand_ins(&bus);
        if hands_on {
            bus.hand_writes_on(group, service::is_record_write);
        }
        if group > 0 {
            bus.serve_only(|topic| {
                service::is_record_write(topic) || topic == service::SPLIT_PARTITION
            });
        }
        let view = Groups::new(group, 2).unwrap();
        views.push(view);
        members.push(bus.clone());
        if pre_check {
            bus.route_writes_by(move |topic, envelope| {
                service::owner_of_write(view, topic, envelope)
            });
        }
        let serving: Arc<dyn Store> = if hot {
            let layer = crate::hot::HotStore::new(store.clone(), crate::hot::Bounds::DEFAULT);
            layer.for_group(view);
            layer
        } else {
            store.clone()
        };
        let lake = service::serve_grouped(bus, serving, clock.clone(), view);
        lake.configured(&two_datasets());
    }
    let client = Arc::new(Bus::single("coinbase-1", broker.clone(), clock.clone()));
    Groups2 {
        broker,
        store,
        client,
        views,
        members,
        clock,
    }
}

fn price(dataset: &str, row_key: &str, amount: &str) -> Price {
    let mut price = close("coinbase-1", row_key, BTC, "2026-10-07", amount);
    price
        .meta
        .as_mut()
        .unwrap()
        .source
        .as_mut()
        .unwrap()
        .dataset = dataset.into();
    price
}

/// A write of `prices`, asked of the member of group `to`.
async fn write(
    g: &Groups2,
    to: usize,
    prices: Vec<Price>,
    want_id: &str,
) -> Result<RecordObservationsReply, String> {
    write_within(g, to, prices, want_id, Duration::from_secs(10)).await
}

/// [`write`], its caller waiting `wait`.
async fn write_within(
    g: &Groups2,
    to: usize,
    prices: Vec<Price>,
    want_id: &str,
    wait: Duration,
) -> Result<RecordObservationsReply, String> {
    g.broker.to.store(to, Ordering::SeqCst);
    g.client
        .call_stamped(
            service::RECORD_PRICES,
            "meridian.v1.RecordPricesRequest",
            RecordPricesRequest {
                prices,
                want_id: want_id.into(),
            }
            .encode_to_vec(),
            None,
            Some(wait),
            &Stamp::default(),
        )
        .await
        .map(|(_, reply)| RecordObservationsReply::decode(&reply[..]).unwrap())
        .map_err(|failed| match failed {
            BusError::HandlerFailed { detail, .. } => detail,
            failed => failed.to_string(),
        })
}

fn named(reply: &RecordObservationsReply) -> Vec<String> {
    reply
        .watermark
        .iter()
        .flat_map(|w| w.partitions.iter().map(|p| p.partition.clone()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_spanning_two_groups_is_split_one_hand_off_per_owner_and_answered_whole() {
    // A constant of the product: at two groups, daily is group 0's, hourly
    // group 1's.
    assert_eq!(
        (owner("coinbase-1:daily", 2), owner("coinbase-1:hourly", 2)),
        (0, 1)
    );
    let g = two_groups();
    for (to, other) in [(1, 0), (0, 1)] {
        g.broker.handed.lock().unwrap().clear();
        let key = format!("k{to}");
        let reply = write(
            &g,
            to,
            vec![
                price("coinbase-1:daily", &key, "100"),
                price("coinbase-1:hourly", &key, "101"),
            ],
            "",
        )
        .await
        .unwrap();
        assert_eq!(reply.recorded, 2, "each part counted once it committed");
        let mut named = named(&reply);
        named.sort();
        assert_eq!(named, ["coinbase-1:daily", "coinbase-1:hourly"]);
        assert_eq!(
            *g.broker.handed.lock().unwrap(),
            vec![other],
            "one hand-off, to the other group"
        );
    }
    // Each row recorded once, in its dataset.
    let heads = g.store.heads().unwrap();
    assert_eq!(heads.get("coinbase-1:daily"), Some(&2));
    assert_eq!(heads.get("coinbase-1:hourly"), Some(&2));
    // A write of one group's dataset alone, asked of that group: no
    // hand-off.
    g.broker.handed.lock().unwrap().clear();
    let reply = write(&g, 1, vec![price("coinbase-1:hourly", "solo", "7")], "")
        .await
        .unwrap();
    assert_eq!(reply.recorded, 1);
    assert!(g.broker.handed.lock().unwrap().is_empty());
}

/// A write whose rows its store said another group's while it was written
/// -- its range was moving -- and that the lake then routed again and
/// committed, is answered with what it committed (step 3d; section 6.7; CI
/// 43662032539, tolerant: "answered recorded 0, restated 0, unchanged 0 for
/// one row"). It was handed on whole all the same, to the group the store
/// had said, whose answer of none of its rows replaced the write's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_routed_again_while_its_range_moved_is_answered_with_its_own_count() {
    assert_eq!(owner("coinbase-1:hourly", 2), 1);
    let g = two_groups();
    // Group 1's store, its view stale for one write, says the dataset group
    // 0's; the lake routes the rows again, and they are group 1's.
    g.store.say_moved_once("coinbase-1:hourly", 0);
    let reply = write(&g, 1, vec![price("coinbase-1:hourly", "moving", "7")], "")
        .await
        .unwrap();
    assert_eq!(
        (reply.recorded, reply.restated, reply.unchanged),
        (1, 0, 0),
        "its row counted"
    );
    assert_eq!(named(&reply), ["coinbase-1:hourly"]);
    assert!(
        g.broker.handed.lock().unwrap().is_empty(),
        "never handed on after it was answered: {:?}",
        g.broker.handed.lock().unwrap()
    );
}

/// A write handed to a group whose member has not yet seen the move that
/// made its rows that group's is answered with its rows counted (step 3d;
/// sections 6.7 and 6.8; PR CI 43680214054, tolerant: two prices "answered
/// recorded 0, restated 0, unchanged 0 for one row" in the half second
/// after their range moved to group 1 in another database). The member
/// asked had read the move and handed the write on whole; the member it was
/// handed to still took the range for the other group's, kept none of the
/// rows, and answered as though the write had none -- and a write handed
/// on by the pre-check is answered by the group it went to, nobody
/// checking what it took. It now reads the ranges' owners again and takes
/// what the record says is its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_handed_to_a_group_that_has_not_seen_its_range_move_is_counted() {
    let g = two_groups_routing(true);
    // The range moved to group 1: group 0's member has read it (its view is
    // the constant's), group 1's still takes it for group 0's until it
    // reads the owners again.
    let stale = g.views[1];
    stale.assign("coinbase-1:hourly", Some(0));
    g.store
        .on_owners_read(move || stale.assign("coinbase-1:hourly", Some(1)));
    let reply = write(&g, 0, vec![price("coinbase-1:hourly", "moved", "7")], "")
        .await
        .unwrap();
    assert_eq!(
        (reply.recorded, reply.restated, reply.unchanged),
        (1, 0, 0),
        "its row counted"
    );
    assert_eq!(named(&reply), ["coinbase-1:hourly"]);
    assert_eq!(g.store.heads().unwrap().get("coinbase-1:hourly"), Some(&1));
    assert_eq!(*g.broker.handed.lock().unwrap(), vec![1], "handed once");
}

/// The same behind the hot layer, as the lake's binary builds its store
/// (PR CI 43684440785, ha: three prices answered recorded 0, restated 0,
/// unchanged 0 after their range moved to group 1 in another database, and
/// committed by neither group). The hot layer answered "read the ranges'
/// owners again" itself, with the store trait's nothing-to-read, and never
/// asked the record: a member behind it kept its stale view until its
/// sweep, and took none of the rows that were now its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_handed_to_a_group_behind_the_hot_layer_that_has_not_seen_its_range_move_is_counted(
) {
    let g = two_groups_built(true, true);
    let stale = g.views[1];
    stale.assign("coinbase-1:hourly", Some(0));
    g.store
        .on_owners_read(move || stale.assign("coinbase-1:hourly", Some(1)));
    let reply = write(&g, 0, vec![price("coinbase-1:hourly", "moved", "7")], "")
        .await
        .unwrap();
    assert_eq!(
        (reply.recorded, reply.restated, reply.unchanged),
        (1, 0, 0),
        "its row counted"
    );
    assert_eq!(
        g.store.heads().unwrap().get("coinbase-1:hourly"),
        Some(&1),
        "its row kept"
    );
}

/// A part handed to its group and taken short is answered OVERLOADED with
/// a retry-after once the hold is over (ruled 2026-11-15): the same answer
/// as every write whose rows are not all accounted for, so its plugin
/// sends it again. It was UNAVAILABLE, "ask again", with no retry-after.
/// The caller's own time ends the hold here, so the last hand-on is made with
/// half a second of it or less: its owner serves that one too, never refusing
/// it as too short, since it reads the whole wait its first sender gave.
/// Never a success counting fewer rows than were sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_handed_on_and_taken_short_is_answered_overloaded_with_a_retry_after() {
    let g = two_groups();
    // Group 1's member answers every hand-off as though it took no row.
    g.broker.groups.lock().unwrap().insert(
        (service::INTERNAL_RECORD.to_string(), 1),
        Arc::new(|_| {
            Ok((
                "meridian.v1.RecordObservationsReply".to_string(),
                RecordObservationsReply::default().encode_to_vec(),
            ))
        }),
    );
    g.broker.to.store(0, Ordering::SeqCst);
    let said = g
        .client
        .call_stamped(
            service::RECORD_PRICES,
            "meridian.v1.RecordPricesRequest",
            RecordPricesRequest {
                prices: vec![price("coinbase-1:hourly", "short", "7")],
                want_id: String::new(),
            }
            .encode_to_vec(),
            None,
            Some(Duration::from_millis(1_500)),
            &Stamp::default(),
        )
        .await
        .map(|_| ())
        .map_err(|failed| failed.to_string());
    let refused = said.expect_err("its row taken by nobody: refused, never a success");
    let overloaded = format!(
        "refusal-reason {}",
        meridian_pb::v1::RefusalReason::Overloaded as i32
    );
    assert!(
        refused.contains(&overloaded) && refused.contains("retry="),
        "answered OVERLOADED with a retry-after: {refused}"
    );
    assert!(refused.contains("took 0 of the 1 rows"), "{refused}");
}

/// Every row is recorded as sent when the plugin's sidecar published it, one
/// handed to another group's writer after a wait at this member too: never
/// when the member handed it on.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_handed_on_is_recorded_as_sent_when_its_sidecar_sent_it() {
    let g = two_groups();
    // Group 0's member reads the write 3 s after it came.
    let clock = g.clock.clone();
    for handler in g.broker.offered.lock().unwrap().values_mut().flatten() {
        let (clock, served) = (clock.clone(), Arc::clone(handler));
        *handler = Arc::new(move |envelope| {
            clock.advance(3_000_000_000);
            served(envelope)
        });
    }
    let datasets = ["coinbase-1:daily", "coinbase-1:hourly"];
    let mut heard = datasets.map(|dataset| {
        let recorded = format!("platform.lake.{dataset}.event.prices-recorded");
        g.members[0].subscribe_every(&recorded)
    });
    let rows = datasets.map(|dataset| price(dataset, "sent", "7"));
    let reply = write(&g, 0, rows.to_vec(), "").await.unwrap();
    assert_eq!(reply.recorded, 2);
    assert_eq!(*g.broker.handed.lock().unwrap(), [1]);
    for (dataset, heard) in datasets.iter().zip(&mut heard) {
        let event = heard.recv().await.unwrap().envelope;
        let event = meridian_domain::v1::PricesRecordedEvent::decode(&event.payload[..]).unwrap();
        let meta = event.price.unwrap().meta.unwrap();
        assert_eq!(meta.sent_at_ns, NOW, "{dataset}");
    }
}

/// A write whose range a move's switch holds longer than its caller waits
/// is answered OVERLOADED with a retry-after while the caller still waits
/// (step 3d; section 6.8, the hold: "at most moves.holdSeconds, never past
/// the caller's Meridian-Timeout-Ms"). The record loop held it for the
/// whole of moves.holdSeconds whatever its caller's deadline, as the book
/// did (PR CI 43675491409), and the caller timed out, answered nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_held_by_a_switch_is_answered_before_its_callers_deadline() {
    let g = two_groups();
    // Group 1's dataset, held as a switch holds it, for three seconds.
    g.store
        .hold_for("coinbase-1:hourly", Duration::from_secs(3));
    g.broker.to.store(1, Ordering::SeqCst);
    // A caller that waits a second and a half.
    let began = std::time::Instant::now();
    let said = g
        .client
        .call_stamped(
            service::RECORD_PRICES,
            "meridian.v1.RecordPricesRequest",
            RecordPricesRequest {
                prices: vec![price("coinbase-1:hourly", "held", "7")],
                want_id: String::new(),
            }
            .encode_to_vec(),
            None,
            Some(Duration::from_millis(1_500)),
            &Stamp::default(),
        )
        .await
        .map(|_| ())
        .map_err(|failed| failed.to_string());
    let took = began.elapsed();
    let refused = said.expect_err("held past its caller's wait: refused");
    let overloaded = format!(
        "refusal-reason {}",
        meridian_pb::v1::RefusalReason::Overloaded as i32
    );
    assert!(
        refused.contains(&overloaded) && refused.contains("retry="),
        "answered OVERLOADED with a retry-after, never left to time out: {refused}"
    );
    assert!(
        took < Duration::from_millis(1_500),
        "answered while its caller still waited: {took:?}"
    );
    // A caller that waits longer than the switch is answered its row.
    let reply = write(&g, 1, vec![price("coinbase-1:hourly", "held", "7")], "")
        .await
        .unwrap();
    assert_eq!(reply.recorded, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_answering_a_want_is_group_zeros_to_answer() {
    let g = two_groups();
    let reply = write(
        &g,
        1,
        vec![
            price("coinbase-1:daily", "w", "100"),
            price("coinbase-1:hourly", "w", "101"),
        ],
        "WANT-1",
    )
    .await
    .unwrap();
    assert_eq!(reply.recorded, 2);
    // Whole to group 0, which hands group 1 its part.
    assert_eq!(*g.broker.handed.lock().unwrap(), vec![0, 1]);
}

/// The ownership pre-check (step 3d, decided 2026-11-13): a write's group
/// read from its request before any row is checked -- one wholly another
/// group's datasets', that group; a want's answer, group 0; a write
/// spanning groups, none, which its handler splits.
#[test]
fn a_writes_owner_is_read_from_its_request_first() {
    let groups = Groups::new(0, 2).unwrap();
    let datasets: Vec<String> = (0..40).map(|n| format!("coin-{n}:daily")).collect();
    let of = |group: u32| {
        datasets
            .iter()
            .find(|d| owner(d, 2) == group)
            .unwrap()
            .clone()
    };
    let (zero, one) = (of(0), of(1));
    let asked = |datasets: &[&str], want: &str| {
        let prices = datasets
            .iter()
            .map(|dataset| price(dataset, "BTC:07", "1"))
            .collect();
        Envelope {
            meta: None,
            payload_type: "meridian.v1.RecordPricesRequest".into(),
            payload: RecordPricesRequest {
                prices,
                want_id: want.into(),
            }
            .encode_to_vec(),
        }
    };
    let owner_of =
        |envelope: &Envelope| service::owner_of_write(groups, service::RECORD_PRICES, envelope);
    assert_eq!(owner_of(&asked(&[&one, &one], "")), Some(1));
    assert_eq!(owner_of(&asked(&[&zero], "")), Some(0));
    assert_eq!(
        owner_of(&asked(&[&zero, &one], "")),
        None,
        "spanning groups: split"
    );
    assert_eq!(
        owner_of(&asked(&[&one], "WANT-1")),
        Some(0),
        "a want's answer"
    );
    assert!(
        !service::is_record_write(service::SPLIT_PARTITION),
        "a split is no write of rows: its asker addresses its range's owner"
    );
}

/// A caller's wait that leaves a held write no hold at all
/// ([`meridian_changes::moves::hold_now`]): its first "another group's" is
/// its last.
const NO_HOLD: Duration = Duration::from_millis(500);

/// A write its store said another group's, then refused as it was routed
/// again -- its rows' ranges unread -- is refused, and handed to nobody.
/// Before, the bus still handed it whole to the group the store had said,
/// which took its own row of the two and answered a success: the other was
/// recorded nowhere, and its sender told it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_refused_as_it_is_routed_again_is_never_answered_by_another_group() {
    let g = two_groups();
    let dataset = "coinbase-1:hourly";
    let hash = crate::range::hash;
    let other = [USD, USDC, AAPL, LOCAL]
        .into_iter()
        .find(|subject| (hash(subject) >= 0x8000) != (hash(BTC) >= 0x8000))
        .unwrap();
    // Three ranges: one with BTC's row, one with the other's, and one with
    // neither, group 0's to every member, so each routing reads the aliases.
    // The other's is group 0's; group 1's member has not seen it move, and
    // takes both rows for its own.
    let ranges = match hash(other) {
        0..0x4000 => [(0x8000, 0xffff), (0, 0x3fff), (0x4000, 0x7fff)],
        0x4000..0x8000 => [(0x8000, 0xffff), (0x4000, 0x7fff), (0, 0x3fff)],
        0x8000..0xc000 => [(0, 0x7fff), (0x8000, 0xbfff), (0xc000, 0xffff)],
        _ => [(0, 0x7fff), (0xc000, 0xffff), (0x8000, 0xbfff)],
    };
    for (view, groups) in g.views.iter().zip([[1, 0, 0], [1, 1, 0]]) {
        for ((lo, hi), group) in ranges.into_iter().zip(groups) {
            view.assign(&format!("{dataset}/{lo:04x}-{hi:04x}"), Some(group));
        }
    }
    g.store.say_moved_once(dataset, 0);
    // Read once to route the write, and again to route it again.
    g.store.fail_aliases_read(2);
    let mut theirs = price(dataset, "theirs", "8");
    theirs.meta.as_mut().unwrap().subjects[0].entity_id = other.into();
    let answered = write(&g, 1, vec![price(dataset, "mine", "7"), theirs], "").await;
    let handed = g.broker.handed.lock().unwrap().clone();
    let refused = answered.expect_err("a row of it is recorded nowhere");
    assert!(refused.contains("could not be read"), "{refused}");
    assert!(handed.is_empty(), "handed on to {handed:?}");
    assert_eq!(g.store.heads().unwrap().get(dataset), None);
}

/// A write of two datasets whose hold is over as its store says the first
/// another group's is refused: the second is this group's, and not written
/// yet. Before, it was handed on whole, and answered a success by the group
/// that took the first alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_only_a_part_of_which_is_another_groups_is_never_handed_on_whole() {
    let g = two_groups();
    // Daily is group 0's, and group 1's member has not seen it.
    g.views[1].assign("coinbase-1:daily", Some(1));
    g.store.say_moved_once("coinbase-1:daily", 0);
    let prices = vec![
        price("coinbase-1:daily", "k", "7"),
        price("coinbase-1:hourly", "k", "8"),
    ];
    let answered = write_within(&g, 1, prices, "", NO_HOLD).await;
    let handed = g.broker.handed.lock().unwrap().clone();
    let refused = answered.expect_err("hourly's row is recorded nowhere");
    assert!(refused.contains("writer group 0's to write"), "{refused}");
    let overloaded = format!(
        "refusal-reason {} retry={}",
        meridian_pb::v1::RefusalReason::Overloaded as i32,
        meridian_changes::moves::HELD_RETRY_SECONDS
    );
    assert!(refused.contains(&overloaded), "sent again: {refused}");
    assert!(handed.is_empty(), "handed on to {handed:?}");
    assert!(g.store.heads().unwrap().is_empty(), "nothing recorded");
}

/// A write its store says another group's as its hold ends, naming no group
/// to hand it to -- as a batch taken with others in one transaction is
/// refused -- is answered OVERLOADED with a retry-after, sent again.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_another_groups_as_its_hold_ends_and_not_handed_on_is_sent_again() {
    let g = two_groups();
    g.store.say_moved_unmarked_once("coinbase-1:hourly", 0);
    let prices = vec![price("coinbase-1:hourly", "k", "7")];
    let refused = write_within(&g, 1, prices, "", NO_HOLD).await.unwrap_err();
    let overloaded = format!(
        "refusal-reason {} retry={}",
        meridian_pb::v1::RefusalReason::Overloaded as i32,
        meridian_changes::moves::HELD_RETRY_SECONDS
    );
    assert!(refused.contains(&overloaded), "{refused}");
    assert!(g.broker.handed.lock().unwrap().is_empty());
}

/// A write of one dataset, whole another group's as its hold ends, is still
/// handed on whole and answered by that group: every row of it is its. A
/// guard of behaviour kept: it passes without the mark's fix.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_wholly_another_groups_as_its_hold_ends_is_handed_on_whole() {
    let g = two_groups();
    g.views[1].assign("coinbase-1:daily", Some(1));
    g.store.say_moved_once("coinbase-1:daily", 0);
    let prices = vec![
        price("coinbase-1:daily", "a", "7"),
        price("coinbase-1:daily", "b", "8"),
    ];
    let reply = write_within(&g, 1, prices, "", NO_HOLD).await.unwrap();
    assert_eq!(reply.recorded, 2, "both its rows");
    assert_eq!(*g.broker.handed.lock().unwrap(), vec![0]);
}

/// A write handed to a group that, its ranges' owners read again, owns none
/// of it is handed on whole to the group the record names, though it was
/// handed here. A guard of behaviour kept: it passes without the mark's fix.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_handed_to_a_group_the_record_no_longer_names_is_handed_on_whole() {
    let g = two_groups_routing(true);
    let (asked, handed_to) = (g.views[0], g.views[1]);
    handed_to.assign("coinbase-1:hourly", Some(0));
    g.store.on_owners_read(move || {
        asked.assign("coinbase-1:hourly", Some(0));
    });
    let prices = vec![
        price("coinbase-1:hourly", "a", "7"),
        price("coinbase-1:hourly", "b", "8"),
    ];
    let reply = write(&g, 0, prices, "").await.unwrap();
    assert_eq!(reply.recorded, 2, "both its rows");
    assert_eq!(*g.broker.handed.lock().unwrap(), vec![1, 0]);
}
