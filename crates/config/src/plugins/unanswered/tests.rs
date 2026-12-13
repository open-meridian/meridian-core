//! A launcher answer lost after the workload is made (G8 item 41; the v32
//! roadmap conditions (i) and (iii)): what the conductor records is what
//! runs, and `stop` or a repeated `launch` clears it with no kubectl.
//!
//! The stand-in launcher keeps the namespace's workloads as the real one
//! sees them (`launcher-bin/src/main.rs`): it makes none for an instance that has
//! one, the chart's own included, and removes only what carries its
//! `meridian.dev/launched` label. An answer is lost as on the broker: the
//! stand-in goes on past the conductor's wait ([`LAUNCHER`], short in
//! tests), so the conductor's ask times out while the work is done. A
//! remove can be held, its work done, while a stop or a launch comes
//! between it and its answer.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::v1::{
    AllowArchiveRequest, CreatePluginReply, CreatePluginRequest, LaunchPluginRequest,
    PluginArchive, PluginCatalogue, PluginLaunch, PluginLaunchState, PluginMetadata, PluginVersion,
    ReadPluginCatalogueRequest, RecordPluginUploadRequest, RemovePluginReply, RemovePluginRequest,
    StopPluginRequest, UpdatePluginRequest,
};
use prost::Message;

use crate::archive::ALLOW_ARCHIVE;
use crate::plugins::registry::tests as registry;
use crate::plugins::registry::UPDATE_PLUGIN;
use crate::plugins::*;
use crate::registries::tests::LISTING;
use crate::service::Clock;
use crate::MemoryStore;

const ADA: &str = "local|ada";
const DIGEST: &str = "sha256:3f1c0e7a9b2d4c6e8f0a1b3c5d7e9f1a2b4c6d8e0f1a3b5c7d9e1f2a4b6c8d0e";
const INSTANCE: &str = "snaptrade-1";
/// Past the conductor's wait: an answer this late is an answer lost.
const PAST_THE_WAIT: Duration = Duration::from_secs(LAUNCHER.as_secs() + 1);
/// What a test waits for one ask of the conductor, its launcher asks within.
const ASKED_WITHIN: Duration = Duration::from_secs(30);

/// A nanosecond on at each reading, as a deployment's clock moves: each
/// launch its own `launched_at_ns`.
struct Ticking(AtomicI64);
impl Clock for Ticking {
    fn now_ns(&self) -> i64 {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

/// One workload in the namespace: the instance it runs, and whether the
/// launcher made it (`meridian.dev/launched=true`) or the chart did.
#[derive(Clone, Debug, PartialEq)]
struct Workload {
    instance: String,
    launched: bool,
}

#[derive(Default)]
struct Cluster {
    workloads: Mutex<Vec<Workload>>,
    creates: Mutex<Vec<CreatePluginRequest>>,
    /// The next create's answer is lost after its workload is made.
    lose_create: AtomicBool,
    /// The next create is made late: it looks, finds none, and makes its
    /// workload only after its caller has stopped waiting.
    late_create: AtomicBool,
    /// From the next lost create on, the launcher answers no remove and
    /// removes nothing, until a test reaches it again.
    unreachable_after_create: AtomicBool,
    unreachable: AtomicBool,
    /// The next remove is held once its work is done, its answer kept until
    /// a test releases it.
    hold_remove: AtomicBool,
    /// From the next lost create on, the next remove is held.
    hold_remove_after_create: AtomicBool,
    remove_held: AtomicBool,
    remove_released: AtomicBool,
}

impl Cluster {
    fn plant(&self, instance: &str, launched: bool) {
        self.workloads.lock().unwrap().push(Workload {
            instance: instance.into(),
            launched,
        });
    }

    fn of(&self, instance: &str) -> Vec<Workload> {
        self.workloads
            .lock()
            .unwrap()
            .iter()
            .filter(|held| held.instance == instance)
            .cloned()
            .collect()
    }
}

fn harness(archive: ArchiveGrant) -> (Arc<Bus>, Arc<Cluster>) {
    let bus = Arc::new(Bus::single(
        "conductor-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    crate::plugins::serve_plugins_on(
        Arc::clone(&bus),
        Arc::new(MemoryStore::new()),
        Arc::new(Ticking(AtomicI64::new(1_790_380_800_000_000_000))),
        "localhost:5000".into(),
        archive,
        None,
        None,
        crate::plugins::Several::leased(None),
    );
    let cluster = stand_in(&bus);
    (bus, cluster)
}

/// The stand-in launcher, serving its create and remove on `bus`.
fn stand_in(bus: &Bus) -> Arc<Cluster> {
    let cluster = Arc::new(Cluster::default());
    let creating = Arc::clone(&cluster);
    bus.serve(CREATE_PLUGIN, move |envelope| {
        let request = CreatePluginRequest::decode(&envelope.payload[..]).unwrap();
        let instance = request.instance_id.clone();
        creating.creates.lock().unwrap().push(request);
        // As the launcher: any workload of the instance, the chart's own
        // included, and it makes nothing.
        if let Some(there) = creating.of(&instance).first() {
            return Err(format!(
                "a workload for {instance} already exists ({there:?}); the launcher never \
                 replaces what it did not just make"
            ));
        }
        if creating.late_create.swap(false, Ordering::SeqCst) {
            std::thread::sleep(PAST_THE_WAIT);
        }
        creating.plant(&instance, true);
        if creating.lose_create.swap(false, Ordering::SeqCst) {
            if creating.unreachable_after_create.load(Ordering::SeqCst) {
                creating.unreachable.store(true, Ordering::SeqCst);
            }
            if creating
                .hold_remove_after_create
                .swap(false, Ordering::SeqCst)
            {
                creating.hold_remove.store(true, Ordering::SeqCst);
            }
            std::thread::sleep(PAST_THE_WAIT);
        }
        Ok((
            "meridian.v1.CreatePluginReply".into(),
            CreatePluginReply {
                workload: format!("r-plugin-{instance}"),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let removing = Arc::clone(&cluster);
    bus.serve(REMOVE_PLUGIN, move |envelope| {
        let request = RemovePluginRequest::decode(&envelope.payload[..]).unwrap();
        if removing.unreachable.load(Ordering::SeqCst) {
            std::thread::sleep(PAST_THE_WAIT);
            return Err("the launcher was not reached".into());
        }
        // Only what carries its label.
        let removed = {
            let mut held = removing.workloads.lock().unwrap();
            let before = held.len();
            held.retain(|w| !w.launched || w.instance != request.instance_id);
            held.len() < before
        };
        if removing.hold_remove.swap(false, Ordering::SeqCst) {
            removing.remove_held.store(true, Ordering::SeqCst);
            while !removing.remove_released.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        Ok((
            "meridian.v1.RemovePluginReply".into(),
            RemovePluginReply { removed }.encode_to_vec(),
        ))
    });
    cluster
}

/// Once `flag` is set, within a test's wait for one ask.
async fn until(flag: &AtomicBool) {
    let by = tokio::time::Instant::now() + ASKED_WITHIN;
    while !flag.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < by,
            "not reached in {ASKED_WITHIN:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn ask<Q: Message, A: Message + Default>(
    bus: &Bus,
    topic: &str,
    kind: &str,
    request: Q,
) -> Result<A, String> {
    let (_, bytes) = bus
        .call_for(
            topic,
            kind,
            request.encode_to_vec(),
            None,
            Some(ASKED_WITHIN),
            ADA,
        )
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(A::decode(&bytes[..]).unwrap())
}

async fn upload(bus: &Bus) {
    let _: PluginVersion = ask(
        bus,
        RECORD_PLUGIN_UPLOAD,
        "meridian.v1.RecordPluginUploadRequest",
        RecordPluginUploadRequest {
            metadata: Some(PluginMetadata {
                name: "snaptrade".into(),
                version: "0.1.0".into(),
                roles: vec!["custody".into()],
                interface: true,
                sdk_version: "0.2.0".into(),
                declaration: None,
            }),
            image_digest: DIGEST.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

async fn launch(bus: &Bus, note: &str) -> Result<PluginLaunch, String> {
    ask(
        bus,
        LAUNCH_PLUGIN,
        "meridian.v1.LaunchPluginRequest",
        LaunchPluginRequest {
            name: "snaptrade".into(),
            version: "0.1.0".into(),
            instance_id: INSTANCE.into(),
            approved_roles: vec!["custody".into()],
            note: note.into(),
            ..Default::default()
        },
    )
    .await
}

async fn stop(bus: &Bus) -> Result<PluginLaunch, String> {
    ask(
        bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: INSTANCE.into(),
            ..Default::default()
        },
    )
    .await
}

async fn catalogue(bus: &Bus) -> PluginCatalogue {
    ask(
        bus,
        PLUGIN_CATALOGUE,
        "meridian.v1.ReadPluginCatalogueRequest",
        ReadPluginCatalogueRequest::default(),
    )
    .await
    .unwrap()
}

async fn live(bus: &Bus) -> Vec<PluginLaunch> {
    catalogue(bus)
        .await
        .launches
        .into_iter()
        .filter(|held| {
            held.instance_id == INSTANCE && held.state == PluginLaunchState::Launched as i32
        })
        .collect()
}

/// The broker admits a plugin from its labelled workload (launched.rs):
/// none may run without a live launch, and one instance runs once at most.
async fn held_to_its_launch(bus: &Bus, cluster: &Cluster, after: &str) {
    let workloads = cluster.of(INSTANCE);
    assert!(
        workloads.len() <= 1,
        "{after}: one workload of {INSTANCE} or none, not {workloads:?}"
    );
    let launched = workloads.iter().any(|w| w.launched);
    assert!(
        !launched || !live(bus).await.is_empty(),
        "{after}: a launched workload of {INSTANCE} runs with no live launch of it, so \
         the broker admits what configuration says is not running"
    );
}

/// Condition (i), on launch: the launcher made the workload and its answer
/// was lost. Nothing runs that configuration has no live launch of, and a
/// repeated launch succeeds, with one workload after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_whose_answer_is_lost_after_its_workload_is_made_is_launched_again() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.lose_create.store(true, Ordering::SeqCst);
    let lost = launch(&bus, "first").await.unwrap_err();
    assert!(lost.contains("timed out"), "{lost}");
    held_to_its_launch(&bus, &cluster, "the lost answer").await;

    let again = launch(&bus, "again").await.unwrap();
    assert_eq!(again.state, PluginLaunchState::Launched as i32);
    assert_eq!(cluster.of(INSTANCE).len(), 1);
    held_to_its_launch(&bus, &cluster, "the repeated launch").await;

    stop(&bus).await.unwrap();
    assert!(cluster.of(INSTANCE).is_empty());
}

/// Condition (i), on launch: the answer is lost, and the launcher is not
/// reached for the remove that follows either. The launch stays live, with
/// the failure said, so `stop` can be asked again once it is reached.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_whose_answer_and_remove_are_both_lost_stays_live_to_be_stopped() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster
        .unreachable_after_create
        .store(true, Ordering::SeqCst);
    cluster.lose_create.store(true, Ordering::SeqCst);
    let lost = launch(&bus, "first").await.unwrap_err();
    assert!(lost.contains("timed out"), "{lost}");
    assert_eq!(live(&bus).await.len(), 1, "the launch stays live");
    held_to_its_launch(&bus, &cluster, "both answers lost").await;

    // Unreached, a stop is refused and the launch stays live.
    assert!(stop(&bus).await.is_err());
    assert_eq!(live(&bus).await.len(), 1);

    cluster.unreachable.store(false, Ordering::SeqCst);
    let stopped = stop(&bus).await.unwrap();
    assert_eq!(stopped.state, PluginLaunchState::Stopped as i32);
    assert!(cluster.of(INSTANCE).is_empty());
    held_to_its_launch(&bus, &cluster, "the stop").await;
}

/// Condition (i), on restart: allowing an archive removes the instance and
/// creates it again, and that create's answer is lost after its workload is
/// made. Nothing runs without a live launch, and a repeated launch succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_whose_answer_is_lost_after_its_workload_is_made_is_launched_again() {
    let (bus, cluster) = harness(ArchiveGrant {
        kind: ArchiveKind::Path,
        locks: false,
    });
    upload(&bus).await;
    launch(&bus, "first").await.unwrap();
    cluster.lose_create.store(true, Ordering::SeqCst);
    let lost = allow_archive(&bus).await.unwrap_err();
    assert!(lost.contains("timed out"), "{lost}");
    held_to_its_launch(&bus, &cluster, "the lost restart").await;

    launch(&bus, "again").await.unwrap();
    assert_eq!(cluster.of(INSTANCE).len(), 1);
    held_to_its_launch(&bus, &cluster, "the repeated launch").await;
}

/// A restart, allowing an archive: the instance removed and created again.
async fn allow_archive(bus: &Bus) -> Result<PluginArchive, String> {
    ask(
        bus,
        ALLOW_ARCHIVE,
        "meridian.v1.AllowArchiveRequest",
        AllowArchiveRequest {
            instance_id: INSTANCE.into(),
            most_bytes: 53_687_091_200,
            note: "keep its raw records".into(),
        },
    )
    .await
}

/// Condition (i), on restart: the create's answer is lost, and the remove
/// that follows is not answered either. The launch stays live, with the
/// failure said, so `stop` can be asked again once the launcher is reached.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_whose_answer_and_remove_are_both_lost_stays_live_to_be_stopped() {
    let (bus, cluster) = harness(ArchiveGrant {
        kind: ArchiveKind::Path,
        locks: false,
    });
    upload(&bus).await;
    launch(&bus, "first").await.unwrap();
    cluster
        .unreachable_after_create
        .store(true, Ordering::SeqCst);
    cluster.lose_create.store(true, Ordering::SeqCst);
    let lost = allow_archive(&bus).await.unwrap_err();
    assert!(lost.contains("stays live"), "{lost}");
    assert_eq!(live(&bus).await.len(), 1, "the launch stays live");
    held_to_its_launch(&bus, &cluster, "both answers lost on restart").await;

    cluster.unreachable.store(false, Ordering::SeqCst);
    stop(&bus).await.unwrap();
    assert!(cluster.of(INSTANCE).is_empty());
    held_to_its_launch(&bus, &cluster, "the stop").await;
}

/// The move to another version (`registry.rs`): its create's answer is lost
/// after its workload is made. Nothing runs without a live launch, and a
/// repeated launch of the new version succeeds, with one workload after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_whose_answer_is_lost_after_its_workload_is_made_is_launched_again() {
    let h = registry::harness();
    let cluster = stand_in(&h.bus);
    upload(&h.bus).await;
    launch(&h.bus, "first").await.unwrap();
    registry::pull(&h).await;
    // Installed first (v32 item 20), then the move.
    registry::install(&h, "1.4.0").await.unwrap();
    cluster.lose_create.store(true, Ordering::SeqCst);
    let lost = ask::<_, PluginLaunch>(
        &h.bus,
        UPDATE_PLUGIN,
        "meridian.v1.UpdatePluginRequest",
        UpdatePluginRequest {
            instance_id: INSTANCE.into(),
            listing: LISTING.into(),
            version: "1.4.0".into(),
            approved_roles: vec!["custody".into()],
            note: "Onto the listing.".into(),
            approved_egress_hosts: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    assert!(lost.contains("timed out"), "{lost}");
    held_to_its_launch(&h.bus, &cluster, "the lost move").await;

    registry::launch(&h, LISTING, "1.4.0", &["custody"])
        .await
        .unwrap();
    assert_eq!(cluster.of(INSTANCE).len(), 1);
    held_to_its_launch(&h.bus, &cluster, "the repeated launch").await;
}

/// Amendment 5: a launch whose instance the launcher does not clear is
/// recorded failed, and no create is asked; the instance is free again.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_whose_instance_is_not_cleared_is_failed_and_asks_no_create() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.unreachable.store(true, Ordering::SeqCst);
    let refused = launch(&bus, "first").await.unwrap_err();
    assert!(refused.contains("did not clear"), "{refused}");
    assert!(
        cluster.creates.lock().unwrap().is_empty(),
        "no create asked"
    );
    let launches = catalogue(&bus).await.launches;
    assert_eq!(launches.len(), 1, "{launches:?}");
    assert_eq!(launches[0].state, PluginLaunchState::Failed as i32);

    cluster.unreachable.store(false, Ordering::SeqCst);
    launch(&bus, "again").await.unwrap();
    held_to_its_launch(&bus, &cluster, "the launch after").await;
}

/// A stop asked while a launch clears its instance (review finding 1): the
/// stop finds nothing to remove and records the launch stopped, and the
/// launch's create, asked after, makes its workload. Nothing may run with no
/// live launch of it, so the launch removes what it made and says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_stopped_while_it_clears_its_instance_leaves_nothing_running() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.hold_remove.store(true, Ordering::SeqCst);
    let launching = {
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { launch(&bus, "first").await })
    };
    until(&cluster.remove_held).await;
    let stopped = stop(&bus).await.unwrap();
    assert_eq!(stopped.state, PluginLaunchState::Stopped as i32);
    cluster.remove_released.store(true, Ordering::SeqCst);

    let launched = launching.await.unwrap();
    held_to_its_launch(&bus, &cluster, "a launch stopped while it cleared").await;
    let refused = launched.unwrap_err();
    assert!(refused.contains("was ended"), "{refused}");
    assert!(cluster.of(INSTANCE).is_empty());
}

/// The remove after a lost create, answered late (review finding 2):
/// meanwhile the launch was stopped and launched again. The late answer
/// ends only the launch that asked it, already stopped, never the newer
/// one, which runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_remove_after_a_lost_create_ends_only_its_own_launch() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster
        .hold_remove_after_create
        .store(true, Ordering::SeqCst);
    cluster.lose_create.store(true, Ordering::SeqCst);
    let first = {
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { launch(&bus, "first").await })
    };
    // Its create's answer lost, the remove after it has removed, and holds
    // its answer.
    until(&cluster.remove_held).await;
    stop(&bus).await.unwrap();
    let again = launch(&bus, "again").await.unwrap();
    cluster.remove_released.store(true, Ordering::SeqCst);
    let lost = first.await.unwrap().unwrap_err();
    assert!(lost.contains("timed out"), "{lost}");

    let live = live(&bus).await;
    assert_eq!(
        live.iter().map(|l| l.launched_at_ns).collect::<Vec<_>>(),
        [again.launched_at_ns],
        "the newer launch stays live: {live:?}"
    );
    assert_eq!(cluster.of(INSTANCE).len(), 1);
    held_to_its_launch(&bus, &cluster, "the late remove").await;
}

/// Condition (iii): a launched workload left by 31 -- labelled, with no live
/// launch -- is cleared by the next launch of its instance, which then runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_workload_left_by_31_is_cleared_by_the_next_launch_of_its_instance() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.plant(INSTANCE, true);
    assert!(live(&bus).await.is_empty());

    launch(&bus, "after 31").await.unwrap();
    assert_eq!(cluster.of(INSTANCE).len(), 1);
    held_to_its_launch(&bus, &cluster, "the launch after 31").await;
}

/// Never adopt (decisions/031): a found workload writes no launch record.
/// The one launch recorded is the one asked, by its author with its note,
/// and the launcher was asked to make its workload anew.
#[tokio::test(flavor = "multi_thread")]
async fn a_found_workload_is_never_adopted_as_a_launch() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.plant(INSTANCE, true);
    assert!(catalogue(&bus).await.launches.is_empty());

    let launched = launch(&bus, "after 31").await.unwrap();
    let launches = catalogue(&bus).await.launches;
    assert_eq!(launches.len(), 1, "{launches:?}");
    assert_eq!(launched.launched_by, ADA);
    assert_eq!(launched.note, "after 31");
    assert_eq!(cluster.creates.lock().unwrap().len(), 1);
}

/// What the chart runs carries no launched label: a launch never removes it,
/// and is refused, as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_workload_the_chart_runs_is_never_removed_by_a_launch() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.plant(INSTANCE, false);
    let refused = launch(&bus, "over the chart's").await.unwrap_err();
    assert!(refused.contains("already exists"), "{refused}");
    assert_eq!(
        cluster.of(INSTANCE),
        [Workload {
            instance: INSTANCE.into(),
            launched: false
        }]
    );
    assert!(live(&bus).await.is_empty());
}

/// The late-create race: the launcher looks, finds no workload, and makes
/// it only after the conductor has stopped waiting and asked its remove --
/// which finds nothing to remove. Closed at the launcher, which this
/// stand-in does not model: its remove waits for a create holding its lock,
/// and a create makes nothing once its caller has gone (the launcher's
/// `race_tests`). What is left is the residue of the v32 condition (i)
/// (decisions-log 2026-12-06, "The late-create race: CONSENSUS as amended"),
/// covered by (ii) and (iii): a create that reached the launcher late, its
/// deadline counted from its receipt; an ask that failed early with no
/// answer; and a launcher lease that moved while a create ran. And where a
/// newer launch's create came ahead of the remove that follows a lost
/// create, that remove takes the newer workload, and the newer launch is
/// left live with no workload, which (ii) reports.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "the residue of v32 condition (i): left to v32's detection, (ii) and (iii)"]
async fn a_create_made_late_lands_after_the_remove_that_follows_its_lost_answer() {
    let (bus, cluster) = harness(ArchiveGrant::default());
    upload(&bus).await;
    cluster.late_create.store(true, Ordering::SeqCst);
    let lost = launch(&bus, "first").await.unwrap_err();
    assert!(lost.contains("timed out"), "{lost}");
    // The late create lands.
    tokio::time::sleep(PAST_THE_WAIT).await;
    held_to_its_launch(&bus, &cluster, "the late create").await;
}
