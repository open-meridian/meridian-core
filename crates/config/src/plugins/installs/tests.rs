//! A single install is a job (v32 item 20; reports/2026-11-29-cto-install-
//! as-job, F1a's six tests): answered at once, its row and began record
//! committed first, carried on after a restart, bounded, and a repeat start
//! answered with the job as it stands.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use meridian_bus::Envelope;
use meridian_domain::v1::{
    InstallPluginRequest, ListRegistryPluginsReply, ListRegistryPluginsRequest, PluginInstall,
    PluginInstallState,
};
use prost::Message;

use crate::install_jobs::{PluginInstallChange, PluginInstallChangeKind, PluginInstallJob};
use crate::plugins::registry::tests::{
    ask, catalogue, harness, harness_bounded, harness_with, pull, Harness, ADA, NOW_NS,
};
use crate::plugins::registry::INSTALL_PLUGIN;
use crate::plugins::REGISTRY_PLUGINS;
use crate::registries::tests::{Platform, LISTING};
use crate::store::Author;
use crate::MemoryStore;

const NOTE: &str = "SnapTrade for the brokerage accounts.";

/// The ask, answered within `within` or not at all.
async fn start(h: &Harness, within: Duration) -> Result<PluginInstall, String> {
    let request = InstallPluginRequest {
        listing: LISTING.into(),
        version: "1.4.0".into(),
        registry: "community".into(),
        note: NOTE.into(),
        pack: String::new(),
    };
    let (_, bytes) = h
        .bus
        .call_for(
            INSTALL_PLUGIN,
            "meridian.v1.InstallPluginRequest",
            request.encode_to_vec(),
            None,
            Some(within),
            ADA,
        )
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(PluginInstall::decode(&bytes[..]).unwrap())
}

/// The listing's installs, as its page reads them.
async fn installs(h: &Harness) -> Vec<PluginInstall> {
    let listed: ListRegistryPluginsReply = ask(
        h,
        REGISTRY_PLUGINS,
        "meridian.v1.ListRegistryPluginsRequest",
        ListRegistryPluginsRequest::default(),
    )
    .await
    .unwrap();
    listed
        .listings
        .into_iter()
        .find(|l| l.listing == LISTING)
        .map(|l| l.install_jobs)
        .unwrap_or_default()
}

async fn jobs(h: &Harness) -> Vec<PluginInstallJob> {
    let store = Arc::clone(&h.store);
    tokio::task::spawn_blocking(move || store.plugin_install_jobs())
        .await
        .unwrap()
        .unwrap()
}

async fn records(h: &Harness) -> Vec<PluginInstallChange> {
    let store = Arc::clone(&h.store);
    tokio::task::spawn_blocking(move || store.plugin_install_changes(LISTING))
        .await
        .unwrap()
        .unwrap()
}

/// Until no install is under way.
async fn ended(h: &Harness) {
    for _ in 0..250 {
        if !jobs(h).await.iter().any(PluginInstallJob::under_way) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the install's job never ended: {:?}", jobs(h).await);
}

fn kinds(records: &[PluginInstallChange]) -> Vec<PluginInstallChangeKind> {
    records.iter().map(|r| r.kind).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_install_is_answered_at_once_while_its_copy_runs_and_its_listing_shows_it() {
    let h = harness();
    pull(&h).await;
    h.platform.hold_copies();
    let answer = start(&h, Duration::from_secs(3))
        .await
        .expect("answered at once, not once the copy ends");
    assert_eq!(answer.state, PluginInstallState::Installing as i32);
    assert_eq!(
        (
            answer.listing.as_str(),
            answer.version.as_str(),
            answer.registry.as_str()
        ),
        (LISTING, "1.4.0", "community")
    );
    assert_eq!((answer.started_at_ns, answer.finished_at_ns), (NOW_NS, 0));
    // The row and its began record were committed before the answer.
    assert_eq!(jobs(&h).await.len(), 1);
    let began = records(&h).await;
    assert_eq!(kinds(&began), [PluginInstallChangeKind::Began]);
    assert_eq!(
        (began[0].by.by.as_str(), began[0].by.note.as_str()),
        (ADA, NOTE)
    );
    assert_eq!(installs(&h).await, [answer]);
    h.platform.release_copies();
    ended(&h).await;
    assert_eq!(catalogue(&h).await.versions.len(), 1);
    assert!(installs(&h).await.is_empty(), "installed: none under way");
    assert_eq!(kinds(&records(&h).await), [PluginInstallChangeKind::Began]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_fails_with_nobody_waiting_leaves_a_failure_record_its_listing_shows() {
    let h = harness();
    pull(&h).await;
    h.platform.hold_copies();
    *h.platform.copy_fails.lock().unwrap() = Some("the registry answered 503".into());
    let answer = start(&h, Duration::from_secs(3)).await.unwrap();
    assert_eq!(answer.state, PluginInstallState::Installing as i32);
    h.platform.release_copies();
    ended(&h).await;
    let held = records(&h).await;
    assert_eq!(
        kinds(&held),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed
        ]
    );
    assert!(held[1].reason.contains("503"), "{:?}", held[1].reason);
    assert_eq!(held[1].by.by, ADA);
    let shown = installs(&h).await;
    assert_eq!(shown.len(), 1, "the last failed one: {shown:?}");
    assert_eq!(shown[0].state, PluginInstallState::Failed as i32);
    assert!(shown[0].reason.contains("503"));
    assert_ne!(shown[0].finished_at_ns, 0);
    assert!(catalogue(&h).await.versions.is_empty());
    // A retry that installs clears it.
    *h.platform.copy_fails.lock().unwrap() = None;
    start(&h, Duration::from_secs(3)).await.unwrap();
    ended(&h).await;
    assert!(installs(&h).await.is_empty());
    assert_eq!(catalogue(&h).await.versions.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_asker_that_stops_waiting_reads_the_job_and_then_the_record() {
    // The sweep's C1: an asker that gave up was told nothing while a record
    // appeared later that no answer or job announced.
    let h = harness();
    pull(&h).await;
    h.platform.hold_copies();
    let answer = start(&h, Duration::from_millis(1500))
        .await
        .expect("answered within the asker's deadline");
    assert_eq!(answer.state, PluginInstallState::Installing as i32);
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(
        installs(&h).await[0].state,
        PluginInstallState::Installing as i32
    );
    h.platform.release_copies();
    ended(&h).await;
    let held = catalogue(&h).await;
    assert_eq!(held.versions.len(), 1);
    assert_eq!(held.versions[0].uploaded_by, ADA);
    assert_eq!(held.versions[0].uploaded_note, NOTE);
}

fn job_at(started_at_ns: i64) -> (PluginInstallJob, PluginInstallChange) {
    let by = Author {
        by: ADA.into(),
        note: NOTE.into(),
        ..Default::default()
    };
    (
        PluginInstallJob {
            listing: LISTING.into(),
            version: "1.4.0".into(),
            registry: "community".into(),
            pack: String::new(),
            envelope: Envelope {
                meta: Some(meridian_pb::v1::MessageMeta {
                    acting_for_subject: ADA.into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            note: NOTE.into(),
            started_at_ns,
            finished_at_ns: 0,
            reason: String::new(),
        },
        PluginInstallChange {
            kind: PluginInstallChangeKind::Began,
            listing: LISTING.into(),
            version: "1.4.0".into(),
            registry: "community".into(),
            pack: String::new(),
            by,
            reason: String::new(),
            at_ns: started_at_ns,
        },
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn an_install_a_restart_interrupted_is_carried_on_and_ends_in_one_record() {
    let before = harness();
    pull(&before).await;
    let (job, began) = job_at(NOW_NS);
    assert!(
        tokio::task::block_in_place(|| before.store.begin_plugin_install(&job, &began)).unwrap()
    );

    let after = harness_with(Arc::clone(&before.platform), Arc::clone(&before.store));
    ended(&after).await;
    let held = catalogue(&after).await;
    assert_eq!(held.versions.len(), 1, "installed once");
    assert_eq!(
        (
            held.versions[0].uploaded_by.as_str(),
            held.versions[0].uploaded_note.as_str()
        ),
        (ADA, NOTE)
    );
    assert_eq!(
        kinds(&records(&after).await),
        [PluginInstallChangeKind::Began]
    );
    assert!(installs(&after).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_held_past_the_bound_is_cancelled_and_the_install_ends_failed() {
    let h = harness_bounded(
        Platform::new(),
        Arc::new(MemoryStore::new()),
        Duration::from_millis(400),
    );
    pull(&h).await;
    h.platform.hold_copies();
    let answer = start(&h, Duration::from_secs(3)).await.unwrap();
    assert_eq!(answer.state, PluginInstallState::Installing as i32);
    ended(&h).await;
    assert_eq!(
        h.platform.copies_cancelled.load(Ordering::SeqCst),
        1,
        "the copy in flight was cancelled"
    );
    let held = records(&h).await;
    assert_eq!(
        kinds(&held),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed
        ]
    );
    assert!(
        held[1]
            .reason
            .starts_with("the install passed its time limit of ")
            && held[1]
                .reason
                .ends_with("; the copy in flight was cancelled"),
        "{:?}",
        held[1].reason
    );
    assert_eq!(
        installs(&h).await[0].state,
        PluginInstallState::Failed as i32
    );
    assert!(catalogue(&h).await.versions.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_found_past_its_bound_at_a_restart_ends_failed_and_is_not_carried_on() {
    let before = harness();
    pull(&before).await;
    let (job, began) = job_at(NOW_NS - 301 * 1_000_000_000);
    assert!(
        tokio::task::block_in_place(|| before.store.begin_plugin_install(&job, &began)).unwrap()
    );
    let after = harness_with(Arc::clone(&before.platform), Arc::clone(&before.store));
    ended(&after).await;
    assert_eq!(after.platform.copies_asked(), 0, "no copy started");
    let held = records(&after).await;
    assert_eq!(
        kinds(&held),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed
        ]
    );
    assert!(
        held[1]
            .reason
            .ends_with("s before the conductor restarted; it was not carried on"),
        "{:?}",
        held[1].reason
    );
    assert!(catalogue(&after).await.versions.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_start_answers_the_job_as_it_stands_and_once_installed_the_install() {
    let h = harness();
    pull(&h).await;
    h.platform.hold_copies();
    let first = start(&h, Duration::from_secs(3)).await.unwrap();
    let again = start(&h, Duration::from_secs(3))
        .await
        .expect("a repeat start is answered, not refused");
    assert_eq!(again, first, "the job as it stands");
    // The copy starts on the job's own thread, after the answer.
    for _ in 0..100 {
        if h.platform.copies_asked() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(h.platform.copies_asked(), 1, "one copy");
    assert_eq!(kinds(&records(&h).await), [PluginInstallChangeKind::Began]);
    h.platform.release_copies();
    ended(&h).await;
    let done = start(&h, Duration::from_secs(3))
        .await
        .expect("already recorded is an answer, never a refusal");
    assert_eq!(done.state, PluginInstallState::Installed as i32);
    assert_eq!(h.platform.copies_asked(), 1, "nothing copied again");
    assert_eq!(kinds(&records(&h).await), [PluginInstallChangeKind::Began]);
    assert_eq!(catalogue(&h).await.versions.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_install_whose_job_cannot_be_kept_is_refused_and_starts_nothing() {
    let store = Arc::new(MemoryStore::new());
    let h = harness_with(Platform::new(), Arc::clone(&store) as Arc<dyn crate::Store>);
    pull(&h).await;
    store.install_jobs.refusing.store(true, Ordering::SeqCst);
    let refused = start(&h, Duration::from_secs(3)).await.unwrap_err();
    assert!(refused.contains("refuses this write"), "{refused}");
    assert_eq!(h.platform.copies_asked(), 0, "nothing started");
    store.install_jobs.refusing.store(false, Ordering::SeqCst);
    assert!(installs(&h).await.is_empty());
}

/// A row under way that no job here carries yet (written by the conductor
/// before a restart, its resume not yet reached), begun straight in the
/// store after this conductor started.
fn begun_in_the_store(h: &Harness, job: &PluginInstallJob, began: &PluginInstallChange) {
    assert!(tokio::task::block_in_place(|| h.store.begin_plugin_install(job, began)).unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_that_finds_a_row_under_way_answers_the_stored_row_and_copies_nothing() {
    // review-d4-pr1 F2: begin's "under way" was ignored, and a second copy
    // ran with no row, no began record and a bound begun again.
    let h = harness();
    pull(&h).await;
    let (job, began) = job_at(NOW_NS - 10 * 1_000_000_000);
    begun_in_the_store(&h, &job, &began);
    let answer = start(&h, Duration::from_secs(3)).await.unwrap();
    assert_eq!(answer.state, PluginInstallState::Installing as i32);
    assert_eq!(
        answer.started_at_ns, job.started_at_ns,
        "the stored row as it stands"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.platform.copies_asked(), 0, "no second copy");
    assert_eq!(kinds(&records(&h).await), [PluginInstallChangeKind::Began]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_carries_on_every_job_at_once_each_ending_in_one_record() {
    // review-d4-pr1 F3: resume ran its jobs one after another, so a later
    // job waited on an earlier copy, read as installing with nothing
    // running, and could pass its bound "before the conductor restarted".
    const OTHER: &str = "open-meridian/absent";
    let before = harness();
    pull(&before).await;
    let (held, held_began) = job_at(NOW_NS - 2_000_000_000);
    begun_in_the_store(&before, &held, &held_began);
    let (mut other, mut other_began) = job_at(NOW_NS - 1_000_000_000);
    other.listing = OTHER.into();
    other.version = "0.1.0".into();
    other_began.listing = OTHER.into();
    other_began.version = "0.1.0".into();
    begun_in_the_store(&before, &other, &other_began);
    before.platform.hold_copies();

    let after = harness_with(Arc::clone(&before.platform), Arc::clone(&before.store));
    let store = Arc::clone(&after.store);
    let mut others = Vec::new();
    for _ in 0..150 {
        let store = Arc::clone(&store);
        others = tokio::task::spawn_blocking(move || store.plugin_install_changes(OTHER))
            .await
            .unwrap()
            .unwrap();
        if others.len() > 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        kinds(&others),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed
        ],
        "the second job ran while the first's copy was held"
    );
    assert!(
        !others[1].reason.contains("time limit"),
        "{:?}",
        others[1].reason
    );
    after.platform.release_copies();
    ended(&after).await;
    assert_eq!(after.platform.copies_asked(), 1, "one copy");
    assert_eq!(
        kinds(&records(&after).await),
        [PluginInstallChangeKind::Began]
    );
    assert_eq!(catalogue(&after).await.versions.len(), 1);
}

/// The listing's installs once `ready` holds of them, or as they last read.
async fn installs_until(
    h: &Harness,
    ready: impl Fn(&[PluginInstall]) -> bool,
) -> Vec<PluginInstall> {
    let mut shown = installs(h).await;
    for _ in 0..100 {
        if ready(&shown) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        shown = installs(h).await;
    }
    shown
}

#[tokio::test(flavor = "multi_thread")]
async fn an_install_whose_end_is_not_written_reads_as_it_ended_and_is_written_once_it_can_be() {
    // review-d4-pr1 F5: a failed end write left the row under way, shown
    // installing with no job, until a restart.
    let store = Arc::new(MemoryStore::new());
    let h = harness_with(Platform::new(), Arc::clone(&store) as Arc<dyn crate::Store>);
    pull(&h).await;
    h.platform.hold_copies();
    *h.platform.copy_fails.lock().unwrap() = Some("the registry answered 503".into());
    start(&h, Duration::from_secs(3)).await.unwrap();
    store.install_jobs.refusing.store(true, Ordering::SeqCst);
    h.platform.release_copies();
    let shown = installs_until(&h, |shown| {
        shown
            .first()
            .is_some_and(|s| s.state == PluginInstallState::Failed as i32)
    })
    .await;
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert_eq!(
        shown[0].state,
        PluginInstallState::Failed as i32,
        "read as it ended, not installing"
    );
    assert!(shown[0].reason.contains("503"), "{:?}", shown[0].reason);
    store.install_jobs.refusing.store(false, Ordering::SeqCst);
    installs(&h).await;
    assert_eq!(
        kinds(&records(&h).await),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed
        ],
        "written once it could be"
    );
    assert!(!jobs(&h).await[0].under_way());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_under_way_past_its_bound_with_no_job_reads_failed_and_a_start_begins_again() {
    // review-d4-pr1 F5: an under-way row past its bound that no job here
    // carries is failed, never "installing".
    let h = harness();
    pull(&h).await;
    let (job, began) = job_at(NOW_NS - 301 * 1_000_000_000);
    begun_in_the_store(&h, &job, &began);
    let shown = installs(&h).await;
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].state, PluginInstallState::Failed as i32);
    assert!(
        shown[0].reason.contains("time limit"),
        "{:?}",
        shown[0].reason
    );
    h.platform.hold_copies();
    let answer = start(&h, Duration::from_secs(3)).await.unwrap();
    assert_eq!(answer.state, PluginInstallState::Installing as i32);
    assert_eq!(answer.started_at_ns, NOW_NS, "a job of its own");
    assert_eq!(
        kinds(&records(&h).await),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed,
            PluginInstallChangeKind::Began
        ],
        "the stale one ended failed, then the new one began"
    );
    h.platform.release_copies();
    ended(&h).await;
    assert_eq!(catalogue(&h).await.versions.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resolve_that_stalls_ends_at_the_install_s_bound() {
    // review-d4-pr1 F7: the resolve was not held to the bound, so a job
    // could end its bound and a platform's retries later.
    let h = harness_bounded(
        Platform::new(),
        Arc::new(MemoryStore::new()),
        Duration::from_millis(400),
    );
    pull(&h).await;
    h.platform.resolve_stalls.store(true, Ordering::SeqCst);
    let asked = std::time::Instant::now();
    start(&h, Duration::from_secs(3)).await.unwrap();
    ended(&h).await;
    assert!(
        asked.elapsed() < Duration::from_secs(2),
        "ended at its bound, not after {:?}",
        asked.elapsed()
    );
    let held = records(&h).await;
    assert_eq!(
        kinds(&held),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Failed
        ]
    );
    assert!(
        held[1]
            .reason
            .ends_with("; the copy in flight was cancelled"),
        "{:?}",
        held[1].reason
    );
    assert_eq!(h.platform.copies_asked(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retired_version_asked_again_is_refused_before_any_copy() {
    // review-d4-pr1 F9: "already recorded" was narrowed to versions not
    // retired, so a retired one began a job, copied, and ended failed.
    let h = harness();
    pull(&h).await;
    crate::plugins::registry::tests::install(&h, "1.4.0")
        .await
        .unwrap();
    let _: meridian_domain::v1::PluginVersion = ask(
        &h,
        crate::plugins::RETIRE_PLUGIN_VERSION,
        "meridian.v1.RetirePluginVersionRequest",
        meridian_domain::v1::RetirePluginVersionRequest {
            name: LISTING.into(),
            version: "1.4.0".into(),
            note: "No longer used.".into(),
        },
    )
    .await
    .unwrap();
    let refused = start(&h, Duration::from_secs(3)).await.unwrap_err();
    assert!(refused.contains("retired"), "{refused}");
    assert_eq!(
        meridian_bus::read_refusal_status(&refused[refused.find("[refusal-status").unwrap_or(0)..])
            .map(|(status, fields, _)| (status, fields)),
        Some((
            meridian_bus::RefusalStatus::FailedPrecondition,
            vec!["version".to_string()]
        )),
        "{refused}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.platform.copies_asked(), 1, "nothing copied again");
    assert_eq!(kinds(&records(&h).await), [PluginInstallChangeKind::Began]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_another_start_installed_meanwhile_ends_in_a_record_of_its_own() {
    // review-d4-pr1 F10: a job whose version another start recorded was
    // cleared with no outcome record of its own beside its began record.
    let before = harness();
    pull(&before).await;
    crate::plugins::registry::tests::install(&before, "1.4.0")
        .await
        .unwrap();
    let (job, began) = job_at(NOW_NS);
    begun_in_the_store(&before, &job, &began);
    let after = harness_with(Arc::clone(&before.platform), Arc::clone(&before.store));
    ended(&after).await;
    let held = records(&after).await;
    assert_eq!(
        kinds(&held),
        [
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::Began,
            PluginInstallChangeKind::FoundInstalled
        ],
        "{held:?}"
    );
    assert_eq!(held[2].by.by, ADA, "the job's own asker");
    assert!(
        held[2].reason.contains(ADA),
        "names who recorded it: {:?}",
        held[2].reason
    );
    assert_eq!(after.platform.copies_asked(), 1, "nothing copied again");
}
