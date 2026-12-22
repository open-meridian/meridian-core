//! W8 on the memory store, with a stand-in launcher that answers as told and
//! keeps what it was asked.

use std::sync::{Arc, Mutex};

use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::v1::{
    CreatePluginReply, CreatePluginRequest, LaunchPluginRequest, PluginCatalogue, PluginLaunch,
    PluginLaunchState, PluginMetadata, PluginVersion, ReadPluginCatalogueRequest,
    RecordPluginUploadRequest, RemovePluginReply, RemovePluginRequest, StopPluginRequest,
};
use prost::Message;

use super::*;
use crate::service::Clock;
use crate::MemoryStore;

const ADA: &str = "local|ada";
const DIGEST: &str = "sha256:3f1c0e7a9b2d4c6e8f0a1b3c5d7e9f1a2b4c6d8e0f1a3b5c7d9e1f2a4b6c8d0e";

struct At(i64);
impl Clock for At {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

#[derive(Default)]
struct Launcher {
    created: Mutex<Vec<CreatePluginRequest>>,
    removed: Mutex<Vec<String>>,
    refuse: Mutex<Option<String>>,
}

fn harness() -> (Arc<Bus>, Arc<Launcher>) {
    harness_with(ArchiveGrant::default())
}

fn harness_with(archive: ArchiveGrant) -> (Arc<Bus>, Arc<Launcher>) {
    harness_as("conductor-1", archive)
}

/// The plugins' service on a conductor named `conductor`, as the chart
/// names it `<release>-conductor`.
fn harness_as(conductor: &str, archive: ArchiveGrant) -> (Arc<Bus>, Arc<Launcher>) {
    harness_on(conductor, archive, None)
}

/// The plugins' service on a deployment that says whether it renders the
/// lease right an instance of several pods runs under.
fn harness_leased(lease_right: Option<bool>) -> (Arc<Bus>, Arc<Launcher>) {
    harness_on("conductor-1", ArchiveGrant::default(), lease_right)
}

fn harness_on(
    conductor: &str,
    archive: ArchiveGrant,
    lease_right: Option<bool>,
) -> (Arc<Bus>, Arc<Launcher>) {
    harness_several(
        conductor,
        archive,
        crate::plugins::Several::leased(lease_right),
    )
}

/// The plugins' service on a deployment that says what an instance of
/// several pods may run under (step 3d, item 30).
fn harness_several(
    conductor: &str,
    archive: ArchiveGrant,
    several: crate::plugins::Several,
) -> (Arc<Bus>, Arc<Launcher>) {
    let bus = Arc::new(Bus::single(
        conductor,
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    crate::plugins::serve_plugins_on(
        Arc::clone(&bus),
        Arc::new(MemoryStore::new()),
        Arc::new(At(1_790_380_800_000_000_000)),
        "localhost:5000".into(),
        archive,
        None,
        None,
        several,
    );
    let launcher = Arc::new(Launcher::default());
    let creating = Arc::clone(&launcher);
    bus.serve(CREATE_PLUGIN, move |envelope| {
        if let Some(refusal) = creating.refuse.lock().unwrap().clone() {
            return Err(refusal);
        }
        let request = CreatePluginRequest::decode(&envelope.payload[..]).unwrap();
        let workload = format!("plugin-{}", request.instance_id);
        creating.created.lock().unwrap().push(request);
        Ok((
            "meridian.v1.CreatePluginReply".into(),
            CreatePluginReply {
                workload,
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let removing = Arc::clone(&launcher);
    bus.serve(REMOVE_PLUGIN, move |envelope| {
        let request = RemovePluginRequest::decode(&envelope.payload[..]).unwrap();
        removing.removed.lock().unwrap().push(request.instance_id);
        Ok((
            "meridian.v1.RemovePluginReply".into(),
            RemovePluginReply { removed: true }.encode_to_vec(),
        ))
    });
    (bus, launcher)
}

async fn ask<Q: Message, A: Message + Default>(
    bus: &Bus,
    topic: &str,
    kind: &str,
    request: Q,
) -> Result<A, String> {
    let (_, bytes) = bus
        .call_for(topic, kind, request.encode_to_vec(), None, None, ADA)
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(A::decode(&bytes[..]).unwrap())
}

fn snaptrade(version: &str) -> RecordPluginUploadRequest {
    RecordPluginUploadRequest {
        metadata: Some(PluginMetadata {
            name: "snaptrade".into(),
            version: version.into(),
            roles: vec!["custody".into()],
            interface: true,
            sdk_version: "0.2.0".into(),
            declaration: None,
        }),
        image_digest: DIGEST.into(),
        documentation: Vec::new(),
        ..Default::default()
    }
}

/// A version of `roles` whose vendor allows two pods of one instance.
fn shardable(version: &str, roles: &[&str]) -> RecordPluginUploadRequest {
    let mut upload = snaptrade(version);
    let metadata = upload.metadata.as_mut().unwrap();
    metadata.roles = roles.iter().map(|role| role.to_string()).collect();
    metadata.declaration = Some(meridian_pb::v1::PluginDeclaration {
        most_shards: 2,
        ..Default::default()
    });
    upload
}

async fn upload(bus: &Bus, request: RecordPluginUploadRequest) -> Result<PluginVersion, String> {
    ask(
        bus,
        RECORD_PLUGIN_UPLOAD,
        "meridian.v1.RecordPluginUploadRequest",
        request,
    )
    .await
}

fn launching(instance: &str, roles: &[&str]) -> LaunchPluginRequest {
    LaunchPluginRequest {
        name: "snaptrade".into(),
        version: "0.1.0".into(),
        instance_id: instance.into(),
        approved_roles: roles.iter().map(|r| r.to_string()).collect(),
        ..Default::default()
    }
}

async fn launch(bus: &Bus, request: LaunchPluginRequest) -> Result<PluginLaunch, String> {
    ask(
        bus,
        LAUNCH_PLUGIN,
        "meridian.v1.LaunchPluginRequest",
        request,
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

#[tokio::test(flavor = "multi_thread")]
async fn a_version_is_recorded_once_with_who_uploaded_it() {
    let (bus, _) = harness();
    let recorded = upload(&bus, snaptrade("0.1.0")).await.unwrap();
    assert_eq!(recorded.uploaded_by, ADA);
    assert_eq!(recorded.image_digest, DIGEST);
    let again = upload(&bus, snaptrade("0.1.0")).await.unwrap_err();
    assert!(again.contains("already recorded"), "{again}");
    assert_eq!(catalogue(&bus).await.versions.len(), 1, "the first stands");
}

/// One way to spoil an upload.
type Breaking = Box<dyn Fn(&mut RecordPluginUploadRequest)>;

#[tokio::test(flavor = "multi_thread")]
async fn a_bundle_is_refused_where_the_chart_carries_no_platform_key() {
    let (bus, _) = harness();
    let mut bundle = snaptrade("1.4.0");
    bundle.listing = "open-meridian/snaptrade".into();
    bundle.source_registry = "community".into();
    let refused = upload(&bus, bundle).await.unwrap_err();
    assert!(refused.contains("carries none"), "{refused}");
    assert!(catalogue(&bus).await.versions.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_is_held_to_the_vocabulary_whatever_the_cli_checked() {
    let (bus, _) = harness();
    let cases: Vec<(&str, Breaking)> = vec![
        (
            "not a role",
            Box::new(|r| r.metadata.as_mut().unwrap().roles = vec!["trader".into()]),
        ),
        (
            "own components",
            Box::new(|r| r.metadata.as_mut().unwrap().roles = vec!["dashboard".into()]),
        ),
        (
            "declared twice",
            Box::new(|r| {
                r.metadata.as_mut().unwrap().roles = vec!["custody".into(), "custody".into()]
            }),
        ),
        (
            "not a plugin's name",
            Box::new(|r| r.metadata.as_mut().unwrap().name = "Snap_Trade".into()),
        ),
        (
            "not a plugin's name",
            Box::new(|r| r.metadata.as_mut().unwrap().name = "snap--trade".into()),
        ),
        (
            "not a version",
            Box::new(|r| r.metadata.as_mut().unwrap().version = "1.0 beta".into()),
        ),
        (
            "not an image digest",
            Box::new(|r| r.image_digest = "latest".into()),
        ),
        (
            "no SDK version",
            Box::new(|r| r.metadata.as_mut().unwrap().sdk_version = String::new()),
        ),
    ];
    for (says, breaking) in cases {
        let mut request = snaptrade("0.1.0");
        breaking(&mut request);
        let refused = upload(&bus, request).await.unwrap_err();
        assert!(refused.contains(says), "{says}: {refused}");
    }
    assert!(catalogue(&bus).await.versions.is_empty());
    // A plugin naming no role is launched with no topics, not refused.
    let mut reference = snaptrade("0.1.0");
    reference.metadata.as_mut().unwrap().roles.clear();
    upload(&bus, reference).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_runs_what_was_approved_by_digest_from_the_deployments_registry() {
    let (bus, launcher) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    let launched = launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    assert_eq!(launched.state, PluginLaunchState::Launched as i32);
    assert_eq!(launched.launched_by, ADA);
    let created = launcher.created.lock().unwrap();
    assert_eq!(
        created[0].image,
        format!("localhost:5000/plugins/snaptrade@{DIGEST}")
    );
    assert_eq!(created[0].roles, vec!["custody"]);
    assert!(created[0].interface);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_approval_of_anything_but_the_declaration_is_refused_before_the_launcher_hears() {
    let (bus, launcher) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    for (roles, says) in [
        (
            vec!["custody", "reporting"],
            "names roles custody, reporting",
        ),
        (vec![], "names roles none"),
    ] {
        let refused = launch(&bus, launching("snaptrade-1", &roles))
            .await
            .unwrap_err();
        assert!(
            refused.contains(says) && refused.contains("declares"),
            "{refused}"
        );
    }
    let unknown = launch(
        &bus,
        LaunchPluginRequest {
            version: "9.9.9".into(),
            ..launching("snaptrade-1", &["custody"])
        },
    )
    .await
    .unwrap_err();
    assert!(unknown.contains("not in the catalogue"), "{unknown}");
    assert!(launcher.created.lock().unwrap().is_empty());
    // Order aside: an approval is a set.
    let mut two_roles = snaptrade("0.1.1");
    two_roles.metadata.as_mut().unwrap().roles = vec!["custody".into(), "reporting".into()];
    upload(&bus, two_roles).await.unwrap();
    launch(
        &bus,
        LaunchPluginRequest {
            version: "0.1.1".into(),
            ..launching("snaptrade-1", &["reporting", "custody"])
        },
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_instance_runs_once_and_is_free_again_when_stopped() {
    let (bus, launcher) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    let twice = launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap_err();
    assert!(twice.contains("already launched"), "{twice}");
    // Another instance of the same version is its own.
    launch(&bus, launching("snaptrade-2", &["custody"]))
        .await
        .unwrap();
    let stopped: PluginLaunch = ask(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "snaptrade-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(stopped.state, PluginLaunchState::Stopped as i32);
    assert_eq!(stopped.stopped_by, ADA);
    let removed = launcher.removed.lock().unwrap().join(" ");
    assert_eq!(removed, "snaptrade-1 snaptrade-2 snaptrade-1");
    let again: Result<PluginLaunch, _> = ask(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "snaptrade-1".into(),
            ..Default::default()
        },
    )
    .await;
    assert!(again
        .unwrap_err()
        .contains("no launch of snaptrade-1 is live"));

    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    let catalogue = catalogue(&bus).await;
    assert_eq!(
        catalogue.launches.len(),
        3,
        "each launch is kept, stopped or not"
    );
    assert_eq!(catalogue.versions.len(), 1, "and the version stays");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_the_launcher_refuses_is_recorded_as_failed_and_frees_the_instance() {
    let (bus, launcher) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    *launcher.refuse.lock().unwrap() = Some("a workload for snaptrade-1 already exists".into());
    let refused = launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap_err();
    assert!(refused.contains("already exists"), "{refused}");
    let recorded = &catalogue(&bus).await.launches[0];
    assert_eq!(recorded.state, PluginLaunchState::Failed as i32);
    assert!(recorded.failure.contains("already exists"));

    *launcher.refuse.lock().unwrap() = None;
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
}

#[test]
fn a_name_is_a_host_label_a_letter_first() {
    for good in ["snaptrade", "snap-trade-2", "a"] {
        assert!(is_name(good), "{good}");
    }
    for bad in [
        "",
        "2fast",
        "-x",
        "x-",
        "a--b",
        "A",
        "a_b",
        "a.b",
        &"a".repeat(64),
    ] {
        assert!(!is_name(bad), "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_launch_is_recorded_as_live_and_asked_of_the_launcher_as_live() {
    let (bus, launcher) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    let mut request = launching("snaptrade-1", &["custody"]);
    request.live = true;
    let launched = launch(&bus, request).await.unwrap();
    assert!(launched.live);
    assert!(launcher.created.lock().unwrap()[0].live);
    let held = catalogue(&bus).await;
    assert!(held
        .launches
        .iter()
        .any(|l| l.instance_id == "snaptrade-1" && l.live));

    // And an ordinary launch is not.
    upload(&bus, snaptrade("0.2.0")).await.unwrap();
    let mut request = launching("snaptrade-2", &["custody"]);
    request.version = "0.2.0".into();
    assert!(!launch(&bus, request).await.unwrap().live);
    assert!(!launcher.created.lock().unwrap()[1].live);
}

/// W8.7, contract v16: a deployment admin allows a launched edge instance an
/// archive; it is recorded, and the instance restarted through CreatePlugin
/// carrying it; withdrawn, restarted without it; a later launch carries what
/// stands. Refused with no archive installed, and for an instance at no edge
/// role.
#[tokio::test(flavor = "multi_thread")]
async fn allowing_an_archive_restarts_the_instance_carrying_it() {
    use meridian_domain::v1::{AllowArchiveRequest, PluginArchive, WithdrawArchiveRequest};
    let local = ArchiveGrant {
        kind: ArchiveKind::Path,
        locks: false,
    };
    let (bus, launcher) = harness_with(local);
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    assert_eq!(launcher.created.lock().unwrap()[0].archive, None);

    let allowed: PluginArchive = ask(
        &bus,
        ALLOW_ARCHIVE,
        "meridian.v1.AllowArchiveRequest",
        AllowArchiveRequest {
            instance_id: "snaptrade-1".into(),
            most_bytes: 53_687_091_200,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(allowed.allowed);
    assert_eq!(allowed.updated_by, ADA);
    assert_eq!(*launcher.removed.lock().unwrap(), ["snaptrade-1"; 2]);
    let made = launcher.created.lock().unwrap()[1].clone();
    assert_eq!(made.archive, Some(allowed.clone()));
    assert_eq!(made.instance_id, "snaptrade-1");

    let withdrawn: PluginArchive = ask(
        &bus,
        WITHDRAW_ARCHIVE,
        "meridian.v1.WithdrawArchiveRequest",
        WithdrawArchiveRequest {
            instance_id: "snaptrade-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!withdrawn.allowed);
    assert_eq!(
        withdrawn.most_bytes, 53_687_091_200,
        "its bound is kept with it"
    );
    let again = launcher.created.lock().unwrap()[2].clone();
    assert!(again
        .archive
        .as_ref()
        .is_none_or(|archive| !archive.allowed));

    // Withdrawn again: answered as it stands, nothing recorded or restarted.
    let _: PluginArchive = ask(
        &bus,
        WITHDRAW_ARCHIVE,
        "meridian.v1.WithdrawArchiveRequest",
        WithdrawArchiveRequest {
            instance_id: "snaptrade-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(launcher.created.lock().unwrap().len(), 3);

    // An instance nobody launched or heard from is refused.
    let unknown = ask::<_, PluginArchive>(
        &bus,
        ALLOW_ARCHIVE,
        "meridian.v1.AllowArchiveRequest",
        AllowArchiveRequest {
            instance_id: "nobody-1".into(),
            most_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(unknown.contains("no plugin this deployment"), "{unknown}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_archive_is_refused_with_none_installed_and_at_no_edge_role() {
    use meridian_domain::v1::{AllowArchiveRequest, PluginArchive};
    let (bus, _) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    let none = ask::<_, PluginArchive>(
        &bus,
        ALLOW_ARCHIVE,
        "meridian.v1.AllowArchiveRequest",
        AllowArchiveRequest {
            instance_id: "snaptrade-1".into(),
            most_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(none.contains("installed with no archive"), "{none}");

    let (bus, _) = harness_with(ArchiveGrant {
        kind: ArchiveKind::Path,
        locks: false,
    });
    let mut inner = snaptrade("0.1.0");
    inner.metadata.as_mut().unwrap().roles = vec!["operations".into()];
    upload(&bus, inner).await.unwrap();
    launch(&bus, launching("ops-1", &["operations"]))
        .await
        .unwrap();
    let refused = ask::<_, PluginArchive>(
        &bus,
        ALLOW_ARCHIVE,
        "meridian.v1.AllowArchiveRequest",
        AllowArchiveRequest {
            instance_id: "ops-1".into(),
            most_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        refused.contains("holds operations, no edge role"),
        "{refused}"
    );
}

/// One request, stamped as the dashboard sends it for a person through a
/// delegation and its client (W4.9): the terminal's and core's tools'.
async fn ask_through<Q: Message, A: Message + Default>(
    bus: &Bus,
    topic: &str,
    kind: &str,
    request: Q,
) -> Result<A, String> {
    let stamp = meridian_bus::Stamp {
        prepared_call_id: Default::default(),
        acting_for_subject: ADA.into(),
        acting_through_delegation: "DLG-1".into(),
        acting_through_client: "meridian on ada-laptop".into(),
        account_scope: None,
        ..meridian_bus::Stamp::default()
    };
    let (_, bytes) = bus
        .call_stamped(topic, kind, request.encode_to_vec(), None, None, &stamp)
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(A::decode(&bytes[..]).unwrap())
}

#[tokio::test]
async fn a_launch_and_a_stop_through_a_delegation_record_it_and_the_client() {
    let (bus, _) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    let launched: PluginLaunch = ask_through(
        &bus,
        LAUNCH_PLUGIN,
        "meridian.v1.LaunchPluginRequest",
        LaunchPluginRequest {
            note: "Bringing SnapTrade in for the Growth accounts.".into(),
            ..launching("snaptrade-1", &["custody"])
        },
    )
    .await
    .unwrap();
    assert_eq!(launched.launched_by, ADA);
    assert_eq!(launched.acting_through_delegation, "DLG-1");
    assert_eq!(launched.client_name, "meridian on ada-laptop");
    assert_eq!(
        launched.note,
        "Bringing SnapTrade in for the Growth accounts."
    );
    let stopped: PluginLaunch = ask_through(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "snaptrade-1".into(),
            note: "Retired.".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(stopped.stopped_by, ADA);
    assert_eq!(stopped.stopped_through_delegation, "DLG-1");
    assert_eq!(stopped.stopped_client_name, "meridian on ada-laptop");
    // Each note is read back with the launch, the stop's beside the launch's
    // (contract v17).
    assert_eq!(
        stopped.note,
        "Bringing SnapTrade in for the Growth accounts."
    );
    assert_eq!(stopped.stopped_note, "Retired.");
    assert_eq!(catalogue(&bus).await.launches[0], stopped);
    // A browser's call names neither.
    launch(&bus, launching("snaptrade-2", &["custody"]))
        .await
        .map(|launched| {
            assert!(
                launched.acting_through_delegation.is_empty() && launched.client_name.is_empty()
            )
        })
        .unwrap();
}

#[tokio::test]
async fn an_archive_allowed_through_a_delegation_records_it_and_the_client() {
    use meridian_domain::v1::{AllowArchiveRequest, PluginArchive, WithdrawArchiveRequest};
    let (bus, _) = harness_with(ArchiveGrant {
        kind: ArchiveKind::Path,
        locks: false,
    });
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    let allowed: PluginArchive = ask_through(
        &bus,
        ALLOW_ARCHIVE,
        "meridian.v1.AllowArchiveRequest",
        AllowArchiveRequest {
            instance_id: "snaptrade-1".into(),
            most_bytes: 0,
            note: "Keep seven years.".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(allowed.acting_through_delegation, "DLG-1");
    assert_eq!(allowed.client_name, "meridian on ada-laptop");
    let withdrawn: PluginArchive = ask_through(
        &bus,
        WITHDRAW_ARCHIVE,
        "meridian.v1.WithdrawArchiveRequest",
        WithdrawArchiveRequest {
            instance_id: "snaptrade-1".into(),
            note: "Not needed.".into(),
        },
    )
    .await
    .unwrap();
    assert!(!withdrawn.allowed);
    assert_eq!(withdrawn.client_name, "meridian on ada-laptop");
}

/// Step 3d (decided under the approvals agreement, 2026-11-13): a core
/// component's instance as this deployment's chart names it,
/// `<release>-<component>`, is no plugin's -- its sidecar would stamp the
/// book's or the analytics component's instance as the publisher, which the
/// conductor's and the lake's checks trust. Refused INVALID_ARGUMENT naming
/// the instance; `*-<component>` stays a plugin's to take.
#[tokio::test(flavor = "multi_thread")]
async fn a_core_components_chart_name_is_reserved_in_its_own_release() {
    assert_eq!(
        super::release_of("meridian-runtime-conductor"),
        Some("meridian-runtime")
    );
    assert_eq!(super::release_of("conductor-1"), None);
    assert_eq!(super::release_of("-conductor"), None);
    let (bus, _launcher) = harness_as("meridian-runtime-conductor", ArchiveGrant::default());
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    for name in [
        "meridian-runtime-bor",
        "meridian-runtime-analytics",
        "meridian-runtime-lake",
        "meridian-runtime-conductor",
    ] {
        let refused = launch(&bus, launching(name, &["custody"]))
            .await
            .unwrap_err();
        assert!(refused.contains("core's own names"), "{name}: {refused}");
        assert!(refused.contains("invalid-argument"), "{name}: {refused}");
        assert!(refused.contains("instance_id"), "{name}: {refused}");
    }
    // Exactly the release's: another release's chart name, and a plugin
    // named for what it does, launch.
    for name in ["sample-analytics", "other-runtime-bor"] {
        launch(&bus, launching(name, &["custody"]))
            .await
            .unwrap_or_else(|refused| panic!("{name}: {refused}"));
    }
    assert!(!super::is_reserved(
        Contract::embedded(),
        Some("meridian-runtime"),
        "meridian-runtime-bors"
    ));
    assert!(super::is_reserved(
        Contract::embedded(),
        Some("meridian-runtime"),
        "meridian-runtime-street"
    ));
}

/// v17's security review, Nit 3 (contract v18): core's own names are no
/// instance's, and a stopped instance's ID is never relaunched as another
/// plugin, whose code its settings, secrets and access would then reach.
#[tokio::test(flavor = "multi_thread")]
async fn core_names_are_reserved_and_an_instance_id_names_one_plugin() {
    let (bus, _launcher) = harness();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    for name in [
        "dashboard",
        "dashboard-1",
        "lake",
        "conductor",
        "runtime",
        "launcher-1",
        // M8 3.6: the sender the book's own acts are kept under.
        "book",
        // Contract 32, row 15: the broker is one of core's components.
        "broker-1",
    ] {
        let refused = launch(&bus, launching(name, &["custody"]))
            .await
            .unwrap_err();
        assert!(refused.contains("core's own names"), "{name}: {refused}");
    }
    assert!(!super::is_reserved(
        Contract::embedded(),
        None,
        "dashboards"
    ));
    assert!(!super::is_reserved(
        Contract::embedded(),
        None,
        "snaptrade-1"
    ));

    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    let _: PluginLaunch = ask(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "snaptrade-1".into(),
            note: "Moving it.".into(),
        },
    )
    .await
    .unwrap();
    let mut other = snaptrade("0.1.0");
    other.metadata.as_mut().unwrap().name = "imposter".into();
    upload(&bus, other).await.unwrap();
    let reused = launch(
        &bus,
        LaunchPluginRequest {
            name: "imposter".into(),
            ..launching("snaptrade-1", &["custody"])
        },
    )
    .await
    .unwrap_err();
    assert!(reused.contains("launched as snaptrade before"), "{reused}");
    // The same plugin takes its ID again.
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
}

// ── Retiring a version (W8.15, contract v25) ────────────────────────────────

/// A stand-in for the deployment's own registry, keeping what it released.
#[derive(Default)]
struct Releasing(Mutex<Vec<(String, String)>>);

impl LocalRegistry for Releasing {
    fn release<'a>(
        &'a self,
        repository: &'a str,
        digest: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        self.0
            .lock()
            .unwrap()
            .push((repository.to_string(), digest.to_string()));
        Box::pin(async { Ok(()) })
    }
}

fn harness_releasing() -> (Arc<Bus>, Arc<Releasing>, Arc<MemoryStore>) {
    let bus = Arc::new(Bus::single(
        "conductor-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let store = Arc::new(MemoryStore::new());
    let released = Arc::new(Releasing::default());
    serve_plugins_reaching(
        Arc::clone(&bus),
        store.clone(),
        Arc::new(At(1_790_380_800_000_000_000)),
        "localhost:5000".into(),
        ArchiveGrant::default(),
        Some(released.clone()),
    );
    bus.serve(CREATE_PLUGIN, move |envelope| {
        let request = CreatePluginRequest::decode(&envelope.payload[..]).unwrap();
        Ok((
            "meridian.v1.CreatePluginReply".into(),
            CreatePluginReply {
                workload: format!("plugin-{}", request.instance_id),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    bus.serve(REMOVE_PLUGIN, move |_| {
        Ok((
            "meridian.v1.RemovePluginReply".into(),
            RemovePluginReply { removed: true }.encode_to_vec(),
        ))
    });
    (bus, released, store)
}

async fn retire(bus: &Bus, version: &str, note: &str) -> Result<PluginVersion, String> {
    ask(
        bus,
        RETIRE_PLUGIN_VERSION,
        "meridian.v1.RetirePluginVersionRequest",
        meridian_domain::v1::RetirePluginVersionRequest {
            name: "snaptrade".into(),
            version: version.into(),
            note: note.into(),
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_no_instance_ran_is_retired_its_record_kept_and_its_image_released() {
    let (bus, released, store) = harness_releasing();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    let mut other = snaptrade("0.2.0");
    other.image_digest = format!("sha256:{}", "b".repeat(64));
    upload(&bus, other).await.unwrap();

    let retired = retire(&bus, "0.2.0", "never launched").await.unwrap();
    assert_eq!(retired.retired_by, ADA);
    assert_eq!(retired.retired_note, "never launched");
    assert!(retired.retired_at_ns > 0);
    // No longer listed, its record kept, and its image released.
    let listed = catalogue(&bus).await;
    assert_eq!(listed.versions.len(), 1);
    assert_eq!(
        listed.versions[0].metadata.as_ref().unwrap().version,
        "0.1.0"
    );
    assert_eq!(store.snapshot().unwrap().catalogue.versions.len(), 2);
    assert_eq!(
        released.0.lock().unwrap().clone(),
        vec![(
            "plugins/snaptrade".to_string(),
            format!("sha256:{}", "b".repeat(64))
        )]
    );
    assert_eq!(
        store
            .retirement("snaptrade", "0.2.0")
            .unwrap()
            .unwrap()
            .note,
        "never launched"
    );
    // Never launchable, never replaced, never retired twice.
    let mut asked = launching("snaptrade-2", &["custody"]);
    asked.version = "0.2.0".into();
    let refused = launch(&bus, asked).await.unwrap_err();
    assert!(refused.contains("retired"), "{refused}");
    let again = upload(&bus, snaptrade("0.2.0")).await.unwrap_err();
    assert!(again.contains("already recorded"), "{again}");
    let twice = retire(&bus, "0.2.0", "again").await.unwrap_err();
    assert!(twice.contains("retired already"), "{twice}");
    let unknown = retire(&bus, "9.9.9", "x").await.unwrap_err();
    assert!(unknown.contains("not in the catalogue"), "{unknown}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_an_instance_runs_or_ran_is_refused_naming_each() {
    let (bus, released, _) = harness_releasing();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    launch(&bus, launching("snaptrade-1", &["custody"]))
        .await
        .unwrap();
    let running = retire(&bus, "0.1.0", "tidy").await.unwrap_err();
    assert!(running.contains("snaptrade-1 (running)"), "{running}");
    // Stopped, its launch is still kept in history and names it.
    ask::<_, PluginLaunch>(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "snaptrade-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let stopped = retire(&bus, "0.1.0", "tidy").await.unwrap_err();
    assert!(stopped.contains("snaptrade-1 (stopped)"), "{stopped}");
    assert!(released.0.lock().unwrap().is_empty());
    assert_eq!(catalogue(&bus).await.versions.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_image_another_version_still_runs_is_not_released() {
    let (bus, released, _) = harness_releasing();
    upload(&bus, snaptrade("0.1.0")).await.unwrap();
    // The same image recorded under a second version.
    upload(&bus, snaptrade("0.1.1")).await.unwrap();
    retire(&bus, "0.1.1", "a duplicate").await.unwrap();
    assert!(released.0.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_affirmation_deadline_is_operations_and_a_time_of_day() {
    // Contract v25 (W8.1, W11.34): 1 to 1440 minutes after midnight, 0 for
    // none, refused on a version not holding operations.
    let (bus, _) = harness();
    let with = |roles: &[&str], deadline: u32, version: &str| {
        let mut upload = snaptrade(version);
        let metadata = upload.metadata.as_mut().unwrap();
        metadata.roles = roles.iter().map(|r| r.to_string()).collect();
        metadata.declaration = Some(meridian_pb::v1::PluginDeclaration {
            affirmation_deadline: deadline,
            ..Default::default()
        });
        upload
    };
    let refused = upload(&bus, with(&["custody"], 1260, "0.1.0"))
        .await
        .unwrap_err();
    assert!(refused.contains("not holding operations"), "{refused}");
    let refused = upload(&bus, with(&["operations"], 1441, "0.1.1"))
        .await
        .unwrap_err();
    assert!(
        refused.contains("affirmation_deadline is 1441"),
        "{refused}"
    );
    let recorded = upload(&bus, with(&["operations"], 1260, "0.1.2"))
        .await
        .unwrap();
    assert_eq!(
        recorded
            .metadata
            .unwrap()
            .declaration
            .unwrap()
            .affirmation_deadline,
        1260
    );
    upload(&bus, with(&["custody"], 0, "0.1.3")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_versions_most_shards_is_kept_as_uploaded_within_its_bound() {
    // Contract v30 (W8.1; approved by 1057): the most pods of one instance
    // its vendor allows, 0 to 64, kept on the version as its upload says.
    let (bus, _) = harness();
    let with = |most: u32, version: &str| {
        let mut upload = snaptrade(version);
        upload.metadata.as_mut().unwrap().declaration = Some(meridian_pb::v1::PluginDeclaration {
            most_shards: most,
            ..Default::default()
        });
        upload
    };
    let refused = upload(&bus, with(65, "0.1.0")).await.unwrap_err();
    assert!(refused.contains("most_shards is 65"), "{refused}");
    let recorded = upload(&bus, with(4, "0.1.1")).await.unwrap();
    assert_eq!(
        recorded.metadata.unwrap().declaration.unwrap().most_shards,
        4
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launchs_shards_and_standby_are_kept_within_its_versions_most_shards() {
    // Contract v30 (W8.3; the launch settings and the refusal approved by
    // 1057): shards past the version's most_shards refused INVALID_ARGUMENT
    // naming shards, 0 and 1 each one pod; within it, the shards and the
    // standby pod kept on the launch's record, and asked of the launcher
    // (step 3d; CreatePluginRequest.shards and .standby, approved
    // 2026-11-15), which makes the pods.
    let (bus, launcher) = harness();
    upload(&bus, shardable("0.1.0", &["data"])).await.unwrap();
    let refused = launch(
        &bus,
        LaunchPluginRequest {
            shards: 3,
            ..launching("snaptrade-1", &["data"])
        },
    )
    .await
    .unwrap_err();
    assert!(
        refused.contains("[refusal-status invalid-argument") && refused.contains("shards"),
        "{refused}"
    );
    assert!(refused.contains("at most 2"), "{refused}");
    let launched = launch(
        &bus,
        LaunchPluginRequest {
            shards: 2,
            standby: true,
            ..launching("snaptrade-1", &["data"])
        },
    )
    .await
    .unwrap();
    assert_eq!((launched.shards, launched.standby), (2, true));
    let kept = catalogue(&bus).await;
    let held = kept
        .launches
        .iter()
        .find(|l| l.instance_id == "snaptrade-1")
        .unwrap();
    assert_eq!((held.shards, held.standby), (2, true));
    {
        let created = launcher.created.lock().unwrap();
        let asked = created.last().unwrap();
        assert_eq!(asked.instance_id, "snaptrade-1");
        assert_eq!(
            (asked.shards, asked.standby),
            (2, true),
            "the launcher is asked for the launch's shards and standby pod"
        );
    }
    // A version declaring none is one pod: 1 is admitted, 2 refused.
    let mut plain = snaptrade("0.1.1");
    plain.metadata.as_mut().unwrap().roles = vec!["data".into()];
    upload(&bus, plain).await.unwrap();
    let one = LaunchPluginRequest {
        version: "0.1.1".into(),
        shards: 1,
        ..launching("snaptrade-2", &["data"])
    };
    launch(&bus, one.clone()).await.unwrap();
    let refused = launch(
        &bus,
        LaunchPluginRequest {
            shards: 2,
            instance_id: "snaptrade-3".into(),
            ..one
        },
    )
    .await
    .unwrap_err();
    assert!(refused.contains("at most 1"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pricing_versions_models_are_pricings_each_named_once() {
    // Contract v27 (W12.3; ruling 324): refused on a version not holding
    // pricing; each model id and version once, each version 1 or more.
    let (bus, _) = harness();
    let with = |roles: &[&str], models: &[(&str, i32)], version: &str| {
        let mut upload = snaptrade(version);
        let metadata = upload.metadata.as_mut().unwrap();
        metadata.roles = roles.iter().map(|r| r.to_string()).collect();
        metadata.declaration = Some(meridian_pb::v1::PluginDeclaration {
            pricing_models: models
                .iter()
                .map(|(id, v)| meridian_pb::v1::PricingModelDeclaration {
                    model_id: id.to_string(),
                    model_version: *v,
                })
                .collect(),
            ..Default::default()
        });
        upload
    };
    let refused = upload(&bus, with(&["custody"], &[("quoted_price", 1)], "0.1.0"))
        .await
        .unwrap_err();
    assert!(refused.contains("not holding pricing"), "{refused}");
    let refused = upload(&bus, with(&["pricing"], &[("quoted_price", 0)], "0.1.1"))
        .await
        .unwrap_err();
    assert!(
        refused.contains("pricing_models[0].model_version"),
        "{refused}"
    );
    let refused = upload(
        &bus,
        with(
            &["pricing"],
            &[("quoted_price", 1), ("quoted_price", 1)],
            "0.1.2",
        ),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("pricing_models[1]"), "{refused}");
    let recorded = upload(
        &bus,
        with(
            &["pricing"],
            &[("quoted_price", 1), ("quoted_price", 2)],
            "0.1.3",
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        recorded
            .metadata
            .unwrap()
            .declaration
            .unwrap()
            .pricing_models
            .len(),
        2
    );
}

/// A version naming its documentation, with the texts the CLI read.
fn documented(version: &str, texts: &[(&str, &str)]) -> RecordPluginUploadRequest {
    use sha2::Digest;
    let mut request = snaptrade(version);
    request.metadata.as_mut().unwrap().declaration = Some(meridian_pb::v1::PluginDeclaration {
        documentation: texts
            .iter()
            .map(
                |(section, markdown)| meridian_pb::v1::DocumentationSection {
                    name: section.to_string(),
                    digest: format!(
                        "sha256:{}",
                        hex::encode(sha2::Sha256::digest(markdown.as_bytes()))
                    ),
                    bytes: markdown.len() as u64,
                },
            )
            .collect(),
        ..Default::default()
    });
    request.documentation = texts
        .iter()
        .map(
            |(section, markdown)| meridian_domain::v1::DocumentationText {
                section: section.to_string(),
                markdown: markdown.to_string(),
            },
        )
        .collect();
    request
}

async fn documentation(
    bus: &Bus,
    version: &str,
) -> Result<meridian_domain::v1::ReadPluginDocumentationReply, String> {
    ask(
        bus,
        PLUGIN_DOCUMENTATION,
        "meridian.v1.ReadPluginDocumentationRequest",
        meridian_domain::v1::ReadPluginDocumentationRequest {
            name: "snaptrade".into(),
            version: version.into(),
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_versions_documentation_is_kept_with_it_and_read_before_launch() {
    let (bus, _) = harness();
    let mut request = documented(
        "0.1.0",
        &[
            ("overview", "# SnapTrade\n\nReads your brokerage accounts."),
            ("setup", "Enter the client id."),
        ],
    );
    // Sent out of order: kept in the declaration's.
    request.documentation.reverse();
    upload(&bus, request).await.unwrap();
    let read = documentation(&bus, "0.1.0").await.unwrap();
    assert_eq!(read.uploaded_by, ADA);
    assert_eq!(read.uploaded_at_ns, 1_790_380_800_000_000_000);
    assert_eq!(read.declaration.unwrap().documentation.len(), 2);
    let sections: Vec<&str> = read
        .documentation
        .iter()
        .map(|t| t.section.as_str())
        .collect();
    assert_eq!(sections, ["overview", "setup"]);
    assert_eq!(read.documentation[1].markdown, "Enter the client id.");
    // Never replaced: the same version again is refused and the texts stand.
    let again = upload(&bus, documented("0.1.0", &[("overview", "Other words.")]))
        .await
        .unwrap_err();
    assert!(again.contains("already recorded"), "{again}");
    assert_eq!(
        documentation(&bus, "0.1.0")
            .await
            .unwrap()
            .documentation
            .len(),
        2
    );
    // A version that carried none reads none; one not recorded is refused.
    upload(&bus, snaptrade("0.2.0")).await.unwrap();
    let none = documentation(&bus, "0.2.0").await.unwrap();
    assert!(none.documentation.is_empty() && none.declaration.is_none());
    let missing = documentation(&bus, "9.9.9").await.unwrap_err();
    assert!(missing.contains("not in the catalogue"), "{missing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_uploads_texts_are_held_to_what_its_declaration_names() {
    let (bus, _) = harness();
    let big = "x".repeat(65_536);
    let cases: Vec<(&str, Breaking)> = vec![
        (
            "not one of the sections",
            Box::new(|r| {
                *r = documented("0.1.0", &[("readme", "Hello.")]);
            }),
        ),
        (
            "named twice",
            Box::new(|r| {
                *r = documented("0.1.0", &[("setup", "A."), ("setup", "B.")]);
            }),
        ),
        (
            "is not what the declaration names",
            Box::new(|r| r.documentation[0].markdown.push('!')),
        ),
        (
            "which the declaration does not name",
            Box::new(|r| {
                r.documentation
                    .push(meridian_domain::v1::DocumentationText {
                        section: "terms".into(),
                        markdown: "No warranty.".into(),
                    })
            }),
        ),
        (
            "sent twice",
            Box::new(|r| {
                let first = r.documentation[0].clone();
                r.documentation.push(first);
            }),
        ),
        ("sent no text for it", Box::new(|r| r.documentation.clear())),
        (
            "not `sha256:<hex>`",
            Box::new(|r| {
                r.metadata
                    .as_mut()
                    .unwrap()
                    .declaration
                    .as_mut()
                    .unwrap()
                    .documentation[0]
                    .digest = "md5:abc".into()
            }),
        ),
        (
            "a section is 1 to 65536",
            Box::new(|r| {
                r.metadata
                    .as_mut()
                    .unwrap()
                    .declaration
                    .as_mut()
                    .unwrap()
                    .documentation[0]
                    .bytes = 65_537
            }),
        ),
        (
            "at most 262144",
            Box::new(move |r| {
                let big = "x".repeat(65_536);
                *r = documented(
                    "0.1.0",
                    &[
                        ("overview", &big),
                        ("setup", &big),
                        ("troubleshooting", &big),
                        ("terms", &big),
                        ("pages", "y"),
                    ],
                );
            }),
        ),
    ];
    for (says, breaking) in cases {
        let mut request = documented("0.1.0", &[("overview", "What it does.")]);
        breaking(&mut request);
        let refused = upload(&bus, request).await.unwrap_err();
        assert!(refused.contains(says), "{says}: {refused}");
    }
    assert!(catalogue(&bus).await.versions.is_empty());
    // Every section at its most, 256 KiB in all, is admitted.
    upload(
        &bus,
        documented(
            "0.1.0",
            &[
                ("overview", &big),
                ("setup", &big),
                ("troubleshooting", &big),
                ("terms", &big),
            ],
        ),
    )
    .await
    .unwrap();
}

/// Review finding 3 (ruled 2026-11-15): shards split a role's work by
/// subject, and only a data plugin's is (the lake's wants). Any other role
/// asking shards above 1 is refused naming `shards`, whatever its version's
/// most_shards: each of its shards would hear and act on every row. Such a
/// role takes a standby pod.
#[tokio::test(flavor = "multi_thread")]
async fn shards_above_one_are_refused_for_any_role_but_data_and_a_standby_is_not() {
    let (bus, launcher) = harness();
    for (version, roles) in [
        ("0.1.0", vec!["connectivity"]),
        ("0.1.1", vec!["oms"]),
        ("0.1.2", vec!["data", "signal"]),
    ] {
        upload(&bus, shardable(version, &roles)).await.unwrap();
        let asked = LaunchPluginRequest {
            version: version.into(),
            shards: 2,
            ..launching("snaptrade-1", &roles)
        };
        let refused = launch(&bus, asked.clone()).await.unwrap_err();
        assert!(
            refused.contains("[refusal-status invalid-argument")
                && refused.contains("shards")
                && refused.contains("standby"),
            "{roles:?}: {refused}"
        );
        assert!(
            launcher.created.lock().unwrap().is_empty(),
            "nothing was asked of the launcher"
        );
        assert!(
            catalogue(&bus).await.launches.is_empty(),
            "and no launch was recorded"
        );
    }
    // The same role with a standby pod and one shard is launched.
    let launched = launch(
        &bus,
        LaunchPluginRequest {
            shards: 1,
            standby: true,
            ..launching("snaptrade-1", &["connectivity"])
        },
    )
    .await
    .unwrap();
    assert_eq!((launched.shards, launched.standby), (1, true));
}

/// Review finding S4 (ruled 2026-11-15): where the deployment renders no
/// lease right -- no store runs a standby -- a launch asking shards or a
/// standby pod is refused before it is recorded, FAILED_PRECONDITION naming
/// the field asked, as the refusal past most_shards names `shards`.
#[tokio::test(flavor = "multi_thread")]
async fn shards_or_a_standby_are_refused_before_the_record_where_no_lease_right_is_rendered() {
    let (bus, launcher) = harness_leased(Some(false));
    upload(&bus, shardable("0.1.0", &["data"])).await.unwrap();
    for (shards, standby, field) in [
        (2, false, "shards"),
        (0, true, "standby"),
        (2, true, "shards"),
    ] {
        let refused = launch(
            &bus,
            LaunchPluginRequest {
                shards,
                standby,
                ..launching("snaptrade-1", &["data"])
            },
        )
        .await
        .unwrap_err();
        assert!(
            refused.contains("[refusal-status failed-precondition") && refused.contains(field),
            "{field}: {refused}"
        );
        assert!(
            refused.contains("standby"),
            "it says what to set: {refused}"
        );
    }
    assert!(launcher.created.lock().unwrap().is_empty());
    assert!(
        catalogue(&bus).await.launches.is_empty(),
        "no launch was recorded, failed or otherwise"
    );
    // One pod is launched there as ever; and where the right is rendered,
    // the same asks are admitted.
    launch(&bus, launching("snaptrade-1", &["data"]))
        .await
        .unwrap();
    let (bus, _launcher) = harness_leased(Some(true));
    upload(&bus, shardable("0.1.0", &["data"])).await.unwrap();
    launch(
        &bus,
        LaunchPluginRequest {
            shards: 2,
            standby: true,
            ..launching("snaptrade-1", &["data"])
        },
    )
    .await
    .unwrap();
}

/// Item 30 (approved 2026-11-15): an instance of several pods whose plugin
/// keeps storage shares it through a ReadWriteMany class; with none named,
/// a deployment on several nodes refuses such a launch before the record,
/// FAILED_PRECONDITION naming the field asked and
/// `pluginStorage.shared.storageClassName`. One node needs none; a class
/// named, a plugin keeping none, or storage off are not refused; nodes that
/// cannot be counted count as several.
#[tokio::test(flavor = "multi_thread")]
async fn several_pods_keeping_storage_on_several_nodes_need_a_shared_class_before_the_record() {
    let keeping = |version: &str| keeping_on(version, "0.37.0");
    let on = |nodes: Result<usize, String>, enabled: bool, class: &str| {
        let nodes = Arc::new(move || nodes.clone());
        harness_several(
            "conductor-1",
            ArchiveGrant::default(),
            crate::plugins::Several {
                lease_right: Some(true),
                storage: Some((enabled, class.to_string())),
                nodes: Some(nodes),
            },
        )
    };
    several_pods_keeping_storage_rest(keeping, on).await;
}

/// A version of a data plugin keeping storage, built on `sdk`.
fn keeping_on(version: &str, sdk: &str) -> RecordPluginUploadRequest {
    let mut upload = shardable(version, &["data"]);
    let metadata = upload.metadata.as_mut().unwrap();
    metadata.sdk_version = sdk.into();
    metadata.declaration.as_mut().unwrap().storage = Some(meridian_pb::v1::StorageDeclaration {
        retention_days: 30,
        ..Default::default()
    });
    upload
}

/// PO item 77 (2026-11-17): a version keeping storage built before plugins
/// kept it per shard -- an SDK before 0.37, or one not read as a version --
/// is refused shards, a standby pod, and one pod on the shared storage of
/// an instance that ran as several, before anything is recorded, naming
/// the version; one on 0.37 or later is launched.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_keeping_storage_before_sdk_0_37_never_runs_on_shared_storage() {
    let (bus, launcher) = harness_several(
        "conductor-1",
        ArchiveGrant::default(),
        crate::plugins::Several {
            lease_right: Some(true),
            storage: Some((true, "files".to_string())),
            nodes: Some(Arc::new(|| Ok(3))),
        },
    );
    let said = |version: &str| {
        format!(
            "feed-1 was asked shards or a standby pod, and its plugin keeps storage: its version \
             {version} was built before plugins kept storage per shard; publish a version on SDK \
             0.37 or later"
        )
    };
    let asking = |version: &str, shards: u32, standby: bool| LaunchPluginRequest {
        version: version.into(),
        shards,
        standby,
        ..launching("feed-1", &["data"])
    };
    for (version, sdk) in [
        ("0.1.0", "0.36.2"),
        ("0.2.0", "an SDK"),
        ("0.3.0", "0.37.0rc1"),
    ] {
        upload(&bus, keeping_on(version, sdk)).await.unwrap();
        for (shards, standby, field) in [(2, false, "shards"), (0, true, "standby")] {
            let refused = launch(&bus, asking(version, shards, standby))
                .await
                .unwrap_err();
            assert!(
                refused.contains("[refusal-status failed-precondition")
                    && refused.contains(field)
                    && refused.contains(&said(version)),
                "{version} on {sdk}, {field}: {refused}"
            );
        }
    }
    assert!(launcher.created.lock().unwrap().is_empty());
    assert!(
        catalogue(&bus).await.launches.is_empty(),
        "nothing recorded"
    );
    // On 0.37 or later: launched as several pods.
    upload(&bus, keeping_on("0.4.0", "0.37.0")).await.unwrap();
    launch(&bus, asking("0.4.0", 2, true)).await.unwrap();
    // Stopped, the instance's storage is shared since: an older version is
    // refused even one pod on it; 0.38 is launched as one pod.
    let _: PluginLaunch = ask(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "feed-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let refused = launch(&bus, asking("0.1.0", 0, false)).await.unwrap_err();
    assert!(refused.contains(&said("0.1.0")), "{refused}");
    upload(&bus, keeping_on("0.5.0", "0.38.1")).await.unwrap();
    launch(&bus, asking("0.5.0", 0, false)).await.unwrap();
    // Its latest launch one pod, its storage still shared since it ran as
    // several: an older version is refused one pod on it again (review
    // c5c2fold M3), whatever launched last.
    let _: PluginLaunch = ask(
        &bus,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "feed-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let refused = launch(&bus, asking("0.1.0", 0, false)).await.unwrap_err();
    assert!(refused.contains(&said("0.1.0")), "{refused}");
    // An instance that never ran as several runs any version as one pod.
    upload(&bus, keeping_on("0.6.0", "0.36.2")).await.unwrap();
    launch(
        &bus,
        LaunchPluginRequest {
            version: "0.6.0".into(),
            ..launching("feed-2", &["data"])
        },
    )
    .await
    .unwrap();
}

/// Item 77's version read (review c5c2fold L5): 0.37.0 or later, as PEP
/// 440 and semver write it -- a post-release, build metadata and a leading
/// v alike; a pre-release of 0.37.0 itself, or of an earlier one, never;
/// nor one not read as a version.
#[test]
fn an_sdk_version_reads_as_pep_440_and_semver_write_it() {
    for (version, per_shard) in [
        ("0.37.0", true),
        ("0.38.1", true),
        ("1.0.0", true),
        ("0.37.0.post1", true),
        ("0.37.0-post1", true),
        ("0.37.0+build.5", true),
        ("v0.37.0", true),
        ("0.38.0.dev1", true),
        ("0.38.0rc1", true),
        ("0.38.0-rc.1", true),
        ("0.37.0rc1", false),
        ("0.37.0.dev3", false),
        ("0.37.0-rc.1", false),
        ("0.36.9", false),
        ("0.36.9.post1", false),
        ("0.37", false),
        ("an SDK", false),
        ("", false),
    ] {
        assert_eq!(
            super::keeps_storage_per_shard(version),
            per_shard,
            "{version}"
        );
    }
}

async fn several_pods_keeping_storage_rest(
    keeping: impl Fn(&str) -> RecordPluginUploadRequest,
    on: impl Fn(Result<usize, String>, bool, &str) -> (Arc<Bus>, Arc<Launcher>),
) {
    // PO items 69 and 78: three nodes counted, or nodes not counted said
    // as "several".
    for (nodes, runs_on) in [
        (Ok(3), "3 nodes"),
        (
            Err("the API server did not answer".to_string()),
            "several nodes",
        ),
    ] {
        let (bus, launcher) = on(nodes, true, "");
        upload(&bus, keeping("0.1.0")).await.unwrap();
        for (shards, standby, field) in [(2, false, "shards"), (0, true, "standby")] {
            let refused = launch(
                &bus,
                LaunchPluginRequest {
                    shards,
                    standby,
                    ..launching("feed-1", &["data"])
                },
            )
            .await
            .unwrap_err();
            assert!(
                refused.contains("[refusal-status failed-precondition")
                    && refused.contains(field)
                    && refused.contains(&format!(
                        "this deployment runs on {runs_on} and names none in \
                         pluginStorage.shared.storageClassName"
                    )),
                "{field}: {refused}"
            );
        }
        assert!(launcher.created.lock().unwrap().is_empty());
        assert!(
            catalogue(&bus).await.launches.is_empty(),
            "nothing recorded"
        );
        // One pod keeps its own storage as ever.
        launch(&bus, launching("feed-1", &["data"])).await.unwrap();
    }
    let several = LaunchPluginRequest {
        shards: 2,
        standby: true,
        ..launching("feed-1", &["data"])
    };
    // One node, a class named, storage off: launched.
    for (nodes, enabled, class) in [(1, true, ""), (3, true, "files"), (3, false, "")] {
        let (bus, _launcher) = on(Ok(nodes), enabled, class);
        upload(&bus, keeping("0.1.0")).await.unwrap();
        launch(&bus, several.clone()).await.unwrap();
    }
    // A plugin keeping no storage needs none, on any number of nodes.
    let (bus, _launcher) = on(Ok(3), true, "");
    upload(&bus, shardable("0.1.0", &["data"])).await.unwrap();
    launch(&bus, several).await.unwrap();
}

/// Review finding 11 (accepted 2026-11-15): each shard holds at least one
/// of each limit, so shards above the instance's in-flight or answer limit
/// would together hold more than its share. A launch naming such limits is
/// refused naming `shards`, before anything is recorded.
#[tokio::test(flavor = "multi_thread")]
async fn shards_above_the_launch_s_own_in_flight_or_answer_limit_are_refused_naming_shards() {
    let (bus, launcher) = harness();
    upload(&bus, shardable("0.1.0", &["data"])).await.unwrap();
    for (limits, named) in [
        (
            SidecarLimits {
                in_flight: 1,
                ..Default::default()
            },
            "in_flight",
        ),
        (
            SidecarLimits {
                answer_mib: 1,
                ..Default::default()
            },
            "answer_mib",
        ),
    ] {
        let refused = launch(
            &bus,
            LaunchPluginRequest {
                shards: 2,
                limits: Some(limits),
                ..launching("snaptrade-1", &["data"])
            },
        )
        .await
        .unwrap_err();
        assert!(
            refused.contains("[refusal-status invalid-argument")
                && refused.contains("shards")
                && refused.contains(named),
            "{refused}"
        );
    }
    assert!(launcher.created.lock().unwrap().is_empty());
    assert!(catalogue(&bus).await.launches.is_empty());
    // At the limit, and with a limit left to the deployment's: launched.
    launch(
        &bus,
        LaunchPluginRequest {
            shards: 2,
            limits: Some(SidecarLimits {
                in_flight: 2,
                ..Default::default()
            }),
            ..launching("snaptrade-1", &["data"])
        },
    )
    .await
    .unwrap();
}

/// A launch kept with shards or a standby pod, made again on a deployment
/// that has since left its lease right, is refused naming the field it
/// kept; one pod, or a deployment that does not say, is not.
#[test]
fn several_pods_kept_on_a_record_are_refused_by_field_where_no_lease_right_renders() {
    use super::several_refused;
    for (pods, field) in [
        ((2, false), "shards"),
        ((1, true), "standby"),
        ((3, true), "shards"),
    ] {
        let refused = several_refused("feed-1", pods, Some(false)).unwrap();
        let (status, fields, _) = meridian_bus::read_refusal_status(&refused).unwrap();
        assert!(matches!(
            status,
            meridian_bus::RefusalStatus::FailedPrecondition
        ));
        assert_eq!(fields, [field]);
        assert_eq!(several_refused("feed-1", pods, Some(true)), None);
        assert_eq!(several_refused("feed-1", pods, None), None);
    }
    assert_eq!(several_refused("feed-1", (1, false), Some(false)), None);
    assert_eq!(several_refused("feed-1", (0, false), Some(false)), None);
}
