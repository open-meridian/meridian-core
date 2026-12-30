//! The launcher, as its own process (decisions/019).
//!
//! Answers the conductor, and only the conductor -- the broker admits nobody
//! else to its two topics: create a plugin from the chart's template, from
//! the deployment's own registry by digest; remove one it made. Its account
//! may touch Deployments in its namespace and nothing else, and it narrows
//! itself further: it makes nothing for an instance that has a workload
//! already, and removes only what carries its label. For an edge plugin it
//! also makes the instance's storage claim, once, and never removes one
//! (decisions/028). For an instance of several pods it makes the instance's
//! own account, `<fullname>-shards-<instance>`, with a Role naming its
//! shards' Leases alone and their binding, and the Leases themselves, which
//! it never deletes (step 3d, checkpoint 5, item 31).

use std::sync::Arc;

use meridian_domain::v1::{
    CreatePluginReply, CreatePluginRequest, EntitlementsChangedEvent, RemovePluginReply,
    RemovePluginRequest,
};
use meridian_first_run::cluster::ApiServer;
use meridian_launcher_bin::launched::{INSTANCE_LABEL, LAUNCHED_SELECTOR};
use meridian_launcher_bin::launcher::entitled::annotated;
use meridian_launcher_bin::launcher::turns::{create_in_turn, remove_in_turn, Removed};
use meridian_launcher_bin::launcher::{
    archive_account, checked, identity_of, left_of, make_shards_account, manifest,
    one_pod_as_shard, remove_shards_account_once_ended, runs_shared, several, shards_objects,
    shards_template, shared_kept, storage_and_copy, template_for, with_archive, with_limits,
    with_shards, Kind, Objects, Removal, Shapes, StorageShapes, Workloads, CREATE_PLUGIN,
    REMOVE_PLUGIN,
};
use meridian_member::{bus_from_env, required, var, Ready};
use prost::Message;

fn main() {
    meridian_member::answer_version();
    let telemetry = meridian_member::start_telemetry("meridian-launcher");
    if let Err(failed) = run() {
        tracing::error!("{failed}");
        telemetry.stop();
        std::process::exit(1);
    }
    telemetry.stop();
}

/// The API server, as far as an instance's own account and its Leases
/// need it (item 31).
struct Kube<'a>(&'a ApiServer);

impl Objects for Kube<'_> {
    async fn get(&self, kind: Kind, name: &str) -> Result<Option<serde_json::Value>, String> {
        let (root, plural) = kind.root_and_plural();
        self.0
            .object(root, plural, name)
            .await
            .map_err(|failed| failed.0)
    }
    async fn create(&self, kind: Kind, object: &serde_json::Value) -> Result<bool, String> {
        let (root, plural) = kind.root_and_plural();
        self.0
            .make_object(root, plural, object)
            .await
            .map_err(|failed| failed.0)
    }
    async fn replace(&self, kind: Kind, object: &serde_json::Value) -> Result<(), String> {
        let (root, plural) = kind.root_and_plural();
        self.0
            .replace_object(root, plural, object)
            .await
            .map_err(|failed| failed.0)
    }
    async fn delete(&self, kind: Kind, name: &str) -> Result<bool, String> {
        let (root, plural) = kind.root_and_plural();
        self.0
            .delete_object(root, plural, name)
            .await
            .map_err(|failed| failed.0)
    }
}

/// How often a stopped instance of several pods is looked at for its pods
/// having ended, and for how long, before its own account is removed
/// (review c5b L5): well past a pod's grace period to stop.
const ENDED_EVERY: std::time::Duration = std::time::Duration::from_secs(2);
const ENDED_WITHIN: std::time::Duration = std::time::Duration::from_secs(600);

impl Workloads for Kube<'_> {
    async fn deployments(&self, selector: &str) -> Result<serde_json::Value, String> {
        self.0
            .deployments(selector)
            .await
            .map_err(|failed| failed.0)
    }
    async fn pods(&self, selector: &str) -> Result<serde_json::Value, String> {
        self.0
            .pods_labelled(selector)
            .await
            .map_err(|failed| failed.0)
    }
    async fn delete_deployment(&self, name: &str) -> Result<bool, String> {
        self.0
            .delete_deployment(name)
            .await
            .map_err(|failed| failed.0)
    }
}

/// A create, made ready for its Deployment in its turn.
struct Prepared {
    request: CreatePluginRequest,
    made: serde_json::Value,
    storage_copied_from: Option<String>,
    ran_shared: bool,
}

struct Launcher {
    api: ApiServer,
    /// The chart's shapes: the plugin's, the live one on a development
    /// deployment alone, and an edge plugin's with its storage.
    shapes: Shapes,
    development: bool,
    registry: String,
    /// Held by a launch while it makes an instance's account and its
    /// Deployment, by a remove while it looks and removes, and by a stopped
    /// instance's account's removal while it looks and removes: a launch
    /// between never loses what it made, and a remove asked after a create
    /// sees what it made (`turns`).
    launching: tokio::sync::Mutex<()>,
}

impl Launcher {
    fn existing(&self, instance: &str, selector: &str) -> Result<Vec<String>, String> {
        let list = tokio::runtime::Handle::current()
            .block_on(
                self.api
                    .deployments(&format!("{selector}{INSTANCE_LABEL}={instance}")),
            )
            .map_err(|failed| failed.0)?;
        Ok(list["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item["metadata"]["name"].as_str().map(String::from))
            .collect())
    }

    fn create(&self, request: CreatePluginRequest) -> Result<CreatePluginReply, String> {
        checked(&request, &self.registry)?;
        let instance = request.instance_id.clone();
        // In its turn: its Deployment last, and only while its caller still
        // waits, else the remove the conductor asks once its wait has passed
        // could find nothing, and this land after it (`turns`).
        create_in_turn(
            &self.launching,
            &instance,
            || self.prepare(request),
            |prepared| self.make(prepared),
        )
    }

    /// All a create makes before its Deployment, and the Deployment's
    /// manifest.
    fn prepare(&self, request: CreatePluginRequest) -> Result<Prepared, String> {
        // Any workload for the instance, the chart's own included: two would
        // share a name, a hostname and a credential.
        if let Some(there) = self.existing(&request.instance_id, "")?.first() {
            return Err(format!(
                "a workload for {} already exists ({there}); the launcher never replaces what it \
                 did not just make",
                request.instance_id
            ));
        }
        let chosen = template_for(&request, self.development, &self.shapes)?;
        // The instance's launched pods, where the chart renders a copy pod:
        // none may still mount its own claim while one is made (item 69;
        // review c5c89 M3).
        let pods = match self.shapes.storage.as_ref().and_then(|s| s.copy.as_ref()) {
            Some(_) if chosen.claim.is_some() => tokio::runtime::Handle::current()
                .block_on(self.api.pods_labelled(&format!(
                    "{LAUNCHED_SELECTOR},{INSTANCE_LABEL}={}",
                    request.instance_id
                )))
                .map_err(|failed| failed.0)?,
            _ => serde_json::json!({"items": []}),
        };
        // One pod of an instance whose storage is shared since it ran as
        // several runs as one shard on it (item 30).
        let shared = chosen.claim.is_some()
            && tokio::runtime::Handle::current().block_on(shared_kept(
                &Kube(&self.api),
                &self.shapes,
                &request,
                &pods,
                meridian_member::now_ns(),
            ))?;
        let request = one_pod_as_shard(request, shared);
        // Several pods of the instance, where its launch asked shards or a
        // standby pod (step 3d): the chart's shape for them, sharing its
        // storage where its plugin keeps some (item 30).
        let chosen = shards_template(chosen, &request, &self.shapes)?;
        // Told to the conductor, which keeps it on the launch's record (PO
        // item 91).
        let ran_shared = runs_shared(chosen.claim, &request);
        // Its archive beside its storage, where a deployment admin allowed
        // it one (W8.7, contract v16).
        let edge = self
            .shapes
            .storage
            .as_ref()
            .map(|storage| storage.edge_roles.clone())
            .unwrap_or_default();
        // Its own share at its sidecar, over the chart's (contract v30).
        let made = with_limits(manifest(chosen.workload, &request)?, &request)?;
        // A pod per shard and one more for a standby, each sidecar told the
        // count, under the instance's own account (item 31).
        let made = with_shards(made, &request)?;
        let made = with_archive(made, self.shapes.archive.as_deref(), &request, &edge)?;
        if several(&request) {
            self.shards_account(&made, &request)?;
        }
        // Its storage, and its own claim copied into its shared storage's
        // shard-0/, once, before its pods start (item 30): the copy's
        // refusals before any claim is made (review c5c L4).
        let (made, storage_copied_from) = match chosen.claim {
            Some(template) => {
                let handle = tokio::runtime::Handle::current();
                handle.block_on(storage_and_copy(
                    &Kube(&self.api),
                    &self.shapes,
                    template,
                    &pods,
                    made,
                    &request,
                    meridian_member::now_ns(),
                ))?
            }
            None => (made, None),
        };
        if let Some(from) = &storage_copied_from {
            tracing::info!(
                instance = request.instance_id,
                from,
                "its own storage copied into its shared storage's shard-0/ before its pods start"
            );
        }
        Ok(Prepared {
            request,
            made,
            storage_copied_from,
            ran_shared,
        })
    }

    /// A create's Deployment, made.
    fn make(&self, prepared: Prepared) -> Result<CreatePluginReply, String> {
        let Prepared {
            request,
            made,
            storage_copied_from,
            ran_shared,
        } = prepared;
        let workload = tokio::runtime::Handle::current()
            .block_on(self.api.create_deployment(&made))
            .map_err(|failed| failed.0)?;
        tracing::info!(
            instance = request.instance_id,
            workload,
            image = request.image,
            live = request.live,
            archive = meridian_launcher_bin::launcher::archive_allowed(&request),
            shards = request.shards,
            standby = request.standby,
            storage_copied_from = storage_copied_from.as_deref().unwrap_or_default(),
            ran_shared,
            "a plugin created"
        );
        Ok(CreatePluginReply {
            workload,
            storage_copied_from: storage_copied_from.unwrap_or_default(),
            ran_shared,
        })
    }

    /// An instance of several pods' own account, Role and binding, and its
    /// shards' Leases, there before its Deployment is (item 31); an allowed
    /// bucket archive's workload identity moved onto the account.
    fn shards_account(
        &self,
        made: &serde_json::Value,
        request: &CreatePluginRequest,
    ) -> Result<(), String> {
        let handle = tokio::runtime::Handle::current();
        let identity = match archive_account(self.shapes.archive.as_deref(), request) {
            None => serde_json::Map::new(),
            Some(account) => {
                let (root, plural) = Kind::ServiceAccount.root_and_plural();
                let held = handle
                    .block_on(self.api.object(root, plural, &account))
                    .map_err(|failed| failed.0)?
                    .ok_or_else(|| {
                        format!(
                            "{} was allowed an archive, and its account {account} \
                             (pluginArchive.serviceAccount) is not there",
                            request.instance_id
                        )
                    })?;
                identity_of(&held)
            }
        };
        let objects = shards_objects(made, request, self.api.namespace(), &identity)?;
        handle.block_on(make_shards_account(&Kube(&self.api), &objects))?;
        tracing::info!(
            instance = request.instance_id,
            account = objects.account["metadata"]["name"]
                .as_str()
                .unwrap_or_default(),
            leases = objects.leases.len(),
            identity = !identity.is_empty(),
            "its own account and its shards' Leases, made"
        );
        Ok(())
    }

    /// Each launched plugin's datasets, those it is entitled to and those it
    /// declares, written on its Deployment where they differ, for the broker's reconcile to grant their subjects
    /// (contract v18, W10.1; approved 2026-10-10). Nothing restarts: the
    /// annotation is the Deployment's, not its pods'.
    async fn entitle(&self, event: &EntitlementsChangedEvent) -> Result<(), String> {
        let list = self
            .api
            .deployments(LAUNCHED_SELECTOR)
            .await
            .map_err(|failed| failed.0)?;
        for item in list["items"].as_array().into_iter().flatten() {
            let metadata = &item["metadata"];
            let (Some(name), Some(instance)) = (
                metadata["name"].as_str(),
                metadata["labels"][INSTANCE_LABEL].as_str(),
            ) else {
                continue;
            };
            for (annotation, wanted) in annotated(event, instance) {
                let held = metadata["annotations"][annotation]
                    .as_str()
                    .unwrap_or_default();
                if held == wanted {
                    continue;
                }
                self.api
                    .annotate_deployment(name, annotation, &wanted)
                    .await
                    .map_err(|failed| failed.0)?;
                tracing::info!(
                    instance,
                    annotation,
                    datasets = wanted,
                    "a plugin's datasets written"
                );
            }
        }
        Ok(())
    }

    fn remove(self: &Arc<Self>, request: RemovePluginRequest) -> Result<RemovePluginReply, String> {
        let handle = tokio::runtime::Handle::current();
        // In its turn: an instance of several pods has its own account
        // (item 31), and its Deployments are gone at once, so a launch
        // straight after -- a restart with an archive, a move to another
        // version -- finds none (review c5b2 H1).
        let Removed { account, gone } = handle.block_on(remove_in_turn(
            &Kube(&self.api),
            &self.launching,
            self.shapes.shards.as_deref(),
            &request.instance_id,
        ))?;
        for workload in &gone {
            tracing::info!(instance = request.instance_id, workload, "a plugin removed");
        }
        let removed = !gone.is_empty();
        // Its own account, Role and binding, once its pods have ended --
        // their sidecars release their shards' Leases as they stop, with its
        // token (review c5b L5) -- unless a launch of it is made first, whose
        // account it is then; never its Leases (item 31). The stop is
        // answered meanwhile.
        if let Some(account) = account {
            let launcher = Arc::clone(self);
            let instance = request.instance_id;
            handle.spawn(async move {
                let kube = Kube(&launcher.api);
                let removing = remove_shards_account_once_ended(
                    &kube,
                    &account,
                    &launcher.launching,
                    || left_of(&kube, &instance),
                    ENDED_EVERY,
                    ENDED_WITHIN,
                );
                match removing.await {
                    Ok(Removal::Removed(gone)) => tracing::info!(
                        instance,
                        account,
                        removed = ?gone,
                        "its pods ended; its own account removed, its Leases kept"
                    ),
                    Ok(Removal::Relaunched) => tracing::info!(
                        instance,
                        account,
                        "launched again; its own account is the new launch's"
                    ),
                    Ok(Removal::Stopping) => tracing::warn!(
                        instance,
                        account,
                        "its pods had not ended in {ENDED_WITHIN:?}; its own account is kept, \
                         for a later launch of it to write over"
                    ),
                    Err(failed) => tracing::warn!(
                        instance,
                        account,
                        %failed,
                        "its own account could not be removed; it is kept, for a later launch of \
                         it to write over"
                    ),
                }
            });
        }
        Ok(RemovePluginReply { removed })
    }
}

fn run() -> Result<(), String> {
    // Every path this member needs, probed from inside its pod: what
    // `meridian status` and `doctor` read (step 3b).
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return meridian_member::probe::run(&meridian_member::probe::Paths {
            component: "launcher",
            domain: None,
            database: None,
            record: None,
        });
    }
    // Not ready until it serves, whatever this pod said before.
    let ready = Ready::from_env();

    let read = |path: String| {
        std::fs::read_to_string(&path)
            .map_err(|failed| format!("{path} could not be read: {failed}"))
    };
    let optional = |name: &str| var(name).map(read).transpose();
    let plain = read(required("MERIDIAN_LAUNCHER_TEMPLATE")?)?;
    let registry = required("MERIDIAN_REGISTRY_ADDRESS")?;
    // A deployment installed for development, and the chart's live shape,
    // which it renders there alone (spec/live-plugin-development).
    let development = var("MERIDIAN_DEVELOPMENT").as_deref() == Some("true");
    let live = optional("MERIDIAN_LAUNCHER_LIVE_TEMPLATE")?;
    // An edge plugin's shapes and its claim, where the chart gives edge
    // plugins storage (decisions/028); the edge roles are the chart's.
    let storage = match optional("MERIDIAN_LAUNCHER_CLAIM_TEMPLATE")? {
        Some(claim) => Some(StorageShapes {
            plain: read(required("MERIDIAN_LAUNCHER_STORAGE_TEMPLATE")?)?,
            live: optional("MERIDIAN_LAUNCHER_LIVE_STORAGE_TEMPLATE")?,
            claim,
            edge_roles: required("MERIDIAN_LAUNCHER_EDGE_ROLES")?
                .split(',')
                .map(str::trim)
                .filter(|role| !role.is_empty())
                .map(String::from)
                .collect(),
            // Where shards and standby pods render: their shape sharing the
            // instance's storage, its claim, and the copy (item 30).
            shards: optional("MERIDIAN_LAUNCHER_SHARDS_STORAGE_TEMPLATE")?,
            shared_claim: optional("MERIDIAN_LAUNCHER_SHARED_CLAIM_TEMPLATE")?,
            copy: optional("MERIDIAN_LAUNCHER_STORAGE_COPY_TEMPLATE")?,
        }),
        None => None,
    };
    let instance_id = var("MERIDIAN_INSTANCE_ID").unwrap_or_else(|| "launcher-1".into());
    // One launcher launches (step 3b): a standby holds no lease and does
    // nothing until it takes it. With no lease, the one launcher launches.
    let member = meridian_member::member::Member::from_env("launcher", None)?;
    let api = ApiServer::in_cluster(meridian_member::clock()).map_err(|failed| failed.0)?;
    let launcher = Arc::new(Launcher {
        api,
        shapes: Shapes {
            plain,
            live,
            storage,
            // What an allowed instance is given beside its storage, where
            // the chart keeps archives (pluginArchive, contract v16).
            archive: optional("MERIDIAN_LAUNCHER_ARCHIVE_TEMPLATE")?,
            // The plugin shape as several pods of one instance (step 3d).
            shards: optional("MERIDIAN_LAUNCHER_SHARDS_TEMPLATE")?,
        },
        development,
        registry,
        launching: tokio::sync::Mutex::new(()),
    });

    meridian_member::serve_metrics();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|failed| failed.to_string())?
        .block_on(async {
            // Told to stop, heard from here on, before the bus and the wait:
            // a standby told to stop holds nothing and stops at once, and a
            // stop that lands while it takes the lease lets the take finish,
            // then gives the lease up (ruled 2026-11-15). Unheard, a standby
            // went on looking through its whole termination grace, took the
            // lease its writer had let go, and was ended holding it (CI
            // 52657159698).
            let mut told = meridian_member::stopping();
            let bus = bus_from_env(&instance_id).await?;
            let Some(holding) = member.wait_to_write_unless(&bus, &mut told).await? else {
                tracing::info!("stopping");
                return Ok(());
            };
            // The launcher keeps no store, so no epoch: its lease alone says
            // which member launches, and a member that loses it stops. Told to
            // stop it is drained, with no fence to stop (M5 5.5): a plugin's
            // Deployment being made or removed past the drain's bound may
            // still reach the Kubernetes API after its lease is let go.
            holding.stops_by(true, || ());
            holding.keep(|| 0, || Ok(0));
            // Not, or no longer, a development deployment: nothing it made live
            // stays (spec/live-plugin-development, ruling 2). The launcher
            // restarts when the chart changes, so this is the next moment
            // after `development` is turned off. The catalogue keeps each
            // launch until an administrator stops it, which then succeeds with
            // nothing to remove.
            // INTERIM(v33): the launcher asks the Kubernetes API for its live plugins once, holding its Lease, and one call not answered ends its process with the Lease left to lapse; main has it; ended by the same wait in place as the lake's steps after its take (reports/2026-12-24-pr254-upgrade-ha-red-4.md, row 3)
            if !launcher.development {
                let live = launcher
                    .api
                    .deployments(&format!("{LAUNCHED_SELECTOR},meridian.dev/live=true"))
                    .await
                    .map_err(|failed| failed.0)?;
                for workload in live["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item["metadata"]["name"].as_str())
                {
                    launcher
                        .api
                        .delete_deployment(workload)
                        .await
                        .map_err(|failed| failed.0)?;
                    tracing::warn!(
                        workload,
                        "a live plugin removed: this deployment is not for development"
                    );
                }
            }
            let creating = Arc::clone(&launcher);
            bus.serve(CREATE_PLUGIN, move |envelope| {
                let request = CreatePluginRequest::decode(&envelope.payload[..])
                    .map_err(|failed| format!("undecodable CreatePluginRequest: {failed}"))?;
                let made = creating.create(request)?;
                Ok(("meridian.v1.CreatePluginReply".into(), made.encode_to_vec()))
            });
            let removing = Arc::clone(&launcher);
            bus.serve(REMOVE_PLUGIN, move |envelope| {
                let request = RemovePluginRequest::decode(&envelope.payload[..])
                    .map_err(|failed| format!("undecodable RemovePluginRequest: {failed}"))?;
                let gone = removing.remove(request)?;
                Ok(("meridian.v1.RemovePluginReply".into(), gone.encode_to_vec()))
            });
            meridian_launcher_bin::not_served::serve(&bus);
            // The data configuration (contract v18, W10.1): each launched
            // plugin's entitled datasets written for the broker.
            let mut configuration =
                bus.subscribe_every("platform.config.event.entitlements-changed");
            let entitling = Arc::clone(&launcher);
            tokio::spawn(async move {
                while let Some(heard) = configuration.recv().await {
                    let Ok(event) = EntitlementsChangedEvent::decode(&heard.envelope.payload[..])
                    else {
                        tracing::warn!("a data configuration did not read");
                        continue;
                    };
                    if let Err(failed) = entitling.entitle(&event).await {
                        tracing::warn!(%failed, "the entitled datasets were not written");
                    }
                }
            });
            tracing::info!(instance_id, "the launcher is serving");
            // A stop heard since the take -- while the live plugins were
            // removed, or while the broker does not hold its subscriptions
            // yet -- is kept, and answered here by letting the lease go.
            if ready.serving_on_unless(&bus, &mut told).await {
                drop(told.wait_for(|told| *told).await);
            }
            tracing::info!("stopping");
            holding.release().await;
            Ok(())
        })
}
