//! The conductor's own modules: the upgrade preflight, the replicas check,
//! the durable write, and its glue to the platform -- its client, its
//! reports and the configuration store's upstream. What every process shares
//! is meridian-member's, re-exported here so the modules' paths are what they
//! were.

pub mod durable;
pub mod named;
pub mod preflight;
pub mod replicas;

pub use meridian_member::*;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use meridian_bus::Bus;
use meridian_conductor::platform::ComponentReport;
use meridian_conductor::{DeploymentKey, Platform};

#[cfg(test)]
mod parity;

/// The platform client, for a component that talks to the platform.
pub fn platform_from_env(key: DeploymentKey) -> Result<Arc<Platform>, String> {
    use meridian_conductor::{Config, HttpTransport};

    let address = required("MERIDIAN_PLATFORM_ADDRESS")?;
    let deployment_id = required("MERIDIAN_DEPLOYMENT_ID")?;
    let transport = HttpTransport::new(REQUEST_TIMEOUT).map_err(|failed| failed.to_string())?;

    Ok(Arc::new(Platform::new(
        Config::new(&address, &deployment_id),
        key,
        Arc::new(transport),
    )))
}
/// What every other component has said about itself, newest per component.
///
/// A current picture rather than a history, for the reason the platform keeps
/// one: a history here would be a time series of a customer's estate that
/// nobody asked for.
///
/// Returned rather than kept inside the reporting loop, so what a report ends
/// up carrying can be tested without a platform to receive it.
pub fn collect_inward(bus: Arc<Bus>) -> Arc<Mutex<BTreeMap<String, ComponentReport>>> {
    use prost::Message as _;

    let heard: Arc<Mutex<BTreeMap<String, ComponentReport>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let collecting = Arc::clone(&heard);
    let mut inward = bus.subscribe_every(COMPONENT_REPORT_TOPIC);

    tokio::spawn(async move {
        while let Some(delivery) = inward.recv().await {
            let Ok(report) =
                meridian_domain::v1::ComponentReport::decode(&delivery.envelope.payload[..])
            else {
                tracing::warn!("a component report did not decode");
                continue;
            };
            // The platform hears of each component once, as it always has:
            // from its writer. A standby's report is its members' (step 3b),
            // read in the deployment, never carried outward.
            if report.mode == member::Mode::Standby.as_str() {
                continue;
            }

            collecting.lock().expect("report lock poisoned").insert(
                report.component.clone(),
                ComponentReport {
                    component: report.component,
                    version: report.version,
                    schema_version: report.schema_version,
                    health: "COMPONENT_HEALTH_SERVING",
                    detail: report.detail,
                    started_at_ns: report.started_at_ns,
                },
            );
        }
    });

    heard
}
/// Tell the platform what this component is running, now and every interval.
///
/// One component per process now, where the runtime reported two. Failing to
/// report changes nothing about running, so this is spawned, never awaited,
/// and logged at debug.
pub async fn report_forever(
    platform: Arc<Platform>,
    bus: Arc<Bus>,
    component: &'static str,
    schema: i64,
) {
    let started_at_ns = now_ns();

    let heard = collect_inward(bus);

    // Immediately, then once the others have had a chance to say what they
    // are, then at the ordinary interval. Without the middle one the platform
    // showed a component as gone for five minutes after the instrument store restarted,
    // which is a page saying something untrue rather than something stale.
    let mut wait = REPORT_AGAIN_AFTER;

    loop {
        // This component's own, which never travels: it is the one holding the
        // key, so it has no reason to tell itself over a broker.
        let mut reports = vec![ComponentReport::serving(
            component,
            VERSION,
            schema,
            started_at_ns,
        )];
        reports.extend(
            heard
                .lock()
                .expect("report lock poisoned")
                .values()
                .cloned(),
        );

        if let Err(failed) = platform.report_components(&reports, now_ns()).await {
            tracing::debug!(%failed, "could not report components");
        }

        tokio::time::sleep(wait).await;
        wait = REPORT_EVERY;
    }
}
/// The key at this path, generating and writing one if there is none.
///
/// Generated here rather than handed in, because the private half has no reason
/// to exist anywhere else. The platform never sees one and has nowhere to put
/// one.
///
/// "None" is only a file that is not there. A key that is there and cannot be
/// read -- damaged, not this user's to read, a failing disk -- is an error
/// naming the path, and is left as it is: a new key in its place would be
/// another deployment.
pub fn key_at(path: &str) -> Result<DeploymentKey, String> {
    match std::fs::read(path) {
        Ok(pem) => return key_from(path, &pem),
        Err(none) if none.kind() == std::io::ErrorKind::NotFound => {}
        Err(failed) => return Err(format!("the key at {path} could not be read: {failed}")),
    }

    // What a start killed part-way left beside it: each a whole private key
    // that no deployment uses.
    let target = std::path::Path::new(path);
    durable::remove_stale_parts(target).map_err(|failed| {
        format!("could not remove what an earlier start left beside {path}: {failed}")
    })?;

    let key = DeploymentKey::generate();
    let pem = key.private_key_pem().map_err(|failed| failed.to_string())?;

    // Whole and synced before it is used, its owner's alone (0o600): a key
    // handed out and then lost to a power loss is a deployment that cannot
    // start, and a new one would be another deployment. Made only if none is
    // there: where another start wrote one first, that key is the
    // deployment's, and the one made here is dropped.
    let on_disk = durable::create_whole(target, pem.as_bytes())
        .map_err(|failed| format!("could not write {path}: {failed}"))?;
    if on_disk != pem.as_bytes() {
        tracing::info!(
            path,
            "another start wrote the deployment key first; using it"
        );
        return key_from(path, &on_disk);
    }

    tracing::info!(path, "generated a deployment key");
    Ok(key)
}

/// The fingerprint the enrolment marker beside the key holds (`key.enrolled`
/// beside `key.pem`), written once the platform registered the key; `None`
/// where there is no marker, a deployment not yet enrolled.
///
/// "None" is only a file that is not there, as for the key. A marker that is
/// there and cannot be read -- not this user's to read, as one root wrote
/// while the deployment ran an earlier chart -- is an error naming it: read
/// as "not enrolled", the conductor would enrol a registered key again and
/// the platform refuse it.
pub fn enrolled_marker(key_path: &str) -> Result<Option<String>, String> {
    let marker = std::path::Path::new(key_path).with_extension("enrolled");
    match std::fs::read_to_string(&marker) {
        Ok(fingerprint) => Ok(Some(fingerprint.trim().to_string())),
        Err(none) if none.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(failed) => Err(format!(
            "the enrolment marker at {} could not be read: {failed}",
            marker.display()
        )),
    }
}

/// The key these bytes are, or an error that names the path and never them.
fn key_from(path: &str, pem: &[u8]) -> Result<DeploymentKey, String> {
    let unreadable =
        |failed: &dyn std::fmt::Display| format!("the key at {path} could not be read: {failed}");
    let pem = std::str::from_utf8(pem).map_err(|failed| unreadable(&failed))?;
    DeploymentKey::from_pkcs8_pem(pem).map_err(|failed| unreadable(&failed))
}
/// The platform, as the configuration store needs it (W5.22, W5.23), over the
/// conductor's own client and key.
///
/// The configuration store calls it from a bus handler, which runs on a
/// blocking thread, so this blocks on the runtime it was made on rather than
/// making the store async for two calls.
pub struct PlatformUpstream {
    platform: Arc<Platform>,
    runtime: tokio::runtime::Handle,
    licence: Option<meridian_conductor::reference::Licence>,
}

impl PlatformUpstream {
    /// Call inside the runtime the handlers will block on.
    pub fn new(platform: Arc<Platform>) -> Self {
        Self {
            platform,
            runtime: tokio::runtime::Handle::current(),
            licence: None,
        }
    }

    /// With the licence list the conductor keeps (contract v25, W3.28).
    pub fn with_licence(mut self, licence: meridian_conductor::reference::Licence) -> Self {
        self.licence = Some(licence);
        self
    }
}

impl meridian_config::Upstream for PlatformUpstream {
    fn honour_claim_code(
        &self,
        code: &str,
        purpose: i32,
    ) -> Result<meridian_domain::v1::RedeemClaimCodeReply, String> {
        self.runtime
            .block_on(self.platform.honour_claim_code(code, purpose, now_ns()))
            .map_err(|failed| format!("the platform could not be asked: {failed}"))
    }

    fn submit_diagnostic_bundle(
        &self,
        bundle: &meridian_domain::v1::DiagnosticBundle,
    ) -> Result<meridian_domain::v1::DiagnosticBundleReceipt, String> {
        self.runtime
            .block_on(self.platform.submit_diagnostic_bundle(bundle, now_ns()))
            .map_err(|failed| format!("the platform could not be sent the bundle: {failed}"))
    }

    fn licence_schemes(&self) -> Option<Vec<String>> {
        let licence = self.licence.as_ref()?;
        let held = licence.read().ok()?.clone();
        Some(
            held.unwrap_or_else(meridian_conductor::reference::default_licence)
                .schemes,
        )
    }
}

/// The deployment's own registry, as the configuration store's plugin
/// handlers need it (contract v25, W8.15): a retired version's image
/// released. Blocking on the runtime it was made on, as [`PlatformUpstream`]
/// does, from a handler's blocking thread.
pub struct RegistryRelease {
    registry: meridian_conductor::local_registry::LocalRegistry,
}

impl RegistryRelease {
    pub fn new(base: &str) -> Result<Self, String> {
        Ok(Self {
            registry: meridian_conductor::local_registry::LocalRegistry::new(base)?,
        })
    }
}

impl meridian_config::LocalRegistry for RegistryRelease {
    fn release<'a>(
        &'a self,
        repository: &'a str,
        digest: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.registry.release(repository, digest))
    }
}

/// The platform's registry rows and the registries' bytes, as the
/// configuration store's registry handlers need them (contract v25, W8.10
/// to W8.12, W5.19): the platform signed as the deployment, the registries
/// read by digest and the image copied into the deployment's own registry.
pub struct PlatformRegistries {
    platform: Arc<meridian_conductor::Platform>,
    oci: meridian_conductor::oci::Oci,
}

impl PlatformRegistries {
    pub fn new(platform: Arc<meridian_conductor::Platform>, local: &str) -> Result<Self, String> {
        Ok(Self {
            platform,
            oci: meridian_conductor::oci::Oci::new(local)?,
        })
    }
}

impl meridian_config::registries::Registries for PlatformRegistries {
    fn pull_catalogue(
        &self,
        after_sequence: u64,
    ) -> meridian_config::registries::Fut<'_, Result<serde_json::Value, String>> {
        Box::pin(
            self.platform
                .pull_registry_catalogue(after_sequence, now_ns()),
        )
    }

    fn resolve<'a>(
        &'a self,
        listing: &'a str,
        version: &'a str,
        registry: &'a str,
        until_ns: i64,
    ) -> meridian_config::registries::Fut<'a, Result<serde_json::Value, String>> {
        Box::pin(async move {
            let bound = meridian_conductor::oci::Bound {
                clock: clock(),
                until_ns,
            };
            self.platform
                .resolve_listed_version(listing, version, registry, now_ns(), Some(&bound))
                .await
        })
    }

    fn copy<'a>(
        &'a self,
        pull_from: &'a str,
        token: &'a str,
        digest: &'a str,
        repository: &'a str,
        until_ns: i64,
    ) -> meridian_config::registries::Fut<'a, Result<Vec<String>, String>> {
        Box::pin(async move {
            let bound = meridian_conductor::oci::Bound {
                clock: clock(),
                until_ns,
            };
            self.oci
                .copy(pull_from, token, digest, repository, &bound)
                .await
        })
    }

    fn referrers<'a>(
        &'a self,
        repository: &'a str,
        digest: &'a str,
    ) -> meridian_config::registries::Fut<'a, Result<Vec<String>, String>> {
        Box::pin(self.oci.referrers(repository, digest))
    }

    fn report_usage<'a>(
        &'a self,
        report: &'a meridian_domain::v1::PluginUsageReport,
    ) -> meridian_config::registries::Fut<'a, Result<bool, String>> {
        Box::pin(self.platform.report_plugin_usage(report, now_ns()))
    }
}
