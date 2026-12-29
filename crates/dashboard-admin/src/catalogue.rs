//! Plugins, from a terminal (W8): the registry pass-through a plugin's image
//! is pushed through, and the catalogue, launching and stopping.
//!
//! Every route here admits a deployment admin acting from a terminal -- an
//! access token on a delegation covering the deployment admin's
//! capabilities (W6.18) -- and nothing else: not a browser's cookie, which is refused as if absent. The image
//! goes layer by layer in the registry's own protocol, streamed and never
//! held, under `plugins/{name}` alone: the registry is reachable from
//! outside the cluster only this way, and only to write and to ask whether a
//! layer is there. The rest become the conductor's bus commands, sent for
//! the admin, so the conductor records who did each; it decides, and the
//! launcher acts (decisions/019).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::header::{CACHE_CONTROL, LOCATION};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use meridian_bus::BusError;
use meridian_domain::v1::{
    LaunchPluginRequest, PluginCatalogue, PluginLaunch, PluginLaunchState, PluginMetadata,
    PluginVersion, ReadPluginCatalogueRequest, RecordPluginUploadRequest, StopPluginRequest,
};
use prost::Message;

use crate::admin::terminal::caller_of;
use crate::terminal::{rfc3339, Person};

pub const RECORD_PLUGIN_UPLOAD: &str = "platform.config.command.record-plugin-upload";
pub const PLUGIN_CATALOGUE: &str = "platform.config.query.read-plugin-catalogue";
pub const LAUNCH_PLUGIN: &str = "platform.config.command.launch-plugin";
pub const STOP_PLUGIN: &str = "platform.config.command.stop-plugin";
/// W8.15 (contract v25): a version retired from the catalogue.
pub const RETIRE_PLUGIN_VERSION: &str = "platform.config.command.retire-plugin-version";
/// W9.10 (contract v25; ruling 155): the book's health per account.
pub const READ_BOOK_HEALTH: &str = "platform.book.query.read-book-health";

/// The deployment's registry, as this pod reaches it inside the cluster.
pub struct Registry {
    base: String,
    client: reqwest::Client,
}

impl Registry {
    pub fn new(base: impl Into<String>) -> Result<Registry, String> {
        let client = reqwest::Client::builder()
            // The registry's redirects are for the client, whose Location is
            // rewritten below; followed here, they would be followed twice.
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|failed| format!("the registry client could not be built: {failed}"))?;
        Ok(Registry {
            base: base.into().trim_end_matches('/').to_string(),
            client,
        })
    }
}

pub fn routes() -> Router<Arc<crate::admin::Admin>> {
    Router::new()
        .route(
            "/terminal/registry/v2/plugins/{name}/{*rest}",
            any(pass_through),
        )
        .route("/terminal/plugins", get(list).post(upload))
        // ReadBookHealthFromTerminal (contract v25; ruling 155): what
        // `meridian status` reads of the book.
        .route("/terminal/book-health", get(book_health))
        // ReadResilienceProfile (contract v30, W6.39): what `meridian status
        // --profile` prints, as the Resilience page's Profile tab and
        // `dashboard__read_resilience_profile` read it.
        .route("/terminal/resilience-profile", get(resilience_profile))
        // The moves, the split and the read behind `meridian partition
        // split|move` and `meridian account move` (step 3d; approved
        // 2026-11-15): each a deployment admin's, answered as its
        // `dashboard__` tool answers it.
        .route("/terminal/resilience", get(resilience))
        .route("/terminal/partitions/split", post(split_partition))
        .route("/terminal/partitions/move", post(move_partition))
        .route("/terminal/accounts/move", post(move_account))
        .route("/terminal/plugins/launch", post(launch))
        .route("/terminal/plugins/stop", post(stop))
        // Contract v26 (the v26 plan's question 237): the registry's acts
        // from `meridian plugin install|update|retire`.
        .route("/terminal/plugins/install", post(install))
        .route("/terminal/plugins/update", post(update))
        .route("/terminal/plugins/retire", post(retire))
        // Contract v27's wire, built in v28 (W8.18, W8.19): `meridian
        // plugin install --pack` and `meridian plugin pack
        // list|show|update|remove`.
        .route("/terminal/packs", get(list_packs))
        .route("/terminal/packs/{organisation}/{pack}", get(read_pack))
        .route("/terminal/packs/install", post(install_pack))
        .route("/terminal/packs/update", post(update_pack))
        .route("/terminal/packs/remove", post(remove_pack))
        .route(
            "/terminal/plugins/{instance}/dev/{what}",
            get(develop).put(develop),
        )
        .route(
            "/terminal/plugins/{instance}/open",
            post(crate::plugins::open_from_terminal),
        )
        .route(
            "/terminal/plugins/{instance}/page",
            get(crate::plugins::page_from_terminal),
        )
}

fn json(status: StatusCode, body: serde_json::Value) -> Response {
    (status, [(CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn refused(status: StatusCode, reason: impl Into<String>) -> Response {
    json(status, serde_json::json!({ "error": reason.into() }))
}

/// A deployment admin acting from a terminal, and what every request sent
/// for them carries: the person, the delegation and its client (W4.9's
/// stamp; contract v17, W8.3 and W8.4).
struct Admin {
    person: Person,
    stamp: meridian_bus::Stamp,
}

/// A deployment admin acting from a terminal -- on a delegation covering the
/// deployment admin's capabilities -- or the refusal.
async fn admin(app: &crate::admin::Admin, headers: &HeaderMap) -> Result<Admin, Box<Response>> {
    let caller = caller_of(app, headers).await?;
    let records = app
        .records
        .current(app.clock.now_ns())
        .map_err(|stale| Box::new(refused(StatusCode::SERVICE_UNAVAILABLE, stale.to_string())))?;
    if !caller.access(&records).deployment_admin {
        let why = if caller.delegation_id().is_some()
            && meridian_access::person_access(
                &records,
                &caller.person.subject,
                &caller.person.directory_groups,
            )
            .deployment_admin
        {
            "this delegation does not cover the deployment admin's capabilities; connect again \
             to widen it"
        } else {
            "only a deployment admin brings plugins into this deployment"
        };
        caller.refused(app, why).await;
        return Err(Box::new(refused(StatusCode::FORBIDDEN, why)));
    }
    let crate::admin::terminal::Through::Delegation {
        id, client_name, ..
    } = &caller.through;
    let stamp = meridian_bus::Stamp {
        acting_for_subject: caller.person.subject.clone(),
        acting_through_delegation: id.clone(),
        acting_through_client: client_name.clone(),
        prepared_call_id: String::new(),
        account_scope: None,
        ..meridian_bus::Stamp::default()
    };
    Ok(Admin {
        person: caller.person,
        stamp,
    })
}

/// The admin, then their JSON: who is asking is settled before what they
/// sent is read, so a stranger learns nothing from a body's refusal.
async fn admin_asking<T: serde::de::DeserializeOwned>(
    app: &crate::admin::Admin,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(Admin, T), Box<Response>> {
    let person = admin(app, headers).await?;
    let asked = serde_json::from_slice(body).map_err(|failed| {
        Box::new(refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("the request does not read: {failed}"),
        ))
    })?;
    Ok((person, asked))
}

/// A bus command or query sent for the admin, stamped with the delegation
/// and client they acted through, and its refusal's words.
async fn ask<Rep: Message + Default>(
    app: &crate::admin::Admin,
    admin: &Admin,
    topic: &str,
    request_type: &str,
    request: impl Message,
    timeout: Duration,
) -> Result<Rep, String> {
    let (_, bytes) = app
        .bus
        .call_stamped(
            topic,
            request_type,
            request.encode_to_vec(),
            None,
            Some(timeout),
            &admin.stamp,
        )
        .await
        .map_err(|failed| match failed {
            BusError::HandlerFailed { detail, .. } => detail,
            other => other.to_string(),
        })?;
    Rep::decode(&bytes[..]).map_err(|failed| format!("an undecodable reply: {failed}"))
}

fn is_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes[bytes.len() - 1] != b'-'
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        && !name.contains("--")
}

// ── The registry, passed through ────────────────────────────────────────────

/// What a push may do, and nothing else: ask whether a layer is there, send
/// one, and last name them in a manifest (W8.1).
enum Step<'a> {
    Push,
    Manifest(&'a str),
}

fn step<'a>(method: &Method, rest: &'a str) -> Result<Step<'a>, StatusCode> {
    let segments: Vec<&str> = rest.split('/').collect();
    let allowed = match (segments.as_slice(), method.as_str()) {
        (["blobs", digest], "HEAD") if digest.starts_with("sha256:") => return Ok(Step::Push),
        (["blobs", "uploads", ""] | ["blobs", "uploads"], "POST") => return Ok(Step::Push),
        (["blobs", "uploads", id], "PATCH" | "PUT") if !id.is_empty() => return Ok(Step::Push),
        (["manifests", tag], "PUT") if !tag.is_empty() => return Ok(Step::Manifest(tag)),
        (["blobs", _] | ["blobs", "uploads", ..] | ["manifests", _], _) => false,
        _ => return Err(StatusCode::NOT_FOUND),
    };
    debug_assert!(!allowed);
    // A known path, asked the wrong way: reading back and deleting are not
    // this path's, whatever the registry would answer.
    Err(StatusCode::METHOD_NOT_ALLOWED)
}

/// A path into plugins/{organisation}/{plugin} (W8.14): the repository and
/// the rest after it, where the rest is no path of plugins/{organisation}
/// itself and is one after the plugin's name.
fn nested(method: &Method, organisation: &str, rest: &str) -> Option<(String, String)> {
    if !matches!(step(method, rest), Err(StatusCode::NOT_FOUND)) {
        return None;
    }
    let (plugin, after) = rest.split_once('/')?;
    (is_name(plugin) && !matches!(step(method, after), Err(StatusCode::NOT_FOUND)))
        .then(|| (format!("{organisation}/{plugin}"), after.to_string()))
}

/// The registry's Location, as the client must follow it: through here.
fn rewritten(location: &str) -> String {
    let path = match location.find("/v2/") {
        Some(at) => &location[at..],
        None => location,
    };
    format!("/terminal/registry{path}")
}

const PASSED: [&str; 8] = [
    "content-type",
    "content-length",
    "content-range",
    "range",
    "docker-content-digest",
    "docker-upload-uuid",
    "oci-subject",
    "accept",
];

async fn pass_through(
    State(app): State<Arc<crate::admin::Admin>>,
    Path((name, rest)): Path<(String, String)>,
    request: Request,
) -> Response {
    if let Err(refusal) = admin(&app, request.headers()).await {
        return *refusal;
    }
    let Some(registry) = &app.registry else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "this deployment runs no registry",
        );
    };
    if !is_name(&name) {
        return refused(StatusCode::NOT_FOUND, "not a plugin's name");
    }
    // A plugin bundle's repository is plugins/{organisation}/{plugin}
    // (W8.14): the plugin's name is then the first part of the rest.
    let (name, rest) = match nested(request.method(), &name, &rest) {
        Some((repository, rest)) => (repository, rest),
        None => (name, rest),
    };
    match step(request.method(), &rest) {
        Err(status) => return refused(status, "not a step of pushing a plugin's image"),
        Ok(Step::Manifest(version)) => {
            // A tag is a version, and a recorded version is never replaced.
            let catalogue = catalogue(&app).await;
            let recorded = catalogue.is_ok_and(|held| {
                held.versions.iter().any(|v| {
                    v.metadata
                        .as_ref()
                        .is_some_and(|m| m.name == name && m.version == version)
                })
            });
            if recorded {
                return refused(
                    StatusCode::CONFLICT,
                    format!("{name} {version} is recorded already; an uploaded version is never replaced"),
                );
            }
        }
        Ok(Step::Push) => {}
    }

    if !mounts_from_a_plugin(request.uri().query()) {
        return refused(
            StatusCode::FORBIDDEN,
            "a blob is mounted from another plugin's repository, and from nowhere else",
        );
    }

    let (parts, body) = request.into_parts();
    let query = parts
        .uri
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let url = format!("{}/v2/plugins/{name}/{rest}{query}", registry.base);
    let mut forwarded = reqwest::header::HeaderMap::new();
    for (header, value) in &parts.headers {
        if PASSED.contains(&header.as_str()) {
            forwarded.append(header.clone(), value.clone());
        }
    }
    let answer = registry
        .client
        .request(parts.method, url)
        .headers(forwarded)
        .body(reqwest::Body::wrap_stream(body.into_data_stream()))
        .send()
        .await;
    let answer = match answer {
        Ok(answer) => answer,
        Err(failed) => {
            return refused(
                StatusCode::BAD_GATEWAY,
                format!("the registry did not answer: {failed}"),
            )
        }
    };
    let mut response = Response::builder().status(answer.status());
    for (header, value) in answer.headers() {
        if header == LOCATION {
            if let Ok(location) = value.to_str() {
                response = response.header(LOCATION, rewritten(location));
            }
        } else if PASSED.contains(&header.as_str()) {
            response = response.header(header, value);
        }
    }
    response
        .body(Body::from_stream(answer.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

/// Whether every repository a request mounts a blob `from` is a plugin's.
/// The registry links a blob from any repository it holds into this one,
/// and what it holds beyond `plugins/` is none of an upload's business.
pub fn mounts_from_a_plugin(query: Option<&str>) -> bool {
    query.unwrap_or_default().split('&').all(|pair| {
        let Some(from) = pair.strip_prefix("from=") else {
            return true;
        };
        let from = from.replace("%2F", "/").replace("%2f", "/");
        from.strip_prefix("plugins/")
            .is_some_and(|repository| match repository.split_once('/') {
                Some((organisation, plugin)) => is_name(organisation) && is_name(plugin),
                None => is_name(repository),
            })
    })
}

/// W8.5 and W8.6: a live instance's files, output and events, for a deployment
/// admin's terminal, relayed to the instance's sidecar as them. The sidecar
/// answers whether the instance is live on a development deployment; this
/// holds the request to one of the three paths and the size of a change.
async fn develop(
    State(app): State<Arc<crate::admin::Admin>>,
    Path((instance, what)): Path<(String, String)>,
    request: Request,
) -> Response {
    let person = match admin(&app, request.headers()).await {
        Ok(admin) => admin.person,
        Err(refusal) => return *refusal,
    };
    let Some(plugins) = app.plugins.clone() else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "this dashboard reaches no plugin's sidecar: it needs its own address",
        );
    };
    if !crate::plugins::is_instance(&instance)
        || !matches!(what.as_str(), "files" | "output" | "events")
    {
        return refused(StatusCode::NOT_FOUND, "not a development path");
    }
    let method = request.method().clone();
    let query = request.uri().query().map(String::from);
    // A change's limit, and a little for the JSON around it.
    let body = match axum::body::to_bytes(request.into_body(), (16 << 20) + (64 << 10)).await {
        Ok(body) => body,
        Err(_) => {
            return refused(
                StatusCode::PAYLOAD_TOO_LARGE,
                "a change is at most 16 MB: a plugin's source, not its dependencies",
            )
        }
    };
    let asked = crate::plugins::Development {
        method,
        what,
        query,
        body,
    };
    plugins
        .develop(&instance, &person, asked, app.clock.now_ns())
        .await
}

/// Whether the registry holds this manifest in plugins/{name}.
async fn has_manifest(registry: &Registry, name: &str, digest: &str) -> Result<bool, String> {
    let answer = registry
        .client
        .head(format!(
            "{}/v2/plugins/{name}/manifests/{digest}",
            registry.base
        ))
        .header(
            "accept",
            "application/vnd.oci.image.manifest.v1+json, \
             application/vnd.oci.image.index.v1+json, \
             application/vnd.docker.distribution.manifest.v2+json, \
             application/vnd.docker.distribution.manifest.list.v2+json",
        )
        .send()
        .await
        .map_err(|failed| format!("the registry did not answer: {failed}"))?;
    Ok(answer.status().is_success())
}

// ── The catalogue ───────────────────────────────────────────────────────────

/// The whole catalogue, every version and every launch, live or ended.
pub(crate) async fn catalogue(app: &crate::admin::Admin) -> Result<PluginCatalogue, String> {
    catalogue_within(app, Duration::from_secs(10)).await
}

/// The instances launched and not stopped, with the plugin each runs: for
/// the home page, which names both, and a deployment admin's, which lists
/// them all. None, said in the log, when the catalogue cannot be read in
/// time, since a page that waits on the conductor is a page that hangs.
pub async fn launches(app: &crate::admin::Admin) -> Vec<PluginLaunch> {
    every_launch(app)
        .await
        .into_iter()
        .filter(|launch| launch.state == PluginLaunchState::Launched as i32)
        .collect()
}

/// Every launch, live or ended, the same way: for the home page, whose
/// status badges say an instance stopped, when and by whom.
pub async fn every_launch(app: &crate::admin::Admin) -> Vec<PluginLaunch> {
    // The launches alone (contract v28's amendment, ruling 696): no page
    // here needs a version's declaration.
    let asked = ReadPluginCatalogueRequest {
        launches_only: true,
        ..Default::default()
    };
    match pages_within(app, asked, Duration::from_secs(3)).await {
        Ok(held) => held.launches,
        Err(failed) => {
            tracing::warn!("the launched plugins could not be read: {failed}");
            Vec::new()
        }
    }
}

async fn catalogue_within(
    app: &crate::admin::Admin,
    within: Duration,
) -> Result<PluginCatalogue, String> {
    let mut held = pages_within(app, ReadPluginCatalogueRequest::default(), within).await?;
    sort_versions(&mut held);
    Ok(held)
}

/// Every page of the catalogue `asked` names, read in turn and held as one
/// (contract v28's amendment, ruling 696): the conductor answers at most
/// about 512 KiB at a time, so its answer always crosses the broker; each
/// page waits `within`.
pub(crate) async fn pages_within(
    app: &crate::admin::Admin,
    mut asked: ReadPluginCatalogueRequest,
    within: Duration,
) -> Result<PluginCatalogue, String> {
    let mut held = PluginCatalogue::default();
    for _ in 0..MOST_PAGES {
        let (_, bytes) = app
            .bus
            .call(
                PLUGIN_CATALOGUE,
                "meridian.v1.ReadPluginCatalogueRequest",
                asked.encode_to_vec(),
                None,
                Some(within),
            )
            .await
            .map_err(|failed| failed.to_string())?;
        let page = PluginCatalogue::decode(&bytes[..]).map_err(|failed| failed.to_string())?;
        held.versions.extend(page.versions);
        held.launches.extend(page.launches);
        if page.next_cursor.is_empty() || page.next_cursor == asked.cursor {
            return Ok(held);
        }
        asked.cursor = page.next_cursor;
    }
    Err(format!(
        "the catalogue ran past {MOST_PAGES} pages; read it again"
    ))
}

/// More pages than any catalogue holds: 1,000 of about 512 KiB is half a
/// gigabyte of declarations. A conductor that never ends its pages is
/// stopped here rather than read forever.
const MOST_PAGES: usize = 1000;

/// The catalogue's versions as every page, terminal and tool answer lists
/// them (the product owner, 2026-10-18): by plugin name, then SemVer 2.0
/// precedence newest first -- numeric segments as numbers, a pre-release
/// below its release.
pub fn sort_versions(held: &mut PluginCatalogue) {
    let named = |v: &meridian_domain::v1::PluginVersion| v.metadata.clone().unwrap_or_default();
    held.versions.sort_by(|a, b| {
        let (a, b) = (named(a), named(b));
        a.name
            .cmp(&b.name)
            .then_with(|| crate::registry::installed::newest_first(&a.version, &b.version))
    });
}

#[derive(serde::Deserialize)]
struct Upload {
    name: String,
    version: String,
    #[serde(default)]
    roles: Vec<String>,
    /// Read only to refuse: a plugin declares no tags (decisions/026), and a
    /// CLI built before that still sends what its pyproject names.
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    interface: bool,
    sdk_version: String,
    image_digest: String,
    /// The version's declaration, as the CLI read it from the built image
    /// (W8.1, contract v11); none from a CLI or a plugin before v11.
    #[serde(default)]
    declaration: Option<crate::declaration::Declared>,
    /// The vendor's texts from the image's `docs/` (W8.1, contract v25),
    /// each held by the conductor to the digest and size its declaration
    /// names; none from a CLI before v25.
    #[serde(default)]
    documentation: Vec<UploadedSection>,
    /// A plugin bundle's (W8.14, contract v25): the listing,
    /// `organisation/plugin`, whose image and referrers were pushed into
    /// plugins/{organisation}/{plugin}; empty for a local upload.
    #[serde(default)]
    listing: String,
    /// The registry it was listed in, `community` or `verified`.
    #[serde(default)]
    source_registry: String,
    /// The bundle's dated SigningKeyStatus, as the platform signed it.
    #[serde(default)]
    key_status: Option<serde_json::Value>,
    /// The listing statement, a DSSE envelope as JSON.
    #[serde(default)]
    listing_statement: String,
    /// The bundle's dated PluginPullStatus, as the platform signed it
    /// (contract v26, W8.14; ruling 196); none from a CLI before v26 and for
    /// a local upload.
    #[serde(default)]
    pull_status: Option<serde_json::Value>,
}

impl Upload {
    /// Where the image was pushed: plugins/{listing} for a bundle,
    /// plugins/{name} for a local upload; refused when a bundle's listing is
    /// not `organisation/plugin` naming this plugin.
    fn repository(&self) -> Result<&str, String> {
        if self.listing.is_empty() {
            return Ok(&self.name);
        }
        match self.listing.split_once('/') {
            Some((organisation, plugin))
                if is_name(organisation) && is_name(plugin) && plugin == self.name =>
            {
                Ok(&self.listing)
            }
            _ => Err(format!(
                "`{}` is not organisation/plugin naming {}",
                self.listing, self.name
            )),
        }
    }
}

/// One section's text as the CLI read it from the built image.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadedSection {
    section: String,
    markdown: String,
}

async fn upload(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (person, upload): (Admin, Upload) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let Some(registry) = &app.registry else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "this deployment runs no registry",
        );
    };
    if !is_name(&upload.name) {
        return refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("`{}` is not a plugin's name", upload.name),
        );
    }
    if !upload.tags.is_empty() {
        return refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "{} {} declares tags ({}); a plugin declares none, and a person's access to \
                 it is read or write, the same for every plugin (decisions/026). Remove \
                 `tags` from [tool.meridian]",
                upload.name,
                upload.version,
                upload.tags.join(", ")
            ),
        );
    }
    let repository = match upload.repository() {
        Ok(repository) => repository.to_string(),
        Err(why) => return refused(StatusCode::UNPROCESSABLE_ENTITY, why),
    };
    if !upload.listing.is_empty()
        && (upload.source_registry.is_empty() || upload.key_status.is_none())
    {
        return refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            "a plugin bundle names its source registry and carries its key status",
        );
    }
    // The image first: a version recorded for an image nobody pushed would be
    // a launch waiting to fail.
    match has_manifest(registry, &repository, &upload.image_digest).await {
        Ok(true) => {}
        Ok(false) => {
            return refused(
                StatusCode::CONFLICT,
                format!(
                    "{} is not a manifest in plugins/{repository}; push the image first",
                    upload.image_digest
                ),
            )
        }
        Err(failed) => return refused(StatusCode::BAD_GATEWAY, failed),
    }
    let declaration = match upload
        .declaration
        .as_ref()
        .map(crate::declaration::from_json)
    {
        None => None,
        Some(Ok(declaration)) => Some(declaration),
        Some(Err(why)) => return refused(StatusCode::UNPROCESSABLE_ENTITY, why),
    };
    let documentation: Vec<meridian_domain::v1::DocumentationText> = upload
        .documentation
        .into_iter()
        .map(|text| meridian_domain::v1::DocumentationText {
            section: text.section,
            markdown: text.markdown,
        })
        .collect();
    // Ruling 176: a false claim or hostile text in the vendor's
    // documentation or declaration refuses the upload, naming the rule;
    // every other match is kept, and screened where it is shown.
    if let Some(refusal) =
        crate::documentation::upload_refused(&documentation, declaration.as_ref())
    {
        return refused(StatusCode::UNPROCESSABLE_ENTITY, refusal);
    }
    let request = RecordPluginUploadRequest {
        metadata: Some(PluginMetadata {
            name: upload.name,
            version: upload.version,
            roles: upload.roles,
            interface: upload.interface,
            sdk_version: upload.sdk_version,
            declaration,
        }),
        image_digest: upload.image_digest,
        documentation,
        listing: upload.listing,
        source_registry: upload.source_registry,
        key_status: upload
            .key_status
            .map(|status| status.to_string())
            .unwrap_or_default(),
        listing_statement: upload.listing_statement,
        pull_status: upload
            .pull_status
            .map(|status| status.to_string())
            .unwrap_or_default(),
    };
    let recorded: Result<PluginVersion, String> = ask(
        &app,
        &person,
        RECORD_PLUGIN_UPLOAD,
        "meridian.v1.RecordPluginUploadRequest",
        request,
        Duration::from_secs(10),
    )
    .await;
    match recorded {
        Ok(version) => {
            let metadata = version.metadata.unwrap_or_default();
            json(
                StatusCode::CREATED,
                serde_json::json!({
                    "name": metadata.name,
                    "version": metadata.version,
                    "image_digest": version.image_digest,
                    "uploaded_by": version.uploaded_by,
                    "uploaded_at": rfc3339(version.uploaded_at_ns),
                }),
            )
        }
        Err(reason) if reason.contains("already recorded") => refused(StatusCode::CONFLICT, reason),
        Err(reason) => refused(StatusCode::UNPROCESSABLE_ENTITY, reason),
    }
}

fn state_name(state: i32) -> &'static str {
    match PluginLaunchState::try_from(state) {
        Ok(PluginLaunchState::Launched) => "launched",
        Ok(PluginLaunchState::Stopped) => "stopped",
        Ok(PluginLaunchState::Failed) => "failed",
        _ => "unknown",
    }
}

/// The book's health per account, every page read (W9.10, contract v25;
/// ruling 155), for a deployment admin's terminal: each account's journal,
/// the entries a command replays after its last snapshot, and when that was
/// taken. A count about the book's own working, never an account's data.
async fn book_health(State(app): State<Arc<crate::admin::Admin>>, headers: HeaderMap) -> Response {
    let admin = match admin(&app, &headers).await {
        Ok(admin) => admin,
        Err(refusal) => return *refusal,
    };
    let mut accounts = Vec::new();
    let mut cursor = String::new();
    loop {
        let page: meridian_domain::v1::ReadBookHealthReply = match ask(
            &app,
            &admin,
            READ_BOOK_HEALTH,
            "meridian.v1.ReadBookHealthRequest",
            meridian_domain::v1::ReadBookHealthRequest {
                account_id: String::new(),
                page_size: 1_000,
                cursor: cursor.clone(),
            },
            Duration::from_secs(20),
        )
        .await
        {
            Ok(page) => page,
            Err(failed) => return refused(StatusCode::BAD_GATEWAY, failed),
        };
        accounts.extend(
            page.accounts
                .iter()
                .map(crate::tools::book::book_health_json),
        );
        if page.next_cursor.is_empty() || accounts.len() >= 100_000 {
            break;
        }
        cursor = page.next_cursor;
    }
    json(StatusCode::OK, serde_json::json!({ "accounts": accounts }))
}

/// `GET /terminal/resilience-profile`: the resilience profile, a deployment
/// admin's read, answered as `dashboard__read_resilience_profile` answers it.
async fn resilience_profile(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
) -> Response {
    let admin = match admin(&app, &headers).await {
        Ok(admin) => admin,
        Err(refusal) => return *refusal,
    };
    let reply: Result<meridian_domain::v1::ReadResilienceProfileReply, String> = ask(
        &app,
        &admin,
        crate::admin::resilience::READ_RESILIENCE_PROFILE,
        "meridian.v1.ReadResilienceProfileRequest",
        meridian_domain::v1::ReadResilienceProfileRequest {},
        Duration::from_secs(10),
    )
    .await;
    match reply {
        Ok(reply) => json(
            StatusCode::OK,
            crate::tools::resilience::profile_json(&reply),
        ),
        Err(failed) => refused(StatusCode::BAD_GATEWAY, failed),
    }
}

/// A request the bus refused unserved, its caller's deadline passed, as 503.
fn late_refused(detail: &str) -> Option<Response> {
    let (reason, words) = meridian_bus::read_refusal(detail)?;
    (reason == meridian_pb::v1::RefusalReason::DeadlinePassed as i32)
        .then(|| refused(StatusCode::SERVICE_UNAVAILABLE, words))
}

/// A refusal framed with a status, as that status, its words and the fields
/// it named, or [`late_refused`]; none where it carries neither.
fn status_refused(detail: &str) -> Option<Response> {
    use meridian_bus::RefusalStatus;
    if let Some(late) = late_refused(detail) {
        return Some(late);
    }
    let (status, fields, words) = meridian_bus::read_refusal_status(detail)?;
    let status = match status {
        RefusalStatus::InvalidArgument => StatusCode::UNPROCESSABLE_ENTITY,
        RefusalStatus::PermissionDenied => StatusCode::FORBIDDEN,
        RefusalStatus::NotFound => StatusCode::NOT_FOUND,
        RefusalStatus::FailedPrecondition => StatusCode::CONFLICT,
        RefusalStatus::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        // Contract 31 (F-P6): an operation whose build is v32's.
        RefusalStatus::Unimplemented => StatusCode::NOT_IMPLEMENTED,
    };
    // The fields the store named, as a tool's refusal carries them in its
    // details (`fields: [{path}]`, accepted 2026-11-15; review finding 12):
    // none named, no key.
    if fields.is_empty() {
        return Some(refused(status, words));
    }
    let fields: Vec<serde_json::Value> = fields
        .iter()
        .map(|path| serde_json::json!({ "path": path }))
        .collect();
    Some(json(
        status,
        serde_json::json!({ "error": words, "fields": fields }),
    ))
}

/// A store's refusal of an act sent from the terminal, as its status, its
/// words and the fields it named: a refusal for load 429 with `retry_after_seconds` in the body
/// and a Retry-After header; one carrying a status, that status; any other
/// refusal of the store's own 409; anything else -- nothing serving, a
/// timeout -- 502.
fn store_refused(detail: String) -> Response {
    use meridian_pb::v1::RefusalReason;
    if let Some(refusal) = status_refused(&detail) {
        return refusal;
    }
    match meridian_bus::read_refusal(&detail) {
        Some((reason, words))
            if reason == RefusalReason::Overloaded as i32
                || reason == RefusalReason::RateLimited as i32 =>
        {
            let seconds = meridian_bus::refusal_retry_after(&detail)
                .unwrap_or(1)
                .max(1);
            let named = if reason == RefusalReason::Overloaded as i32 {
                "overloaded"
            } else {
                "rate_limited"
            };
            (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    (CACHE_CONTROL, "no-store".to_string()),
                    (axum::http::header::RETRY_AFTER, seconds.to_string()),
                ],
                Json(serde_json::json!({
                    "error": words,
                    "reason": named,
                    "retry_after_seconds": seconds,
                })),
            )
                .into_response()
        }
        Some((_, words)) => refused(StatusCode::CONFLICT, words),
        None => refused(StatusCode::BAD_GATEWAY, detail),
    }
}

/// A move's or a split's note as every act's: given, and at most 2,000
/// characters.
fn reasoned(note: &str) -> Result<(), Box<Response>> {
    if note.trim().is_empty() {
        return Err(Box::new(refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            "note: say why; it is kept with the record as its reason",
        )));
    }
    if !crate::tools::resilience::check_note_len(note) {
        return Err(Box::new(refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            "note: at most 2,000 characters",
        )));
    }
    Ok(())
}

/// A name in a terminal act's body, read as the tools read their own
/// (`mcp::instruments::text`): trimmed, and refused naming its field where
/// nothing is left. An untrimmed partition would else be taken for a lake
/// range and sent to the wrong store (review finding 12).
fn named(field: &str, said: &str, hint: &str) -> Result<String, Box<Response>> {
    let name = said.trim();
    if name.is_empty() {
        return Err(Box::new(refused(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("{field}: {hint}"),
        )));
    }
    Ok(name.to_string())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadResilience {
    #[serde(default)]
    page_size: u32,
    #[serde(default)]
    cursor: String,
}

/// `GET /terminal/resilience` (ReadResilienceFromTerminal): the members,
/// partitions and history, answered as `dashboard__read_resilience`
/// answers them; `page_size` and `cursor` as the tool takes them.
async fn resilience(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    asked: Result<axum::extract::Query<ReadResilience>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let admin = match admin(&app, &headers).await {
        Ok(admin) => admin,
        Err(refusal) => return *refusal,
    };
    let asked = match asked {
        Ok(axum::extract::Query(asked)) if asked.page_size <= 200 => asked,
        Ok(_) => return refused(StatusCode::UNPROCESSABLE_ENTITY, "page_size: 0 to 200"),
        Err(failed) => return refused(StatusCode::UNPROCESSABLE_ENTITY, failed.to_string()),
    };
    let reply: Result<meridian_domain::v1::ReadResilienceReply, String> = ask(
        &app,
        &admin,
        crate::admin::resilience::READ_RESILIENCE,
        "meridian.v1.ReadResilienceRequest",
        meridian_domain::v1::ReadResilienceRequest {
            page_size: asked.page_size,
            cursor: asked.cursor,
        },
        Duration::from_secs(10),
    )
    .await;
    match reply {
        Ok(reply) => json(
            StatusCode::OK,
            crate::tools::resilience::resilience_json(&reply),
        ),
        Err(failed) => store_refused(failed),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SplitPartition {
    partition: String,
    note: String,
}

/// `POST /terminal/partitions/split` (SplitPartitionFromTerminal): a lake
/// range halved, answered as `dashboard__split_partition` answers it.
async fn split_partition(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (admin, asked): (Admin, SplitPartition) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let partition = match named("partition", &asked.partition, "name the range") {
        Ok(partition) => partition,
        Err(refusal) => return *refusal,
    };
    if let Err(refusal) = reasoned(&asked.note) {
        return *refusal;
    }
    let reply: Result<meridian_domain::v1::SplitPartitionReply, String> = ask(
        &app,
        &admin,
        crate::tools::resilience::SPLIT_PARTITION,
        "meridian.v1.SplitPartitionRequest",
        meridian_domain::v1::SplitPartitionRequest {
            partition,
            reason: asked.note,
        },
        Duration::from_secs(20),
    )
    .await;
    match reply {
        Ok(meridian_domain::v1::SplitPartitionReply { split: Some(split) }) => json(
            StatusCode::OK,
            serde_json::json!({ "split": crate::tools::resilience::split_json(&split) }),
        ),
        Ok(_) => refused(
            StatusCode::BAD_GATEWAY,
            "the lake answered no split: read the Resilience history before asking again",
        ),
        Err(failed) => store_refused(failed),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MovePartition {
    partition: String,
    target_group: u32,
    note: String,
}

/// `POST /terminal/partitions/move` (MovePartitionFromTerminal): a lake
/// range or a book partition moved to another writer group, sent to the
/// store that holds it and answered as `dashboard__move_partition` answers
/// it: begun.
async fn move_partition(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (admin, asked): (Admin, MovePartition) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let partition = match named("partition", &asked.partition, "name the partition") {
        Ok(partition) => partition,
        Err(refusal) => return *refusal,
    };
    if let Err(refusal) = reasoned(&asked.note) {
        return *refusal;
    }
    use crate::tools::resilience::{
        move_began_book, move_began_lake, moving_json, MoveRequest, MOVE_BOOK_PARTITION,
        MOVE_LAKE_PARTITION,
    };
    let began = match MoveRequest::new(partition.clone(), asked.target_group, asked.note) {
        MoveRequest::Book(request) => ask::<meridian_domain::v1::MoveBookPartitionReply>(
            &app,
            &admin,
            MOVE_BOOK_PARTITION,
            "meridian.v1.MoveBookPartitionRequest",
            request,
            Duration::from_secs(20),
        )
        .await
        .map(move_began_book),
        MoveRequest::Lake(request) => ask::<meridian_domain::v1::MoveLakePartitionReply>(
            &app,
            &admin,
            MOVE_LAKE_PARTITION,
            "meridian.v1.MoveLakePartitionRequest",
            request,
            Duration::from_secs(20),
        )
        .await
        .map(move_began_lake),
    };
    match began {
        Ok((from_group, started_at_ns)) => json(
            StatusCode::OK,
            serde_json::json!({ "move": moving_json(&partition, from_group, started_at_ns) }),
        ),
        Err(failed) => store_refused(failed),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveAccount {
    account_id: String,
    target_partition: String,
    note: String,
}

/// `POST /terminal/accounts/move` (MoveAccountFromTerminal): an account
/// continued in another book partition, answered as
/// `dashboard__move_account` answers it: the move as recorded.
async fn move_account(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (admin, asked): (Admin, MoveAccount) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let (account_id, target_partition) = match (
        named("account_id", &asked.account_id, "name it"),
        named("target_partition", &asked.target_partition, "name it"),
    ) {
        (Ok(account), Ok(partition)) => (account, partition),
        (Err(refusal), _) | (_, Err(refusal)) => return *refusal,
    };
    if let Err(refusal) = reasoned(&asked.note) {
        return *refusal;
    }
    let reply: Result<meridian_domain::v1::MoveAccountReply, String> = ask(
        &app,
        &admin,
        crate::tools::resilience::MOVE_ACCOUNT,
        "meridian.v1.MoveAccountRequest",
        meridian_domain::v1::MoveAccountRequest {
            account_id,
            target_partition,
            reason: asked.note,
            idempotency_key: crate::act_key(),
        },
        Duration::from_secs(20),
    )
    .await;
    match reply {
        Ok(meridian_domain::v1::MoveAccountReply { moved: Some(moved) }) => json(
            StatusCode::OK,
            serde_json::json!({ "moved": crate::tools::resilience::account_moved_json(&moved) }),
        ),
        Ok(_) => refused(
            StatusCode::BAD_GATEWAY,
            "the book answered no move: read the Resilience history before asking again",
        ),
        Err(failed) => store_refused(failed),
    }
}

async fn list(State(app): State<Arc<crate::admin::Admin>>, headers: HeaderMap) -> Response {
    let person: Result<Admin, ()> = match admin(&app, &headers).await {
        Ok(admin) => Ok(admin),
        Err(refusal) => return *refusal,
    };
    let held = match catalogue(&app).await {
        Ok(held) => held,
        Err(failed) => return refused(StatusCode::BAD_GATEWAY, failed),
    };
    // Contract v26 (W8.2, W8.12): a registry version's source and its pull,
    // and each launch running a pulled version whether it was kept.
    let listings = match &person {
        Ok(admin) => crate::registry::every_listing(&app, &admin.person.subject)
            .await
            .unwrap_or_default(),
        Err(_) => Vec::new(),
    };
    let pull_of = |version: &PluginVersion| {
        let m = version.metadata.clone().unwrap_or_default();
        listings
            .iter()
            .find(|l| !version.listing.is_empty() && l.listing == version.listing)
            .and_then(|l| {
                l.versions
                    .iter()
                    .find(|v| v.version == m.version && v.registry == version.source_registry)
            })
            .and_then(|v| v.pull.clone())
            .filter(|pull| pull.restored_at_ns == 0)
    };
    let pull_json = |pull: &meridian_domain::v1::PluginPull| {
        serde_json::json!({
            "kind": match meridian_domain::v1::PullReasonKind::try_from(pull.kind) {
                Ok(meridian_domain::v1::PullReasonKind::CopyrightNotice) => "copyright_notice",
                _ => "terms_breach",
            },
            "reason": pull.reason,
            "pulled_at_ns": pull.pulled_at_ns.to_string(),
            "warning": format!("pulled: {}", crate::registry::pull_kind(pull)),
        })
    };
    let versions: Vec<serde_json::Value> = held
        .versions
        .iter()
        .map(|version| {
            let m = version.metadata.clone().unwrap_or_default();
            serde_json::json!({
                "name": m.name, "version": m.version, "roles": m.roles,
                "interface": m.interface, "sdk_version": m.sdk_version,
                "image_digest": version.image_digest,
                "declaration": m.declaration.as_ref().map(crate::declaration::to_json),
                "source_registry": version.source_registry,
                "listing": version.listing,
                "pull": pull_of(version).as_ref().map(pull_json),
            })
        })
        .collect();
    let launches: Vec<serde_json::Value> = held
        .launches
        .iter()
        .map(|launch| {
            let running = held.versions.iter().find(|v| {
                v.metadata
                    .as_ref()
                    .is_some_and(|m| m.name == launch.name && m.version == launch.version)
            });
            let pulled = running.and_then(&pull_of);
            serde_json::json!({
                "instance_id": launch.instance_id, "name": launch.name,
                "version": launch.version, "state": state_name(launch.state),
                "failure": launch.failure, "live": launch.live,
                "pull_kept": pulled.as_ref().map(|_| {
                    running.is_some_and(|v| crate::registry::pull_warning(launch, v, &listings).is_none())
                }),
                // As its launch asked (contract v30, W8.3), read back by
                // `meridian plugin list`: its own share at its sidecar, null
                // for the deployment's, and its shards and standby pod.
                "limits": launch.limits.as_ref().map(|l| serde_json::json!({
                    "in_flight": l.in_flight,
                    "requests_per_second": l.requests_per_second,
                    "answer_mib": l.answer_mib,
                })),
                "shards": launch.shards,
                "standby": launch.standby,
                // Its own storage copied into its shared storage before it
                // first ran as several pods (item 30; item 70); null for
                // none.
                "storage_copied": launch.storage_copied.as_ref().map(|c| serde_json::json!({
                    "from_claim": c.from_claim,
                    "to_claim": c.to_claim,
                    "at_ns": c.at_ns,
                    "launched_by": c.launched_by,
                })),
            })
        })
        .collect();
    json(
        StatusCode::OK,
        serde_json::json!({ "versions": versions, "launches": launches }),
    )
}

/// A launch's own share at its sidecar (contract v30, W8.3; the
/// resilience spec's section 10a; ruled 2026-11-11), from what was entered:
/// each a whole number above 0, or empty for the chart's sidecar.limits.
/// None where every one is empty. Refused naming the first that is not.
pub fn sidecar_limits(
    in_flight: &str,
    requests_per_second: &str,
    answer_mib: &str,
) -> Result<Option<meridian_domain::v1::SidecarLimits>, String> {
    let said = |value: &str, name: &str| -> Result<u32, String> {
        match value.trim() {
            "" => Ok(0),
            text => text
                .parse::<u32>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("limits.{name} is {text:?}: a whole number above 0, or empty for the deployment's")),
        }
    };
    let limits = meridian_domain::v1::SidecarLimits {
        in_flight: said(in_flight, "in_flight")?,
        requests_per_second: said(requests_per_second, "requests_per_second")?,
        answer_mib: said(answer_mib, "answer_mib")?,
        // The lake write share (approved 2026-11-12) is 3d's: the sheet
        // asks none, so the chart's.
        write_mib_per_second: 0,
    };
    Ok((limits != meridian_domain::v1::SidecarLimits::default()).then_some(limits))
}

/// A launch's limits as the terminal sends them (contract v30): each
/// optional, 0 or absent for the chart's.
#[derive(serde::Deserialize, Default)]
struct LaunchLimits {
    #[serde(default)]
    in_flight: u32,
    #[serde(default)]
    requests_per_second: u32,
    #[serde(default)]
    answer_mib: u32,
}

#[derive(serde::Deserialize)]
struct Launch {
    name: String,
    version: String,
    instance_id: String,
    #[serde(default)]
    approved_roles: Vec<String>,
    /// In the live shape; the launcher refuses it on a deployment not
    /// installed for development (W8.3).
    #[serde(default)]
    live: bool,
    /// Why, kept with the launch (contract v17); the CLI sends none yet.
    #[serde(default)]
    note: String,
    /// Its own share at its sidecar (contract v30); none for the chart's.
    #[serde(default)]
    limits: Option<LaunchLimits>,
    /// Its shards and standby pod (contract v30, W8.3; `meridian plugin
    /// launch --shards`, `--standby`, approved by 1057 and 1060): kept on
    /// the launch, the launcher still running one pod (3d builds them).
    #[serde(default)]
    shards: u32,
    #[serde(default)]
    standby: bool,
}

async fn launch(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (person, asked): (Admin, Launch) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let request = LaunchPluginRequest {
        name: asked.name,
        version: asked.version,
        instance_id: asked.instance_id,
        approved_roles: asked.approved_roles,
        live: asked.live,
        note: asked.note,
        // Its own share at its sidecar (contract v30; ruled 2026-11-11).
        limits: asked
            .limits
            .map(|l| meridian_domain::v1::SidecarLimits {
                in_flight: l.in_flight,
                requests_per_second: l.requests_per_second,
                answer_mib: l.answer_mib,
                // The lake write share (approved 2026-11-12) is 3d's.
                write_mib_per_second: 0,
            })
            .filter(|l| *l != meridian_domain::v1::SidecarLimits::default()),
        // Contract v30's shards and standby (W8.3), kept on the launch;
        // the pods are 3d's.
        shards: asked.shards,
        standby: asked.standby,
        approved_egress_hosts: Vec::new(),
    };
    // Past the conductor's three asks of the launcher, so its answer arrives.
    let launched: Result<PluginLaunch, String> = ask(
        &app,
        &person,
        LAUNCH_PLUGIN,
        "meridian.v1.LaunchPluginRequest",
        request,
        Duration::from_secs(70),
    )
    .await;
    // A refusal framed with a status (a storage refusal, shards past
    // most_shards) as a store's refusal of any other terminal act: its
    // status, its words and the fields it named (the CLI's follow-up,
    // 2026-11-17).
    if let Err(reason) = &launched {
        if let Some(refusal) = status_refused(reason) {
            return refusal;
        }
    }
    match launched {
        Ok(launch) => json(
            StatusCode::CREATED,
            serde_json::json!({ "instance_id": launch.instance_id, "state": state_name(launch.state) }),
        ),
        Err(reason) if reason.contains("not in the catalogue") => {
            refused(StatusCode::NOT_FOUND, reason)
        }
        Err(reason) if reason.contains("no approval") || reason.contains("already launched") => {
            refused(StatusCode::CONFLICT, reason)
        }
        Err(reason) if reason.contains("launcher") => refused(StatusCode::BAD_GATEWAY, reason),
        Err(reason) => refused(StatusCode::UNPROCESSABLE_ENTITY, reason),
    }
}

#[derive(serde::Deserialize)]
struct Stop {
    instance_id: String,
    /// Why, kept with the stop (contract v17); the CLI sends none yet.
    #[serde(default)]
    note: String,
}

async fn stop(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (person, asked): (Admin, Stop) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let stopped: Result<PluginLaunch, String> = ask(
        &app,
        &person,
        STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: asked.instance_id,
            note: asked.note,
        },
        Duration::from_secs(40),
    )
    .await;
    match stopped {
        Ok(launch) => json(
            StatusCode::OK,
            serde_json::json!({ "instance_id": launch.instance_id, "state": state_name(launch.state) }),
        ),
        Err(reason) if reason.contains("is live") => refused(StatusCode::NOT_FOUND, reason),
        Err(reason) => refused(StatusCode::BAD_GATEWAY, reason),
    }
}

/// A registry act's refusal as the terminal reads it: 403 for permission,
/// 400 for an argument, each naming its fields; [`late_refused`]; otherwise
/// 409, the check or the floor that stopped it, nothing moved.
fn registry_refused(reason: &str) -> Response {
    if let Some(late) = late_refused(reason) {
        return late;
    }
    match meridian_bus::read_refusal_status(reason) {
        Some((status, fields, words)) => json(
            match status {
                meridian_bus::RefusalStatus::PermissionDenied => StatusCode::FORBIDDEN,
                meridian_bus::RefusalStatus::InvalidArgument => StatusCode::BAD_REQUEST,
                meridian_bus::RefusalStatus::NotFound => StatusCode::NOT_FOUND,
                // Contract v29 (616): as the deployment stands, nothing moved.
                meridian_bus::RefusalStatus::FailedPrecondition => StatusCode::CONFLICT,
                meridian_bus::RefusalStatus::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                // Contract 31 (F-P6): an operation whose build is v32's.
                meridian_bus::RefusalStatus::Unimplemented => StatusCode::NOT_IMPLEMENTED,
            },
            serde_json::json!({"error": words, "fields": fields}),
        ),
        None => {
            let words = meridian_bus::read_refusal(reason).map_or(reason, |(_, words)| words);
            refused(StatusCode::CONFLICT, words)
        }
    }
}

/// The words of a note a registry act requires, or the refusal naming it.
fn noted(note: &str) -> Result<String, Box<Response>> {
    let note = note.trim();
    if note.is_empty() {
        return Err(Box::new(json(
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error": "note: say why", "fields": ["note"]}),
        )));
    }
    Ok(note.to_string())
}

#[derive(serde::Deserialize)]
struct Install {
    listing: String,
    version: String,
    #[serde(default)]
    registry: String,
    #[serde(default)]
    note: String,
    /// A pack's member installed on its own (W8.10; contract v27): the
    /// pack, `organisation/pack`, its install record names.
    #[serde(default)]
    pack: String,
}

/// InstallPluginFromTerminal (contract v26, W8.10): JSON the dashboard
/// turns into InstallPlugin for the deployment admin, under their
/// delegation.
async fn install(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (person, asked): (Admin, Install) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let note = match noted(&asked.note) {
        Ok(note) => note,
        Err(refusal) => return *refusal,
    };
    // A job (v32 item 20): answered at once with the job; 202 while it
    // runs, its listing showing when it ends.
    let started: Result<meridian_domain::v1::PluginInstall, String> = ask(
        &app,
        &person,
        crate::registry::INSTALL_PLUGIN,
        "meridian.v1.InstallPluginRequest",
        meridian_domain::v1::InstallPluginRequest {
            listing: asked.listing,
            version: asked.version,
            registry: if asked.registry.is_empty() {
                "community".into()
            } else {
                asked.registry
            },
            note,
            pack: asked.pack.trim().to_string(),
        },
        crate::registry::install_jobs::STARTING,
    )
    .await;
    use meridian_domain::v1::PluginInstallState;
    match started {
        Ok(install) if install.state == PluginInstallState::Failed as i32 => {
            registry_refused(&install.reason)
        }
        Ok(install) => {
            let status = if install.state == PluginInstallState::Installing as i32 {
                StatusCode::ACCEPTED
            } else {
                StatusCode::CREATED
            };
            json(
                status,
                serde_json::json!({
                    "name": install.listing.split_once('/').map_or(install.listing.as_str(), |(_, p)| p),
                    "version": install.version,
                    "listing": install.listing,
                    "source_registry": install.registry,
                    "install": crate::registry::install_jobs::install_json(&install),
                }),
            )
        }
        Err(reason) => registry_refused(&reason),
    }
}

// ── Starter packs from the terminal (W8.18, W8.19) ─────────────────────

/// A pack as the terminal names it (ruling 401): a bare name is
/// `open-meridian/<name>`.
fn pack_named(name: &str) -> String {
    let name = name.trim();
    if name.contains('/') {
        name.to_string()
    } else {
        format!("open-meridian/{name}")
    }
}

/// ListPacksFromTerminal: `meridian plugin pack list`, Browse's view with
/// each pack's state here.
async fn list_packs(State(app): State<Arc<crate::admin::Admin>>, headers: HeaderMap) -> Response {
    use crate::registry::packs;
    let person = match admin(&app, &headers).await {
        Ok(person) => person,
        Err(refusal) => return *refusal,
    };
    let reply: Result<meridian_domain::v1::ListRegistryPacksReply, String> = ask(
        &app,
        &person,
        packs::REGISTRY_PACKS,
        "meridian.v1.ListRegistryPacksRequest",
        meridian_domain::v1::ListRegistryPacksRequest {
            page_size: 200,
            ..Default::default()
        },
        Duration::from_secs(10),
    )
    .await;
    let reply = match reply {
        Ok(reply) => reply,
        Err(reason) => return registry_refused(&reason),
    };
    let mut lines = Vec::new();
    for pack in &reply.packs {
        let mut line = packs::pack_json(pack);
        let status: Result<meridian_domain::v1::PackStatus, String> = ask(
            &app,
            &person,
            packs::READ_PACK,
            "meridian.v1.ReadPackRequest",
            meridian_domain::v1::ReadPackRequest {
                pack: pack.pack.clone(),
            },
            Duration::from_secs(10),
        )
        .await;
        if let Ok(status) = status {
            line["state"] = serde_json::json!(packs::pack_state_key(&status));
            line["said"] = serde_json::json!(packs::deployment_state(&status));
            line["installed_revision"] = serde_json::json!(status.installed_revision);
        }
        lines.push(line);
    }
    json(
        StatusCode::OK,
        serde_json::json!({"packs": lines, "catalogue_pulled_at_ns": reply.catalogue_pulled_at_ns}),
    )
}

/// ReadPackFromTerminal: `meridian plugin pack show`, the checklist.
async fn read_pack(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    Path((organisation, pack)): Path<(String, String)>,
) -> Response {
    let person = match admin(&app, &headers).await {
        Ok(person) => person,
        Err(refusal) => return *refusal,
    };
    let records = match app.records.current(app.clock.now_ns()) {
        Ok(records) => records,
        Err(stale) => return refused(StatusCode::SERVICE_UNAVAILABLE, stale.to_string()),
    };
    let name = format!("{organisation}/{pack}");
    match crate::registry::packs::checklist(&app, &person.person.subject, &name, &records).await {
        // As `dashboard__read_pack` answers it, `setup_href` and all.
        Ok(checklist) => json(
            StatusCode::OK,
            crate::registry::packs::checklist_json(&checklist),
        ),
        Err(reason) => refused(StatusCode::NOT_FOUND, reason),
    }
}

#[derive(serde::Deserialize)]
struct InstallPack {
    pack: String,
    /// The members whole, where given; else the pack's defaults with these.
    #[serde(default)]
    members: Option<Vec<String>>,
    #[serde(default)]
    with: Vec<String>,
    #[serde(default)]
    without: Vec<String>,
    /// The revision read; the catalogue's latest where absent.
    #[serde(default)]
    revision: u64,
    #[serde(default)]
    note: String,
}

/// InstallPackFromTerminal: `meridian plugin install --pack`, JSON the
/// dashboard turns into InstallPack; a name that is not a member refused
/// before anything moves.
async fn install_pack(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    use crate::registry::packs;
    let (person, asked): (Admin, InstallPack) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let note = match noted(&asked.note) {
        Ok(note) => note,
        Err(refusal) => return *refusal,
    };
    let name = pack_named(&asked.pack);
    let held: Result<meridian_domain::v1::ListRegistryPacksReply, String> = ask(
        &app,
        &person,
        packs::REGISTRY_PACKS,
        "meridian.v1.ListRegistryPacksRequest",
        meridian_domain::v1::ListRegistryPacksRequest {
            pack: name.clone(),
            page_size: 1,
            ..Default::default()
        },
        Duration::from_secs(10),
    )
    .await;
    let Some(pack) = held.ok().and_then(|reply| reply.packs.into_iter().next()) else {
        return json(
            StatusCode::NOT_FOUND,
            serde_json::json!({"error": format!("no starter pack {name} is offered in the catalogue"),
                               "fields": ["pack"]}),
        );
    };
    let members = match packs::ticked(&pack, asked.members.as_deref(), &asked.with, &asked.without)
    {
        Ok(members) => members,
        Err((path, words)) => {
            return json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error": words, "fields": [path]}),
            )
        }
    };
    let revision = if asked.revision > 0 {
        asked.revision
    } else {
        pack.revision.as_ref().map_or(0, |r| r.revision)
    };
    let installed: Result<meridian_domain::v1::PackInstall, String> = ask(
        &app,
        &person,
        packs::INSTALL_PACK,
        "meridian.v1.InstallPackRequest",
        meridian_domain::v1::InstallPackRequest {
            pack: name,
            revision,
            members,
            note,
        },
        Duration::from_secs(30),
    )
    .await;
    match installed {
        Ok(answer) => json(StatusCode::CREATED, packs::install_json(&answer)),
        Err(reason) => registry_refused(&reason),
    }
}

#[derive(serde::Deserialize)]
struct PackNote {
    pack: String,
    #[serde(default)]
    note: String,
}

/// UpdatePackFromTerminal: `meridian plugin pack update`.
async fn update_pack(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    pack_act(&app, &headers, &body, true).await
}

/// RemovePackFromTerminal: `meridian plugin pack remove`; every member
/// stays installed and running.
async fn remove_pack(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    pack_act(&app, &headers, &body, false).await
}

async fn pack_act(
    app: &crate::admin::Admin,
    headers: &HeaderMap,
    body: &[u8],
    update: bool,
) -> Response {
    use crate::registry::packs;
    let (person, asked): (Admin, PackNote) = match admin_asking(app, headers, body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let note = match noted(&asked.note) {
        Ok(note) => note,
        Err(refusal) => return *refusal,
    };
    let pack = pack_named(&asked.pack);
    let done: Result<meridian_domain::v1::PackStatus, String> = if update {
        ask(
            app,
            &person,
            packs::UPDATE_PACK,
            "meridian.v1.UpdatePackRequest",
            meridian_domain::v1::UpdatePackRequest { pack, note },
            crate::registry::INSTALLING,
        )
        .await
    } else {
        ask(
            app,
            &person,
            packs::REMOVE_PACK,
            "meridian.v1.RemovePackRequest",
            meridian_domain::v1::RemovePackRequest { pack, note },
            Duration::from_secs(10),
        )
        .await
    };
    match done {
        Ok(status) => json(StatusCode::OK, packs::status_json(&status)),
        Err(reason) => registry_refused(&reason),
    }
}

#[derive(serde::Deserialize)]
struct Update {
    instance_id: String,
    /// Empty: the newest version the instance's source registry offers.
    #[serde(default)]
    version: String,
    /// A local instance moved to a listing (W8.11).
    #[serde(default)]
    listing: String,
    #[serde(default)]
    approved_roles: Vec<String>,
    #[serde(default)]
    note: String,
}

/// UpdatePluginFromTerminal (contract v26, W8.11).
async fn update(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (person, asked): (Admin, Update) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let note = match noted(&asked.note) {
        Ok(note) => note,
        Err(refusal) => return *refusal,
    };
    let mut version = asked.version.trim().to_string();
    if version.is_empty() {
        // The newest its source registry offers above what it runs.
        let held = match catalogue(&app).await {
            Ok(held) => held,
            Err(failed) => return refused(StatusCode::BAD_GATEWAY, failed),
        };
        let Some(launch) = held
            .launches
            .iter()
            .find(|l| l.instance_id == asked.instance_id)
        else {
            return refused(
                StatusCode::NOT_FOUND,
                format!("no instance {} in the catalogue", asked.instance_id),
            );
        };
        let running = held.versions.iter().find(|v| {
            v.metadata
                .as_ref()
                .is_some_and(|m| m.name == launch.name && m.version == launch.version)
        });
        let listings = crate::registry::every_listing(&app, &person.person.subject)
            .await
            .unwrap_or_default();
        match running.and_then(|v| crate::registry::update_for(v, &launch.version, &listings)) {
            Some(newer) => version = newer.version.clone(),
            None => {
                return refused(
                    StatusCode::CONFLICT,
                    format!(
                        "{} runs the newest version its source registry offers",
                        asked.instance_id
                    ),
                )
            }
        }
    }
    let moved: Result<PluginLaunch, String> = ask(
        &app,
        &person,
        crate::registry::UPDATE_PLUGIN,
        "meridian.v1.UpdatePluginRequest",
        meridian_domain::v1::UpdatePluginRequest {
            instance_id: asked.instance_id,
            listing: asked.listing,
            version,
            approved_roles: asked.approved_roles,
            note,
            approved_egress_hosts: Vec::new(),
        },
        Duration::from_secs(140),
    )
    .await;
    match moved {
        Ok(launch) => json(
            StatusCode::OK,
            serde_json::json!({
                "instance_id": launch.instance_id, "version": launch.version,
                "state": state_name(launch.state),
            }),
        ),
        Err(reason) => registry_refused(&reason),
    }
}

#[derive(serde::Deserialize)]
struct Retire {
    name: String,
    version: String,
    #[serde(default)]
    note: String,
}

/// RetirePluginVersionFromTerminal (contract v26, W8.15).
async fn retire(
    State(app): State<Arc<crate::admin::Admin>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (person, asked): (Admin, Retire) = match admin_asking(&app, &headers, &body).await {
        Ok(asked) => asked,
        Err(refusal) => return *refusal,
    };
    let note = match noted(&asked.note) {
        Ok(note) => note,
        Err(refusal) => return *refusal,
    };
    let retired: Result<PluginVersion, String> = ask(
        &app,
        &person,
        RETIRE_PLUGIN_VERSION,
        "meridian.v1.RetirePluginVersionRequest",
        meridian_domain::v1::RetirePluginVersionRequest {
            name: asked.name,
            version: asked.version,
            note,
        },
        Duration::from_secs(20),
    )
    .await;
    match retired {
        Ok(version) => {
            let m = version.metadata.clone().unwrap_or_default();
            json(
                StatusCode::OK,
                serde_json::json!({
                    "name": m.name, "version": m.version,
                    "retired_by": version.retired_by,
                    "retired_at_ns": version.retired_at_ns.to_string(),
                }),
            )
        }
        Err(reason) if reason.contains("not in the catalogue") => {
            refused(StatusCode::NOT_FOUND, reason)
        }
        Err(reason) => refused(StatusCode::CONFLICT, reason),
    }
}

#[cfg(test)]
#[path = "catalogue_refused_tests.rs"]
mod refused_tests;
