//! A person's way to a plugin's page (W6.9, decisions/014 and 021).
//!
//! Each plugin instance's page has an origin of its own,
//! `{instance}.plugins.{dashboard-host}`, which this process also serves, so a
//! plugin's script runs with nothing of the dashboard's. A person gets there
//! from the dashboard: `/plugins/{instance}` checks they hold access on the
//! plugin and hands the browser a one-time code, which the plugin's host
//! redeems for a session of its own, bound to the dashboard session it came
//! from and ending with it.
//!
//! On the plugin's host, every request is checked again -- the session, and
//! the person's access from the records as they are now -- and then signed:
//! who they are and what they hold on this plugin, for this instance alone,
//! for 60 seconds, once. The request goes to that instance's sidecar, which
//! verifies the signature before anything reaches the plugin; this streams it
//! there and the answer back without reading either.
//!
//! What the request arrived carrying about who it is -- cookies, credentials,
//! a `Meridian-Caller` of its own -- goes no further than here, and the
//! sidecar removes the same again. So a plugin sets no cookies either: one it
//! set could never come back to it, and could only be somebody's attempt to
//! plant one. Who is asking is the assertion, every time.
//!
//! **A session carries the level chosen** (W6.9; the product owner,
//! 2026-09-30: "manage for admin, open for write, view for read"). The home
//! offers a button per level the person holds; `/plugins/{instance}?level=`
//! opens the plugin's area at that level, refused for a level not held, and
//! the plugin host's session carries it: every request there is asserted at
//! that level alone, its accounts cut to it -- none under `admin`, the read
//! and write sets under `write`, the read set under `read` -- after checking
//! the person still holds it.
//!
//! **The area** ([`crate::area`]; spec/plugin-pages-share-one-kit.md, Q3 and
//! Q5). `/plugins/{instance}` is a dashboard page drawing the one header --
//! the plugin's name, the way back, the person -- and one tab row, the pages
//! the plugin declared at the session's level, around the page in a seamless
//! frame, which enters the plugin's host through `/plugins/{instance}/enter`:
//! `om-framed=1` on the address, `framed: true` in a version-3 message, and
//! the frame the viewport's height under the dashboard's chrome (every page
//! fits one screen: the frame is the page's height budget), so the
//! dashboard's heading and tab row are the only ones; the page's header
//! actions (`meridian:actions`) are drawn in the area's head, and its status
//! dot (`meridian:status`, kit 0.7.0) right after the plugin's name title.
//! Under Manage, the dashboard draws two tabs itself, first, not framed:
//! Summary, the plugin's status (`crate::admin::summary_tab`), where Manage
//! opens, and Settings, its settings form (`crate::admin::settings_tab`).
//! The person's theme reaches the page as meridian-ui reads it: on first load
//! as `om-scheme`, `om-mode` and `om-direction` on the page's address, and on
//! change, and on every load of the frame, as the `meridian:theme` message
//! the header's script sends to the plugin's origin alone. A plugin's page
//! may be framed by the dashboard and by nothing else, and the dashboard's
//! own pages by nobody but the dashboard. In a window of its own
//! (`om-framed=0`), a page draws its own heading.
//!
//! **The kit** is served at `/.meridian/ui/<version>/` on every plugin host
//! (Q2), on the plugin's own origin, to anybody: it is the same static files
//! for everyone, and a page links it before anything else is asked. A page
//! asking for any `0.x` is answered with the newest `0.x` the image carries
//! ([`crate::kit`]).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::header::{ACCEPT, CACHE_CONTROL, CONTENT_TYPE, HOST, RETRY_AFTER, SET_COOKIE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use meridian_access::{button, level_name, parse_level, AccessLevel};
use meridian_pb::v1::CallerClaims;
use prost::Message;

use crate::admin::Admin;
use crate::admin::{redirect, refused, SESSION_COOKIE};
use crate::clock::SECOND_NS;
use crate::delegation::Delegations;
use crate::html::{escape, page};
use crate::in_flight::{kind, InFlightStore, InMemory};
use crate::session::{cookie, set_cookie};
use crate::session::{token, Sessions, SESSION_ENDED_HEADER};
use crate::signing::Signer;
use crate::terminal::Unavailable;

/// The plugin host's own session.
pub const PLUGIN_COOKIE: &str = "meridian_plugin_session";
/// Where a plugin's host redeems a code. Under a path no plugin would choose,
/// since everything else on the host is the plugin's.
pub const ENTER_PATH: &str = "/.meridian/enter";
/// The header the sidecar verifies (plans/a-person-reaches-a-plugin, ruling 2).
pub const CALLER: &str = "meridian-caller";

/// The most of a page `--print` hands back: a page, not a download.
const PAGE_MOST: usize = 8 << 20;

/// How long a code and an assertion live.
pub const CODE_NS: i64 = 60 * SECOND_NS;
const ASSERTION_NS: i64 = 60 * SECOND_NS;

/// The session a plugin host's session came from, which it ends with: a
/// browser's on the dashboard, by its token's hash (ruling 855), or a
/// delegation's, by its id -- so no token of either is kept anywhere.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Came {
    Browser(String),
    Delegation(String),
}

/// Who a session names, whichever kind it is, and what it covers when it
/// came through a delegation.
pub struct Who {
    pub subject: String,
    pub display_name: String,
    pub directory_groups: Vec<String>,
    pub covers: Option<crate::delegation::Covers>,
    /// The delegation and its client, when they came through one: named in
    /// the assertion, so the sidecar stamps it beside the person (W4.9,
    /// W6.18, contract v9).
    pub delegation: Option<Delegated>,
}

/// The delegation a person acted through, as the assertion names it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Delegated {
    pub id: String,
    pub client_name: String,
}

impl Who {
    /// What they may reach now, from the records as they are, cut to what
    /// the delegation covers when there is one.
    fn access(&self, records: &meridian_domain::v1::AccessRecords) -> meridian_access::Access {
        let access = meridian_access::person_access(records, &self.subject, &self.directory_groups);
        match &self.covers {
            Some(covers) => crate::delegation::narrow(access, covers, records),
            None => access,
        }
    }
}

impl Came {
    /// The person, if the session is still live; touched when `touching`,
    /// the request being them using it rather than a script's read. An
    /// error only when a terminal's could not be asked about, which is not
    /// the same as its having ended.
    async fn who(
        &self,
        app: &Admin,
        now_ns: i64,
        touching: bool,
    ) -> Result<Option<(Who, Option<i64>)>, Unavailable> {
        let bound = crate::admin::groups_bound(app);
        self.named(&app.sessions, &app.delegations, bound, now_ns, touching)
            .await
    }

    async fn is_live(
        &self,
        sessions: &Sessions,
        delegations: &Delegations,
        now_ns: i64,
    ) -> Result<bool, Unavailable> {
        match self {
            Came::Browser(hash) => sessions.is_live_hashed(hash, now_ns),
            Came::Delegation(id) => Ok(delegations
                .delegation(id)
                .await?
                .is_some_and(|d| d.live(now_ns))),
        }
    }
}

/// What the plugin's host needs to know about a person who came from the
/// dashboard or a terminal, and the level their session was opened at.
#[derive(Clone, Debug)]
pub struct Entered {
    came: Came,
    instance: String,
    level: AccessLevel,
    /// The prepared change the page was opened from (W6.27, contract v20):
    /// named in the claims of each request while it waits.
    prepared: String,
}

struct Code {
    came: Came,
    instance: String,
    level: AccessLevel,
    expires_at_ns: i64,
    prepared: String,
}

/// Most codes in flight at once.
const MOST_CODES: usize = 4_096;

impl Code {
    fn held(&self) -> serde_json::Value {
        serde_json::json!({
            "came": self.came,
            "instance": self.instance,
            "level": level_name(self.level),
            "expires_at_ns": self.expires_at_ns,
            "prepared": self.prepared,
        })
    }

    fn from_held(held: &serde_json::Value) -> Option<Code> {
        Some(Code {
            came: serde_json::from_value(held["came"].clone()).ok()?,
            instance: held["instance"].as_str()?.to_string(),
            level: parse_level(held["level"].as_str()?)?,
            expires_at_ns: held["expires_at_ns"].as_i64()?,
            prepared: held["prepared"].as_str().unwrap_or_default().to_string(),
        })
    }
}

pub struct Plugins {
    scheme: String,
    /// The dashboard's own host, without a port. Plugin hosts sit below it.
    host: String,
    /// The port a browser names, when the dashboard's address names one.
    port: Option<u16>,
    /// An instance's sidecar front door, with `{instance}` in it.
    front_door: String,
    pub(crate) signer: Signer,
    client: reqwest::Client,
    /// Names answered without asking DNS: a test's sidecars, on loopback.
    pinned: HashMap<String, SocketAddr>,
    /// One-time codes minted and not yet presented: in the dashboard's table
    /// where it has one, so a code minted on one copy is redeemed on
    /// another (step 3b).
    pub codes: Arc<dyn InFlightStore>,
    /// The plugin hosts' sessions, by their tokens' hashes: held in memory,
    /// and kept in the dashboard's table where it has one (ruling 855).
    pub entered: Mutex<HashMap<String, Entered>>,
    kept: Option<Arc<dyn kept::PluginSessionStore>>,
}

/// A plugin's redirect goes back to the browser, which follows it on the
/// plugin's host with a new assertion; followed here, it would be a second
/// request under the first one's, to wherever the plugin said. No overall
/// timeout, since a page may stream for as long as it is open.
fn client(pinned: &HashMap<String, SocketAddr>) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(std::time::Duration::from_secs(5));
    for (name, at) in pinned {
        builder = builder.resolve(name, *at);
    }
    // The front doors' certificates, where the deployment's internal TLS is
    // on (ruling 1084): the chart makes them from its internal CA, and its
    // front door address is then https.
    if let Some(path) = meridian_changes::tls::internal_ca() {
        let pem = std::fs::read(&path)
            .map_err(|failed| format!("the internal CA at {path} is unreadable: {failed}"))?;
        for certificate in reqwest::Certificate::from_pem_bundle(&pem)
            .map_err(|failed| format!("the internal CA at {path} is not one: {failed}"))?
        {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder
        .build()
        .map_err(|failed| format!("the plugin client could not be built: {failed}"))
}

/// What a request's host is to this process.
#[derive(Debug, PartialEq, Eq)]
pub enum Host {
    /// Anything that is not a plugin's: the dashboard's own, or an address
    /// used from inside the cluster.
    Dashboard,
    Plugin(String),
    /// Under the plugins' domain, and not an instance's name. Never the
    /// dashboard's pages, whatever the path.
    NoSuchPlugin,
}

/// An instance's name, as a host label and a Service name both have it.
pub fn is_instance(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

impl Plugins {
    /// From the dashboard's public address, the front door's template and the
    /// key it signs with.
    pub fn new(public_url: &str, front_door: &str, signer: Signer) -> Result<Plugins, String> {
        pages_possible(public_url)?;
        let url = reqwest::Url::parse(public_url)
            .map_err(|failed| format!("{public_url} is not an address: {failed}"))?;
        let host = url
            .host_str()
            .ok_or_else(|| format!("{public_url} names no host"))?
            .to_ascii_lowercase();
        if !front_door.contains("{instance}") {
            return Err(format!(
                "the plugin front door {front_door} does not say where {{instance}} goes"
            ));
        }
        reqwest::Url::parse(&front_door.replace("{instance}", "x"))
            .map_err(|failed| format!("{front_door} is not an address: {failed}"))?;
        Ok(Plugins {
            scheme: url.scheme().to_string(),
            host,
            port: url.port(),
            front_door: front_door.to_string(),
            signer,
            client: client(&HashMap::new())?,
            pinned: HashMap::new(),
            codes: Arc::new(InMemory::default()),
            entered: Mutex::new(HashMap::new()),
            kept: None,
        })
    }

    /// Plugin pages' sessions kept in the dashboard's own table, so a
    /// restart or an upgrade leaves an open page working (ruling 855).
    pub fn keeping_in(mut self, database: crate::database::Database) -> Plugins {
        self.kept = Some(Arc::new(kept::InPostgres::on(database)));
        self
    }

    /// One-time codes in flight kept in `store`, the dashboard's table, so
    /// any copy redeems a code any other minted (step 3b).
    pub fn in_flight(mut self, store: Arc<dyn InFlightStore>) -> Plugins {
        self.codes = store;
        self
    }

    /// [`Plugins::keeping_in`], over any store.
    #[cfg(any(test, feature = "fakes"))]
    pub fn keeping(mut self, store: Arc<dyn kept::PluginSessionStore>) -> Plugins {
        self.kept = Some(store);
        self
    }

    /// Answer `name` with `at` rather than asking DNS. The port is still the
    /// front door's own.
    #[cfg(any(test, feature = "fakes"))]
    pub fn resolving(mut self, name: &str, at: SocketAddr) -> Plugins {
        self.pinned.insert(name.to_string(), at);
        self.client = client(&self.pinned).expect("a client");
        self
    }

    fn port_suffix(&self) -> String {
        self.port.map(|port| format!(":{port}")).unwrap_or_default()
    }

    /// Where an instance's page is.
    pub fn origin(&self, instance: &str) -> String {
        format!(
            "{}://{instance}.plugins.{}{}",
            self.scheme,
            self.host,
            self.port_suffix()
        )
    }

    /// Whether a browser keeps a framed page's session: only where the
    /// dashboard's host has a domain, so its plugins' hosts are the same site
    /// as it. `x.plugins.localhost` is another site from `localhost`, and a
    /// cookie set inside a frame from another site is refused; below
    /// `meridian.localhost`, or a firm's own name, it is kept.
    pub fn frames(&self) -> bool {
        self.host.contains('.')
    }

    fn dashboard_origin(&self) -> String {
        format!("{}://{}{}", self.scheme, self.host, self.port_suffix())
    }

    /// What a `Host` header names.
    pub fn host(&self, header: &str) -> Host {
        let name = header.rsplit_once(':').map_or(header, |(name, port)| {
            if port.bytes().all(|b| b.is_ascii_digit()) {
                name
            } else {
                header
            }
        });
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        let Some(below) = name.strip_suffix(&format!(".plugins.{}", self.host)) else {
            return if name == format!("plugins.{}", self.host) {
                Host::NoSuchPlugin
            } else {
                Host::Dashboard
            };
        };
        if is_instance(below) {
            Host::Plugin(below.to_string())
        } else {
            Host::NoSuchPlugin
        }
    }

    fn front_door(&self, instance: &str) -> String {
        self.front_door.replace("{instance}", instance)
    }

    /// A live instance's development path (W8.5, W8.6), for a person who may
    /// launch plugins, relayed from their terminal: signed as them, for this
    /// instance alone, as a page request is, and passed to the sidecar's
    /// development endpoint. The sidecar decides whether there is one.
    pub(crate) async fn develop(
        &self,
        instance: &str,
        person: &crate::terminal::Person,
        asked: Development,
        now: i64,
    ) -> Response {
        let Development {
            method,
            what,
            query,
            body,
        } = asked;
        let claims = CallerClaims {
            subject: person.subject.clone(),
            display_name: person.display_name.clone(),
            audience_instance_id: instance.to_string(),
            // Nothing on the plugin's accounts: developing it is not access.
            read_account_ids: Vec::new(),
            write_account_ids: Vec::new(),
            issued_at_ns: now,
            expires_at_ns: now + ASSERTION_NS,
            assertion_id: token(),
            // Only a deployment admin's terminal reaches a development path
            // (catalogue::admin), so this is said of every caller here.
            deployment_admin: true,
            // And no level: developing a plugin opens none of its pages.
            level: AccessLevel::Unspecified as i32,
            ..CallerClaims::default()
        };
        let assertion = match self.signer.sign(&claims) {
            Ok(assertion) => URL_SAFE_NO_PAD.encode(assertion.encode_to_vec()),
            Err(failed) => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("the dashboard cannot vouch for anybody yet: {failed}"),
                )
                    .into_response()
            }
        };
        let url = match query.as_deref() {
            Some(query) => format!("{}/.meridian/dev/{what}?{query}", self.front_door(instance)),
            None => format!("{}/.meridian/dev/{what}", self.front_door(instance)),
        };
        let answer = self
            .client
            .request(method, url)
            .header(CALLER, assertion)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await;
        match answer {
            Ok(answer) => {
                let status = answer.status();
                let body = answer.bytes().await.unwrap_or_default();
                (status, [("content-type", "application/json")], body).into_response()
            }
            Err(failed) => (
                StatusCode::BAD_GATEWAY,
                format!("{instance}'s sidecar did not answer: {failed}"),
            )
                .into_response(),
        }
    }

    /// Whether an instance runs here: whether its front door has an address.
    /// A Service exists for every sidecar the deployment runs and for nothing
    /// else, so this needs no list of its own to fall behind.
    async fn runs(&self, instance: &str) -> bool {
        let Ok(url) = reqwest::Url::parse(&self.front_door(instance)) else {
            return false;
        };
        let (Some(host), Some(port)) = (url.host_str(), url.port_or_known_default()) else {
            return false;
        };
        if self.pinned.contains_key(host) {
            return true;
        }
        let found = tokio::net::lookup_host((host, port)).await;
        found.is_ok_and(|mut addresses| addresses.next().is_some())
    }

    pub fn mint(&self, came: Came, instance: &str, level: AccessLevel, now_ns: i64) -> String {
        self.mint_from(came, instance, level, now_ns, "")
    }

    /// [`Plugins::mint`], for a page opened from a prepared change.
    fn mint_from(
        &self,
        came: Came,
        instance: &str,
        level: AccessLevel,
        now_ns: i64,
        prepared: &str,
    ) -> String {
        let code = token();
        let held = Code {
            came,
            instance: instance.to_string(),
            level,
            expires_at_ns: now_ns + CODE_NS,
            prepared: prepared.to_string(),
        };
        let kept = crate::session::blocking(|| {
            self.codes.put(
                kind::PLUGIN_CODE,
                &code,
                &held.held(),
                held.expires_at_ns,
                MOST_CODES,
            )
        });
        if let Err(failed) = kept {
            // Presented, it is refused, and the page is opened again.
            tracing::warn!(instance, "a plugin page's code was not kept: {failed}");
        }
        code
    }

    /// The session a code was minted for, and its level, if it is being
    /// presented on its own instance's host, in time. Gone once presented,
    /// whatever the answer: a code is tried once.
    #[cfg(any(test, feature = "fakes"))]
    pub fn redeem(&self, code: &str, instance: &str, now_ns: i64) -> Option<(Came, AccessLevel)> {
        self.redeem_from(code, instance, now_ns)
            .map(|(came, level, _)| (came, level))
    }

    fn redeem_from(
        &self,
        code: &str,
        instance: &str,
        now_ns: i64,
    ) -> Option<(Came, AccessLevel, String)> {
        let held =
            match crate::session::blocking(|| self.codes.take(kind::PLUGIN_CODE, code, now_ns)) {
                Ok(held) => Code::from_held(&held?)?,
                Err(failed) => {
                    tracing::warn!("the plugin pages' codes could not be read: {failed}");
                    return None;
                }
            };
        (held.instance == instance && now_ns <= held.expires_at_ns).then_some((
            held.came,
            held.level,
            held.prepared,
        ))
    }

    fn enter_from(
        &self,
        came: Came,
        instance: &str,
        level: AccessLevel,
        prepared: String,
        now_ns: i64,
    ) -> String {
        let key = token();
        let hash = crate::terminal::hashed(&key);
        let entered = Entered {
            came,
            instance: instance.to_string(),
            level,
            prepared,
        };
        if let Some(store) = &self.kept {
            if let Err(failed) = crate::session::blocking(|| store.keep(&hash, &entered, now_ns)) {
                tracing::warn!(
                    instance,
                    "a plugin page's session was not kept, so a restart will end it: {failed}"
                );
            }
        }
        self.entered
            .lock()
            .expect("entered lock poisoned")
            .insert(hash, entered);
        key
    }

    /// The plugin host's session behind a token: held here, or read from
    /// the table it was kept in before a restart (ruling 855); unavailable
    /// where that table cannot be read, which ends nobody's (batch n).
    fn held(&self, key: &str) -> Result<Option<Entered>, Unavailable> {
        let hash = crate::terminal::hashed(key);
        if let Some(held) = self
            .entered
            .lock()
            .expect("entered lock poisoned")
            .get(&hash)
        {
            return Ok(Some(held.clone()));
        }
        let Some(store) = self.kept.as_ref() else {
            return Ok(None);
        };
        let kept = match crate::session::blocking(|| store.kept(&hash)) {
            Ok(Some(kept)) => kept,
            Ok(None) => return Ok(None),
            Err(failed) => {
                tracing::warn!("the plugin pages' sessions could not be read: {failed}");
                return Err(Unavailable(failed));
            }
        };
        self.entered
            .lock()
            .expect("entered lock poisoned")
            .insert(hash, kept.clone());
        Ok(Some(kept))
    }

    /// The prepared change a plugin-host session was opened from, if any.
    fn prepared_of(&self, key: &str) -> String {
        self.held(key)
            .ok()
            .flatten()
            .map(|held| held.prepared)
            .unwrap_or_default()
    }

    /// The prepared change settled or gone: later requests name it no more.
    pub(crate) fn forget_prepared(&self, key: &str) {
        let hash = crate::terminal::hashed(key);
        if let Some(held) = self
            .entered
            .lock()
            .expect("entered lock poisoned")
            .get_mut(&hash)
        {
            held.prepared.clear();
        }
        if let Some(store) = &self.kept {
            if let Err(failed) = crate::session::blocking(|| store.forget_prepared(&hash)) {
                tracing::warn!("a plugin page's prepared change was not cleared: {failed}");
            }
        }
    }

    fn entered(
        &self,
        key: &str,
        instance: &str,
    ) -> Result<Option<(Came, AccessLevel)>, Unavailable> {
        Ok(self
            .held(key)?
            .filter(|held| held.instance == instance)
            .map(|held| (held.came, held.level)))
    }

    fn leave(&self, key: &str) {
        let hash = crate::terminal::hashed(key);
        self.forget(&hash);
    }

    /// End one by its hash, here and in the table.
    fn forget(&self, hash: &str) {
        self.entered
            .lock()
            .expect("entered lock poisoned")
            .remove(hash);
        if let Some(store) = &self.kept {
            if let Err(failed) = crate::session::blocking(|| store.end(hash)) {
                tracing::warn!("a plugin page's session was not removed from the table: {failed}");
            }
        }
    }

    /// Forget codes past their minute and plugin sessions whose dashboard
    /// session or delegation has ended. One whose delegation could not be
    /// asked about is kept for the next sweep: a database briefly away has
    /// ended nobody's session.
    pub async fn sweep(&self, sessions: &Sessions, delegations: &Delegations, now_ns: i64) {
        if let Err(failed) = crate::session::blocking(|| self.codes.sweep(now_ns)) {
            tracing::warn!("the plugin pages' codes were not swept: {failed}");
        }
        // Those held here, and those kept in the table from before a
        // restart that nobody has used since (ruling 855).
        let mut held: HashMap<String, Came> = self
            .entered
            .lock()
            .expect("entered lock poisoned")
            .iter()
            .map(|(hash, held)| (hash.clone(), held.came.clone()))
            .collect();
        if let Some(store) = &self.kept {
            match crate::session::blocking(|| store.held()) {
                Ok(kept) => held.extend(kept),
                Err(failed) => {
                    tracing::warn!("the plugin pages' sessions were not swept: {failed}");
                }
            }
        }
        let mut ended = Vec::new();
        for (hash, came) in held {
            match came.is_live(sessions, delegations, now_ns).await {
                Ok(true) => {}
                Ok(false) => ended.push(hash),
                Err(unavailable) => {
                    tracing::warn!(%unavailable, "a plugin page's session was not swept");
                }
            }
        }
        for hash in ended {
            self.forget(&hash);
        }
    }
}

/// The person's theme, handed to a framed page on first load as meridian-ui
/// reads it, and whether the frame is seamless (`om-framed`). Anything the
/// kit would not take is dropped for its default, so nothing arbitrary is
/// carried into a plugin's address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Theme {
    scheme: String,
    mode: String,
    direction: String,
    /// Said either way, never left out: the kit keeps the last word for the
    /// tab, so a page on its own after a seamless one in the same tab would
    /// otherwise be drawn without its heading.
    framed: bool,
}

impl Theme {
    /// The brand's default scheme (schemes of an admin's are
    /// kernel/colour-schemes), the person's mode, green-up.
    pub fn of_mode(mode: &str) -> Theme {
        Theme::from_pairs(&HashMap::from([("om-mode".to_string(), mode.to_string())]))
    }

    /// The same, for a frame the dashboard draws the page's heading and tabs
    /// around (the plugin area's), which the kit then leaves out.
    pub fn seamless(self) -> Theme {
        Theme {
            framed: true,
            ..self
        }
    }

    fn from_pairs(asked: &HashMap<String, String>) -> Theme {
        let given = |name: &str| asked.get(name).map(String::as_str).unwrap_or_default();
        let scheme = given("om-scheme");
        let scheme_ok = (1..=64).contains(&scheme.len())
            && scheme
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        Theme {
            scheme: if scheme_ok { scheme } else { "default" }.to_string(),
            mode: match given("om-mode") {
                mode @ ("light" | "dark") => mode,
                _ => "system",
            }
            .to_string(),
            direction: match given("om-direction") {
                "red-up" => "red-up",
                _ => "green-up",
            }
            .to_string(),
            framed: given("om-framed") == "1",
        }
    }

    fn append_to(&self, url: &mut reqwest::Url) {
        url.query_pairs_mut()
            .append_pair("om-scheme", &self.scheme)
            .append_pair("om-mode", &self.mode)
            .append_pair("om-direction", &self.direction)
            .append_pair("om-framed", if self.framed { "1" } else { "0" });
    }
}

/// Where the frame enters an instance's page, at `path` on its host, at a
/// level, with the person's theme: the dashboard's own route, which mints the
/// code only once the frame asks for it.
/// [`entrance`], for a page opened from the prepared change `prepared`
/// (W6.27, contract v20).
pub fn entrance_from(
    instance: &str,
    path: &str,
    level: AccessLevel,
    theme: &Theme,
    prepared: &str,
) -> String {
    let mut url = reqwest::Url::parse("http://dashboard.invalid/").expect("a fixed address");
    url.set_path(&format!("/plugins/{instance}/enter"));
    url.query_pairs_mut()
        .append_pair("path", path)
        .append_pair("level", level_name(level));
    if !prepared.is_empty() {
        url.query_pairs_mut().append_pair("prepared", prepared);
    }
    theme.append_to(&mut url);
    match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_string(),
    }
}

fn said(status: StatusCode, title: &str, sentence: &str) -> Response {
    (
        status,
        Html(page(
            title,
            &format!("<h1>{title}</h1><p>{}</p>", escape(sentence)),
        )),
    )
        .into_response()
}

/// The level a session is opened at: the one named, if the person holds it,
/// or when none is named the first they hold, Manage before Open before View;
/// or the sentence refusing them. Nothing is minted for a level not held
/// (W6.9).
pub(crate) fn level_to_open(
    held: &meridian_access::Held,
    named: Option<&str>,
    instance: &str,
) -> Result<AccessLevel, String> {
    let named = named.map(str::trim).filter(|named| !named.is_empty());
    match named {
        None => held
            .levels()
            .first()
            .copied()
            .ok_or_else(|| format!("You hold no access on {instance}.")),
        Some(named) => match parse_level(named) {
            None => Err(format!(
                "`{named}` is not a level: it is admin, write or read (Manage, Open or View)."
            )),
            Some(level) if held.holds(level) => Ok(level),
            Some(level) => Err(if held.holds_any() {
                format!(
                    "You do not hold {} on {instance}: you hold {}.",
                    level_name(level),
                    held.levels()
                        .iter()
                        .map(|l| format!("{} ({})", button(*l), level_name(*l)))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            } else {
                format!("You hold no access on {instance}.")
            }),
        },
    }
}

/// Who may open an instance's page from the dashboard, at which level, and
/// the plugins that serve it; or the answer that refuses them. W6.9's
/// checks, in its order. `stopped_too`: an instance the catalogue launched
/// and stopped is admitted as well, its area keeping the dashboard's own
/// tabs (contract v25, the documentation plan's Q7); the last of the answer
/// says whether it runs.
async fn may_open<'a>(
    app: &'a Admin,
    instance: &str,
    asked: &axum::http::Uri,
    headers: &HeaderMap,
    named: Option<&str>,
    stopped_too: bool,
) -> Result<
    (
        String,
        crate::session::Session,
        meridian_access::Access,
        AccessLevel,
        &'a Plugins,
        bool,
    ),
    Box<Response>,
> {
    let now = app.clock.now_ns();
    let records = app
        .records
        .current(now)
        .map_err(|stale| Box::new(refused(&stale.to_string())))?;
    let (Some(key), Some(session)) = (
        cookie(app, headers, SESSION_COOKIE),
        crate::admin::session_of(app, headers),
    ) else {
        // Back to the page asked for once signed in: its level, tab and
        // path kept.
        return Err(Box::new(crate::admin::to_sign_in_from(&asked.to_string())));
    };
    let Some(plugins) = app.plugins.as_deref() else {
        return Err(Box::new(refused(
            "this dashboard serves no plugin pages: it needs its own address \
             (MERIDIAN_DASHBOARD_URL) and where plugins' sidecars are",
        )));
    };
    if !is_instance(instance) {
        return Err(Box::new(said(
            StatusCode::NOT_FOUND,
            "No such plugin",
            "That is not a plugin's name.",
        )));
    }
    let access =
        meridian_access::person_access(&records, &session.subject, &session.directory_groups);
    let level = level_to_open(&access.held(instance), named, instance)
        .map_err(|why| Box::new(said(StatusCode::FORBIDDEN, "No access", &why)))?;
    let running = plugins.runs(instance).await;
    let launched = || async {
        crate::catalogue::catalogue(app)
            .await
            .is_ok_and(|catalogue| {
                catalogue
                    .launches
                    .iter()
                    .any(|launch| launch.instance_id == instance)
            })
    };
    let admitted = running || (stopped_too && launched().await);
    if !admitted {
        return Err(Box::new(said(
            StatusCode::NOT_FOUND,
            "No such plugin",
            &format!("No plugin {instance} runs in this deployment."),
        )));
    }
    Ok((key, session, access, level, plugins, running))
}

/// `GET /plugins/{instance}?level=&tab=` on the dashboard: the plugin's
/// area at the level chosen ([`crate::area`]). The one header and one tab
/// row, the pages the plugin declared at that level, and the page asked for
/// below them in a seamless frame.
pub async fn frame(
    State(app): State<Arc<Admin>>,
    Path(instance): Path<String>,
    Query(asked): Query<HashMap<String, String>>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    let named = asked.get("level").map(String::as_str);
    let (_, session, access, level, plugins, running) =
        match may_open(&app, &instance, &uri, &headers, named, true).await {
            Ok(allowed) => allowed,
            Err(refusal) => return *refusal,
        };
    // Contract v28 (W10.1; the data terms' section 2): a person's first
    // access to a plugin entitled to data whose terms split professional
    // and non-professional asks the professional test once, first.
    if let Ok(records) = app.records.current(app.clock.now_ns()) {
        let owed = crate::data_use::owed(
            &records,
            &session.subject,
            &session.directory_groups,
            &instance,
        )
        .await;
        if !owed.is_empty() {
            let mut asked_again: Vec<(&String, &String)> = asked.iter().collect();
            asked_again.sort();
            let query: Vec<String> = asked_again
                .iter()
                .map(|(k, v)| {
                    format!(
                        "{}={}",
                        crate::documentation::urlencode(k),
                        crate::documentation::urlencode(v)
                    )
                })
                .collect();
            let then = if query.is_empty() {
                format!("/plugins/{instance}")
            } else {
                format!("/plugins/{instance}?{}", query.join("&"))
            };
            return redirect(&format!(
                "/professional-test?then={}",
                crate::documentation::urlencode(&then)
            ));
        }
    }
    let theme = Theme::of_mode(crate::admin::mode_of(&app, &headers));
    let reports = app.health.view();
    let held_roles: Vec<(String, AccessLevel)> = access
        .plugin(&instance)
        .session(level)
        .map(|session| {
            session
                .roles
                .into_iter()
                .filter(|role| !role.role.is_empty())
                .map(|role| (role.role, role.level))
                .collect()
        })
        .unwrap_or_default();
    let mut tabs = crate::area::tabs_by_role(
        reports.get(&instance),
        level,
        &held_roles,
        &table_tabs(&app, &instance),
    );
    // A stopped instance's pages are gone with its process: its area keeps
    // the dashboard's own tabs (contract v25).
    if !running {
        tabs.retain(|tab| tab.drawn);
    }
    // A path asked for directly is its tab's, or one of its own under the
    // level's pages; otherwise the tab asked for, or the first: under Manage,
    // the dashboard's own Summary, drawn here rather than framed. A path
    // asked for is always framed, under the first of the plugin's tabs when
    // it is none of theirs.
    let asked_path = asked
        .get("path")
        .map(String::as_str)
        .filter(|path| page_path(path).is_ok());
    let frameable = |tab: &&crate::area::Tab| !(tab.drawn && asked_path.is_some());
    let current = asked
        .get("tab")
        .and_then(|key| tabs.iter().find(|tab| &tab.key == key))
        .filter(frameable)
        .or_else(|| asked_path.and_then(|path| tabs.iter().find(|tab| tab.path == path)))
        .or_else(|| tabs.iter().find(frameable))
        .or_else(|| tabs.first());
    let drawn = asked_path.is_none() && current.is_some_and(|tab| tab.drawn);
    let path = if drawn {
        None
    } else {
        asked_path
            .or(current.map(|tab| tab.path.as_str()))
            .map(str::to_string)
    };
    // A page opened from a prepared change (W6.27, contract v20).
    let prepared = asked
        .get("prepared")
        .map(String::as_str)
        .filter(|id| crate::prepared::is_prepared_call_id(id))
        .unwrap_or_default()
        .to_string();
    // Where no frame can hold the page's session, its window is its own.
    if !plugins.frames() {
        if let Some(path) = &path {
            return redirect(&entrance_from(&instance, path, level, &theme, &prepared));
        }
    }
    let catalogue = crate::catalogue::catalogue(&app).await.unwrap_or_default();
    // Its launch now, or, stopped, its latest.
    let launch = catalogue
        .launches
        .iter()
        .filter(|launch| launch.instance_id == instance)
        .max_by_key(|launch| {
            (
                launch.state == meridian_domain::v1::PluginLaunchState::Launched as i32,
                launch.launched_at_ns,
            )
        });
    let name = launch.map_or(instance.as_str(), |launch| launch.name.as_str());
    // The Documentation tab is the last at every level ([`crate::area::tabs`]).
    let on_documentation = asked_path.is_none()
        && current
            .is_some_and(|tab| tab.drawn && tabs.last().is_some_and(|last| last.key == tab.key));
    let shown = match &path {
        Some(path) => crate::area::Shown::Framed {
            src: entrance_from(&instance, path, level, &theme.clone().seamless(), &prepared),
            origin: plugins.origin(&instance),
        },
        // Its launched version's documentation, at any level (W6.9,
        // contract v25).
        None if on_documentation => crate::area::Shown::Drawn(
            documentation_tab(
                &app,
                &session.subject,
                &instance,
                level,
                launch,
                &catalogue,
                &asked,
            )
            .await,
        ),
        // The dashboard's Summary or Settings, under Manage alone: may_open
        // has held the session to a level the person holds, and only `admin`
        // has the tabs.
        None => {
            let now = app.clock.now_ns();
            let records = match app.records.current(now) {
                Ok(records) => records,
                Err(stale) => return refused(&stale.to_string()),
            };
            let notice = match asked.get("saved").map(String::as_str) {
                Some("1") => "Saved.",
                Some("none") => "Nothing was changed.",
                _ => "",
            };
            let mut choices = match records
                .plugin_settings
                .iter()
                .find(|record| record.plugin_instance_id == instance)
            {
                Some(record) => crate::admin::choices(&app, &instance, record, &records).await,
                None => crate::admin::settings::Choices::default(),
            };
            choices.bring_in = access.deployment_admin;
            // Its raw records and moves, on its Summary alone, for a plugin
            // keeping them (W6.9, contract v16).
            let on_summary = matches!(
                current.map(|tab| tab.key.as_str()),
                Some(crate::area::SUMMARY) | None
            );
            let moves_cursor = asked.get("moves").map(String::as_str).unwrap_or_default();
            let moves = if on_summary && crate::archive::keeps_records(reports.get(&instance)) {
                Some(crate::archive::read(&app, &instance, moves_cursor).await)
            } else {
                None
            };
            let manage = crate::admin::Manage {
                instance: &instance,
                choices: &choices,
                records: &records,
                report: if running {
                    reports.get(&instance)
                } else {
                    None
                },
                stopped: launch.filter(|_| !running),
                pulled: pulled_of(&app, &session.subject, launch, &catalogue).await,
                // Its own storage's copy, from whichever launch made it.
                copied: catalogue
                    .launches
                    .iter()
                    .rev()
                    .filter(|held| held.instance_id == instance)
                    .find_map(|held| held.storage_copied.as_ref()),
                version: launch.map(|launch| launch.version.as_str()),
                session: &session,
                notice,
                now,
                moves: moves.as_ref(),
                moves_cursor,
                setting_up: if on_summary {
                    crate::admin::setting_up_steps(
                        &app,
                        &instance,
                        &records,
                        &session.subject,
                        access.deployment_admin,
                    )
                    .await
                } else {
                    Vec::new()
                },
                eyes: crate::prepared::applies(
                    &app,
                    &crate::prepared::person_caller(
                        &session.subject,
                        &session.display_name,
                        &session.directory_groups,
                    ),
                    "dashboard__set_plugin_settings",
                    true,
                )
                .await
                .second_pair_of_eyes,
                // Its datasets' default reads standing on a backup (contract
                // v30; the resilience spec's section 8), on its Summary.
                switched: if on_summary {
                    let mine = format!("{instance}:");
                    crate::admin::data_sources::standing(&app.bus, &session.subject)
                        .await
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|s| {
                            s.from_dataset.starts_with(&mine) || s.to_dataset.starts_with(&mine)
                        })
                        .collect()
                } else {
                    Vec::new()
                },
            };
            crate::area::Shown::Drawn(match current.map(|tab| tab.key.as_str()) {
                Some(crate::area::SETTINGS) => crate::admin::settings_tab(&manage),
                Some(crate::area::SUMMARY) | None => crate::admin::summary_tab(&manage),
                // A table setting's tab, the only other the dashboard draws.
                Some(key) => crate::admin::table_tab(&manage, key),
            })
        }
    };
    let held = access.held(&instance);
    // Where a connectivity plugin trades, in the head at every level and
    // width (the 2026-11-23 consensus moved it here from the home card).
    let connectivity = access
        .known_roles
        .get(&instance)
        .is_some_and(|roles| roles.iter().any(|role| role == "connectivity"));
    let trading = match app.records.current(app.clock.now_ns()) {
        Ok(records) if connectivity => {
            Some(crate::admin::connectivity::trading(&app, &records, &instance).await)
        }
        _ => None,
    };
    // Under Manage, the plugin's health is the dot on every tab where no page
    // tells its own (the product owner, 2026-10-01: "yes, dot on every tab").
    let health = crate::health::state(
        if running {
            reports.get(&instance)
        } else {
            None
        },
        app.clock.now_ns(),
    );
    let body = crate::area::render(&crate::area::Area {
        instance: &instance,
        name,
        held: &held,
        level,
        tabs: &tabs,
        current,
        shown,
        health: (level == AccessLevel::Admin).then_some(&health),
        opens_data_sources: access.deployment_admin,
        trading,
    });
    let crumbs = format!(
        "{}{}",
        crate::html::crumb_link("/", "Home"),
        crate::html::crumb_here(name, Some(&instance)),
    );
    let page = crate::html::page_with(
        &format!("{name} · {}", button(level)),
        &body,
        &crate::html::Chrome {
            viewer: Some(crate::html::Viewer {
                display_name: &session.display_name,
                form_token: &session.form_token,
                admin: access.deployment_admin,
            }),
            crumbs,
            main: "page",
            in_admin: false,
            // The area's head carries it, with the plugin filled in.
            report: crate::html::Report::Omitted,
            // Manage, for a deployment admin: inside the settings' shell,
            // Plugins current, its own tabs kept and no second sidebar (450).
            sidebar: (level == AccessLevel::Admin && access.deployment_admin).then_some("plugins"),
        },
    );
    // The vendor's text is drawn under the documentation's policy: no script
    // but the dashboard's own, no image from elsewhere.
    if on_documentation {
        crate::documentation::with_policy(page)
    } else {
        Html(page).into_response()
    }
}

/// An instance's pull warning (W8.12, contract v25): its version's pull in
/// the catalogue's copy, where no deployment admin has kept it since.
async fn pulled_of(
    app: &Admin,
    subject: &str,
    launch: Option<&meridian_domain::v1::PluginLaunch>,
    catalogue: &meridian_domain::v1::PluginCatalogue,
) -> Option<meridian_domain::v1::PluginPull> {
    let launch = launch?;
    let version = catalogue.versions.iter().find(|v| {
        v.metadata
            .as_ref()
            .is_some_and(|m| m.name == launch.name && m.version == launch.version)
    })?;
    if version.listing.is_empty() {
        return None;
    }
    let listings = crate::registry::listings(
        app,
        subject,
        meridian_domain::v1::ListRegistryPluginsRequest {
            listing: version.listing.clone(),
            ..Default::default()
        },
    )
    .await
    .ok()?
    .listings;
    crate::registry::pull_warning(launch, version, &listings)
}

/// The Documentation tab: the version the instance was launched from, its
/// sections and Reference ([`crate::documentation`]).
async fn documentation_tab(
    app: &Admin,
    subject: &str,
    instance: &str,
    level: AccessLevel,
    launch: Option<&meridian_domain::v1::PluginLaunch>,
    catalogue: &meridian_domain::v1::PluginCatalogue,
    asked: &HashMap<String, String>,
) -> String {
    let Some(launch) = launch else {
        return "<p class=\"hint docs-none\">It was not launched from the catalogue, so there is no \
                version whose documentation to show.</p>"
            .into();
    };
    let reply = match crate::documentation::read(app, subject, &launch.name, &launch.version).await
    {
        Ok(reply) => reply,
        Err(failed) => {
            return format!(
                "<p class=\"error\" role=\"alert\">Its documentation could not be read: {}</p>",
                crate::html::escape(&failed)
            )
        }
    };
    let held = catalogue.versions.iter().find(|version| {
        version
            .metadata
            .as_ref()
            .is_some_and(|m| m.name == launch.name && m.version == launch.version)
    });
    let roles = held
        .and_then(|version| version.metadata.as_ref())
        .map(|m| m.roles.clone())
        .unwrap_or_else(|| launch.roles.clone());
    let base = crate::area::href(instance, level, Some(crate::documentation::TAB));
    let href = |section: &str, part: &str| crate::documentation::section_href(&base, section, part);
    crate::documentation::drawn(&crate::documentation::Page {
        name: &launch.name,
        version: &launch.version,
        roles: &roles,
        reply: &reply,
        note: held.map_or("", |version| version.uploaded_note.as_str()),
        section: asked.get("section").map(String::as_str),
        part: asked.get("part").map(String::as_str),
        href: &href,
    })
}

/// The plugin's table settings as tabs of its area under Manage, each its
/// key and label; none while its settings are not known.
fn table_tabs(app: &Admin, instance: &str) -> Vec<(String, String)> {
    let Ok(records) = app.records.current(app.clock.now_ns()) else {
        return Vec::new();
    };
    records
        .plugin_settings
        .iter()
        .find(|record| record.plugin_instance_id == instance)
        .map(|record| {
            crate::admin::settings::tables(record, crate::html::is_development())
                .into_iter()
                .map(|table| {
                    (
                        crate::admin::settings::table_key(table),
                        crate::admin::settings::label(table).to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Where a person entering at `level` with no page named lands: the first
/// page the plugin declares at that level, the area's first framed tab
/// there (under Manage, the one after the dashboard's own Summary and
/// Settings), and its `/` only where it declares none. A `/` serving Open
/// and View alone would refuse Manage with the plugin's 403.
fn first_page(app: &Admin, instance: &str, level: AccessLevel) -> String {
    // The dashboard's own tabs, its table settings' among them, frame nothing.
    crate::area::tabs(app.health.view().get(instance), level, &[])
        .into_iter()
        .find(|tab| !tab.drawn)
        .map(|tab| tab.path)
        .unwrap_or_else(|| "/".into())
}

/// The plugin's host's way in for a code, carrying on to `path` there.
fn enter_url(
    plugins: &Plugins,
    instance: &str,
    code: &str,
    path: &str,
) -> Result<reqwest::Url, String> {
    let mut url = reqwest::Url::parse(&format!("{}{ENTER_PATH}", plugins.origin(instance)))
        .map_err(|failed| format!("{instance}'s address is not one: {failed}"))?;
    url.query_pairs_mut().append_pair("code", code);
    if path != "/" {
        url.query_pairs_mut().append_pair("path", path);
    }
    Ok(url)
}

/// `GET /plugins/{instance}/enter?path=&level=` on the dashboard:
/// EnterPlugin. A one-time code for the instance's host, at the level named,
/// carrying on to `path` there -- with none named, the first page at that
/// level ([`first_page`]) -- with the theme, which is what the frame loads;
/// opened on its own, the page unframed.
pub async fn open(
    State(app): State<Arc<Admin>>,
    Path(instance): Path<String>,
    Query(asked): Query<HashMap<String, String>>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    let named = asked.get("level").map(String::as_str);
    let (key, _, _, level, plugins, _) =
        match may_open(&app, &instance, &uri, &headers, named, false).await {
            Ok(allowed) => allowed,
            Err(refusal) => return *refusal,
        };
    let path = match asked.get("path") {
        Some(path) => path.clone(),
        None => first_page(&app, &instance, level),
    };
    if let Err(why) = page_path(&path) {
        return said(StatusCode::BAD_REQUEST, "Not a page", &why);
    }
    let prepared = asked
        .get("prepared")
        .map(String::as_str)
        .filter(|id| crate::prepared::is_prepared_call_id(id))
        .unwrap_or_default();
    let code = plugins.mint_from(
        Came::Browser(crate::terminal::hashed(&key)),
        &instance,
        level,
        app.clock.now_ns(),
        prepared,
    );
    let mut url = match enter_url(plugins, &instance, &code, &path) {
        Ok(url) => url,
        Err(why) => return refused(&why),
    };
    if asked.keys().any(|name| name.starts_with("om-")) {
        Theme::from_pairs(&asked).append_to(&mut url);
    }
    redirect(url.as_str())
}

/// Whether plugins' pages can be served below this dashboard's address: not
/// below an IP address, which has no names under it -- a browser reads
/// `snaptrade-1.plugins.127.0.0.1` as no address at all.
pub fn pages_possible(public_url: &str) -> Result<(), String> {
    let url = reqwest::Url::parse(public_url)
        .map_err(|failed| format!("{public_url} is not an address: {failed}"))?;
    // A domain, as against an address: `domain()` is none for either kind
    // of IP address.
    match (url.domain(), url.host_str()) {
        (Some(_), _) => Ok(()),
        (None, Some(_)) => Err(format!(
            "{public_url} is an IP address, and each plugin's page is served on a name \
             below the dashboard's ({{instance}}.plugins.<host>), which an address has none \
             of; give the dashboard a name -- http://localhost:<port> on one machine"
        )),
        (None, None) => Err(format!("{public_url} names no host")),
    }
}

/// What a person carries onto a plugin's page: the level the session was
/// opened at, and what that level reaches.
pub struct Opening {
    /// The accounts the level reaches, cut to it: none under `admin`, the
    /// read and write sets under `write`, the read set under `read`; the
    /// union over the plugin's roles.
    pub access: meridian_access::Levels,
    /// Their level and accounts on each of the plugin's roles within the
    /// button (W6.9, contract v15): one entry per role held, none for a
    /// plugin holding no role.
    pub roles: Vec<meridian_access::RoleSession>,
    /// Whether they are a deployment admin, which a plugin's page at `admin`
    /// asks when linking, a new account being theirs to name (W6.4).
    pub deployment_admin: bool,
    pub level: AccessLevel,
    /// The connectivity plugins the caller may route through from this
    /// plugin (contract v22, W11.8, W11.21): for an ems, those linked to it
    /// and available whose users name the caller; for any other plugin none.
    /// In the claims as connectivity_instance_ids, which the ems's sidecar
    /// holds a placement to.
    pub connectivity_instance_ids: Vec<String>,
    /// Those of them that are demo (contract v26, W11.8): the instance's
    /// environment setting and its session's reported environment both
    /// `sandbox` or `paper`. In the claims as demo_connectivity_instance_ids,
    /// which the ems's sidecar stamps connectivity_demo from.
    pub demo_connectivity_instance_ids: Vec<String>,
}

impl Opening {
    /// The same, with the connectivity plugins `subject`, in `user_group_ids`,
    /// may route through from `instance` (contract v22).
    pub(crate) fn routed(
        mut self,
        records: &meridian_domain::v1::AccessRecords,
        instance: &str,
        subject: &str,
        user_group_ids: &std::collections::BTreeSet<String>,
    ) -> Self {
        self.connectivity_instance_ids =
            crate::admin::connectivity::routes(records, instance, subject, user_group_ids);
        // Contract v26 (W11.8): those of them demo by their setting.
        self.demo_connectivity_instance_ids =
            crate::admin::connectivity::demo_routes(records, &self.connectivity_instance_ids);
        self
    }

    /// The assertion's claims, for this instance alone, at the session's
    /// level, for 60 seconds, once.
    pub fn claims(self, who: &Who, instance: &str, now: i64) -> CallerClaims {
        CallerClaims {
            subject: who.subject.clone(),
            display_name: who.display_name.clone(),
            audience_instance_id: instance.to_string(),
            read_account_ids: self.access.read_account_ids(),
            write_account_ids: self.access.write_account_ids(),
            issued_at_ns: now,
            expires_at_ns: now + ASSERTION_NS,
            assertion_id: token(),
            deployment_admin: self.deployment_admin,
            level: self.level as i32,
            // Through a client, the delegation and its name; a browser's
            // session names neither (W6.18, decisions/029).
            delegation_id: who
                .delegation
                .as_ref()
                .map(|d| d.id.clone())
                .unwrap_or_default(),
            client_name: who
                .delegation
                .as_ref()
                .map(|d| d.client_name.clone())
                .unwrap_or_default(),
            // A page's request names no tool: only `/mcp` sets one (W6.20).
            tool_name: String::new(),
            // Each role's level and accounts within the button, as
            // positions in the read set (contract v15, the plan's Q2), so
            // the sidecar admits a command by the role holding it whether or
            // not the plugin reads roles. None for a role-less plugin.
            roles: self
                .roles
                .iter()
                .filter(|role| !role.role.is_empty())
                .map(|role| {
                    meridian_access::role_access(
                        &role.role,
                        role.level,
                        &role.accounts,
                        &self.access,
                    )
                })
                .collect(),
            // Set by the caller where it applies: the prepared change a page
            // was opened from, and the person's own values (contract v20).
            prepared_call_id: String::new(),
            own_settings: Vec::new(),
            second_pair_of_eyes: Vec::new(),
            // A person's, unless the caller says a service account's
            // (contract v21, W4.15); said so (contract 31, row 74).
            subject_kind: meridian_bus::kind_of(
                &who.subject,
                meridian_pb::v1::SubjectKind::Unspecified as i32,
                "",
            ),
            owner_subject: String::new(),
            algorithm_id: String::new(),
            connectivity_instance_ids: self.connectivity_instance_ids,
            demo_connectivity_instance_ids: self.demo_connectivity_instance_ids,
            statement_kind: 0,
        }
    }
}

/// What a person carries onto a plugin's page at `level`, if they hold it
/// there: the accounts it reaches and nothing more. A deployment admin holds
/// on a plugin what their grants give them, as anybody (the product owner,
/// 2026-09-30, superseding the spec's ruling 19).
pub fn opening(
    access: &meridian_access::Access,
    instance: &str,
    level: AccessLevel,
) -> Option<Opening> {
    access
        .plugin(instance)
        .session(level)
        .map(|session| Opening {
            access: session.accounts,
            roles: session.roles,
            deployment_admin: access.deployment_admin,
            level,
            connectivity_instance_ids: Vec::new(),
            demo_connectivity_instance_ids: Vec::new(),
        })
}

// ── A tool's call through the deployment's MCP surface (W6.20) ─────────

/// The most of a plugin's answer to a tool's call the dashboard reads: a
/// larger read is paged (W6.20, Q7).
pub const TOOL_ANSWER_MOST: usize = 1 << 20;

/// How long a plugin has to answer a tool's call.
pub const TOOL_ANSWER_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// Who a tool's call acts for: the person, the delegation and its client.
pub(crate) struct ToolCaller<'a> {
    pub subject: &'a str,
    pub display_name: &'a str,
    pub delegation_id: &'a str,
    pub client_name: &'a str,
    /// The prepared change the call makes, where it makes one (contract
    /// v20): named in the assertion, so the sidecar stamps it.
    pub prepared_call_id: &'a str,
    /// The person's own values (W6.31), handed under Open and View.
    pub own_settings: Vec<meridian_pb::v1::SettingValue>,
    /// The plugin's acts whose second pair of eyes is on for the person
    /// (W6.29, contract v20).
    pub second_pair_of_eyes: Vec<String>,
    /// For a service account (W4.15, contract v21), its owner: the claims
    /// then say their subject is a service account and name the owner, and
    /// carry no delegation, no client and no deployment admin's
    /// capabilities. Empty for a person.
    pub owner_subject: &'a str,
    /// For a service account (W4.9, W4.15, contract v22), the algorithm its
    /// call named, kept in the claims so every command the act sends carries
    /// it; the sidecar checks it against the version's declared algorithms.
    /// Empty for a person, and where the call named none.
    pub algorithm_id: &'a str,
}

impl Plugins {
    /// CallPluginTool: the request the tool's route would receive from a
    /// page, at the level opened, with the assertion naming the delegation,
    /// its client and the tool, and the arguments as JSON; the plugin's typed
    /// answer back, or a refusal saying why there is none. No bearer token
    /// crosses: the sidecar sees the assertion alone.
    pub(crate) async fn call_tool(
        &self,
        instance: &str,
        caller: ToolCaller<'_>,
        opened: Opening,
        tool: &meridian_pb::v1::ToolDeclaration,
        arguments: serde_json::Value,
        now: i64,
    ) -> serde_json::Value {
        let refused = |reason: &str, detail: String| serde_json::json!({"outcome": "refused", "reason": reason, "fields": [], "detail": detail});
        if !self.runs(instance).await {
            return refused(
                "not_running",
                format!("no plugin {instance} runs in this deployment"),
            );
        }
        let who = Who {
            subject: caller.subject.to_string(),
            display_name: caller.display_name.to_string(),
            directory_groups: Vec::new(),
            covers: None,
            delegation: Some(Delegated {
                id: caller.delegation_id.to_string(),
                client_name: caller.client_name.to_string(),
            }),
        };
        let level = opened.level;
        let mut claims = opened.claims(&who, instance, now);
        claims.tool_name = tool.name.clone();
        claims.prepared_call_id = caller.prepared_call_id.to_string();
        claims.second_pair_of_eyes = caller.second_pair_of_eyes.clone();
        if matches!(level, AccessLevel::Write | AccessLevel::Read) {
            claims.own_settings = caller.own_settings.clone();
        }
        if !caller.owner_subject.is_empty() {
            claims.subject_kind = meridian_pb::v1::SubjectKind::ServiceAccount as i32;
            claims.owner_subject = caller.owner_subject.to_string();
            claims.algorithm_id = caller.algorithm_id.to_string();
            claims.deployment_admin = false;
            claims.delegation_id.clear();
            claims.client_name.clear();
            claims.own_settings.clear();
        }
        let assertion = match self.signer.sign(&claims) {
            Ok(assertion) => URL_SAFE_NO_PAD.encode(assertion.encode_to_vec()),
            Err(failed) => {
                return refused(
                    "unavailable",
                    format!("the dashboard cannot vouch for anybody yet: {failed}"),
                )
            }
        };
        let Ok(method) = Method::from_bytes(tool.method.as_bytes()) else {
            return refused("unavailable", format!("{} is not a method", tool.method));
        };
        let answer = self
            .client
            .request(
                method,
                format!("{}{}", self.front_door(instance), tool.path),
            )
            .header(CALLER, assertion)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .timeout(TOOL_ANSWER_WITHIN)
            .body(arguments.to_string())
            .send()
            .await;
        let mut answer = match answer {
            Ok(answer) => answer,
            Err(failed) if failed.is_timeout() => {
                return refused(
                    "unanswered",
                    format!(
                        "{instance} did not answer within {} seconds",
                        TOOL_ANSWER_WITHIN.as_secs()
                    ),
                )
            }
            Err(failed) => {
                return refused("unanswered", format!("{instance} did not answer: {failed}"))
            }
        };
        let status = answer.status();
        let typed = answer
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|kind| kind.starts_with("application/json"));
        let mut bytes = Vec::new();
        loop {
            match answer.chunk().await {
                Ok(Some(chunk)) if bytes.len() + chunk.len() <= TOOL_ANSWER_MOST => {
                    bytes.extend_from_slice(&chunk)
                }
                Ok(Some(_)) => {
                    return refused(
                        "too_large",
                        format!("{instance} answered more than {TOOL_ANSWER_MOST} bytes: a larger read is paged"),
                    )
                }
                Ok(None) => break,
                Err(failed) => return refused("unanswered", format!("{instance} stopped answering: {failed}")),
            }
        }
        if typed {
            if let Ok(said) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if said.get("outcome").and_then(|o| o.as_str()).is_some() {
                    return said;
                }
            }
        }
        // Not typed: the sidecar's own refusal, or a plugin answering a page.
        let text = String::from_utf8_lossy(&bytes);
        let said: String = text.chars().take(1000).collect();
        if status.is_success() {
            refused(
                "untyped_answer",
                format!("{instance} answered no typed data: {said}"),
            )
        } else {
            refused(
                "refused",
                format!("{instance} answered {}: {said}", status.as_u16()),
            )
        }
    }
}

// ── From a terminal (W6.15) ─────────────────────────────────────────────

fn answered(status: StatusCode, body: serde_json::Value) -> Response {
    (status, [(CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn declined(status: StatusCode, reason: impl Into<String>) -> Response {
    answered(status, serde_json::json!({ "error": reason.into() }))
}

/// The person acting from a terminal, what they hold on the plugin at the
/// level the request names as opening it from the dashboard would find it
/// (W6.9's checks; W6.15) -- cut to what their delegation covers, when they
/// act on one -- and the session a plugin-host session opened for them would
/// end with. A request naming no level opens at the first held, as the
/// home's first button does.
async fn from_terminal(
    app: &Admin,
    headers: &HeaderMap,
    instance: &str,
    named: Option<&str>,
    now: i64,
) -> Result<(Who, Opening, Came), Box<Response>> {
    let caller = crate::admin::terminal::caller_of(app, headers).await?;
    if !is_instance(instance) {
        return Err(Box::new(declined(
            StatusCode::NOT_FOUND,
            "that is not a plugin's name",
        )));
    }
    let records = app
        .records
        .current(now)
        .map_err(|stale| Box::new(declined(StatusCode::SERVICE_UNAVAILABLE, stale.to_string())))?;
    let access = caller.access(&records);
    let level = match level_to_open(&access.held(instance), named, instance) {
        Ok(level) => level,
        Err(why) => {
            caller.refused(app, &why).await;
            return Err(Box::new(declined(StatusCode::FORBIDDEN, why)));
        }
    };
    let Some(opened) = opening(&access, instance, level) else {
        return Err(Box::new(declined(
            StatusCode::FORBIDDEN,
            format!("you hold no access on {instance}"),
        )));
    };
    let opened = opened.routed(
        &records,
        instance,
        &caller.person.subject,
        &access.user_group_ids,
    );
    let (came, covers, delegation) = match caller.through {
        crate::admin::terminal::Through::Delegation {
            id,
            client_name,
            covers,
        } => (
            Came::Delegation(id.clone()),
            Some(covers),
            Some(Delegated { id, client_name }),
        ),
    };
    let who = Who {
        subject: caller.person.subject,
        display_name: caller.person.display_name,
        directory_groups: caller.person.directory_groups,
        covers,
        delegation,
    };
    Ok((who, opened, came))
}

/// The plugins a terminal can reach, and that this one runs.
async fn running<'a>(app: &'a Admin, instance: &str) -> Result<&'a Plugins, Box<Response>> {
    let Some(plugins) = app.plugins.as_deref() else {
        return Err(Box::new(declined(
            StatusCode::SERVICE_UNAVAILABLE,
            "this dashboard serves no plugin pages: it needs its own address",
        )));
    };
    if !plugins.runs(instance).await {
        return Err(Box::new(declined(
            StatusCode::NOT_FOUND,
            format!("no plugin {instance} runs in this deployment"),
        )));
    }
    Ok(plugins)
}

/// `POST /terminal/plugins/{instance}/open?level=`: OpenPluginFromTerminal.
/// The code `/plugins/{instance}` would mint at the level named, bound to the
/// delegation: whichever browser opens the link first enters that plugin's
/// host alone, at that level, until the delegation ends,
/// landing where the area would at that level ([`first_page`]).
pub(crate) async fn open_from_terminal(
    State(app): State<Arc<Admin>>,
    Path(instance): Path<String>,
    Query(asked): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let now = app.clock.now_ns();
    let named = asked.get("level").map(String::as_str);
    let (came, level) = match from_terminal(&app, &headers, &instance, named, now).await {
        Ok((_, opened, came)) => (came, opened.level),
        Err(refusal) => return *refusal,
    };
    let plugins = match running(&app, &instance).await {
        Ok(plugins) => plugins,
        Err(refusal) => return *refusal,
    };
    let code = plugins.mint(came, &instance, level, now);
    let landing = first_page(&app, &instance, level);
    let url = match enter_url(plugins, &instance, &code, &landing) {
        Ok(url) => url,
        Err(why) => return declined(StatusCode::SERVICE_UNAVAILABLE, why),
    };
    answered(
        StatusCode::OK,
        serde_json::json!({
            "instance_id": instance,
            "level": level_name(level),
            "url": url.as_str(),
        }),
    )
}

/// A path on a plugin's host and nothing else: one leading `/`, no
/// authority, and not under `/.meridian`, which on a plugin's host is the
/// dashboard's and the sidecar's.
pub fn page_path(path: &str) -> Result<(), String> {
    if !path.starts_with('/') || path.starts_with("//") {
        return Err(format!(
            "`{path}` is not a path on the plugin's host: it starts with one /"
        ));
    }
    let first = path[1..].split(['/', '?']).next().unwrap_or_default();
    if first == ".meridian" {
        return Err(format!(
            "`{path}` is under /.meridian, which is not the plugin's"
        ));
    }
    if path
        .chars()
        .any(|c| c.is_control() || matches!(c, '\\' | '#' | ' '))
    {
        return Err(format!("`{path}` is not a path"));
    }
    Ok(())
}

/// `GET /terminal/plugins/{instance}/page?path=&level=`:
/// ReadPluginPageFromTerminal. The page as the person would be served it at
/// the level named: asserted as them, at that level, forwarded as a
/// browser's request is, no redirect followed, and handed back with the
/// plugin's own status.
pub(crate) async fn page_from_terminal(
    State(app): State<Arc<Admin>>,
    Path(instance): Path<String>,
    Query(asked): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let now = app.clock.now_ns();
    let named = asked.get("level").map(String::as_str);
    let (who, opened) = match from_terminal(&app, &headers, &instance, named, now).await {
        Ok((who, opened, _)) => (who, opened),
        Err(refusal) => return *refusal,
    };
    let path = asked.get("path").map(String::as_str).unwrap_or("/");
    if let Err(why) = page_path(path) {
        return declined(StatusCode::UNPROCESSABLE_ENTITY, why);
    }
    let plugins = match running(&app, &instance).await {
        Ok(plugins) => plugins,
        Err(refusal) => return *refusal,
    };
    let level = opened.level;
    let claims = opened.claims(&who, &instance, now);
    let assertion = match plugins.signer.sign(&claims) {
        Ok(assertion) => URL_SAFE_NO_PAD.encode(assertion.encode_to_vec()),
        Err(failed) => {
            return declined(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the dashboard cannot vouch for anybody yet: {failed}"),
            )
        }
    };
    let answer = plugins
        .client
        .get(format!("{}{path}", plugins.front_door(&instance)))
        .header(CALLER, assertion)
        .header(ACCEPT, "text/html, */*")
        .timeout(std::time::Duration::from_secs(30))
        .send()
        .await;
    let mut answer = match answer {
        Ok(answer) => answer,
        Err(failed) => {
            return declined(
                StatusCode::BAD_GATEWAY,
                format!("{instance} did not answer: {failed}"),
            )
        }
    };
    let status = answer.status().as_u16();
    let content_type = answer
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let mut bytes = Vec::new();
    loop {
        match answer.chunk().await {
            Ok(Some(chunk)) if bytes.len() + chunk.len() <= PAGE_MOST => {
                bytes.extend_from_slice(&chunk)
            }
            Ok(Some(_)) => {
                return declined(
                    StatusCode::BAD_GATEWAY,
                    format!("{path} is more than {PAGE_MOST} bytes: a page, not a download"),
                )
            }
            Ok(None) => break,
            Err(failed) => {
                return declined(
                    StatusCode::BAD_GATEWAY,
                    format!("{instance} stopped answering: {failed}"),
                )
            }
        }
    }
    let mut said = serde_json::json!({
        "instance_id": instance, "status": status, "content_type": content_type,
        "level": level_name(level),
    });
    match String::from_utf8(bytes) {
        Ok(text) => said["body"] = text.into(),
        Err(binary) => said["body_base64"] = STANDARD.encode(binary.into_bytes()).into(),
    }
    answered(StatusCode::OK, said)
}

/// A development request as the terminal made it: which path, how, and what
/// it carried.
pub(crate) struct Development {
    pub method: Method,
    pub what: String,
    pub query: Option<String>,
    pub body: axum::body::Bytes,
}

/// Every request, before the dashboard's routes: one for a plugin's host is
/// answered here and never reaches them.
pub async fn on_plugin_host(
    State(app): State<Arc<Admin>>,
    request: Request,
    next: Next,
) -> Response {
    let Some(plugins) = app.plugins.clone() else {
        return next.run(request).await;
    };
    let named = request
        .headers()
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .or_else(|| request.uri().authority().map(|a| a.to_string()));
    match named.map(|name| plugins.host(&name)) {
        None | Some(Host::Dashboard) => next.run(request).await,
        Some(Host::NoSuchPlugin) => said(
            StatusCode::NOT_FOUND,
            "No such plugin",
            "That is not a plugin's name.",
        ),
        Some(Host::Plugin(instance)) => serve(&app, &plugins, &instance, request).await,
    }
}

async fn serve(app: &Admin, plugins: &Plugins, instance: &str, request: Request) -> Response {
    // The icon the dashboard's pages here link, before anything about who
    // asks, as the kit is.
    if crate::brand::is_icon(request.uri().path()) {
        return crate::brand::serve(request.method(), request.uri().path());
    }
    // The kit, on the plugin's own origin, before anything about who asks.
    if request.uri().path().starts_with(crate::kit::PATH) {
        return match &app.kit {
            Some(kit) => kit.serve(request.method(), request.uri().path()).await,
            None => said(
                StatusCode::NOT_FOUND,
                "No kit",
                "This dashboard carries no UI kit.",
            ),
        };
    }
    let now = app.clock.now_ns();
    let records = match app.records.current(now) {
        Ok(records) => records,
        Err(stale) => return refused(&stale.to_string()),
    };

    if request.uri().path() == ENTER_PATH {
        // By its address alone: a request's body is not Sync, so a borrow
        // of the whole request cannot be held across the store's answer.
        let uri = request.uri().clone();
        return enter(app, plugins, instance, &uri, now).await;
    }

    // Whose request this is: the plugin host's session, and the dashboard
    // session or delegation it came from, still live. Either's table
    // briefly away ends neither: refused for now (batch n).
    let key = cookie(app, request.headers(), PLUGIN_COOKIE);
    let came = match key.as_deref().map(|key| plugins.entered(key, instance)) {
        Some(Ok(came)) => came,
        Some(Err(unavailable)) => return not_now(&unavailable),
        None => None,
    };
    let (came, level) = (
        came.as_ref().map(|(came, _)| came.clone()),
        came.map(|(_, l)| l),
    );
    if let Some(touched) = touch::answer(
        request.method(),
        request.uri().path(),
        request.headers(),
        came.as_ref(),
        &app.sessions,
        now,
    ) {
        return touched;
    }
    let session = match &came {
        Some(came) => match came
            .who(
                app,
                now,
                crate::session::touches(request.method(), request.headers()),
            )
            .await
        {
            Ok(who) => who,
            Err(unavailable) => return not_now(&unavailable),
        },
        None => None,
    };
    let (Some((session, started_at_ns)), Some(level), Some(came)) = (session, level, came) else {
        if let Some(key) = &key {
            plugins.leave(key);
        }
        return again(plugins, instance, level, &request);
    };

    // Evaluated now, from the records as they are now, at the session's
    // level, cut to what a delegation covers when it came through one:
    // access withdrawn a moment ago is withdrawn here, and a level no longer
    // held opens nothing.
    let access = session.access(&records);
    let Some(opened) = opening(&access, instance, level)
        .map(|opened| opened.routed(&records, instance, &session.subject, &access.user_group_ids))
    else {
        return said(
            StatusCode::FORBIDDEN,
            "No access",
            &format!(
                "You no longer hold {} on {instance}. Open it from the dashboard again.",
                level_name(level)
            ),
        );
    };
    let opened_level = opened.level;
    let mut claims = opened.claims(&session, instance, now);
    // Every answer relayed is checked again while it is open (decisions/015).
    let mut still = recheck::Recheck::of(
        app,
        came,
        instance,
        level,
        recheck::routed(claims.clone()),
        started_at_ns,
    );
    // The person's own values (W6.31), under Open and View, never Manage.
    if matches!(opened_level, AccessLevel::Write | AccessLevel::Read) {
        claims.own_settings =
            crate::prepared::own::for_claims(app, instance, &session.subject).await;
    }
    let key = key.unwrap_or_default();
    let caller = crate::prepared::person_caller(
        &session.subject,
        &session.display_name,
        &session.directory_groups,
    );
    let caller = crate::tools::Caller {
        delegation_id: session
            .delegation
            .as_ref()
            .map(|d| d.id.clone())
            .unwrap_or_default(),
        client_name: session
            .delegation
            .as_ref()
            .map(|d| d.client_name.clone())
            .unwrap_or_default(),
        ..caller
    };
    // A person preparing on the page (W6.26, the plan's Q20): the page's own
    // form posted with the reserved field `prepare`, read here in place of
    // forwarding it; the act's route is never called.
    let request =
        match crate::prepared::handoff::prepare_on_page(app, &caller, instance, request).await {
            Ok(request) => request,
            Err(answered) => return answered,
        };
    // The prepared change the page was opened from, named while it waits.
    let prepared = plugins.prepared_of(&key);
    let prepared = if prepared.is_empty() {
        None
    } else {
        match app.prepared.get(&prepared).await {
            Ok(Some(kept)) if crate::prepared::store::PENDING.contains(&kept.state) => Some(kept),
            _ => {
                plugins.forget_prepared(&key);
                None
            }
        }
    };
    if let Some(kept) = &prepared {
        claims.prepared_call_id = kept.prepared_call_id.clone();
    }
    // The acts whose second pair of eyes is on for the person (W6.29,
    // contract v20), on every request the page sends.
    claims.second_pair_of_eyes = crate::prepared::eyes_for_claims(app, instance, &caller).await;
    let assertion = match plugins.signer.sign(&claims) {
        Ok(assertion) => URL_SAFE_NO_PAD.encode(assertion.encode_to_vec()),
        Err(failed) => {
            tracing::warn!(instance, "no assertion could be signed: {failed}");
            return refused(&format!(
                "the dashboard cannot vouch for anybody yet: {failed}"
            ));
        }
    };
    let answered = match prepared {
        // The person's request to the act's own route from the page opened
        // from it settles it on the plugin's answer (W6.27).
        Some(kept) => {
            crate::prepared::handoff::forward_settling(
                app, plugins, instance, request, assertion, &caller, &kept, &key,
            )
            .await
        }
        None => match still.forward(plugins, instance, request, assertion).await {
            Ok(answered) => answered,
            Err(ended) => return ended,
        },
    };
    still.over(answered)
}

/// Somebody on a plugin's host with no session there, or one whose dashboard
/// session ended: a page is sent back through the dashboard, which asks them
/// to sign in if they must; anything else is refused, since a script's
/// request cannot follow a sign-in. A page loaded in a window of its own goes
/// back to the frame; one in the frame, to the frame's way in, so it comes
/// back at the page it was on rather than the frame inside itself.
///
/// A script's request -- `Sec-Fetch-Mode` said and not `navigate`, of any
/// method -- is told so ([`signed_out`]) rather than sent a page's redirect
/// it cannot follow, or a page of HTML it cannot tell from a plugin's own
/// 401 (batch k1 item 1, batch n). A navigation, or a request that does not
/// say its mode, of any method, gets the sign-in redirect (the access spec,
/// "When a session ends"): a form's POST comes back at the plugin's first
/// page, since the address it posted to is not a page it was on.
fn again(
    plugins: &Plugins,
    instance: &str,
    level: Option<AccessLevel>,
    request: &Request,
) -> Response {
    if by_a_script(request.headers()) {
        return signed_out();
    }
    let a_page = matches!(*request.method(), Method::GET | Method::HEAD);
    let in_a_window = request
        .headers()
        .get("sec-fetch-dest")
        .is_some_and(|dest| dest == "document");
    let path = request
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .filter(|path| a_page && page_path(path).is_ok())
        .unwrap_or("/");
    let back = if in_a_window {
        format!("{}/plugins/{instance}", plugins.dashboard_origin())
    } else {
        format!("{}/plugins/{instance}/enter", plugins.dashboard_origin())
    };
    let mut url = match reqwest::Url::parse(&back) {
        Ok(url) => url,
        Err(_) => return redirect(&format!("/plugins/{instance}")),
    };
    if path != "/" {
        url.query_pairs_mut().append_pair("path", path);
    }
    if let Some(level) = level {
        url.query_pairs_mut()
            .append_pair("level", level_name(level));
    }
    redirect(url.as_str())
}

/// A session that could not be read, its table briefly away: refused for
/// now, 503 with a retry-after and kept by no cache -- never the host's
/// marker of an ended session, since nobody's has ended (batch n). Said in
/// a fixed sentence; what the store's driver said is the log's.
fn not_now(unavailable: &Unavailable) -> Response {
    tracing::warn!(%unavailable, "a session on a plugin's host could not be read");
    let mut response = refused(Unavailable::SENTENCE);
    let headers = response.headers_mut();
    headers.insert(RETRY_AFTER, HeaderValue::from_static(SESSIONS_AGAIN_AFTER));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// How many seconds a request refused for a session table briefly away is
/// asked to wait before it is sent again.
const SESSIONS_AGAIN_AFTER: &str = "1";

/// Whether a request is a script's: its `Sec-Fetch-Mode` said and not
/// `navigate`. The one test of it the host's answers to a request with no
/// live session make.
fn by_a_script(headers: &HeaderMap) -> bool {
    headers
        .get("sec-fetch-mode")
        .is_some_and(|mode| mode != "navigate")
}

/// A script's request on a plugin's host with no live session there --
/// one that ended, and one there never was: 401 marked by the host's own
/// header, [`SESSION_ENDED_HEADER`] `true` -- the dashboard's own, which
/// clients test for and no plugin's answer carries ([`forward`] strips
/// it); naming no path or address -- the
/// page goes back by its own address, which [`again`] routes -- and kept by
/// no cache (batch k1 item 1, batch n).
fn signed_out() -> Response {
    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({ "error": "not signed in" })),
    )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        HeaderName::from_static(SESSION_ENDED_HEADER),
        HeaderValue::from_static("true"),
    );
    response
}

async fn enter(
    app: &Admin,
    plugins: &Plugins,
    instance: &str,
    uri: &axum::http::Uri,
    now: i64,
) -> Response {
    let asked = Query::<HashMap<String, String>>::try_from_uri(uri)
        .map(|Query(asked)| asked)
        .unwrap_or_default();
    let code = asked.get("code").map(String::as_str).unwrap_or_default();
    let came = match plugins.redeem_from(code, instance, now) {
        Some((came, level, prepared)) => {
            match came.is_live(&app.sessions, &app.delegations, now).await {
                Ok(true) => Some((came, level, prepared)),
                Ok(false) => None,
                Err(unavailable) => {
                    tracing::warn!(%unavailable, "a plugin page's way in could not be checked");
                    return refused(Unavailable::SENTENCE);
                }
            }
        }
        None => None,
    };
    let Some((came, level, prepared)) = came else {
        return said(
            StatusCode::UNAUTHORIZED,
            "This link has been used",
            "It has been used already, or it is over a minute old, or it is for another \
             plugin. Open the plugin from the dashboard again.",
        );
    };
    // One session per plugin host in a browser: entering again, at any
    // level, replaces the last.
    let key = plugins.enter_from(came, instance, level, prepared, now);
    let mut response = redirect(&landing(&asked));
    response.headers_mut().insert(
        SET_COOKIE,
        // No bound of its own: it lasts as long as the session it came from
        // may, which every request checks.
        set_cookie(
            app,
            PLUGIN_COOKIE,
            &key,
            "/",
            app.sessions.bounds().cookie_max_age_s(),
        ),
    );
    response
}

/// Where a redeemed code lands on the plugin's host: the page asked for, a
/// path there and nowhere else, carrying the theme when the frame gave one.
fn landing(asked: &HashMap<String, String>) -> String {
    let path = asked
        .get("path")
        .map(String::as_str)
        .filter(|path| page_path(path).is_ok())
        .unwrap_or("/");
    if !asked.keys().any(|name| name.starts_with("om-")) {
        return path.to_string();
    }
    let mut url = reqwest::Url::parse("http://plugin.invalid/").expect("a fixed address");
    let (only, query) = path.split_once('?').unwrap_or((path, ""));
    url.set_path(only);
    url.set_query((!query.is_empty()).then_some(query));
    Theme::from_pairs(asked).append_to(&mut url);
    match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_string(),
    }
}

/// Headers that describe one connection rather than the request.
const HOP_BY_HOP: [&str; 8] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// What a request may arrive claiming about who sent it, which the plugin is
/// told only by the assertion; and the host, which the sidecar's is.
const CLAIMED: [&str; 4] = ["cookie", "authorization", CALLER, "host"];

pub(crate) async fn forward(
    plugins: &Plugins,
    instance: &str,
    request: Request,
    assertion: String,
) -> Response {
    let (parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let mut headers = HeaderMap::new();
    for (name, value) in &parts.headers {
        let name_str = name.as_str();
        if !HOP_BY_HOP.contains(&name_str) && !CLAIMED.contains(&name_str) {
            headers.append(name.clone(), value.clone());
        }
    }
    headers.insert(
        HeaderName::from_static(CALLER),
        HeaderValue::from_str(&assertion).expect("base64url is a header value"),
    );
    let answer = plugins
        .client
        .request(
            parts.method,
            format!("{}{path}", plugins.front_door(instance)),
        )
        .headers(headers)
        .body(reqwest::Body::wrap_stream(body.into_data_stream()))
        .send()
        .await;
    let answer = match answer {
        Ok(answer) => answer,
        Err(failed) => {
            tracing::warn!(instance, "the plugin's sidecar did not answer: {failed}");
            return said(
                StatusCode::BAD_GATEWAY,
                "The plugin did not answer",
                &format!("{instance} did not answer. It may be starting; try again shortly."),
            );
        }
    };
    let mut response = Response::builder().status(answer.status());
    // Framed by the dashboard, and by nothing else.
    if let Ok(ancestors) =
        HeaderValue::from_str(&format!("frame-ancestors {}", plugins.dashboard_origin()))
    {
        response = response.header(axum::http::header::CONTENT_SECURITY_POLICY, ancestors);
    }
    for (name, value) in answer.headers() {
        if HOP_BY_HOP.contains(&name.as_str()) {
            continue;
        }
        // The plugin's cookies are its own business, and the host's marker
        // of an ended session is the host's alone (batch n).
        if name == SET_COOKIE || name == SESSION_ENDED_HEADER {
            continue;
        }
        response = response.header(name, value);
    }
    response
        .body(Body::from_stream(answer.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

pub mod kept;
mod recheck;
mod touch;
