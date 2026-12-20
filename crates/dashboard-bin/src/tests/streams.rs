//! A response still open through a plugin's host (decisions/015; the access
//! spec's "When a session ends"): checked again on every read of the
//! records, and ended when its session or delegation is no longer live, its
//! level is no longer held or its routed claims have changed. Through this
//! router, to the real sidecar's front door, to a stand-in plugin whose
//! stream stays open until it is let go of, on a clock the test steps.

use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::header::{COOKIE, HOST, LOCATION, SET_COOKIE};
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use ed25519_dalek::SigningKey;
use futures_util::StreamExt as _;
use meridian_bus::{Bus, MemoryBackend};
use meridian_clock::{Clock as _, ManualClock, SystemClock};
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccessRecords, AccountGroup, AccountRecord, AccountState, Permission,
    UserGroup,
};
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::{InterfaceDeclaration, RegisterRequest};
use meridian_sidecar::front_door::{self, FrontDoor, Verifier};
use meridian_sidecar::{Contract, Identity, Sidecar};
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

use crate::admin::{App, SESSION_COOKIE};
use crate::clock::{HOUR_NS, MINUTE_NS, SECOND_NS};
use crate::plugins::Plugins;
use crate::records::RecordsCache;
use crate::router::router;
use crate::session::{
    InMemory, Resumed, Session, SessionBounds, SessionStore, Sessions, ABSOLUTE_NS,
    EXTENSION_CAP_NS, IDLE_NS,
};
use crate::signing::Signer;

const INSTANCE: &str = "snaptrade-1";
const KEY_ID: &str = "dashboard-2026-09-0a1b2c3d";
const ADA: &str = "https://directory.example.org|8812";
const DASHBOARD: &str = "meridian.test:8443";
const PLUGIN_HOST: &str = "snaptrade-1.plugins.meridian.test:8443";
/// Long enough for a relayed chunk or an end to arrive; an answer that does
/// not come within it is taken as none.
const WITHIN: Duration = Duration::from_secs(5);

/// Ada reads `custody` on each instance named, for the accounts named.
fn records(instances: &[&str], accounts: &[&str]) -> AccessRecords {
    AccessRecords {
        accounts: ["ACC-1", "ACC-2"]
            .iter()
            .map(|id| AccountRecord {
                account_id: id.to_string(),
                name: id.to_string(),
                state: AccountState::Open as i32,
                created_at_ns: 0,
                ..Default::default()
            })
            .collect(),
        account_groups: vec![AccountGroup {
            account_group_id: "AcG-1".into(),
            name: "Growth".into(),
            account_ids: accounts.iter().map(|id| id.to_string()).collect(),
            built_in: false,
        }],
        user_groups: vec![UserGroup {
            user_group_id: "UG-1".into(),
            name: "Operations".into(),
            directory_groups: vec![],
            logins: vec![ADA.into()],
        }],
        access_groups: vec![AccessGroup {
            access_group_id: "AG-1".into(),
            name: "Custody readers".into(),
            entries: instances
                .iter()
                .map(|instance| AccessEntry {
                    plugin_instance_id: instance.to_string(),
                    level: meridian_access::AccessLevel::Read as i32,
                    role: String::new(),
                })
                .collect(),
            built_in: false,
        }],
        permissions: vec![Permission {
            permission_id: "P-1".into(),
            user_group_id: "UG-1".into(),
            account_group_id: "AcG-1".into(),
            access_group_id: "AG-1".into(),
        }],
        ..Default::default()
    }
}

/// The sessions' table in memory: briefly away while `away` is set, and
/// answering "no such session" the next `forgets` reads.
#[derive(Default)]
struct Table {
    inner: InMemory,
    away: AtomicBool,
    forgets: AtomicUsize,
}

impl Table {
    fn answers(&self) -> Result<(), String> {
        if self.away.load(Ordering::SeqCst) {
            Err("the sessions' table is away".into())
        } else {
            Ok(())
        }
    }
}

impl SessionStore for Table {
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String> {
        self.answers()?;
        self.inner.keep(hash, session)
    }
    fn kept(&self, hash: &str) -> Result<Option<Session>, String> {
        self.answers()?;
        let forgets = self.forgets.load(Ordering::SeqCst);
        if forgets > 0 {
            self.forgets.store(forgets - 1, Ordering::SeqCst);
            return Ok(None);
        }
        self.inner.kept(hash)
    }
    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String> {
        self.answers()?;
        self.inner.touch(hash, last_seen_at_ns)
    }
    fn end(&self, hash: &str, e: &crate::session::Ending) -> Result<(), String> {
        self.answers()?;
        self.inner.end(hash, e)
    }
    fn end_person(&self, subject: &str, e: &crate::session::Ending) -> Result<usize, String> {
        self.answers()?;
        self.inner.end_person(subject, e)
    }
    fn sweep(&self, now_ns: i64, resumed: Resumed) -> Result<(), String> {
        self.answers()?;
        self.inner.sweep(now_ns, resumed)
    }
    fn latest_use(&self) -> Result<Option<i64>, String> {
        self.answers()?;
        self.inner.latest_use()
    }
}

/// A stand-in plugin's open streams: what the test sends down each, how
/// many requests it has been asked, how many it has been let go of, and the
/// answer it holds back until it is released.
#[derive(Clone, Default)]
struct Streams {
    feeds: Arc<Mutex<Vec<mpsc::UnboundedSender<Bytes>>>>,
    asked: Arc<AtomicUsize>,
    let_go: Arc<AtomicUsize>,
    held_until: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
}

/// Counts the stream it is held by as let go of when it is dropped.
struct Held(Arc<AtomicUsize>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct Harness {
    app: Arc<App>,
    clock: Arc<ManualClock>,
    table: Arc<Table>,
    streams: Streams,
    /// Ada's dashboard session.
    key: String,
    /// What the conductor answers each read of the records with.
    answers: Mutex<AccessRecords>,
}

/// A plugin behind its real sidecar and front door, a dashboard on a clock
/// the test steps keeping its sessions in `table`, and Ada signed in with
/// the session `key`, or one started now.
async fn harness(table: Arc<Table>, clock: Arc<ManualClock>, key: Option<String>) -> Harness {
    harness_by(table, clock, key, SessionBounds::DEFAULT).await
}

/// The same, its sessions counted by `bounds`.
async fn harness_by(
    table: Arc<Table>,
    clock: Arc<ManualClock>,
    key: Option<String>,
    bounds: SessionBounds,
) -> Harness {
    let streams = Streams::default();
    let serving = streams.clone();
    let plugin = Router::new().fallback(move || {
        let serving = serving.clone();
        async move {
            serving.asked.fetch_add(1, Ordering::SeqCst);
            let held = Held(Arc::clone(&serving.let_go));
            // An answer held back starts once released, with what came late.
            let held_until = serving.held_until.lock().unwrap().take();
            let first: &'static [u8] = match held_until {
                Some(released) => {
                    let _ = released.await;
                    b"late\n"
                }
                None => b"open\n",
            };
            let (feed, fed) = mpsc::unbounded_channel::<Bytes>();
            feed.send(Bytes::from_static(first)).unwrap();
            serving.feeds.lock().unwrap().push(feed);
            Body::from_stream(futures_util::stream::unfold(
                (fed, held),
                |(mut fed, held)| async move {
                    let chunk = fed.recv().await?;
                    Some((Ok::<_, Infallible>(chunk), (fed, held)))
                },
            ))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plugin_port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, plugin).await.unwrap() });

    let signing = SigningKey::from_bytes(&rand::random());
    let bus = Arc::new(Bus::single(
        INSTANCE,
        Arc::new(MemoryBackend::new()),
        Arc::new(SystemClock),
    ));
    bus.serve("platform.config.query.read-plugin-configuration", |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            prost::Message::encode_to_vec(&meridian_domain::v1::PluginConfiguration::default()),
        ))
    });
    let contract = Contract::parse("topic\tkind\tpublisher\tsubscriber\n", "name\tkind\n").unwrap();
    let sidecar = Arc::new(Sidecar::under(
        &contract,
        bus,
        "dep-local-1",
        Identity::new(INSTANCE, vec![]),
    ));
    let reply = sidecar
        .register(tonic::Request::new(RegisterRequest {
            schema_version: "v31".into(),
            interface: Some(InterfaceDeclaration {
                loopback_port: plugin_port.into(),
                title: "Holdings".into(),
                pages: vec![],
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.admitted, "{}", reply.refusal_reason);
    let door = front_door::router(
        FrontDoor::new(
            sidecar,
            Verifier::holding(INSTANCE, KEY_ID, signing.verifying_key()),
        )
        .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let door_at = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, door).await.unwrap() });

    let plugins = Plugins::new(
        &format!("https://{DASHBOARD}"),
        &format!("http://{{instance}}.sidecars.invalid:{}", door_at.port()),
        Signer::holding(KEY_ID, signing),
    )
    .unwrap()
    .resolving("snaptrade-1.sidecars.invalid", door_at);
    let now = clock.now_ns();
    let cache = Arc::new(RecordsCache::default());
    cache.store(records(&[INSTANCE], &["ACC-1", "ACC-2"]), now);
    let sessions = Arc::new(
        Sessions::keeping_by(Arc::clone(&table) as _, now, bounds)
            .expect("the sessions' latest use is read"),
    );
    let key = key.unwrap_or_else(|| sessions.start(ADA, "Ada", vec![], now));
    let app = Arc::new(App {
        admin: Arc::new(crate::admin::Admin {
            sign_in: Arc::new(crate::sign_in::SignIn {
                first_run: false,
                wizard: Arc::new(crate::first_run::WizardSession::default()),
                records: cache,
                sessions,
                delegations: Arc::new(crate::delegation::Delegations::default()),
                public_url: String::new(),
                clock: Arc::clone(&clock) as _,
                bus: Arc::new(Bus::single(
                    "dashboard-1",
                    Arc::new(MemoryBackend::new()),
                    Arc::new(SystemClock),
                )),
                oidc: None,
                directory: None,
                accounts: None,
                sign_in_failures: Default::default(),
                secure_cookies: true,
                deployment_id: String::new(),
                custody: Arc::default(),
                health: Arc::default(),
                kit: None,
            }),
            plugins: Some(Arc::new(plugins)),
            registry: None,
            tickets: Arc::default(),
            prepared: Arc::default(),
            service_accounts: Arc::default(),
        }),
        bounds: Arc::default(),
        turns: Arc::default(),
    });
    Harness {
        app,
        clock,
        table,
        streams,
        key,
        answers: Mutex::new(records(&[INSTANCE], &["ACC-1", "ACC-2"])),
    }
}

/// A harness on a clock at the wall clock's time, Ada signed in now.
async fn signed_in() -> Harness {
    let clock = Arc::new(ManualClock::at(SystemClock.now_ns()));
    harness(Arc::default(), clock, None).await
}

async fn get(app: &Arc<App>, host: &str, path: &str, cookie: &str) -> axum::response::Response {
    call(app, Method::GET, host, path, cookie).await
}

async fn call(
    app: &Arc<App>,
    method: Method,
    host: &str,
    path: &str,
    cookie: &str,
) -> axum::response::Response {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, host);
    if !cookie.is_empty() {
        request = request.header(COOKIE, cookie);
    }
    router(Arc::clone(app))
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

/// A stream a page opened on the plugin's host, from the dashboard, as the
/// frame enters it.
struct Open {
    body: axum::body::BodyDataStream,
}

impl Open {
    /// The next chunk relayed, `Some(Err)` when the response was cut short,
    /// `None` when it ended, or `Some(Ok(""))` when nothing came within
    /// [`WITHIN`]: still open, and quiet.
    async fn next(&mut self) -> Option<Result<String, String>> {
        match tokio::time::timeout(WITHIN, self.body.next()).await {
            Err(_) => Some(Ok(String::new())),
            Ok(None) => None,
            Ok(Some(Ok(chunk))) => Some(Ok(String::from_utf8_lossy(&chunk).into_owned())),
            Ok(Some(Err(failed))) => Some(Err(failed.to_string())),
        }
    }
}

impl Harness {
    /// The plugin's host entered from the dashboard, as the frame enters it:
    /// the cookie that host set.
    async fn enter(&self) -> String {
        let set = self.enter_set().await;
        set.split(';').next().unwrap().to_string()
    }

    /// The same, the whole `Set-Cookie` the host answered.
    async fn enter_set(&self) -> String {
        let dashboard = format!("__Host-{SESSION_COOKIE}={}", self.key);
        let entering = get(
            &self.app,
            DASHBOARD,
            &format!("/plugins/{INSTANCE}/enter"),
            &dashboard,
        )
        .await;
        assert_eq!(entering.status(), StatusCode::SEE_OTHER);
        let location = entering.headers()[LOCATION].to_str().unwrap().to_string();
        let path = &location[format!("https://{PLUGIN_HOST}").len()..];
        let entered = get(&self.app, PLUGIN_HOST, path, "").await;
        assert_eq!(entered.status(), StatusCode::SEE_OTHER);
        entered.headers()[SET_COOKIE].to_str().unwrap().to_string()
    }

    async fn open(&self) -> Open {
        let plugin = self.enter().await;
        let answer = get(&self.app, PLUGIN_HOST, "/events", &plugin).await;
        assert_eq!(answer.status(), StatusCode::OK);
        let mut open = Open {
            body: answer.into_body().into_data_stream(),
        };
        assert_eq!(open.next().await, Some(Ok("open\n".into())));
        open
    }

    /// The records read again, as every 30 seconds, `by` after the last.
    fn read_again(&self, by: i64) {
        self.clock.advance(by);
        let answer = self.answers.lock().unwrap().clone();
        self.app.records.store(answer, self.clock.now_ns());
        self.app.records.tried();
    }

    /// A read of the records tried, `by` after the last, and not answered.
    fn read_refused(&self, by: i64) {
        self.clock.advance(by);
        self.app.records.tried();
    }

    /// What the conductor answers from now on.
    fn answer(&self, records: AccessRecords) {
        *self.answers.lock().unwrap() = records;
    }

    /// The plugin sends a chunk down its open stream.
    fn send(&self, chunk: &'static str) {
        let feeds = self.streams.feeds.lock().unwrap();
        let _ = feeds
            .last()
            .unwrap()
            .send(Bytes::from_static(chunk.as_bytes()));
    }

    /// Whether the plugin was let go of within [`WITHIN`].
    async fn let_go(&self) -> bool {
        within(&self.streams.let_go).await
    }

    /// Whether the plugin was asked within [`WITHIN`].
    async fn asked(&self) -> bool {
        within(&self.streams.asked).await
    }

    /// The plugin's answer to the next request it is asked, held back until
    /// the sender is used or dropped.
    fn hold(&self) -> oneshot::Sender<()> {
        let (release, released) = oneshot::channel();
        *self.streams.held_until.lock().unwrap() = Some(released);
        release
    }

    /// A request sent to the plugin's host with its cookie `plugin`, as a
    /// task the test can go on beside.
    fn send_request(
        &self,
        method: Method,
        path: &'static str,
        plugin: String,
    ) -> tokio::task::JoinHandle<axum::response::Response> {
        let app = Arc::clone(&self.app);
        tokio::spawn(async move { call(&app, method, PLUGIN_HOST, path, &plugin).await })
    }
}

/// Whether `count` is above none within [`WITHIN`].
async fn within(count: &AtomicUsize) -> bool {
    let until = tokio::time::Instant::now() + WITHIN;
    while count.load(Ordering::SeqCst) == 0 {
        if tokio::time::Instant::now() > until {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

/// The response ended as cut short, not as complete.
fn cut_short(next: Option<Result<String, String>>) {
    assert!(
        matches!(next, Some(Err(_))),
        "still open, or ended as whole: {next:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_the_session_is_signed_out_on_another_replica() {
    let h = signed_in().await;
    let mut open = h.open().await;
    // Signed out on another replica, over the same table.
    let other = Sessions::keeping(Arc::clone(&h.table) as _, h.clock.now_ns())
        .expect("the sessions' latest use is read");
    other
        .end(&h.key, crate::session::Ending::sign_out("", 0))
        .expect("the end is made");
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await, "the plugin's stream was never let go of");
}

/// A harness with Ada signed in 12 hours less 10 seconds ago, and used
/// just now.
async fn ten_seconds_from_12_hours() -> Harness {
    near_12_hours(0).await
}

/// A harness with Ada signed in 12 hours less 10 seconds ago, extended
/// `extended_ago` before now when not 0, and used just now.
async fn near_12_hours(extended_ago: i64) -> Harness {
    signed_in_ago(ABSOLUTE_NS - 10 * SECOND_NS, extended_ago).await
}

/// A harness with Ada signed in 7 days less 10 seconds ago, extended an
/// hour ago, and used just now: 10 seconds from the cap.
async fn ten_seconds_from_the_cap() -> Harness {
    signed_in_ago(EXTENSION_CAP_NS - 10 * SECOND_NS, HOUR_NS).await
}

/// A harness with Ada signed in `started_ago`, extended `extended_ago`
/// before now when not 0, and used just now.
async fn signed_in_ago(started_ago: i64, extended_ago: i64) -> Harness {
    signed_in_ago_by(started_ago, extended_ago, SessionBounds::DEFAULT).await
}

/// The same, its sessions counted by `bounds`.
async fn signed_in_ago_by(started_ago: i64, extended_ago: i64, bounds: SessionBounds) -> Harness {
    let clock = Arc::new(ManualClock::at(SystemClock.now_ns()));
    let now = clock.now_ns();
    let key = crate::session::token();
    let table = Arc::new(Table::default());
    let session = Session {
        subject: ADA.into(),
        display_name: "Ada".into(),
        directory_groups: vec![],
        started_at_ns: now - started_ago,
        last_seen_at_ns: now,
        extended_at_ns: if extended_ago > 0 {
            now - extended_ago
        } else {
            0
        },
        form_token: String::new(),
        counted: crate::session::Counted::by(&bounds, now - started_ago),
        sign_in_began_at_ns: 0,
    };
    table
        .keep(&crate::terminal::hashed(&key), &session)
        .unwrap();
    harness_by(table, clock, Some(key), bounds).await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_at_the_sessions_12_hours() {
    let h = ten_seconds_from_12_hours().await;
    let mut open = h.open().await;
    h.read_again(5 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_outlives_the_first_12_hours_of_a_session_extended() {
    let h = near_12_hours(5 * MINUTE_NS).await;
    let mut open = h.open().await;
    h.read_again(30 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    assert_eq!(h.streams.let_go.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plugin_hosts_cookie_lasts_as_long_as_the_session_it_came_from_may() {
    let h = signed_in().await;
    let started = h.clock.now_ns();
    h.clock.advance(10 * SECOND_NS);
    let set = h.enter_set().await;
    let age: i64 = set
        .split(';')
        .find_map(|part| part.trim().strip_prefix("Max-Age="))
        .expect("a Max-Age")
        .parse()
        .unwrap();
    assert!(
        h.clock.now_ns() + age * SECOND_NS >= started + EXTENSION_CAP_NS,
        "the host's cookie ends before its session can: {set}"
    );
}

/// Sessions until sign-out, in a development deployment (decisions/015,
/// amended 2026-12-10): the check of a response still open counts by the
/// same bounds, so the 7-day cap ends no stream.
#[tokio::test(flavor = "multi_thread")]
async fn with_sessions_until_sign_out_an_open_stream_survives_day_7() {
    let h = signed_in_ago_by(
        EXTENSION_CAP_NS - 10 * SECOND_NS,
        0,
        SessionBounds::UNTIL_SIGN_OUT,
    )
    .await;
    let mut open = h.open().await;
    h.read_again(30 * SECOND_NS);
    h.read_again(30 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    assert_eq!(h.streams.let_go.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn with_sessions_until_sign_out_a_plugin_hosts_cookie_carries_400_days() {
    let clock = Arc::new(ManualClock::at(SystemClock.now_ns()));
    let h = harness_by(Arc::default(), clock, None, SessionBounds::UNTIL_SIGN_OUT).await;
    let set = h.enter_set().await;
    assert!(
        set.contains(&format!("Max-Age={};", 400 * 24 * 60 * 60)),
        "{set}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_its_session_goes_idle() {
    let h = signed_in().await;
    let mut open = h.open().await;
    // A stream is not the person's use: 30 minutes of it alone is idle.
    for _ in 0..59 {
        h.read_again(30 * SECOND_NS);
    }
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    h.read_again(30 * SECOND_NS + 1);
    cut_short(open.next().await);
    assert!(h.let_go().await);
    assert_eq!(IDLE_NS, 30 * MINUTE_NS);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_an_admin_ends_the_persons_sessions() {
    let h = signed_in().await;
    let mut open = h.open().await;
    assert_eq!(
        h.app.sessions.end_person(
            ADA,
            crate::session::Ending::new(crate::session::Ended::PasswordReset, "", 0)
        ),
        Ok(1)
    );
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_its_level_is_withdrawn() {
    let h = signed_in().await;
    let mut open = h.open().await;
    h.answer(records(&[], &["ACC-1", "ACC-2"]));
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_an_account_is_taken_from_it() {
    let h = signed_in().await;
    let mut open = h.open().await;
    h.answer(records(&[INSTANCE], &["ACC-1"]));
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_the_records_go_unread_past_10_minutes() {
    let h = signed_in().await;
    let mut open = h.open().await;
    for _ in 0..20 {
        h.read_refused(30 * SECOND_NS);
    }
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    h.read_refused(1);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_sessions_stream_stays_open_and_is_never_its_use() {
    let h = signed_in().await;
    let opened_at = h.clock.now_ns();
    let mut open = h.open().await;
    for n in 0..5 {
        h.read_again(30 * SECOND_NS);
        h.send(["a\n", "b\n", "c\n", "d\n", "e\n"][n]);
        assert_eq!(
            open.next().await,
            Some(Ok(["a\n", "b\n", "c\n", "d\n", "e\n"][n].into()))
        );
    }
    let kept = h
        .table
        .inner
        .kept(&crate::terminal::hashed(&h.key))
        .unwrap()
        .unwrap();
    assert_eq!(
        kept.last_seen_at_ns, opened_at,
        "a check moved its idle clock"
    );
    assert_eq!(h.streams.let_go.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_stays_open_while_the_sessions_table_is_away() {
    let h = signed_in().await;
    let mut open = h.open().await;
    h.table.away.store(true, Ordering::SeqCst);
    h.read_again(30 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    h.table.away.store(false, Ordering::SeqCst);
    // Back, and the session signed out meanwhile: ended at the next read.
    h.app
        .sessions
        .end(&h.key, crate::session::Ending::sign_out("", 0))
        .expect("the end is made");
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
}

/// Past its 12 hours with the sessions' table away, a stream is not ended:
/// another replica may have extended the session.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_is_not_ended_at_the_12_hours_while_the_table_is_away() {
    let h = ten_seconds_from_12_hours().await;
    let mut open = h.open().await;
    h.table.away.store(true, Ordering::SeqCst);
    h.read_again(30 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    assert_eq!(h.streams.let_go.load(Ordering::SeqCst), 0);
}

/// The 7-day cap ends a stream with the sessions' table away: no table is
/// needed to know it, and no extension moves it.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_at_the_cap_while_the_table_is_away() {
    let h = ten_seconds_from_the_cap().await;
    let mut open = h.open().await;
    h.table.away.store(true, Ordering::SeqCst);
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

/// The same, after a sweep has let go of this replica's copy of the
/// session: the stream still knows when the session started.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_at_the_cap_while_the_table_is_away_after_a_sweep() {
    let h = ten_seconds_from_the_cap().await;
    let mut open = h.open().await;
    h.table.away.store(true, Ordering::SeqCst);
    h.clock.advance(30 * SECOND_NS);
    h.app.sessions.sweep(h.clock.now_ns());
    h.read_again(0);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_end_is_read_again_before_it_is_made() {
    let h = signed_in().await;
    let mut open = h.open().await;
    // One read answers that there is no such session; the next has it.
    h.table.forgets.store(1, Ordering::SeqCst);
    h.read_again(30 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    assert_eq!(h.streams.let_go.load(Ordering::SeqCst), 0);
}

#[test]
fn the_check_is_every_read_of_the_records_which_is_every_30_seconds() {
    assert_eq!(crate::records::REFRESH_NS, 30 * SECOND_NS);
    assert_eq!(ABSOLUTE_NS, 12 * HOUR_NS);
}

/// A read of the records while the plugin's answer to an act is still
/// awaited is seen when the answer comes: the act is let finish, and its
/// answer is cut short before anything of it is relayed.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_while_an_acts_answer_is_awaited_ends_the_answer_when_it_comes() {
    let h = signed_in().await;
    let plugin = h.enter().await;
    let release = h.hold();
    let answering = h.send_request(Method::POST, "/act", plugin);
    assert!(h.asked().await, "the plugin was never asked");
    Sessions::keeping(Arc::clone(&h.table) as _, h.clock.now_ns())
        .expect("the sessions' latest use is read")
        .end(&h.key, crate::session::Ending::sign_out("", 0))
        .expect("the end is made");
    h.read_again(30 * SECOND_NS);
    release.send(()).unwrap();
    let answer = tokio::time::timeout(WITHIN, answering)
        .await
        .expect("an answer")
        .unwrap();
    assert_eq!(answer.status(), StatusCode::OK);
    let mut open = Open {
        body: answer.into_body().into_data_stream(),
    };
    cut_short(open.next().await);
}

/// A page's request whose session is found ended while its answer is still
/// awaited lets the plugin go at once, and is answered as a request arriving
/// after the end is: sent back to sign in.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_found_ended_before_its_answer_comes_lets_the_plugin_go() {
    let h = signed_in().await;
    let plugin = h.enter().await;
    let release = h.hold();
    let answering = h.send_request(Method::GET, "/events", plugin);
    assert!(h.asked().await, "the plugin was never asked");
    Sessions::keeping(Arc::clone(&h.table) as _, h.clock.now_ns())
        .expect("the sessions' latest use is read")
        .end(&h.key, crate::session::Ending::sign_out("", 0))
        .expect("the end is made");
    h.read_again(30 * SECOND_NS);
    assert!(
        h.let_go().await,
        "the plugin was still asked for a page whose session ended"
    );
    let answer = tokio::time::timeout(WITHIN, answering)
        .await
        .expect("an answer")
        .unwrap();
    assert_eq!(answer.status(), StatusCode::SEE_OTHER);
    drop(release);
}

/// The plugin's host with the dashboard's sessions' table away, and nothing
/// of the session held, as just after a restart: refused for now, in a
/// fixed sentence, never the store's own words.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_away_is_said_on_a_plugins_host_in_a_fixed_sentence() {
    let h = signed_in().await;
    let plugin = h.enter().await;
    let Harness {
        app, table, clock, ..
    } = h;
    let mut built = Arc::try_unwrap(app).ok().expect("one reference");
    let admin = Arc::get_mut(&mut built.admin).expect("one reference");
    let sign_in = Arc::get_mut(&mut admin.sign_in).expect("one reference");
    sign_in.sessions = Arc::new(
        Sessions::keeping(Arc::clone(&table) as _, clock.now_ns())
            .expect("the sessions' latest use is read"),
    );
    let restarted = Arc::new(built);
    table.away.store(true, Ordering::SeqCst);
    let answer = get(&restarted, PLUGIN_HOST, "/events", &plugin).await;
    assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(answer.into_body(), usize::MAX)
        .await
        .unwrap();
    let said = String::from_utf8_lossy(&body);
    assert!(!said.contains("table is away"), "{said}");
    assert!(said.contains("try again shortly"), "{said}");
}

/// Ada's delegation to a client, covering `read` on the instance and the
/// accounts the records give her, made as the OAuth flow makes one: its id.
async fn delegated(app: &App) -> String {
    use crate::delegation::{check_asked, Consent, Covers, Registration, Resource};
    const BACK: &str = "http://127.0.0.1:53682/callback";
    const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
    let now = app.clock.now_ns();
    let registered = Registration {
        name: "Claude".into(),
        redirect_uris: vec![BACK.into()],
        software_id: String::new(),
    };
    let client = app
        .delegations
        .register(registered, now)
        .await
        .unwrap()
        .unwrap();
    let asked = check_asked(
        client.clone(),
        BACK,
        "code",
        CHALLENGE,
        "S256",
        "st",
        Resource::Mcp,
    )
    .unwrap();
    let id = app.delegations.open(asked, now);
    let person = crate::terminal::Person {
        subject: ADA.into(),
        display_name: "Ada".into(),
        directory_groups: vec![],
        signed_in_at_ns: now,
    };
    let (_, confirm) = app.delegations.signed_in(&id, person, now).unwrap();
    let covers = Covers {
        prepare_only: Default::default(),
        everything: false,
        deployment_admin: false,
        plugins: [(INSTANCE.to_string(), String::new(), "read".to_string())].into(),
        unmatched: Default::default(),
        account_groups: ["AcG-1".to_string()].into(),
        acting: None,
    };
    let consent = Some(Consent { covers, days: 30 });
    let (_, code) = app
        .delegations
        .decide(&id, &confirm, consent, now)
        .await
        .unwrap()
        .unwrap();
    let (delegation, _) = app
        .delegations
        .redeem(&code.unwrap(), VERIFIER, BACK, &client.client_id, None, now)
        .await
        .unwrap()
        .unwrap();
    delegation.id
}

/// A stream opened through a delegation ends when the delegation is
/// withdrawn, as one opened from a session ends with the session.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_stream_ends_when_its_delegation_is_withdrawn() {
    let h = signed_in().await;
    let id = delegated(&h.app).await;
    let now = h.clock.now_ns();
    let plugins = h.app.plugins.as_ref().expect("plugins");
    let came = crate::plugins::Came::Delegation(id.clone());
    let code = plugins.mint(came, INSTANCE, meridian_access::AccessLevel::Read, now);
    let path = format!("{}?code={code}", crate::plugins::ENTER_PATH);
    let entered = get(&h.app, PLUGIN_HOST, &path, "").await;
    assert_eq!(entered.status(), StatusCode::SEE_OTHER);
    let set = entered.headers()[SET_COOKIE].to_str().unwrap();
    let plugin = set.split(';').next().unwrap().to_string();
    let answer = get(&h.app, PLUGIN_HOST, "/events", &plugin).await;
    assert_eq!(answer.status(), StatusCode::OK);
    let mut open = Open {
        body: answer.into_body().into_data_stream(),
    };
    assert_eq!(open.next().await, Some(Ok("open\n".into())));
    h.read_again(30 * SECOND_NS);
    h.send("still\n");
    assert_eq!(open.next().await, Some(Ok("still\n".into())));
    let withdrawn = h.app.delegations.revoke(&id, ADA, "withdrawn", now).await;
    assert_eq!(withdrawn, Ok(true));
    h.read_again(30 * SECOND_NS);
    cut_short(open.next().await);
    assert!(h.let_go().await);
}
