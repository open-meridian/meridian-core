//! Signing in again after a session ends, with only what the directory asks:
//! the sign-in hint kept in the browser, the directory's address carrying it,
//! "Sign in as someone else", and the session's own marker.
//!
//! The firm's provider is stood in for here by a few routes on a loopback
//! port, signing with HS256 under the client's secret, so the whole of a
//! sign-in -- the address, the callback, the token's checks -- runs in
//! process.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::{Form, State};
use axum::http::header::{COOKIE, LOCATION, SET_COOKIE};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use super::{admins, app_holding_ada, app_with, body_of, ADA, T0};
use crate::admin::App;
use crate::oidc::{Oidc, OidcConfig};
use crate::router::router;
use crate::session::{
    Ending, InMemory, Resumed, Session, SessionStore, Sessions, SESSION_ENDED_HEADER,
};
use crate::web::{PERSON_SIGNED_IN, SESSION_COOKIE, SIGN_IN_COOKIE};

const HINT: &str = "__Host-meridian_signin_hint";
const SESSION: &str = "/session";
pub(super) const SECRET: &str = "stand-in-secret-for-tests";

pub(super) fn hint_for(name: &str) -> String {
    format!("{HINT}={}", URL_SAFE_NO_PAD.encode(name))
}

async fn send(app: &Arc<App>, request: Request<Body>) -> Response {
    router(Arc::clone(app))
        .oneshot(request)
        .await
        .expect("a response")
}

pub(super) async fn get_with(app: &Arc<App>, path: &str, cookie: &str) -> Response {
    let mut request = Request::get(path);
    if !cookie.is_empty() {
        request = request.header(COOKIE, cookie);
    }
    send(app, request.body(Body::empty()).unwrap()).await
}

pub(super) fn set_cookies(response: &Response) -> Vec<String> {
    response
        .headers()
        .get_all(SET_COOKIE)
        .iter()
        .map(|value| value.to_str().expect("ascii").to_string())
        .collect()
}

fn hint_set(response: &Response) -> Option<String> {
    set_cookies(response)
        .into_iter()
        .find(|cookie| cookie.starts_with(&format!("{HINT}=")))
}

pub(super) fn cookie_pair(set: &str) -> String {
    set.split(';').next().expect("a pair").to_string()
}

// ── The provider, stood in for ──────────────────────────────────────────────

/// What the stand-in answers the next token request with.
#[derive(Clone)]
pub(super) struct Answer {
    pub(super) claims: serde_json::Value,
    pub(super) auth_time_s: i64,
    pub(super) nonce: String,
    /// The PKCE challenge the code was asked under: an exchange whose
    /// verifier does not answer it is refused, as a provider refuses it.
    pub(super) challenge: String,
}

pub(super) struct Provider {
    pub(super) issuer: String,
    pub(super) answer: Arc<Mutex<Answer>>,
}

impl Provider {
    /// The provider asked at `url`, as a browser sent there would ask it:
    /// its answer carries that request's nonce, and its code that
    /// request's PKCE challenge.
    pub(super) fn asked_at(&self, url: &reqwest::Url) {
        let mut answer = self.answer.lock().unwrap();
        answer.nonce = param(url, "nonce").expect("a nonce");
        answer.challenge = param(url, "code_challenge").expect("a PKCE challenge");
    }
}

pub(super) fn ada_claims() -> serde_json::Value {
    serde_json::json!({
        "sub": "8812", "name": "Ada Park", "preferred_username": "apark-login-7",
        "email": "ada@example.org", "groups": ["Admins"],
    })
}

pub(super) fn ben_claims() -> serde_json::Value {
    serde_json::json!({
        "sub": "8813", "name": "Ben Okafor", "preferred_username": "bokafor",
        "email": "ben@example.org", "groups": ["staff"],
    })
}

/// HMAC-SHA256, as RFC 2104 writes it: the key fits one block here.
fn hs256(input: &[u8]) -> Vec<u8> {
    let mut key = [0u8; 64];
    key[..SECRET.len()].copy_from_slice(SECRET.as_bytes());
    let pad = |byte: u8| key.iter().map(|k| k ^ byte).collect::<Vec<u8>>();
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(input)
        .finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .to_vec()
}

pub(super) async fn stand_in() -> Provider {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let answer = Arc::new(Mutex::new(Answer {
        claims: ada_claims(),
        auth_time_s: T0 / 1_000_000_000,
        nonce: String::new(),
        challenge: String::new(),
    }));
    let discovery = serde_json::json!({
        "issuer": issuer,
        "authorization_endpoint": format!("{issuer}/authorize"),
        "token_endpoint": format!("{issuer}/token"),
        "jwks_uri": format!("{issuer}/jwks"),
        "response_types_supported": ["code"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["HS256"],
    });
    let token = {
        let issuer = issuer.clone();
        move |State(answer): State<Arc<Mutex<Answer>>>,
              Form(exchange): Form<HashMap<String, String>>| async move {
            let answer = answer.lock().unwrap().clone();
            // PKCE (RFC 7636 4.6): the verifier must answer the challenge the
            // code was asked under, or there is no token.
            let verifier = exchange.get("code_verifier").cloned().unwrap_or_default();
            if URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())) != answer.challenge {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({"error": "invalid_grant"})),
                )
                    .into_response();
            }
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64;
            let mut claims = answer.claims.clone();
            for (name, value) in [
                ("iss", serde_json::json!(issuer)),
                ("aud", serde_json::json!("meridian-dashboard")),
                ("iat", serde_json::json!(now)),
                ("exp", serde_json::json!(now + 300)),
                ("auth_time", serde_json::json!(answer.auth_time_s)),
                ("nonce", serde_json::json!(answer.nonce)),
            ] {
                claims[name] = value;
            }
            let signing = format!(
                "{}.{}",
                URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#),
                URL_SAFE_NO_PAD.encode(claims.to_string())
            );
            let signature = URL_SAFE_NO_PAD.encode(hs256(signing.as_bytes()));
            Json(serde_json::json!({
                "access_token": "stand-in", "token_type": "Bearer", "expires_in": 300,
                "id_token": format!("{signing}.{signature}"),
            }))
            .into_response()
        }
    };
    let routes = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || async move { Json(discovery) }),
        )
        .route(
            "/jwks",
            get(|| async { Json(serde_json::json!({"keys": []})) }),
        )
        .route("/token", post(token))
        .with_state(Arc::clone(&answer));
    tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    Provider { issuer, answer }
}

/// Sessions kept in memory, every row they were given recorded as it was
/// given.
#[derive(Default)]
pub(super) struct Recorded {
    inner: InMemory,
    rows: Mutex<Vec<String>>,
}

impl SessionStore for Recorded {
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String> {
        self.rows
            .lock()
            .unwrap()
            .push(format!("{hash} {session:?}"));
        self.inner.keep(hash, session)
    }
    fn kept(&self, hash: &str) -> Result<Option<Session>, String> {
        self.inner.kept(hash)
    }
    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String> {
        self.inner.touch(hash, last_seen_at_ns)
    }
    fn end(&self, hash: &str, ending: &Ending) -> Result<(), String> {
        self.inner.end(hash, ending)
    }
    fn end_person(&self, subject: &str, ending: &Ending) -> Result<usize, String> {
        self.inner.end_person(subject, ending)
    }
    fn sweep(&self, now_ns: i64, resumed: Resumed) -> Result<(), String> {
        self.inner.sweep(now_ns, resumed)
    }
    fn latest_use(&self) -> Result<Option<i64>, String> {
        self.inner.latest_use()
    }
}

/// Sessions kept in memory, as a table that can be away: read, it fails
/// while `away` is set.
#[derive(Default)]
struct Away {
    inner: InMemory,
    away: AtomicBool,
}

impl Away {
    fn answers(&self) -> Result<(), String> {
        if self.away.load(Ordering::SeqCst) {
            Err("the sessions' table is away".into())
        } else {
            Ok(())
        }
    }
}

impl SessionStore for Away {
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String> {
        self.answers()?;
        self.inner.keep(hash, session)
    }
    fn kept(&self, hash: &str) -> Result<Option<Session>, String> {
        self.answers()?;
        self.inner.kept(hash)
    }
    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String> {
        self.answers()?;
        self.inner.touch(hash, last_seen_at_ns)
    }
    fn end(&self, hash: &str, ending: &Ending) -> Result<(), String> {
        self.answers()?;
        self.inner.end(hash, ending)
    }
    fn end_person(&self, subject: &str, ending: &Ending) -> Result<usize, String> {
        self.answers()?;
        self.inner.end_person(subject, ending)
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

/// A dashboard whose sessions are kept in `store`, its clock at `now`.
fn keeping_in(store: &Arc<Away>, now: i64) -> Arc<App> {
    let kept = Arc::clone(store) as Arc<dyn SessionStore>;
    reshaped(app_with(Some(admins()), T0, now), move |sign_in| {
        sign_in.sessions =
            Arc::new(Sessions::keeping(kept, T0).expect("the sessions' latest use is read"));
    })
}

pub(super) fn reshaped(
    app: Arc<App>,
    change: impl FnOnce(&mut crate::sign_in::SignIn),
) -> Arc<App> {
    let mut built = Arc::try_unwrap(app).ok().expect("one reference");
    let sign_in = Arc::get_mut(
        &mut Arc::get_mut(&mut built.admin)
            .expect("one reference")
            .sign_in,
    )
    .expect("one reference");
    change(sign_in);
    Arc::new(built)
}

/// A dashboard signing people in through the stand-in, its sessions
/// recorded, in deployment `deployment`.
pub(super) async fn through(provider: &Provider, deployment: &str) -> (Arc<App>, Arc<Recorded>) {
    let oidc = Oidc::discover(&OidcConfig {
        issuer: provider.issuer.clone(),
        client_id: "meridian-dashboard".into(),
        client_secret: Some(SECRET.into()),
        redirect_url: "https://dashboard.example.org/callback".into(),
        groups_claim: "groups".into(),
        trusted_audiences: vec![],
    })
    .await
    .expect("the stand-in is discovered");
    let store = Arc::new(Recorded::default());
    let kept = Arc::clone(&store);
    let app = reshaped(app_with(Some(admins()), T0, T0), move |sign_in| {
        sign_in.oidc = Some(Arc::new(oidc));
        sign_in.sessions = Arc::new(
            Sessions::keeping(kept as Arc<dyn SessionStore>, T0)
                .expect("the sessions' latest use is read"),
        );
        sign_in.deployment_id = deployment.to_string();
    });
    (app, store)
}

/// The directory's address a sign-in started at `path` goes to.
pub(super) async fn authorize_url(
    app: &Arc<App>,
    path: &str,
    cookie: &str,
) -> (reqwest::Url, String) {
    let started = get_with(app, path, cookie).await;
    assert_eq!(started.status(), StatusCode::SEE_OTHER, "{path}");
    let location = started.headers()[LOCATION].to_str().unwrap().to_string();
    let state = set_cookies(&started)
        .into_iter()
        .find(|c| c.starts_with(&format!("__Host-{SIGN_IN_COOKIE}=")))
        .map(|c| cookie_pair(&c))
        .expect("the state cookie");
    (reqwest::Url::parse(&location).expect("a URL"), state)
}

pub(super) fn param(url: &reqwest::Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

/// A whole sign-in through the stand-in, started at `path`: the callback's
/// answer.
pub(super) async fn signed_in(
    app: &Arc<App>,
    provider: &Provider,
    path: &str,
    cookie: &str,
) -> Response {
    let (url, state_cookie) = authorize_url(app, path, cookie).await;
    provider.asked_at(&url);
    let state = param(&url, "state").expect("a state");
    let cookies = if cookie.is_empty() {
        state_cookie
    } else {
        format!("{cookie}; {state_cookie}")
    };
    get_with(app, &format!("/callback?state={state}&code=c-1"), &cookies).await
}

pub(super) fn session_cookie(response: &Response) -> String {
    set_cookies(response)
        .into_iter()
        .find(|c| c.starts_with(&format!("__Host-{SESSION_COOKIE}=")))
        .map(|c| cookie_pair(&c))
        .expect("a session cookie")
}

async fn marker_of(app: &Arc<App>, session: &str) -> String {
    let answer = get_with(app, SESSION, session).await;
    assert_eq!(answer.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&body_of(answer).await).expect("JSON");
    body["person_marker"]
        .as_str()
        .expect("a marker")
        .to_string()
}

/// Every event and span field this thread logs while it is held.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<String>>>);

struct Visit<'a>(&'a mut String);

impl tracing::field::Visit for Visit<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl Lines {
    fn push(&self, record: impl FnOnce(&mut Visit<'_>)) {
        let mut line = String::new();
        record(&mut Visit(&mut line));
        self.0.lock().unwrap().push(line);
    }
    fn all(&self) -> String {
        self.0.lock().unwrap().join("\n")
    }

    /// Held as this thread's subscriber until the guard drops. A second
    /// subscriber stays registered for the whole run beside it: with one
    /// alone, tracing-core asks only the calling thread's default for a
    /// callsite met for the first time, so one another test's thread met
    /// first, while these lines were held, would be cached as never wanted
    /// and its lines lost here.
    fn held(&self) -> tracing::subscriber::DefaultGuard {
        static ALONGSIDE: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        ALONGSIDE.get_or_init(|| tracing::Dispatch::new(Lines::default()));
        tracing::subscriber::set_default(self.clone())
    }
}

impl tracing::Subscriber for Lines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        self.push(|visit| span.record(visit));
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        self.push(|visit| values.record(visit));
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        self.push(|visit| event.record(visit));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

// ── The hint: set, carried, cleared ─────────────────────────────────────────

#[tokio::test]
async fn the_directorys_address_carries_the_hint_and_still_asks_afresh() {
    let provider = stand_in().await;
    let (app, _) = through(&provider, "DEP-again").await;

    // No hint: today's sign-in, straight to the directory, no login_hint.
    let (url, _) = authorize_url(&app, "/sign-in", "").await;
    assert_eq!(param(&url, "login_hint"), None, "{url}");
    assert_eq!(param(&url, "prompt").as_deref(), Some("login"));
    assert_eq!(param(&url, "max_age").as_deref(), Some("0"));

    // A hint: a page first, naming who and offering somebody else.
    let page = get_with(&app, "/sign-in", &hint_for("apark-login-7")).await;
    assert_eq!(page.status(), StatusCode::OK);
    let page = body_of(page).await;
    assert!(page.contains("Sign in again as apark-login-7"), "{page}");
    assert!(page.contains("href=\"/sign-in?again\""), "{page}");
    assert!(
        page.contains("<form method=\"post\" action=\"/sign-in/someone-else\">"),
        "{page}"
    );
    assert!(page.contains("Sign in as someone else"), "{page}");

    // Going on: the hint on the directory's address, beside what made every
    // sign-in fresh before it.
    let (url, _) = authorize_url(&app, "/sign-in?again", &hint_for("apark-login-7")).await;
    assert_eq!(param(&url, "login_hint").as_deref(), Some("apark-login-7"));
    assert_eq!(param(&url, "prompt").as_deref(), Some("login"));
    assert_eq!(param(&url, "max_age").as_deref(), Some("0"));
}

#[tokio::test]
async fn a_stale_answer_is_still_refused_with_a_hint_present() {
    let provider = stand_in().await;
    let (app, _) = through(&provider, "DEP-again").await;
    provider.answer.lock().unwrap().auth_time_s = T0 / 1_000_000_000 - 3_600;

    let back = signed_in(
        &app,
        &provider,
        "/sign-in?again",
        &hint_for("apark-login-7"),
    )
    .await;
    assert_eq!(back.status(), StatusCode::BAD_REQUEST);
    assert!(
        !set_cookies(&back)
            .iter()
            .any(|c| c.starts_with(&format!("__Host-{SESSION_COOKIE}="))),
        "no session"
    );
    assert!(body_of(back).await.contains("earlier sign-in"));
}

#[tokio::test]
async fn a_hint_for_one_person_answered_as_another_signs_the_other_in() {
    let provider = stand_in().await;
    let (app, _) = through(&provider, "DEP-again").await;

    let ada = signed_in(&app, &provider, "/sign-in", "").await;
    assert_eq!(ada.status(), StatusCode::SEE_OTHER);
    let ada_hint = hint_set(&ada).expect("a hint set at sign-in");
    assert_eq!(
        cookie_pair(&ada_hint),
        hint_for("apark-login-7"),
        "the preferred username, not the name shown"
    );
    let ada_marker = marker_of(&app, &session_cookie(&ada)).await;

    // The hint says Ada; the directory answers Ben. Ben is signed in.
    provider.answer.lock().unwrap().claims = ben_claims();
    let ben = signed_in(&app, &provider, "/sign-in?again", &cookie_pair(&ada_hint)).await;
    assert_eq!(ben.status(), StatusCode::SEE_OTHER);
    let ben_session = session_cookie(&ben);
    let session = app
        .sessions
        .find(ben_session.split_once('=').unwrap().1, T0)
        .expect("signed in");
    assert_eq!(session.subject, format!("{}|8813", provider.issuer));
    assert_eq!(session.display_name, "Ben Okafor");
    assert_eq!(
        hint_set(&ben).map(|c| cookie_pair(&c)),
        Some(hint_for("bokafor")),
        "replaced by who signed in"
    );
    // And the marker the desktop compares says somebody else.
    assert_ne!(marker_of(&app, &ben_session).await, ada_marker);
}

#[tokio::test]
async fn a_hostile_hint_is_escaped_or_dropped_and_never_reaches_a_header_raw() {
    let provider = stand_in().await;
    let (app, _) = through(&provider, "DEP-again").await;

    // Markup: shown escaped, and encoded on the directory's address.
    let markup = "<script>alert(1)</script>";
    let page = body_of(get_with(&app, "/sign-in", &hint_for(markup)).await).await;
    assert!(
        page.contains("&lt;script&gt;alert(1)&lt;/script&gt;"),
        "{page}"
    );
    assert!(!page.contains(markup), "{page}");
    let started = get_with(&app, "/sign-in?again", &hint_for(markup)).await;
    let location = started.headers()[LOCATION].to_str().unwrap();
    assert!(
        location.contains("login_hint=%3Cscript%3Ealert%281%29%3C%2Fscript%3E"),
        "{location}"
    );
    assert!(!location.contains('<'), "{location}");

    // A line break, past the bound, not base64url, not UTF-8: dropped, and
    // the sign-in is today's, with no hint.
    for cookie in [
        hint_for("ada\r\nSet-Cookie: x=1"),
        hint_for(&"a".repeat(257)),
        format!("{HINT}=ada<b>"),
        format!("{HINT}={}", URL_SAFE_NO_PAD.encode([0xff, 0xfe])),
    ] {
        let started = get_with(&app, "/sign-in?again", &cookie).await;
        assert_eq!(started.status(), StatusCode::SEE_OTHER, "{cookie}");
        let url = reqwest::Url::parse(started.headers()[LOCATION].to_str().unwrap()).unwrap();
        assert_eq!(param(&url, "login_hint"), None, "{cookie}");
        let started = get_with(&app, "/sign-in", &cookie).await;
        assert_eq!(
            started.status(),
            StatusCode::SEE_OTHER,
            "no page offered: {cookie}"
        );
    }

    // And one a directory answered with: never kept unfit.
    provider.answer.lock().unwrap().claims["preferred_username"] =
        serde_json::json!("ada\r\nX-Evil: 1");
    let back = signed_in(&app, &provider, "/sign-in", "").await;
    assert_eq!(
        hint_set(&back).map(|c| cookie_pair(&c)),
        Some(hint_for("ada@example.org")),
        "an unfit preferred username falls to the email"
    );
}

#[tokio::test]
async fn the_direct_form_prefills_the_name_and_reads_it_from_the_form() {
    let app = app_holding_ada();
    let first = super::posting(Arc::clone(&app), "name=ada&password=correct+horse+battery").await;
    assert_eq!(first.status(), StatusCode::SEE_OTHER);
    let set = hint_set(&first).expect("a hint set at sign-in");
    assert_eq!(cookie_pair(&set), hint_for("ada"), "the name as typed");
    assert!(
        set.contains("Max-Age=604800") && set.contains("HttpOnly") && set.contains("Secure"),
        "{set}"
    );

    let page = body_of(get_with(&app, "/sign-in", &cookie_pair(&set)).await).await;
    assert!(page.contains("Sign in again as ada"), "{page}");
    // The remembered name as plain text, for password managers in a hidden
    // field, and no greyed box.
    assert!(page.contains("<strong>ada</strong>"), "{page}");
    assert!(
        page.contains(
            "type=\"hidden\" id=\"name\" name=\"name\" autocomplete=\"username\" value=\"ada\""
        ),
        "{page}"
    );
    assert!(!page.contains("readonly"), "{page}");
    assert!(page.contains("action=\"/sign-in/someone-else\""), "{page}");

    // Presentation only: the server reads the name from the form.
    let other = super::posting(Arc::clone(&app), "name=eve&password=correct+horse+battery").await;
    assert_eq!(other.status(), StatusCode::UNAUTHORIZED);
    // And the page refusing it still offers the way back.
    let refused = send(
        &app,
        Request::post("/sign-in")
            .header("content-type", "application/x-www-form-urlencoded")
            .header(COOKIE, cookie_pair(&set))
            .body(Body::from("name=ada&password=not+it"))
            .unwrap(),
    )
    .await;
    let refused = body_of(refused).await;
    assert!(refused.contains("<strong>ada</strong>"), "{refused}");
    assert!(!refused.contains("readonly"), "{refused}");
}

#[tokio::test]
async fn sign_out_and_someone_else_clear_the_hint_and_a_session_ending_by_its_clock_leaves_it() {
    let app = app_holding_ada();
    let first = super::posting(Arc::clone(&app), "name=ada&password=correct+horse+battery").await;
    let hint = cookie_pair(&hint_set(&first).expect("set"));
    let session = session_cookie(&first);

    // Sign out: the person's own, so the next one starts fresh.
    let token = app
        .sessions
        .find(session.split_once('=').unwrap().1, T0)
        .unwrap()
        .form_token;
    let out = send(
        &app,
        Request::post("/sign-out")
            .header("content-type", "application/x-www-form-urlencoded")
            .header(COOKIE, format!("{session}; {hint}"))
            .body(Body::from(format!("form_token={token}")))
            .unwrap(),
    )
    .await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    let cleared = hint_set(&out).expect("cleared on sign out");
    assert!(
        cleared.starts_with(&format!("{HINT}=;")) && cleared.contains("Max-Age=0"),
        "{cleared}"
    );
    assert!(
        set_cookies(&out)
            .iter()
            .any(|c| c.starts_with(&format!("__Host-{SESSION_COOKIE}=;"))),
        "and the session's cookie, as before"
    );

    // Sign in as someone else, with no session left to end: cleared, and
    // today's sign-in.
    let elsewhere = send(
        &app,
        Request::post("/sign-in/someone-else")
            .header("content-type", "application/x-www-form-urlencoded")
            .header(COOKIE, &hint)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(elsewhere.status(), StatusCode::SEE_OTHER);
    assert_eq!(elsewhere.headers()[LOCATION], "/sign-in");
    let cleared = hint_set(&elsewhere).expect("cleared");
    assert!(cleared.contains("Max-Age=0"), "{cleared}");

    // A session its clock ended: nothing clears the hint, so the next
    // sign-in offers it.
    let again = super::posting(Arc::clone(&app), "name=ada&password=correct+horse+battery").await;
    let session = session_cookie(&again);
    let hint = cookie_pair(&hint_set(&again).unwrap());
    let later = reshaped(app, |sign_in| {
        sign_in.clock = Arc::new(super::At(T0 + crate::session::ABSOLUTE_NS + 1));
    });
    later
        .records
        .store(admins(), T0 + crate::session::ABSOLUTE_NS + 1);
    let home = get_with(&later, "/", &format!("{session}; {hint}")).await;
    assert!(
        hint_set(&home).is_none(),
        "an ended session leaves the hint"
    );
    let page = body_of(get_with(&later, "/sign-in", &hint).await).await;
    assert!(page.contains("Sign in again as ada"), "{page}");
}

async fn someone_else(app: &Arc<App>, cookies: &str, body: String) -> Response {
    send(
        app,
        Request::post("/sign-in/someone-else")
            .header("content-type", "application/x-www-form-urlencoded")
            .header(COOKIE, cookies)
            .body(Body::from(body))
            .unwrap(),
    )
    .await
}

#[tokio::test]
async fn someone_else_ends_the_session_the_browser_carries_too() {
    let app = app_holding_ada();
    let first = super::posting(Arc::clone(&app), "name=ada&password=correct+horse+battery").await;
    let hint = cookie_pair(&hint_set(&first).expect("set"));
    let session = session_cookie(&first);
    let key = session.split_once('=').unwrap().1.to_string();
    let cookies = format!("{session}; {hint}");
    let token = app.sessions.find(&key, T0).unwrap().form_token;

    // Offered with her session live: a form carrying its form token.
    let page = body_of(get_with(&app, "/sign-in", &cookies).await).await;
    assert!(
        page.contains("<form method=\"post\" action=\"/sign-in/someone-else\">"),
        "{page}"
    );
    assert!(
        page.contains(&format!("name=\"form_token\" value=\"{token}\"")),
        "{page}"
    );

    // A link, from this page or any other, ends nothing.
    let linked = get_with(&app, "/sign-in/someone-else", &cookies).await;
    assert_eq!(linked.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert!(app.sessions.is_live(&key, T0).unwrap());
    // Nor does a post that did not come from her session.
    let forged = someone_else(&app, &cookies, "form_token=not-hers".into()).await;
    assert_eq!(forged.status(), StatusCode::BAD_REQUEST);
    assert!(app.sessions.is_live(&key, T0).unwrap());

    // Hers: her session ended, both cookies cleared, today's sign-in.
    let out = someone_else(&app, &cookies, format!("form_token={token}")).await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(out.headers()[LOCATION], "/sign-in");
    assert!(
        !app.sessions.is_live(&key, T0).unwrap(),
        "her session ended"
    );
    let set = set_cookies(&out);
    assert!(
        set.iter().any(
            |c| c.starts_with(&format!("__Host-{SESSION_COOKIE}=;")) && c.contains("Max-Age=0")
        ),
        "{set:?}"
    );
    assert!(
        set.iter()
            .any(|c| c.starts_with(&format!("{HINT}=;")) && c.contains("Max-Age=0")),
        "{set:?}"
    );
    // And her session's cookie, presented again, signs nobody in.
    let home = body_of(get_with(&app, "/", &session).await).await;
    assert!(home.contains("to this deployment"), "{home}");
}

#[tokio::test]
async fn no_store_row_sign_in_record_or_log_line_holds_the_login_name() {
    let provider = stand_in().await;
    let (app, store) = through(&provider, "DEP-again").await;
    let mut records = app.bus.subscribe_every(PERSON_SIGNED_IN);
    let lines = Lines::default();
    let back = {
        let _held = lines.held();
        signed_in(&app, &provider, "/sign-in", "").await
    };
    assert_eq!(back.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        hint_set(&back).map(|c| cookie_pair(&c)),
        Some(hint_for("apark-login-7")),
        "in the browser"
    );
    // The capture works: the sign-in's own line is in it.
    assert!(lines.all().contains("signed in"), "{}", lines.all());
    assert!(!lines.all().contains("apark-login-7"), "{}", lines.all());
    let rows = store.rows.lock().unwrap().join("\n");
    assert!(rows.contains("Ada Park"), "the capture works: {rows}");
    assert!(!rows.contains("apark-login-7"), "{rows}");
    let record = records.try_recv().expect("a sign-in record");
    assert!(
        !String::from_utf8_lossy(&record.envelope.payload).contains("apark-login-7"),
        "the sign-in record"
    );
}

// ── The session's own marker ────────────────────────────────────────────────

#[tokio::test]
async fn the_marker_needs_a_session_and_is_kept_from_other_origins_and_caches() {
    let app = app_with(Some(admins()), T0, T0);
    let key = app.sessions.start(ADA, "Ada Park", vec![], T0);
    let session = format!("__Host-{SESSION_COOKIE}={key}");

    // No session, never or no longer: the marked 401.
    for cookie in [
        String::new(),
        format!("__Host-{SESSION_COOKIE}=ended-or-never"),
    ] {
        let refused = get_with(&app, SESSION, &cookie).await;
        assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(refused.headers()[SESSION_ENDED_HEADER], "true");
        assert_eq!(refused.headers()["cache-control"], "no-store");
        assert_eq!(body_of(refused).await, r#"{"error":"not signed in"}"#);
    }

    let answered = get_with(&app, SESSION, &session).await;
    assert_eq!(answered.status(), StatusCode::OK);
    assert!(answered.headers().get(SESSION_ENDED_HEADER).is_none());
    assert_eq!(answered.headers()["cache-control"], "no-store");
    assert_eq!(
        answered.headers()["cross-origin-resource-policy"],
        "same-origin"
    );
    assert!(answered
        .headers()
        .get("access-control-allow-origin")
        .is_none());
    let body: serde_json::Value = serde_json::from_str(&body_of(answered).await).unwrap();
    let marker = body["person_marker"].as_str().expect("a marker");
    assert_eq!(marker.len(), 22, "128 bits and a little more, base64url");
    assert!(!marker.contains(ADA) && !marker.contains("8812"));

    // Read from a page on another origin -- a plugin's host is same-site --
    // and refused, whatever the cookie.
    for site in ["same-site", "cross-site"] {
        let answer = send(
            &app,
            Request::get(SESSION)
                .header(COOKIE, &session)
                .header("sec-fetch-site", site)
                .header("origin", "https://alpaca.plugins.example.org")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(answer.status(), StatusCode::FORBIDDEN, "{site}");
        assert!(answer.headers().get(SESSION_ENDED_HEADER).is_none());
        assert!(answer
            .headers()
            .get("access-control-allow-origin")
            .is_none());
    }
    let own = send(
        &app,
        Request::get(SESSION)
            .header(COOKIE, &session)
            .header("sec-fetch-site", "same-origin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(own.status(), StatusCode::OK);
}

#[tokio::test]
async fn the_same_person_has_one_marker_and_another_person_another() {
    let app = app_with(Some(admins()), T0, T0);
    let first = app.sessions.start(ADA, "Ada Park", vec![], T0);
    let second = app.sessions.start(ADA, "Ada Park", vec![], T0 + 1);
    let ben = app
        .sessions
        .start("https://directory.example.org|8813", "Ben", vec![], T0);
    let of = |key: &str| format!("__Host-{SESSION_COOKIE}={key}");
    let a = marker_of(&app, &of(&first)).await;
    assert_eq!(a, marker_of(&app, &of(&second)).await, "A then A");
    assert_ne!(a, marker_of(&app, &of(&ben)).await, "A then B");
}

#[tokio::test]
async fn two_deployments_give_one_person_different_markers() {
    let in_deployment = |id: &'static str| {
        reshaped(app_with(Some(admins()), T0, T0), move |sign_in| {
            sign_in.deployment_id = id.into();
        })
    };
    let (one, two) = (in_deployment("DEP-1"), in_deployment("DEP-2"));
    let key_one = one.sessions.start(ADA, "Ada Park", vec![], T0);
    let key_two = two.sessions.start(ADA, "Ada Park", vec![], T0);
    assert_ne!(
        marker_of(&one, &format!("__Host-{SESSION_COOKIE}={key_one}")).await,
        marker_of(&two, &format!("__Host-{SESSION_COOKIE}={key_two}")).await
    );
}

#[tokio::test]
async fn the_marker_is_in_no_page_log_line_or_store_row() {
    let provider = stand_in().await;
    let (app, store) = through(&provider, "DEP-again").await;
    let back = signed_in(&app, &provider, "/sign-in", "").await;
    let session = session_cookie(&back);
    let lines = Lines::default();
    let (marker, home) = {
        let _held = lines.held();
        let marker = marker_of(&app, &session).await;
        (marker, body_of(get_with(&app, "/", &session).await).await)
    };
    assert!(home.contains("Ada Park"), "the page drew: {home}");
    assert!(!home.contains(&marker), "{home}");
    assert!(!lines.all().contains(&marker), "{}", lines.all());
    assert!(!store.rows.lock().unwrap().join("\n").contains(&marker));
}

async fn read(app: &Arc<App>, session: &str) -> serde_json::Value {
    let answer = get_with(app, SESSION, session).await;
    assert_eq!(answer.status(), StatusCode::OK);
    serde_json::from_str(&body_of(answer).await).unwrap()
}

#[tokio::test]
async fn reading_the_marker_is_not_a_use_and_says_when_the_session_ends() {
    use crate::session::{ABSOLUTE_NS, IDLE_NS};
    let app = app_with(Some(admins()), T0, T0);
    let began = T0 - 10 * 60 * 1_000_000_000;
    let key = app.sessions.start(ADA, "Ada Park", vec![], began);
    let session = format!("__Host-{SESSION_COOKIE}={key}");
    let first = read(&app, &session).await;
    assert_eq!(first["idle_ends_at_ms"], (began + IDLE_NS) / 1_000_000);
    assert_eq!(
        first["absolute_ends_at_ms"],
        (began + ABSOLUTE_NS) / 1_000_000
    );
    // The server's clock beside them, so a reader counts down by it and not
    // by its own.
    assert_eq!(first["now_ms"], T0 / 1_000_000);
    // Read again: the idle end has not moved, as a page's use would move it.
    assert_eq!(
        read(&app, &session).await["idle_ends_at_ms"],
        first["idle_ends_at_ms"]
    );
    get_with(&app, "/", &session).await;
    let after = read(&app, &session).await;
    assert_eq!(after["idle_ends_at_ms"], (T0 + IDLE_NS) / 1_000_000);
    assert_eq!(after["absolute_ends_at_ms"], first["absolute_ends_at_ms"]);
}

#[tokio::test]
async fn a_table_away_is_said_as_unavailable_never_as_not_signed_in() {
    let store = Arc::new(Away::default());
    let app = keeping_in(&store, T0);
    // Signed in on another replica: nothing of the session is held here.
    let key = Sessions::keeping(Arc::clone(&store) as Arc<dyn SessionStore>, T0)
        .expect("the sessions' latest use is read")
        .start(ADA, "Ada Park", vec![], T0);
    let session = format!("__Host-{SESSION_COOKIE}={key}");

    store.away.store(true, Ordering::SeqCst);
    let answer = get_with(&app, SESSION, &session).await;
    assert_eq!(
        answer.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "a 401 would send her to sign in, and the desktop would drop what it reopens"
    );
    assert!(answer.headers().contains_key("retry-after"));
    assert!(
        answer.headers().get(SESSION_ENDED_HEADER).is_none(),
        "not known to have ended"
    );
    assert_eq!(answer.headers()["cache-control"], "no-store");
    let body: serde_json::Value = serde_json::from_str(&body_of(answer).await).unwrap();
    assert_eq!(body["error"], "temporarily_unavailable");
    // A fixed sentence, never the store's own words (batch o, o3).
    let said = "the sessions could not be read just now; try again shortly";
    assert_eq!(body["error_description"], said, "{body}");
    assert!(body.get("person_marker").is_none());

    // The table back: answered.
    store.away.store(false, Ordering::SeqCst);
    assert_eq!(
        read(&app, &session).await["idle_ends_at_ms"],
        (T0 + crate::session::IDLE_NS) / 1_000_000
    );
}

#[tokio::test]
async fn another_replicas_use_is_read_before_a_held_copy_is_answered() {
    use crate::session::IDLE_NS;
    const SECOND: i64 = 1_000_000_000;
    let store = Arc::new(Away::default());
    let (a, b) = (keeping_in(&store, T0), keeping_in(&store, T0 + 85 * SECOND));
    let key = a.sessions.start(ADA, "Ada Park", vec![], T0);
    let session = format!("__Host-{SESSION_COOKIE}={key}");
    // B serves a page at T0+60s and holds a copy of the session from it.
    assert!(b.sessions.find(&key, T0 + 60 * SECOND).is_some());
    // A serves one at T0+80s, and writes that use to the table.
    assert!(a.sessions.find(&key, T0 + 80 * SECOND).is_some());

    // At T0+85s B's copy is 25 s old, within its recheck; the table holds the
    // later use, and the idle end is counted from it.
    assert_eq!(
        read(&b, &session).await["idle_ends_at_ms"],
        (T0 + 80 * SECOND + IDLE_NS) / 1_000_000,
        "the idle end from B's own copy would be 20 s early"
    );

    // Past the idle end by B's copy, not by A's use, with the table away:
    // not known, so never "not signed in".
    let late = T0 + 60 * SECOND + IDLE_NS + 10 * SECOND;
    let b_late = reshaped(b, |sign_in| sign_in.clock = Arc::new(super::At(late)));
    store.away.store(true, Ordering::SeqCst);
    let answer = get_with(&b_late, SESSION, &session).await;
    assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
    // The table back: A's use keeps it live.
    store.away.store(false, Ordering::SeqCst);
    assert_eq!(
        read(&b_late, &session).await["idle_ends_at_ms"],
        (T0 + 80 * SECOND + IDLE_NS) / 1_000_000
    );
}

/// A held copy of a session signed in `started_before` ago and extended
/// `extended_before` ago (0: never), used now and kept in a table that then
/// goes away, read `later` on: the session's facts route's answer.
async fn held_then_table_away(started_before: i64, extended_before: i64, later: i64) -> Response {
    let store = Arc::new(Away::default());
    let key = crate::session::token();
    let started = Session {
        subject: ADA.into(),
        display_name: "Ada Park".into(),
        directory_groups: vec![],
        started_at_ns: T0 - started_before,
        last_seen_at_ns: T0,
        extended_at_ns: if extended_before > 0 {
            T0 - extended_before
        } else {
            0
        },
        form_token: String::new(),
        counted: Default::default(),
        sign_in_began_at_ns: 0,
    };
    store
        .keep(&crate::terminal::hashed(&key), &started)
        .unwrap();
    let app = keeping_in(&store, T0);
    let session = format!("__Host-{SESSION_COOKIE}={key}");
    assert!(app.sessions.find(&key, T0).is_some());
    let late = reshaped(app, |sign_in| {
        sign_in.clock = Arc::new(super::At(T0 + later))
    });
    store.away.store(true, Ordering::SeqCst);
    get_with(&late, SESSION, &session).await
}

#[tokio::test]
async fn a_held_copy_past_its_12_hours_is_said_as_unavailable_with_the_table_away() {
    use crate::session::ABSOLUTE_NS;
    const SECOND: i64 = 1_000_000_000;
    // Signed in 12 hours less a minute ago; two minutes on, past its 12 hours
    // as this replica holds it and within the idle end. Another replica may
    // have extended it: unknown, not ended.
    let answer = held_then_table_away(ABSOLUTE_NS - 60 * SECOND, 0, 2 * 60 * SECOND).await;
    assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(answer.headers().get(SESSION_ENDED_HEADER).is_none());
}

#[tokio::test]
async fn a_held_copy_past_the_7_day_cap_is_said_as_signed_out_with_the_table_away() {
    use crate::session::EXTENSION_CAP_NS;
    const SECOND: i64 = 1_000_000_000;
    // Extended an hour ago, so held to the cap a minute from now; past the
    // cap no extension can have moved it: no table is needed.
    let answer = held_then_table_away(
        EXTENSION_CAP_NS - 60 * SECOND,
        3600 * SECOND,
        2 * 60 * SECOND,
    )
    .await;
    assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(answer.headers()[SESSION_ENDED_HEADER], "true");
}

#[tokio::test]
async fn on_openid_connect_the_warning_page_offers_stay_signed_in_in_a_window_of_its_own() {
    use crate::session::ABSOLUTE_NS;
    const SECOND: i64 = 1_000_000_000;
    let provider = stand_in().await;
    let (app, store) = through(&provider, "DEP-again").await;
    // Five minutes from its 12 hours, used just now.
    let key = crate::session::token();
    store
        .keep(
            &crate::terminal::hashed(&key),
            &Session {
                subject: ADA.into(),
                display_name: "Ada Park".into(),
                directory_groups: vec![],
                started_at_ns: T0 - ABSOLUTE_NS + 5 * 60 * SECOND,
                last_seen_at_ns: T0,
                extended_at_ns: 0,
                form_token: String::new(),
                counted: Default::default(),
                sign_in_began_at_ns: 0,
            },
        )
        .unwrap();
    let page = get_with(
        &app,
        "/session/warning",
        &format!("__Host-{SESSION_COOKIE}={key}"),
    )
    .await;
    assert_eq!(page.status(), StatusCode::OK);
    let page = body_of(page).await;
    // The press is a navigation in a small window, never a hidden frame:
    // the provider is asked there (decisions/015, amended 2026-12-09).
    assert!(
        page.contains(
            "action=\"/stay-signed-in\" target=\"meridian-stay-signed-in\" data-session-window"
        ),
        "{page}"
    );
    assert!(page.contains("Stay signed in"), "{page}");
}

#[tokio::test]
async fn the_marker_is_never_answered_to_a_navigation() {
    let app = app_with(Some(admins()), T0, T0);
    let key = app.sessions.start(ADA, "Ada Park", vec![], T0);
    let session = format!("__Host-{SESSION_COOKIE}={key}");
    let with = |headers: &[(&'static str, &'static str)]| {
        let mut request = Request::get(SESSION).header(COOKIE, &session);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.body(Body::empty()).unwrap()
    };

    // Typed into the address bar, or opened from a bookmark: refused, so the
    // browser never draws it.
    let typed = send(
        &app,
        with(&[
            ("sec-fetch-site", "none"),
            ("sec-fetch-mode", "navigate"),
            ("sec-fetch-dest", "document"),
        ]),
    )
    .await;
    assert_eq!(typed.status(), StatusCode::FORBIDDEN);
    let body = body_of(typed).await;
    assert!(!body.contains("person_marker"), "{body}");
    let followed = send(
        &app,
        with(&[
            ("sec-fetch-site", "same-origin"),
            ("sec-fetch-mode", "navigate"),
        ]),
    )
    .await;
    assert_eq!(followed.status(), StatusCode::FORBIDDEN);

    // A page's own script, and the desktop's own process, which sends no
    // Fetch Metadata: answered.
    let script = send(
        &app,
        with(&[
            ("sec-fetch-site", "same-origin"),
            ("sec-fetch-mode", "cors"),
        ]),
    )
    .await;
    assert_eq!(script.status(), StatusCode::OK);
    let desktop = send(&app, with(&[])).await;
    assert_eq!(desktop.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_hint_that_would_draw_another_name_is_dropped() {
    let provider = stand_in().await;
    let (app, _) = through(&provider, "DEP-again").await;
    // Drawn, U+202E reverses what follows it ("ada" then "admin"), and the
    // others are invisible: the page would show another name than the one the
    // browser holds. Dropped, and today's sign-in with no hint.
    for c in ['\u{202E}', '\u{2066}', '\u{200B}', '\u{FEFF}'] {
        let cookie = hint_for(&format!("ada{c}nimda"));
        let started = get_with(&app, "/sign-in", &cookie).await;
        assert_eq!(
            started.status(),
            StatusCode::SEE_OTHER,
            "no page offered: U+{:04X}",
            u32::from(c)
        );
        let url = reqwest::Url::parse(started.headers()[LOCATION].to_str().unwrap()).unwrap();
        assert_eq!(param(&url, "login_hint"), None);
    }
    // And one a directory answered with is never kept.
    provider.answer.lock().unwrap().claims["preferred_username"] =
        serde_json::json!("ada\u{202E}nimda");
    let back = signed_in(&app, &provider, "/sign-in", "").await;
    assert_eq!(
        hint_set(&back).map(|c| cookie_pair(&c)),
        Some(hint_for("ada@example.org"))
    );
}

#[tokio::test]
async fn an_unfit_hint_is_cleared_where_it_is_read_and_a_fit_one_kept() {
    let provider = stand_in().await;
    let (oidc, _) = through(&provider, "DEP-again").await;
    let form = app_holding_ada();
    for app in [&oidc, &form] {
        for unfit in [
            format!("{HINT}=ada<b>"),
            hint_for("ada\r\nX: 1"),
            hint_for("ada\u{202E}nimda"),
        ] {
            let read = get_with(app, "/sign-in", &unfit).await;
            let cleared = hint_set(&read).unwrap_or_else(|| panic!("cleared: {unfit}"));
            assert!(cleared.contains("Max-Age=0"), "{cleared}");
        }
        let kept = get_with(app, "/sign-in", &hint_for("ada")).await;
        assert!(hint_set(&kept).is_none(), "a fit hint is left as it is");
    }
}

#[tokio::test]
async fn after_a_password_reset_the_form_is_the_plain_one() {
    let app = app_holding_ada();
    // The browser offered somebody else than the account just reset.
    let answered = get_with(&app, "/sign-in?reset=done", &hint_for("ben")).await;
    assert_eq!(answered.status(), StatusCode::OK);
    let cleared = hint_set(&answered).expect("the offered name cleared");
    assert!(cleared.contains("Max-Age=0"), "{cleared}");
    let page = body_of(answered).await;
    assert!(page.contains("Your password is set"), "{page}");
    assert!(!page.contains("readonly"), "{page}");
    assert!(!page.contains("value=\"ben\""), "{page}");
    // The editable field, and no way to someone else.
    assert!(page.contains("<label>Username<input id=\"name\""), "{page}");
    assert!(!page.contains("/sign-in/someone-else"), "{page}");
    assert!(!page.contains("Sign in again as"), "{page}");
}

#[tokio::test]
async fn without_a_deployment_id_no_person_marker_is_served() {
    let app = reshaped(app_with(Some(admins()), T0, T0), |sign_in| {
        sign_in.deployment_id = String::new();
    });
    let key = app.sessions.start(ADA, "Ada Park", vec![], T0);
    let facts = read(&app, &format!("__Host-{SESSION_COOKIE}={key}")).await;
    assert!(facts.get("person_marker").is_none(), "{facts}");
    assert_eq!(
        facts["idle_ends_at_ms"],
        (T0 + crate::session::IDLE_NS) / 1_000_000
    );
    assert_eq!(facts["now_ms"], T0 / 1_000_000);
}
