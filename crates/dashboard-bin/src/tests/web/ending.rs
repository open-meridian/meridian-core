//! How a browser session ends and stays (decisions/015, amended 2026-12-09):
//! a sign-in ends the session its browser held, every end leaves one record,
//! a visible page's request touches it, and "Stay signed in" extends it on
//! the directory's present answer.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::header::{CACHE_CONTROL, COOKIE, LOCATION, SET_COOKIE};
use axum::http::{Request, StatusCode};
use axum::response::Response;
use meridian_clock::ManualClock;
use tower::ServiceExt;

use super::{admins, app_with, body_of, T0};
use crate::accounts::{Accounts, LocalAccount};
use crate::admin::App;
use crate::clock::Clock;
use crate::router::router;
use crate::session::{
    Ended, Ending, InMemory, Record, SessionBounds, SessionStore, Sessions, ABSOLUTE_NS,
    EXTENSION_CAP_NS, IDLE_NS, RECORDS_KEPT_NS, SESSION_ENDED_HEADER, TOUCH_PATH,
};
use crate::web::{SESSION_COOKIE, SOMEONE_ELSE_PATH};

const MINUTE: i64 = 60_000_000_000;
const ADA: &str = "local|ada";
const BEN: &str = "local|ben";

/// The accounts this deployment holds, which a test can make gone or away
/// after the sign-in has read them.
#[derive(Default)]
struct Held {
    inner: crate::accounts::InMemory,
    gone: AtomicBool,
    away: AtomicBool,
}

impl Accounts for Held {
    fn by_name(&self, name: &str) -> Result<Option<LocalAccount>, String> {
        if self.away.load(Ordering::SeqCst) {
            return Err("the accounts' table is briefly away".into());
        }
        if self.gone.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.inner.by_name(name)
    }
    fn put(&self, account: &LocalAccount) -> Result<(), String> {
        self.inner.put(account)
    }
    fn count_attempt(&self, name: &str, succeeded: bool, now_ns: i64) -> Result<(), String> {
        self.inner.count_attempt(name, succeeded, now_ns)
    }
}

struct Here {
    app: Arc<App>,
    clock: Arc<ManualClock>,
    table: Arc<InMemory>,
    accounts: Arc<Held>,
}

impl Here {
    fn at(&self, now: i64) {
        self.clock.set(now);
    }

    /// Another replica over the same table.
    fn replica(&self) -> Sessions {
        Sessions::keeping(Arc::clone(&self.table) as _, self.clock.now_ns())
            .expect("the sessions' latest use is read")
    }

    fn records(&self) -> Vec<Record> {
        self.table.records()
    }

    fn ended(&self) -> Vec<(String, String)> {
        self.records()
            .into_iter()
            .filter(|record| record.kind == "ended")
            .map(|record| (record.subject, record.reason))
            .collect()
    }
}

/// A dashboard holding ada's and ben's accounts, keeping its sessions in a
/// table, on a clock the test moves.
fn here() -> Here {
    let table = Arc::new(InMemory::default());
    here_over(Arc::clone(&table) as _, table)
}

/// The same, its sessions kept through `store`, whose rows are `table`'s.
fn here_over(store: Arc<dyn SessionStore>, table: Arc<InMemory>) -> Here {
    let accounts = Arc::new(Held::default());
    for (name, display) in [("ada", "Ada Park"), ("ben", "Ben Okafor")] {
        accounts
            .put(&LocalAccount {
                name: name.into(),
                display_name: display.into(),
                password_hash: crate::accounts::hash_password("correct horse battery")
                    .expect("hashed"),
                groups: vec!["Admins".into()],
                created_at_ns: T0,
                ..Default::default()
            })
            .expect("stored");
    }
    let clock = Arc::new(ManualClock::at(T0));
    let app = app_with(Some(admins()), T0, T0);
    let mut built = Arc::try_unwrap(app).ok().expect("one reference");
    let sign_in = Arc::get_mut(
        &mut Arc::get_mut(&mut built.admin)
            .expect("one reference")
            .sign_in,
    )
    .expect("one reference");
    sign_in.accounts = Some(Arc::clone(&accounts) as _);
    sign_in.clock = Arc::clone(&clock) as Arc<dyn Clock>;
    sign_in.sessions =
        Arc::new(Sessions::keeping(store, T0).expect("the sessions' latest use is read"));
    Here {
        app: Arc::new(built),
        clock,
        table,
        accounts,
    }
}

fn cookie_of(key: &str) -> String {
    format!("__Host-{SESSION_COOKIE}={key}")
}

/// The session token a response set, if it set one.
fn key_set(response: &Response) -> Option<String> {
    let prefix = format!("__Host-{SESSION_COOKIE}=");
    response
        .headers()
        .get_all(SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find_map(|set| set.strip_prefix(&prefix))
        .map(|rest| rest.split(';').next().unwrap_or_default().to_string())
        .filter(|key| !key.is_empty())
}

async fn send(app: &Arc<App>, request: Request<Body>) -> Response {
    router(Arc::clone(app))
        .oneshot(request)
        .await
        .expect("a response")
}

async fn post(app: &Arc<App>, path: &str, key: Option<&str>, body: &str) -> Response {
    let mut request = Request::post(path)
        .header("content-type", "application/x-www-form-urlencoded")
        .header("sec-fetch-site", "same-origin")
        .header("sec-fetch-mode", "navigate");
    if let Some(key) = key {
        request = request.header(COOKIE, cookie_of(key));
    }
    send(app, request.body(Body::from(body.to_string())).unwrap()).await
}

async fn sign_in(h: &Here, name: &str, password: &str, key: Option<&str>) -> Response {
    let body = format!("name={name}&password={}", password.replace(' ', "+"));
    post(&h.app, "/sign-in", key, &body).await
}

async fn signed_in(h: &Here, name: &str, key: Option<&str>) -> String {
    let response = sign_in(h, name, "correct horse battery", key).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    key_set(&response).expect("a session set")
}

/// The visible page's request.
async fn touch(h: &Here, key: Option<&str>, site: &str) -> Response {
    let mut request = Request::post(TOUCH_PATH).header("sec-fetch-site", site);
    if let Some(key) = key {
        request = request.header(COOKIE, cookie_of(key));
    }
    send(&h.app, request.body(Body::empty()).unwrap()).await
}

/// The page kept visible until `until`: touched every 20 minutes, so idle
/// never passes, then the clock set to `until`.
async fn kept_in_use(h: &Here, key: &str, until: i64) {
    let mut now = h.clock.now_ns();
    while now + 20 * MINUTE < until {
        now += 20 * MINUTE;
        h.at(now);
        assert_eq!(
            touch(h, Some(key), "same-origin").await.status(),
            StatusCode::OK
        );
    }
    h.at(until);
}

async fn stay(h: &Here, key: &str) -> Response {
    let token = h
        .app
        .sessions
        .peek(key, h.clock.now_ns())
        .unwrap()
        .unwrap()
        .form_token;
    post(
        &h.app,
        "/stay-signed-in",
        Some(key),
        &format!("form_token={token}"),
    )
    .await
}

fn said(response: &Response) -> String {
    response.headers()[LOCATION].to_str().unwrap().to_string()
}

// ── A sign-in ends the session its browser held ─────────────────────────────

#[tokio::test]
async fn signing_in_again_in_a_browser_ends_the_session_it_held() {
    let h = here();
    let first = signed_in(&h, "ada", None).await;
    let second = signed_in(&h, "ada", Some(&first)).await;
    assert_ne!(first, second);
    // Ended in the table, not only here: another replica finds nothing.
    assert!(h.replica().find(&first, T0).is_none());
    assert!(h.replica().find(&second, T0).is_some());
    assert_eq!(h.ended(), vec![(ADA.to_string(), "replaced".to_string())]);
}

#[tokio::test]
async fn somebody_else_signing_in_in_the_same_browser_ends_the_session_it_held() {
    let h = here();
    let ada = signed_in(&h, "ada", None).await;
    let ben = signed_in(&h, "ben", Some(&ada)).await;
    assert!(h.replica().find(&ada, T0).is_none());
    assert_eq!(h.replica().find(&ben, T0).unwrap().subject, BEN);
    let ended = h.records().into_iter().find(|r| r.kind == "ended").unwrap();
    assert_eq!(
        (ended.subject.as_str(), ended.reason.as_str()),
        (ADA, "replaced")
    );
    assert_eq!(ended.by, BEN, "ended by whoever signed in");
}

#[tokio::test]
async fn a_wrong_password_leaves_the_session_the_browser_held() {
    let h = here();
    let ada = signed_in(&h, "ada", None).await;
    let refused = sign_in(&h, "ben", "not it", Some(&ada)).await;
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    assert!(h.replica().find(&ada, T0).is_some());
    assert!(h.ended().is_empty());
}

#[tokio::test]
async fn a_sign_in_for_a_client_leaves_the_session_the_browser_held() {
    let h = here();
    let ada = signed_in(&h, "ada", None).await;
    let body = "name=ben&password=correct+horse+battery&authorize=AUTH-1";
    let _ = post(&h.app, "/sign-in", Some(&ada), body).await;
    assert!(h.replica().find(&ada, T0).is_some());
    assert!(h.ended().is_empty());
}

#[tokio::test]
async fn a_sign_in_with_no_cookie_ends_nothing_of_the_persons_other_browsers() {
    let h = here();
    let elsewhere = signed_in(&h, "ada", None).await;
    let here_too = signed_in(&h, "ada", None).await;
    assert!(h.replica().find(&elsewhere, T0).is_some());
    assert!(h.replica().find(&here_too, T0).is_some());
    assert!(h.ended().is_empty());
}

// ── Every end leaves one record ──────────────────────────────────────────────

#[tokio::test]
async fn each_way_a_session_ends_writes_one_record_with_its_reason() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let token = h.app.sessions.find(&key, T0).unwrap().form_token;
    let out = post(
        &h.app,
        "/sign-out",
        Some(&key),
        &format!("form_token={token}"),
    )
    .await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);

    let key = signed_in(&h, "ada", None).await;
    let token = h.app.sessions.find(&key, T0).unwrap().form_token;
    post(
        &h.app,
        SOMEONE_ELSE_PATH,
        Some(&key),
        &format!("form_token={token}"),
    )
    .await;

    // Idle: past 30 minutes with no use, swept, dated at the bound.
    let idle = signed_in(&h, "ada", None).await;
    h.at(T0 + IDLE_NS + MINUTE);
    h.app.sessions.sweep(h.clock.now_ns());
    assert!(h.replica().find(&idle, h.clock.now_ns()).is_none());

    let reasons: Vec<String> = h.ended().into_iter().map(|(_, reason)| reason).collect();
    assert_eq!(reasons, ["sign_out", "someone_else", "idle"]);
    let idle = h.records().into_iter().last().unwrap();
    assert_eq!(
        idle.at_ns,
        T0 + IDLE_NS,
        "a clock's end is dated at its bound"
    );
    assert_eq!(idle.recorded_at_ns, T0 + IDLE_NS + MINUTE);
    assert_eq!(idle.by, "");
    let out = h.records().into_iter().next().unwrap();
    assert_eq!(
        (out.by.as_str(), out.at_ns, out.started_at_ns),
        (ADA, T0, T0)
    );
}

#[tokio::test]
async fn the_absolute_end_is_recorded_as_such_and_once_across_two_replicas() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let other = h.replica();
    // Kept in use, so idle never passes.
    let mut now = T0;
    while now < T0 + ABSOLUTE_NS - 10 * MINUTE {
        now += 10 * MINUTE;
        h.at(now);
        assert_eq!(
            touch(&h, Some(&key), "same-origin").await.status(),
            StatusCode::OK
        );
    }
    let past = T0 + ABSOLUTE_NS + MINUTE;
    other.sweep(past);
    h.app.sessions.sweep(past);
    assert_eq!(h.ended(), vec![(ADA.to_string(), "absolute".to_string())]);
    assert_eq!(h.records()[0].at_ns, T0 + ABSOLUTE_NS);
}

#[tokio::test]
async fn a_password_reset_writes_a_record_for_each_session_it_ends() {
    let h = here();
    for _ in 0..3 {
        signed_in(&h, "ada", None).await;
    }
    let ended = h
        .app
        .sessions
        .end_person(ADA, Ending::new(Ended::PasswordReset, ADA, T0));
    assert_eq!(ended, Ok(3));
    assert_eq!(
        h.ended(),
        vec![(ADA.to_string(), "password_reset".to_string()); 3]
    );
}

#[tokio::test]
async fn records_older_than_90_days_are_removed_by_the_sweep() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    h.app
        .sessions
        .end(&key, Ending::sign_out(ADA, T0))
        .expect("the end is made");
    h.app.sessions.sweep(T0 + RECORDS_KEPT_NS);
    assert_eq!(h.records().len(), 1, "kept for 90 days");
    h.app.sessions.sweep(T0 + RECORDS_KEPT_NS + MINUTE);
    assert!(h.records().is_empty());
}

#[tokio::test]
async fn a_record_holds_the_sessions_hash_never_its_token_or_a_name() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    h.app
        .sessions
        .end(&key, Ending::sign_out(ADA, T0))
        .expect("the end is made");
    let record = h.records().remove(0);
    let written = format!("{record:?}");
    assert_eq!(record.session_hash, crate::terminal::hashed(&key));
    assert!(!written.contains(&key), "{written}");
    assert!(!written.contains("Ada Park"), "{written}");
}

// ── Two replicas: an extension on one is not undone by the other ─────────────

#[tokio::test]
async fn an_extension_on_one_replica_is_not_ended_by_another_holding_an_older_copy() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let other = h.replica();
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    kept_in_use(&h, &key, near).await;
    // The other replica holds a copy read just before the extension.
    assert!(other.find(&key, near).is_some());
    let pressed = stay(&h, &key).await;
    assert_eq!(said(&pressed), "/session/warning?said=extended");
    // Past the old end, the other replica reads the table again and finds it.
    let past = T0 + ABSOLUTE_NS + MINUTE;
    assert!(other.find(&key, past).is_some(), "the extension stands");
    assert!(h.ended().is_empty());
}

// ── The visible page's request ───────────────────────────────────────────────

#[tokio::test]
async fn a_visible_pages_request_touches_its_session_and_writes_it_through() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let hash = crate::terminal::hashed(&key);
    h.at(T0 + 20 * MINUTE);
    let touched = touch(&h, Some(&key), "same-origin").await;
    assert_eq!(touched.status(), StatusCode::OK);
    assert_eq!(touched.headers()[CACHE_CONTROL], "no-store");
    let body: serde_json::Value = serde_json::from_str(&body_of(touched).await).unwrap();
    assert_eq!(body["again_in_ms"], 300_000);
    assert_eq!(body["absolute_ends_at_ms"], (T0 + ABSOLUTE_NS) / 1_000_000);
    assert_eq!(body["extends"], true);
    assert_eq!(
        h.table.kept(&hash).unwrap().unwrap().last_seen_at_ns,
        T0 + 20 * MINUTE
    );
    // So idle counts from it, on any replica.
    assert!(h.replica().find(&key, T0 + 45 * MINUTE).is_some());
}

#[tokio::test]
async fn a_touch_from_another_origin_is_refused_and_moves_nothing() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let hash = crate::terminal::hashed(&key);
    h.at(T0 + 20 * MINUTE);
    for site in ["same-site", "cross-site", "none"] {
        assert_eq!(
            touch(&h, Some(&key), site).await.status(),
            StatusCode::FORBIDDEN
        );
    }
    let refused = send(
        &h.app,
        Request::post(TOUCH_PATH)
            .header(COOKIE, cookie_of(&key))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(refused.status(), StatusCode::FORBIDDEN, "no Fetch Metadata");
    assert_eq!(h.table.kept(&hash).unwrap().unwrap().last_seen_at_ns, T0);
}

#[tokio::test]
async fn a_touch_with_no_live_session_is_answered_with_the_marked_401() {
    let h = here();
    let none = touch(&h, None, "same-origin").await;
    assert_eq!(none.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(none.headers()[SESSION_ENDED_HEADER], "true");
    let key = signed_in(&h, "ada", None).await;
    h.at(T0 + IDLE_NS + MINUTE);
    let lapsed = touch(&h, Some(&key), "same-origin").await;
    assert_eq!(lapsed.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(lapsed.headers()[SESSION_ENDED_HEADER], "true");
}

// ── "Stay signed in" ─────────────────────────────────────────────────────────

#[tokio::test]
async fn stay_signed_in_inside_the_window_extends_the_session_and_keeps_its_tokens() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let token = h.app.sessions.find(&key, T0).unwrap().form_token;
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    kept_in_use(&h, &key, near).await;
    let pressed = stay(&h, &key).await;
    assert_eq!(said(&pressed), "/session/warning?said=extended");
    assert!(key_set(&pressed).is_none(), "the token stays");
    let session = h
        .replica()
        .find(&key, T0 + ABSOLUTE_NS + MINUTE)
        .expect("extended");
    assert_eq!(session.form_token, token, "the form token stays");
    assert_eq!(session.started_at_ns, T0, "not a fresh sign-in");
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&session),
        near + ABSOLUTE_NS
    );
    let record = h.records().remove(0);
    assert_eq!(
        (
            record.kind.as_str(),
            record.reason.as_str(),
            record.outcome.as_str()
        ),
        ("extended", "accounts", "extended")
    );
    assert_eq!((record.by.as_str(), record.at_ns), (ADA, near));
}

#[tokio::test]
async fn stay_signed_in_outside_the_window_changes_and_writes_nothing() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    kept_in_use(&h, &key, T0 + ABSOLUTE_NS - 11 * MINUTE).await;
    let pressed = stay(&h, &key).await;
    assert_eq!(said(&pressed), "/session/warning?said=not_yet");
    let session = h.replica().find(&key, h.clock.now_ns()).unwrap();
    assert_eq!(session.extended_at_ns, 0);
    assert!(h.records().is_empty());
}

#[tokio::test]
async fn stay_signed_in_stops_at_seven_days_from_the_fresh_sign_in() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let mut presses = 0;
    loop {
        let end = h
            .app
            .sessions
            .peek(&key, h.clock.now_ns())
            .unwrap()
            .unwrap();
        kept_in_use(
            &h,
            &key,
            SessionBounds::DEFAULT.absolute_end(&end) - 5 * MINUTE,
        )
        .await;
        let pressed = stay(&h, &key).await;
        presses += 1;
        if said(&pressed).ends_with("past_cap") {
            break;
        }
        assert!(presses < 20, "the cap never came");
    }
    let session = h.replica().find(&key, h.clock.now_ns()).unwrap();
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&session),
        T0 + EXTENSION_CAP_NS
    );
    assert_eq!(h.records().last().unwrap().outcome, "past_cap");
    assert!(h
        .replica()
        .find(&key, T0 + EXTENSION_CAP_NS + MINUTE)
        .is_none());
}

#[tokio::test]
async fn stay_signed_in_for_a_person_no_longer_found_ends_the_session_at_once() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    kept_in_use(&h, &key, T0 + ABSOLUTE_NS - 5 * MINUTE).await;
    h.accounts.gone.store(true, Ordering::SeqCst);
    let pressed = stay(&h, &key).await;
    assert_eq!(said(&pressed), "/sign-in");
    assert!(h.replica().find(&key, h.clock.now_ns()).is_none());
    let outcomes: Vec<(String, String)> = h
        .records()
        .into_iter()
        .map(|record| (record.kind, record.outcome))
        .collect();
    assert_eq!(
        outcomes,
        [
            ("extended".to_string(), "person_not_found".to_string()),
            ("ended".to_string(), String::new())
        ]
    );
    assert_eq!(
        h.ended(),
        vec![(ADA.to_string(), "person_not_found".to_string())]
    );
}

#[tokio::test]
async fn stay_signed_in_with_the_directory_away_changes_nothing_and_says_so() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    kept_in_use(&h, &key, near).await;
    h.accounts.away.store(true, Ordering::SeqCst);
    let pressed = stay(&h, &key).await;
    assert_eq!(said(&pressed), "/session/warning?said=unreachable");
    let session = h.replica().find(&key, near).unwrap();
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&session),
        T0 + ABSOLUTE_NS
    );
    assert_eq!(h.records().remove(0).outcome, "unreachable");
}

#[tokio::test]
async fn stay_signed_in_by_a_script_answers_the_sessions_new_ends() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    kept_in_use(&h, &key, near).await;
    let token = h.app.sessions.peek(&key, near).unwrap().unwrap().form_token;
    let answer = send(
        &h.app,
        Request::post("/stay-signed-in")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-origin")
            .header("sec-fetch-mode", "cors")
            .header(COOKIE, cookie_of(&key))
            .body(Body::from(format!("form_token={token}")))
            .unwrap(),
    )
    .await;
    assert_eq!(answer.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&body_of(answer).await).unwrap();
    assert_eq!(body["outcome"], "extended");
    assert_eq!(
        body["absolute_ends_at_ms"],
        (near + ABSOLUTE_NS) / 1_000_000
    );
}

#[tokio::test]
async fn stay_signed_in_from_another_origin_is_refused() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    kept_in_use(&h, &key, T0 + ABSOLUTE_NS - 5 * MINUTE).await;
    let token = h
        .app
        .sessions
        .peek(&key, h.clock.now_ns())
        .unwrap()
        .unwrap()
        .form_token;
    let answer = send(
        &h.app,
        Request::post("/stay-signed-in")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-site")
            .header(COOKIE, cookie_of(&key))
            .body(Body::from(format!("form_token={token}")))
            .unwrap(),
    )
    .await;
    assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    assert!(h.records().is_empty());
}

#[tokio::test]
async fn the_warning_page_offers_stay_signed_in_without_touching_the_session() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let hash = crate::terminal::hashed(&key);
    kept_in_use(&h, &key, T0 + ABSOLUTE_NS - 7 * MINUTE).await;
    let seen = h.table.kept(&hash).unwrap().unwrap().last_seen_at_ns;
    let page = send(
        &h.app,
        Request::get("/session/warning")
            .header(COOKIE, cookie_of(&key))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(page.status(), StatusCode::OK);
    let page = body_of(page).await;
    assert!(page.contains("data-session-warning"), "{page}");
    assert!(page.contains("Your session ends in"), "{page}");
    assert!(page.contains(">Stay signed in</button>"), "{page}");
    assert!(page.contains("action=\"/stay-signed-in\""), "{page}");
    assert_eq!(h.table.kept(&hash).unwrap().unwrap().last_seen_at_ns, seen);
    assert!(
        h.app
            .sessions
            .peek(&key, h.clock.now_ns())
            .unwrap()
            .unwrap()
            .last_seen_at_ns
            <= seen
    );
}

// ── A script's read is not the person's use ──────────────────────────────────

async fn read(h: &Here, key: &str, mode: Option<&str>) -> StatusCode {
    let mut request = Request::get("/").header(COOKIE, cookie_of(key));
    if let Some(mode) = mode {
        request = request.header("sec-fetch-mode", mode);
    }
    send(&h.app, request.body(Body::empty()).unwrap())
        .await
        .status()
}

fn held_use(h: &Here, key: &str) -> i64 {
    h.app
        .sessions
        .peek(key, h.clock.now_ns())
        .unwrap()
        .expect("live")
        .last_seen_at_ns
}

#[tokio::test]
async fn a_scripts_read_does_not_touch_the_session_and_a_navigation_does() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    h.at(T0 + 10 * MINUTE);
    read(&h, &key, Some("cors")).await;
    assert_eq!(held_use(&h, &key), T0, "a script's GET");
    h.at(T0 + 20 * MINUTE);
    read(&h, &key, Some("navigate")).await;
    assert_eq!(held_use(&h, &key), T0 + 20 * MINUTE, "a navigation");
    h.at(T0 + 25 * MINUTE);
    read(&h, &key, None).await;
    assert_eq!(held_use(&h, &key), T0 + 25 * MINUTE, "no Fetch Metadata");
    // So a page left open with only its scripts reading ends at its idle.
    h.at(T0 + 40 * MINUTE);
    read(&h, &key, Some("cors")).await;
    let lapsed = T0 + 25 * MINUTE + IDLE_NS + MINUTE;
    h.at(lapsed);
    assert!(h.app.sessions.peek(&key, lapsed).unwrap().is_none());
}

// ── The browser's own cookie, as it holds it ─────────────────────────────────

/// The session cookie as a browser keeps it: set and cleared by the answers'
/// `Set-Cookie`, and dropped once its `Max-Age` has passed.
#[derive(Default)]
struct Jar {
    held: Option<(String, i64)>,
}

impl Jar {
    fn take(&mut self, response: &Response, now: i64) {
        let prefix = format!("__Host-{SESSION_COOKIE}=");
        for set in response
            .headers()
            .get_all(SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
        {
            let Some(rest) = set.strip_prefix(&prefix) else {
                continue;
            };
            let value = rest.split(';').next().unwrap_or_default().to_string();
            let age: i64 = rest
                .split(';')
                .find_map(|part| part.trim().strip_prefix("Max-Age="))
                .expect("a Max-Age")
                .parse()
                .expect("seconds");
            self.held = (age > 0 && !value.is_empty()).then(|| (value, now + age * 1_000_000_000));
        }
    }

    /// What the browser sends at `now`, if it still holds it.
    fn key(&self, now: i64) -> Option<String> {
        self.held
            .as_ref()
            .filter(|(_, until)| now < *until)
            .map(|(value, _)| value.clone())
    }
}

#[tokio::test]
async fn the_browsers_cookie_outlives_an_extension_past_the_first_12_hours() {
    let h = here();
    let mut jar = Jar::default();
    jar.take(&sign_in(&h, "ada", "correct horse battery", None).await, T0);
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    let mut now = T0;
    while now + 20 * MINUTE < near {
        now += 20 * MINUTE;
        h.at(now);
        let touched = touch(&h, jar.key(now).as_deref(), "same-origin").await;
        assert_eq!(touched.status(), StatusCode::OK);
        jar.take(&touched, now);
    }
    h.at(near);
    let pressed = stay(&h, &jar.key(near).expect("held")).await;
    assert_eq!(said(&pressed), "/session/warning?said=extended");
    jar.take(&pressed, near);
    let past = T0 + ABSOLUTE_NS + MINUTE;
    h.at(past);
    let key = jar
        .key(past)
        .expect("the browser still holds the extended session's cookie");
    assert_eq!(
        touch(&h, Some(&key), "same-origin").await.status(),
        StatusCode::OK
    );
}

// ── The session's own facts after an extension ───────────────────────────────

#[tokio::test]
async fn the_sessions_facts_say_the_extended_end() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    kept_in_use(&h, &key, near).await;
    assert_eq!(
        said(&stay(&h, &key).await),
        "/session/warning?said=extended"
    );
    let answer = send(
        &h.app,
        Request::get("/session")
            .header("sec-fetch-site", "same-origin")
            .header("sec-fetch-mode", "cors")
            .header(COOKIE, cookie_of(&key))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(answer.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&body_of(answer).await).unwrap();
    assert_eq!(
        body["absolute_ends_at_ms"],
        (near + ABSOLUTE_NS) / 1_000_000
    );
    assert_eq!(body["idle_ends_at_ms"], (near + IDLE_NS) / 1_000_000);
}

// ── An extension and its record are one write ────────────────────────────────

/// The sessions' table, whose extension can find its row gone or be
/// refused, and whose records can be refused.
#[derive(Default)]
struct Flaky {
    inner: Arc<InMemory>,
    row_gone: AtomicBool,
    extend_refused: AtomicBool,
    records_refused: AtomicBool,
}

impl SessionStore for Flaky {
    fn keep(&self, hash: &str, session: &crate::session::Session) -> Result<(), String> {
        self.inner.keep(hash, session)
    }
    fn kept(&self, hash: &str) -> Result<Option<crate::session::Session>, String> {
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
    fn extend(
        &self,
        hash: &str,
        at_ns: i64,
        groups: &[String],
        record: &Record,
    ) -> Result<bool, String> {
        // One write: a record refused refuses the extension with it.
        if self.extend_refused.load(Ordering::SeqCst) || self.records_refused.load(Ordering::SeqCst)
        {
            return Err("the sessions' table is briefly away".into());
        }
        if self.row_gone.load(Ordering::SeqCst) {
            return Ok(false);
        }
        self.inner.extend(hash, at_ns, groups, record)
    }
    fn record(&self, record: &Record) -> Result<(), String> {
        if self.records_refused.load(Ordering::SeqCst) {
            return Err("the records' table is briefly away".into());
        }
        self.inner.record(record)
    }
    fn sweep(&self, now_ns: i64, resumed: crate::session::Resumed) -> Result<(), String> {
        self.inner.sweep(now_ns, resumed)
    }
    fn latest_use(&self) -> Result<Option<i64>, String> {
        self.inner.latest_use()
    }
}

fn flaky() -> (Here, Arc<Flaky>) {
    let store = Arc::new(Flaky::default());
    let here = here_over(Arc::clone(&store) as _, Arc::clone(&store.inner));
    (here, store)
}

#[tokio::test]
async fn an_extension_whose_session_is_gone_is_not_recorded_as_a_person_not_found() {
    let (h, store) = flaky();
    let key = signed_in(&h, "ada", None).await;
    kept_in_use(&h, &key, T0 + ABSOLUTE_NS - 5 * MINUTE).await;
    store.row_gone.store(true, Ordering::SeqCst);
    stay(&h, &key).await;
    let outcomes: Vec<String> = h
        .records()
        .into_iter()
        .map(|record| record.outcome)
        .collect();
    assert!(
        !outcomes.iter().any(|outcome| outcome == "person_not_found"),
        "the directory found the person: {outcomes:?}"
    );
}

#[tokio::test]
async fn an_extension_is_not_made_without_its_record() {
    let (h, store) = flaky();
    let key = signed_in(&h, "ada", None).await;
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE;
    kept_in_use(&h, &key, near).await;
    store.records_refused.store(true, Ordering::SeqCst);
    let pressed = stay(&h, &key).await;
    let session = h.table.kept(&crate::terminal::hashed(&key)).unwrap();
    let extended = session.is_some_and(|session| session.extended_at_ns > 0);
    assert!(
        !extended,
        "the session was extended with no record of it ({})",
        pressed.status()
    );
    assert!(pressed
        .headers()
        .get(LOCATION)
        .is_none_or(|to| to != "/session/warning?said=extended"));
}

#[tokio::test]
async fn an_extension_the_table_refused_is_not_called_the_directory_unreachable() {
    let (h, store) = flaky();
    let key = signed_in(&h, "ada", None).await;
    kept_in_use(&h, &key, T0 + ABSOLUTE_NS - 5 * MINUTE).await;
    store.extend_refused.store(true, Ordering::SeqCst);
    let pressed = stay(&h, &key).await;
    assert!(
        pressed
            .headers()
            .get(LOCATION)
            .is_none_or(|to| to != "/session/warning?said=unreachable"),
        "the directory answered; the sessions' table did not"
    );
    assert!(h
        .records()
        .iter()
        .all(|record| record.outcome != "unreachable"));
}

// ── The warning at the 7-day cap ─────────────────────────────────────────────

#[tokio::test]
async fn at_the_cap_the_warning_says_so_and_offers_only_signing_in_again() {
    let h = here();
    let key = signed_in(&h, "ada", None).await;
    for _ in 0..20 {
        let end = SessionBounds::DEFAULT.absolute_end(
            &h.app
                .sessions
                .peek(&key, h.clock.now_ns())
                .unwrap()
                .unwrap(),
        );
        kept_in_use(&h, &key, end - 5 * MINUTE).await;
        if said(&stay(&h, &key).await).ends_with("past_cap") {
            break;
        }
    }
    let page = send(
        &h.app,
        Request::get("/session/warning?said=past_cap")
            .header(COOKIE, cookie_of(&key))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(page.status(), StatusCode::OK);
    let page = body_of(page).await;
    assert!(
        page.contains("A session can be extended for up to 7 days after you sign in."),
        "{page}"
    );
    assert!(!page.contains("did not confirm"), "{page}");
    assert!(!page.contains("action=\"/stay-signed-in\""), "{page}");
    assert!(page.contains("Sign in again as Ada Park"), "{page}");
}
