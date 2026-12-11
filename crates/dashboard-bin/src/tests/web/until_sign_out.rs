//! Sessions until sign-out, in a development deployment (decisions/015,
//! amended 2026-12-10): with the value on, a browser's session outlives 30
//! minutes idle and 12 hours; every other end still ends it, with its
//! record; the deployment's own records still reach it; and its cookie and
//! its facts say 400 days. With the value off, nothing changes.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header::{COOKIE, SET_COOKIE};
use axum::http::{Request, StatusCode};
use axum::response::Response;
use meridian_clock::ManualClock;
use meridian_domain::v1::{AccessRecords, Permission, UserGroup};
use tower::ServiceExt;

use super::{app_with, body_of, T0};
use crate::accounts::{Accounts, LocalAccount};
use crate::admin::App;
use crate::clock::{Clock, HOUR_NS, MINUTE_NS};
use crate::router::router;
use crate::session::{
    Ended, Ending, InMemory, SessionBounds, SessionStore, Sessions, SESSION_ENDED_HEADER,
    SESSION_PATH, TOUCH_PATH, UNTIL_SIGN_OUT_NS,
};
use crate::web::{SESSION_COOKIE, SOMEONE_ELSE_PATH};

const DAY: i64 = 24 * HOUR_NS;
const ADA: &str = "local|ada";

/// Ada's local login holding deployment admin.
fn ada_administers() -> AccessRecords {
    AccessRecords {
        user_groups: vec![UserGroup {
            user_group_id: "UG-1".into(),
            name: "Admins".into(),
            directory_groups: vec![],
            logins: vec![meridian_access::local_login("ada")],
        }],
        permissions: vec![Permission {
            permission_id: "P-1".into(),
            user_group_id: "UG-1".into(),
            account_group_id: String::new(),
            access_group_id: meridian_access::DEPLOYMENT_ADMIN.into(),
        }],
        ..Default::default()
    }
}

struct Here {
    app: Arc<App>,
    clock: Arc<ManualClock>,
    table: Arc<InMemory>,
}

/// A dashboard holding ada's and ben's accounts, its sessions counted by
/// `bounds` and kept in a table, on a clock the test moves.
fn here(bounds: SessionBounds) -> Here {
    let table = Arc::new(InMemory::default());
    let accounts = Arc::new(crate::accounts::InMemory::default());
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
    let app = app_with(Some(ada_administers()), T0, T0);
    let mut built = Arc::try_unwrap(app).ok().expect("one reference");
    let sign_in = Arc::get_mut(
        &mut Arc::get_mut(&mut built.admin)
            .expect("one reference")
            .sign_in,
    )
    .expect("one reference");
    sign_in.accounts = Some(accounts as _);
    sign_in.clock = Arc::clone(&clock) as Arc<dyn Clock>;
    sign_in.sessions = Arc::new(
        Sessions::keeping_by(Arc::clone(&table) as Arc<dyn SessionStore>, T0, bounds)
            .expect("the sessions' latest use is read"),
    );
    Here {
        app: Arc::new(built),
        clock,
        table,
    }
}

impl Here {
    /// The clock at `now`, the records read just then.
    fn at(&self, now: i64) {
        self.clock.set(now);
        self.app.records.store(ada_administers(), now);
    }

    fn ended(&self) -> Vec<String> {
        self.table
            .records()
            .into_iter()
            .filter(|record| record.kind == "ended")
            .map(|record| record.reason)
            .collect()
    }

    fn form_token(&self, key: &str) -> String {
        self.app
            .sessions
            .peek(key, self.clock.now_ns())
            .unwrap()
            .unwrap()
            .form_token
    }
}

fn cookie_of(key: &str) -> String {
    format!("__Host-{SESSION_COOKIE}={key}")
}

/// The session cookie a response set: its token and its Max-Age.
fn session_set(response: &Response) -> Option<(String, i64)> {
    let prefix = format!("__Host-{SESSION_COOKIE}=");
    let set = response
        .headers()
        .get_all(SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find(|set| set.starts_with(&prefix))?;
    let key = set[prefix.len()..].split(';').next()?.to_string();
    let age = set
        .split(';')
        .find_map(|part| part.trim().strip_prefix("Max-Age="))?
        .parse()
        .ok()?;
    Some((key, age))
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

/// Signed in as `name` in a browser carrying `key`, if any: the new
/// session's token and its cookie's Max-Age.
async fn signed_in(h: &Here, name: &str, key: Option<&str>) -> (String, i64) {
    let body = format!("name={name}&password=correct+horse+battery");
    let response = post(&h.app, "/sign-in", key, &body).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    session_set(&response).expect("a session set")
}

/// A page's script asks: the session's facts, or the visible page's request.
async fn script(h: &Here, method: &str, path: &str, key: &str) -> Response {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("sec-fetch-site", "same-origin")
        .header("sec-fetch-mode", "cors")
        .header(COOKIE, cookie_of(key));
    send(&h.app, request.body(Body::empty()).unwrap()).await
}

async fn home(h: &Here, key: &str) -> String {
    let request = Request::get("/").header(COOKIE, cookie_of(key));
    body_of(send(&h.app, request.body(Body::empty()).unwrap()).await).await
}

#[tokio::test]
async fn a_session_outlives_30_minutes_idle_and_12_hours_and_its_facts_say_400_days() {
    let h = here(SessionBounds::UNTIL_SIGN_OUT);
    let (key, _) = signed_in(&h, "ada", None).await;
    // Unused for 13 hours: past both ruled bounds.
    h.at(T0 + 13 * HOUR_NS);
    let facts = script(&h, "GET", SESSION_PATH, &key).await;
    assert_eq!(facts.status(), StatusCode::OK);
    let facts: serde_json::Value = serde_json::from_str(&body_of(facts).await).unwrap();
    let ends = (T0 + UNTIL_SIGN_OUT_NS) / 1_000_000;
    assert_eq!(facts["absolute_ends_at_ms"], ends);
    assert_eq!(facts["idle_ends_at_ms"], ends);
    let touched = script(&h, "POST", TOUCH_PATH, &key).await;
    assert_eq!(touched.status(), StatusCode::OK);
    assert!(home(&h, &key).await.contains("Ada Park"));
    assert!(h.ended().is_empty());
}

#[tokio::test]
async fn every_other_way_a_session_ends_still_ends_it_with_its_record() {
    let h = here(SessionBounds::UNTIL_SIGN_OUT);
    let (out, _) = signed_in(&h, "ada", None).await;
    let (elsewhere, _) = signed_in(&h, "ada", None).await;
    let (replaced, _) = signed_in(&h, "ada", None).await;
    let (reset, _) = signed_in(&h, "ben", None).await;
    h.at(T0 + 2 * DAY);

    let token = h.form_token(&out);
    let signed_out = post(
        &h.app,
        "/sign-out",
        Some(&out),
        &format!("form_token={token}"),
    )
    .await;
    assert_eq!(signed_out.status(), StatusCode::SEE_OTHER);
    let token = h.form_token(&elsewhere);
    post(
        &h.app,
        SOMEONE_ELSE_PATH,
        Some(&elsewhere),
        &format!("form_token={token}"),
    )
    .await;
    // A new sign-in in the browser that carried it.
    signed_in(&h, "ada", Some(&replaced)).await;
    // A password reset ends every session the old password opened.
    let ended = h.app.sessions.end_person(
        "local|ben",
        Ending::new(Ended::PasswordReset, "local|ben", T0 + 2 * DAY),
    );
    assert_eq!(ended, Ok(1));

    assert_eq!(
        h.ended(),
        ["sign_out", "someone_else", "replaced", "password_reset"]
    );
    let now = T0 + 2 * DAY;
    for key in [&out, &elsewhere, &replaced, &reset] {
        assert!(h.app.sessions.peek(key, now).unwrap().is_none());
    }
    // Each recorded when it happened, by whoever made it.
    let records = h.table.records();
    assert!(
        records.iter().all(|record| record.at_ns == now),
        "{records:?}"
    );
    assert_eq!(records[0].by, ADA);
}

async fn admin_page(h: &Here, key: &str) -> StatusCode {
    let request = Request::get("/admin").header(COOKIE, cookie_of(key));
    send(&h.app, request.body(Body::empty()).unwrap())
        .await
        .status()
}

/// Ada's login taken out of the deployment's own records two days into a
/// long session: the next read of the records (every 30 seconds) reaches
/// it, so what she held is refused at her next request.
#[tokio::test]
async fn a_long_sessions_own_account_taken_out_of_the_records_is_refused_within_30_seconds() {
    let h = here(SessionBounds::UNTIL_SIGN_OUT);
    let (key, _) = signed_in(&h, "ada", None).await;
    h.at(T0 + 2 * DAY);
    let settings = "href=\"/admin\" aria-label=\"Settings\"";
    assert!(home(&h, &key).await.contains(settings));
    assert_eq!(admin_page(&h, &key).await, StatusCode::OK);
    let read = T0 + 2 * DAY + 30_000_000_000;
    h.app.records.store(AccessRecords::default(), read);
    h.clock.set(read);
    assert!(!home(&h, &key).await.contains(settings));
    assert_ne!(admin_page(&h, &key).await, StatusCode::OK);
}

#[tokio::test]
async fn the_session_cookie_carries_400_days_with_the_value_on_and_the_ruled_cap_with_it_off() {
    let on = here(SessionBounds::UNTIL_SIGN_OUT);
    let (_, age) = signed_in(&on, "ada", None).await;
    assert_eq!(age, 400 * 24 * 60 * 60);
    let off = here(SessionBounds::DEFAULT);
    let (_, age) = signed_in(&off, "ada", None).await;
    assert_eq!(age, 7 * 24 * 60 * 60);
}

async fn warning_page(h: &Here, path: &str, key: &str) -> String {
    let request = Request::get(path).header(COOKIE, cookie_of(key));
    let response = send(&h.app, request.body(Body::empty()).unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    body_of(response).await
}

/// The cap is the absolute end with the value on: no sentence names the
/// ruled 7 days, opened with no press or after one at the 400 days.
#[tokio::test]
async fn with_the_value_on_the_warning_names_no_7_day_cap() {
    let h = here(SessionBounds::UNTIL_SIGN_OUT);
    let (key, _) = signed_in(&h, "ada", None).await;
    let opened = warning_page(&h, "/session/warning", &key).await;
    assert!(!opened.contains("7 days"), "{opened}");
    assert!(opened.contains("Sign in again as Ada Park"), "{opened}");

    // Pressed five minutes from the 400 days: at the cap.
    h.at(T0 + UNTIL_SIGN_OUT_NS - 5 * MINUTE_NS);
    let token = h.form_token(&key);
    let pressed = post(
        &h.app,
        "/stay-signed-in",
        Some(&key),
        &format!("form_token={token}"),
    )
    .await;
    assert_eq!(pressed.status(), StatusCode::SEE_OTHER);
    let to = pressed.headers()["location"].to_str().unwrap().to_string();
    assert_eq!(to, "/session/warning?said=past_cap");
    let said = warning_page(&h, &to, &key).await;
    assert!(!said.contains("7 days"), "{said}");
    assert!(said.contains("Sign in again to continue."), "{said}");
}

/// What the dashboard's start reads from its environment: refused with the
/// value on outside development, or neither true nor false, before it
/// serves anything.
/// The dashboard's start, with only `pairs` in its environment.
fn started_with(pairs: &[(&str, &str)]) -> Result<SessionBounds, String> {
    crate::session_bounds_at_start(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.to_string())
    })
}

#[test]
fn the_dashboards_start_refuses_sessions_until_sign_out_outside_development() {
    let on = ("MERIDIAN_SESSIONS_UNTIL_SIGN_OUT", "true");
    let development = ("MERIDIAN_DEVELOPMENT", "true");
    let refused = started_with(&[on]).unwrap_err();
    assert!(
        refused.contains("is on and this deployment is not for development"),
        "{refused}"
    );
    assert_eq!(
        started_with(&[development, on]),
        Ok(SessionBounds::UNTIL_SIGN_OUT)
    );
    assert_eq!(started_with(&[development]), Ok(SessionBounds::DEFAULT));
    let unclear = ("MERIDIAN_SESSIONS_UNTIL_SIGN_OUT", "yes");
    assert!(started_with(&[development, unclear]).is_err());
}

#[tokio::test]
async fn with_the_value_off_a_session_still_ends_at_30_minutes_idle() {
    let h = here(SessionBounds::default());
    let (key, _) = signed_in(&h, "ada", None).await;
    h.at(T0 + 31 * MINUTE_NS);
    let touched = script(&h, "POST", TOUCH_PATH, &key).await;
    assert_eq!(touched.status(), StatusCode::UNAUTHORIZED);
    assert!(touched.headers().contains_key(SESSION_ENDED_HEADER));
}
