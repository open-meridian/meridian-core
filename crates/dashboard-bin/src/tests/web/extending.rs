//! "Stay signed in" through a firm's provider (decisions/015, amended
//! 2026-12-09): the press sends a window of its own to the provider with
//! `prompt=none`, and the answer extends the session only when it is the
//! session's own person, authenticated no earlier than the moment the
//! session's own fresh sign-in began. Any refusal leaves the session as it was. An extension is
//! not a sign-in.
//!
//! The provider is the stand-in of [`super::again`]; its answer is given
//! straight to the callback, as a browser carrying the provider's own
//! session would bring it back.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, COOKIE, LOCATION};
use axum::http::{Request, StatusCode};
use axum::response::Response;
use meridian_domain::v1::{AccessRecords, Permission, UserGroup};
use tower::ServiceExt;

use super::again::{
    authorize_url, ben_claims, cookie_pair, get_with, hint_for, param, reshaped, session_cookie,
    set_cookies, stand_in, Provider, SECRET,
};
use super::{app_with, body_of, T0};
use crate::admin::App;
use crate::delegation::{self, Client, Covers, DelegationStore, Delegations, Grant};
use crate::oidc::{Oidc, OidcConfig};
use crate::router::router;
use crate::session::{
    InMemory, Session, SessionBounds, SessionStore, Sessions, ABSOLUTE_NS, EXTENSION_CAP_NS,
    SESSION_ENDED_HEADER, TOUCH_PATH, UNTIL_SIGN_OUT_NS,
};
use crate::web::{PERSON_SIGNED_IN, SESSION_COOKIE, SIGN_IN_COOKIE};

const SECOND: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

/// What the warning says when the provider did not confirm the person.
const NOT_CONFIRMED: &str = "The directory did not confirm you. Sign in again to continue.";

/// Whoever presents the directory group "Admins" administers this
/// deployment, so a group withdrawn is seen on the next request.
fn records() -> AccessRecords {
    AccessRecords {
        user_groups: vec![UserGroup {
            user_group_id: "UG-1".into(),
            name: "Admins".into(),
            directory_groups: vec!["Admins".into()],
            logins: vec![],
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
    provider: Provider,
    oidc: Arc<Oidc>,
    table: Arc<InMemory>,
    delegations: Arc<delegation::InMemory>,
}

/// A dashboard signing people in through the stand-in, its sessions and
/// delegations kept in tables a test can read, its clock at T0.
async fn here() -> Here {
    here_by(SessionBounds::DEFAULT).await
}

/// The same, its sessions counted by `bounds`.
async fn here_by(bounds: SessionBounds) -> Here {
    let provider = stand_in().await;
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
    let oidc = Arc::new(oidc);
    let table = Arc::new(InMemory::default());
    let delegations = Arc::new(delegation::InMemory::default());
    let (kept, held, asks) = (
        Arc::clone(&table),
        Arc::clone(&delegations),
        Arc::clone(&oidc),
    );
    let app = reshaped(app_with(Some(records()), T0, T0), move |sign_in| {
        sign_in.oidc = Some(asks);
        sign_in.sessions = Arc::new(
            Sessions::keeping_by(kept as Arc<dyn SessionStore>, T0, bounds)
                .expect("the sessions' latest use is read"),
        );
        sign_in.delegations = Arc::new(Delegations::keeping(held as Arc<dyn DelegationStore>));
    });
    Here {
        app,
        provider,
        oidc,
        table,
        delegations,
    }
}

impl Here {
    /// Ada, as this provider names her.
    fn ada(&self) -> String {
        format!("{}|8812", self.provider.issuer)
    }

    /// A session of Ada's in the table, signed in afresh at `started`,
    /// extended at `extended` (0: never), used just now: its token.
    fn kept(&self, started: i64, extended: i64) -> String {
        let key = crate::session::token();
        self.table
            .keep(
                &crate::terminal::hashed(&key),
                &Session {
                    subject: self.ada(),
                    display_name: "Ada Park".into(),
                    directory_groups: vec!["Admins".into()],
                    started_at_ns: started,
                    last_seen_at_ns: T0,
                    extended_at_ns: extended,
                    form_token: String::new(),
                    counted: Default::default(),
                    sign_in_began_at_ns: 0,
                },
            )
            .unwrap();
        key
    }

    /// Ada signed in through the provider, the sign-in begun at `began` and
    /// finished at `at`, on this dashboard's sessions and provider, then
    /// used at T0: her session's token.
    async fn signed_in_begun(&self, began: i64, at: i64) -> String {
        let at_clock = |now: i64| {
            let (asks, kept) = (Arc::clone(&self.oidc), Arc::clone(&self.table));
            reshaped(app_with(Some(records()), T0, now), move |sign_in| {
                sign_in.oidc = Some(asks);
                sign_in.sessions = Arc::new(
                    Sessions::keeping(kept as Arc<dyn SessionStore>, T0)
                        .expect("the sessions' latest use is read"),
                );
            })
        };
        let (url, state_cookie) = authorize_url(&at_clock(began), "/sign-in", "").await;
        self.provider.asked_at(&url);
        let state = param(&url, "state").expect("a state");
        let done = get_with(
            &at_clock(at),
            &format!("/callback?state={state}&code=c-1"),
            &state_cookie,
        )
        .await;
        let pair = session_cookie(&done);
        let key = pair.split_once('=').expect("a cookie").1.to_string();
        self.table
            .touch(&crate::terminal::hashed(&key), T0)
            .unwrap();
        key
    }

    /// Five minutes from its 12 hours: inside the warning window.
    fn near_its_end(&self) -> String {
        self.kept(T0 - ABSOLUTE_NS + 5 * MINUTE, 0)
    }

    fn session(&self, key: &str) -> Session {
        self.app
            .sessions
            .peek(key, T0)
            .unwrap()
            .expect("the session is live")
    }
}

fn cookie_of(key: &str) -> String {
    format!("__Host-{SESSION_COOKIE}={key}")
}

async fn send(app: &Arc<App>, request: Request<Body>) -> Response {
    router(Arc::clone(app))
        .oneshot(request)
        .await
        .expect("a response")
}

/// A navigation from one of the dashboard's own pages.
async fn navigated(h: &Here, path: &str, key: &str) -> Response {
    let request = Request::get(path)
        .header(COOKIE, cookie_of(key))
        .header("sec-fetch-site", "same-origin")
        .header("sec-fetch-mode", "navigate");
    send(&h.app, request.body(Body::empty()).unwrap()).await
}

/// "Stay signed in" pressed, by a form posted into the window it opens
/// (`mode` "navigate"), or by a script (`mode` "cors").
async fn press(h: &Here, key: &str, mode: &str, also: &str) -> Response {
    let token = h.session(key).form_token;
    let cookies = if also.is_empty() {
        cookie_of(key)
    } else {
        format!("{}; {also}", cookie_of(key))
    };
    let request = Request::post("/stay-signed-in")
        .header("content-type", "application/x-www-form-urlencoded")
        .header("sec-fetch-site", "same-origin")
        .header("sec-fetch-mode", mode)
        .header(COOKIE, cookies)
        .body(Body::from(format!("form_token={token}")))
        .unwrap();
    send(&h.app, request).await
}

/// Where the press sent the window: the provider's address, and the state
/// cookie it set.
struct Away {
    url: reqwest::Url,
    state_cookie: String,
}

async fn away(h: &Here, key: &str) -> Away {
    let pressed = press(h, key, "navigate", "").await;
    assert_eq!(pressed.status(), StatusCode::SEE_OTHER);
    let url = reqwest::Url::parse(pressed.headers()[LOCATION].to_str().unwrap())
        .expect("the provider's address");
    let state_cookie = set_cookies(&pressed)
        .into_iter()
        .find(|c| c.starts_with(&format!("__Host-{SIGN_IN_COOKIE}=")))
        .map(|c| cookie_pair(&c))
        .expect("the state cookie");
    Away { url, state_cookie }
}

/// The provider's answer brought back to the callback in the browser
/// carrying `key`'s session: `answer` is the query after the state.
async fn back(h: &Here, key: &str, away: &Away, answer: &str) -> Response {
    let state = param(&away.url, "state").expect("a state");
    get_with(
        &h.app,
        &format!("/callback?state={state}&{answer}"),
        &format!("{}; {}", cookie_of(key), away.state_cookie),
    )
    .await
}

/// The press and the provider's answer, its nonce the one asked with.
async fn answered(h: &Here, key: &str, answer: &str) -> Response {
    let away = away(h, key).await;
    h.provider.asked_at(&away.url);
    back(h, key, &away, answer).await
}

/// What the window's page says the press came to.
fn stayed(page: &str) -> Option<String> {
    let after = page.split("data-session-stayed=\"").nth(1)?;
    Some(after.split('"').next()?.to_string())
}

fn outcomes(h: &Here) -> Vec<(String, String, String)> {
    h.table
        .records()
        .into_iter()
        .map(|r| (r.kind, r.reason, r.outcome))
        .collect()
}

fn one(outcome: &str) -> Vec<(String, String, String)> {
    vec![("extended".into(), "oidc".into(), outcome.into())]
}

// ── Asking the provider ─────────────────────────────────────────────────────

#[tokio::test]
async fn the_press_sends_its_window_to_the_provider_asking_nothing_of_the_person() {
    let h = here().await;
    let key = h.near_its_end();
    let pressed = press(&h, &key, "navigate", &hint_for("apark-login-7")).await;
    assert_eq!(pressed.status(), StatusCode::SEE_OTHER);
    let url = reqwest::Url::parse(pressed.headers()[LOCATION].to_str().unwrap()).unwrap();
    assert!(
        url.as_str()
            .starts_with(&format!("{}/authorize?", h.provider.issuer)),
        "{url}"
    );
    assert_eq!(param(&url, "prompt").as_deref(), Some("none"));
    let cap_s = (EXTENSION_CAP_NS / SECOND).to_string();
    assert_eq!(param(&url, "max_age"), Some(cap_s), "max_age is the cap");
    assert_eq!(param(&url, "login_hint").as_deref(), Some("apark-login-7"));
    assert_eq!(
        param(&url, "code_challenge_method").as_deref(),
        Some("S256")
    );
    assert!(param(&url, "nonce").is_some() && param(&url, "state").is_some());
    let state = set_cookies(&pressed)
        .into_iter()
        .find(|c| c.starts_with(&format!("__Host-{SIGN_IN_COOKIE}=")))
        .expect("the state bound to this browser");
    assert!(
        state.contains("HttpOnly") && state.contains("Secure"),
        "{state}"
    );
    // Asking changes nothing yet.
    assert_eq!(h.session(&key).extended_at_ns, 0);
    assert!(outcomes(&h).is_empty());
}

#[tokio::test]
async fn on_a_provider_the_page_is_told_to_open_a_window_and_a_script_cannot_press() {
    let h = here().await;
    let key = h.near_its_end();
    let touched = send(
        &h.app,
        Request::post(TOUCH_PATH)
            .header("sec-fetch-site", "same-origin")
            .header(COOKIE, cookie_of(&key))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(touched.status(), StatusCode::OK);
    let facts: serde_json::Value = serde_json::from_str(&body_of(touched).await).unwrap();
    assert_eq!(facts["extends"], true, "{facts}");
    assert_eq!(facts["extends_in_window"], true, "{facts}");
    // The provider is asked by a navigation the press opened, never a script.
    let scripted = press(&h, &key, "cors", "").await;
    assert_eq!(scripted.status(), StatusCode::BAD_REQUEST);
    assert_eq!(h.session(&key).extended_at_ns, 0);
    assert!(outcomes(&h).is_empty());
}

// ── Its answer ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_same_persons_answer_extends_the_session_and_replaces_its_groups() {
    let h = here().await;
    let key = h.near_its_end();
    let before = h.session(&key);
    assert_eq!(
        navigated(&h, "/admin", &key).await.status(),
        StatusCode::OK,
        "an administrator by the group she signed in with"
    );
    h.provider.answer.lock().unwrap().claims["groups"] = serde_json::json!(["Traders"]);
    let mut signed_in = h.app.bus.subscribe_every(PERSON_SIGNED_IN);

    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(back.status(), StatusCode::OK);
    assert_eq!(back.headers()[CACHE_CONTROL], "no-store");
    assert!(
        !set_cookies(&back)
            .iter()
            .any(|c| c.starts_with(&format!("__Host-{SESSION_COOKIE}="))),
        "the token stays"
    );
    assert_eq!(stayed(&body_of(back).await).as_deref(), Some("extended"));

    let after = h.session(&key);
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&after),
        T0 + ABSOLUTE_NS
    );
    assert_eq!(after.extended_at_ns, T0);
    assert_eq!(
        after.started_at_ns, before.started_at_ns,
        "an extension never moves the fresh sign-in"
    );
    assert_eq!(after.form_token, before.form_token, "the form token stays");
    assert_eq!(after.directory_groups, ["Traders"]);
    assert_eq!(
        navigated(&h, "/admin", &key).await.status(),
        StatusCode::FORBIDDEN,
        "the group withdrawn at the provider is gone on the next request"
    );
    assert_eq!(outcomes(&h), one("extended"));
    let record = h.table.records().remove(0);
    assert_eq!((record.subject, record.by), (h.ada(), h.ada()));
    assert!(
        signed_in.try_recv().is_none(),
        "an extension is not a sign-in"
    );
}

#[tokio::test]
async fn an_extension_refreshes_no_delegations_groups() {
    let h = here().await;
    h.delegations
        .register(
            &Client {
                client_id: "cli".into(),
                name: "meridian".into(),
                redirect_uris: vec!["http://127.0.0.1/callback".into()],
                software_id: String::new(),
                registered_at_ns: T0 - HOUR,
                consented: false,
            },
            10,
        )
        .unwrap();
    let made = h
        .delegations
        .grant(
            &Grant {
                subject: h.ada(),
                display_name: "Ada Park".into(),
                client_id: "cli".into(),
                covers: Covers::everything(),
                directory_groups: vec!["Admins".into()],
                expires_at_ns: T0 + 90 * 24 * HOUR,
            },
            T0 - HOUR,
        )
        .unwrap();
    let key = h.near_its_end();
    h.provider.answer.lock().unwrap().claims["groups"] = serde_json::json!(["Traders"]);
    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(stayed(&body_of(back).await).as_deref(), Some("extended"));
    let held = h.delegations.delegation(&made.id).unwrap().unwrap();
    assert_eq!(held.groups_read_at_ns, made.groups_read_at_ns);
    assert_eq!(held.directory_groups, ["Admins"]);
}

#[tokio::test]
async fn another_subjects_silent_answer_extends_nothing_and_changes_no_groups() {
    let h = here().await;
    let key = h.near_its_end();
    let before = h.session(&key);
    h.provider.answer.lock().unwrap().claims = ben_claims();
    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(back.status(), StatusCode::OK);
    let page = body_of(back).await;
    assert_eq!(stayed(&page).as_deref(), Some("another_person"));
    assert!(page.contains(NOT_CONFIRMED), "{page}");
    assert!(page.contains("Sign in again as Ada Park"), "{page}");
    let after = h.session(&key);
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&after),
        SessionBounds::DEFAULT.absolute_end(&before)
    );
    assert_eq!(after.directory_groups, ["Admins"]);
    assert_eq!(after.subject, h.ada());
    assert_eq!(outcomes(&h), one("another_person"));
}

#[tokio::test]
async fn an_answer_authenticated_before_the_sessions_sign_in_is_refused() {
    let h = here().await;
    let key = h.near_its_end();
    let before = h.session(&key);
    // An hour before the sign-in this session came from: an older session
    // at the provider, not the one this sign-in made.
    h.provider.answer.lock().unwrap().auth_time_s = (before.started_at_ns - HOUR) / SECOND;
    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(
        stayed(&body_of(back).await).as_deref(),
        Some("before_sign_in")
    );
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        SessionBounds::DEFAULT.absolute_end(&before)
    );
    assert_eq!(outcomes(&h), one("before_sign_in"));
}

/// Finding 3: the sign-in's own check passed an authentication 60 seconds
/// before the callback, begun 90 seconds before it; so does the extension.
#[tokio::test]
async fn an_answer_the_sign_in_accepted_extends_however_long_the_sign_in_took() {
    let h = here().await;
    let signed_in = T0 - ABSOLUTE_NS + 5 * MINUTE;
    h.provider.answer.lock().unwrap().auth_time_s = (signed_in - 60 * SECOND) / SECOND;
    let key = h.signed_in_begun(signed_in - 90 * SECOND, signed_in).await;
    assert_eq!(
        h.session(&key).started_at_ns,
        signed_in,
        "its start unmoved"
    );
    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(stayed(&body_of(back).await).as_deref(), Some("extended"));
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        T0 + ABSOLUTE_NS
    );
}

#[tokio::test]
async fn an_answer_before_the_sign_in_began_less_the_skew_is_refused() {
    let h = here().await;
    let signed_in = T0 - ABSOLUTE_NS + 5 * MINUTE;
    let began = signed_in - 90 * SECOND;
    h.provider.answer.lock().unwrap().auth_time_s = (signed_in - 60 * SECOND) / SECOND;
    let key = h.signed_in_begun(began, signed_in).await;
    let before = h.session(&key);
    // An authentication 31 seconds before the begin: past the skew.
    h.provider.answer.lock().unwrap().auth_time_s = (began - 31 * SECOND) / SECOND;
    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(
        stayed(&body_of(back).await).as_deref(),
        Some("before_sign_in")
    );
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        SessionBounds::DEFAULT.absolute_end(&before)
    );
}

#[tokio::test]
async fn an_answer_within_the_skew_of_the_sign_in_is_accepted() {
    let h = here().await;
    let key = h.near_its_end();
    let started = h.session(&key).started_at_ns;
    h.provider.answer.lock().unwrap().auth_time_s = (started - 20 * SECOND) / SECOND;
    let back = answered(&h, &key, "code=c-1").await;
    assert_eq!(stayed(&body_of(back).await).as_deref(), Some("extended"));
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        T0 + ABSOLUTE_NS
    );
}

#[tokio::test]
async fn login_required_leaves_the_sessions_end_where_it_was() {
    let h = here().await;
    let key = h.near_its_end();
    let before = h.session(&key);
    for said in ["login_required", "interaction_required", "consent_required"] {
        let back = answered(&h, &key, &format!("error={said}")).await;
        assert_eq!(back.status(), StatusCode::OK, "{said}");
        let page = body_of(back).await;
        assert_eq!(stayed(&page).as_deref(), Some("not_confirmed"), "{said}");
        assert!(page.contains(NOT_CONFIRMED), "{page}");
        assert!(page.contains("Sign in again as Ada Park"), "{page}");
    }
    let after = h.session(&key);
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&after),
        SessionBounds::DEFAULT.absolute_end(&before)
    );
    assert_eq!(after.directory_groups, ["Admins"]);
    assert_eq!(
        outcomes(&h),
        [
            one("not_confirmed"),
            one("not_confirmed"),
            one("not_confirmed")
        ]
        .concat()
    );
}

#[tokio::test]
async fn an_answer_that_does_not_verify_extends_nothing() {
    let h = here().await;
    let key = h.near_its_end();
    let before = h.session(&key);
    let away = away(&h, &key).await;
    h.provider.asked_at(&away.url);
    // A token made for another request: its nonce is not this one's.
    h.provider.answer.lock().unwrap().nonce = "another-requests-nonce".into();
    let back = back(&h, &key, &away, "code=c-1").await;
    assert_eq!(
        stayed(&body_of(back).await).as_deref(),
        Some("not_confirmed")
    );
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        SessionBounds::DEFAULT.absolute_end(&before)
    );
    assert_eq!(outcomes(&h), one("not_confirmed"));
}

#[tokio::test]
async fn an_exchange_whose_verifier_is_not_the_presss_own_extends_nothing() {
    let h = here().await;
    let key = h.near_its_end();
    let before = h.session(&key);
    let away = away(&h, &key).await;
    h.provider.asked_at(&away.url);
    // The code was given under another request's challenge: the verifier
    // this press kept does not answer it, and the provider refuses it.
    h.provider.answer.lock().unwrap().challenge = "another-requests-challenge".into();
    let back = back(&h, &key, &away, "code=c-1").await;
    assert_eq!(
        stayed(&body_of(back).await).as_deref(),
        Some("not_confirmed")
    );
    assert_eq!(h.session(&key).extended_at_ns, before.extended_at_ns);
    assert_eq!(outcomes(&h), one("not_confirmed"));
}

#[tokio::test]
async fn an_extensions_answer_without_its_state_cookie_is_refused_and_its_state_kept() {
    let h = here().await;
    let key = h.near_its_end();
    let away = away(&h, &key).await;
    h.provider.asked_at(&away.url);
    let state = param(&away.url, "state").expect("a state");
    // Brought back to a browser that holds the session but never asked.
    let bare = get_with(
        &h.app,
        &format!("/callback?state={state}&code=c-1"),
        &cookie_of(&key),
    )
    .await;
    assert_eq!(bare.status(), StatusCode::BAD_REQUEST);
    assert_eq!(h.session(&key).extended_at_ns, 0);
    assert!(outcomes(&h).is_empty(), "nothing recorded");
    // Its state was not spent: the browser that asked still finishes it.
    let back = back(&h, &key, &away, "code=c-1").await;
    assert_eq!(stayed(&body_of(back).await).as_deref(), Some("extended"));
}

// ── When it is asked, and for which session ─────────────────────────────────

#[tokio::test]
async fn a_press_outside_the_warning_window_asks_no_provider_and_writes_nothing() {
    let h = here().await;
    // Eleven hours from its end.
    let key = h.kept(T0 - HOUR, 0);
    let pressed = press(&h, &key, "navigate", "").await;
    assert_eq!(pressed.status(), StatusCode::OK);
    assert!(pressed.headers().get(LOCATION).is_none());
    assert!(!set_cookies(&pressed)
        .iter()
        .any(|c| c.starts_with(&format!("__Host-{SIGN_IN_COOKIE}="))));
    assert_eq!(stayed(&body_of(pressed).await).as_deref(), Some("not_yet"));
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        T0 - HOUR + ABSOLUTE_NS
    );
    assert!(outcomes(&h).is_empty());
}

#[tokio::test]
async fn at_the_cap_no_provider_is_asked() {
    let h = here().await;
    // Seven days less five minutes since the fresh sign-in, extended since:
    // the cap is the nearer end.
    let key = h.kept(T0 - EXTENSION_CAP_NS + 5 * MINUTE, T0 - ABSOLUTE_NS + HOUR);
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        T0 + 5 * MINUTE
    );
    let pressed = press(&h, &key, "navigate", "").await;
    assert_eq!(pressed.status(), StatusCode::OK);
    assert!(pressed.headers().get(LOCATION).is_none());
    let page = body_of(pressed).await;
    assert_eq!(stayed(&page).as_deref(), Some("past_cap"));
    assert!(page.contains("up to 7 days"), "{page}");
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&h.session(&key)),
        T0 + 5 * MINUTE
    );
    assert_eq!(outcomes(&h), one("past_cap"));
}

/// Sessions until sign-out (decisions/015, amended 2026-12-10): the cap is
/// the 400 days, so the press at it names no 7 days.
#[tokio::test]
async fn until_sign_out_the_press_at_the_cap_names_no_7_days() {
    let h = here_by(SessionBounds::UNTIL_SIGN_OUT).await;
    let key = h.kept(T0 - UNTIL_SIGN_OUT_NS + 5 * MINUTE, 0);
    let pressed = press(&h, &key, "navigate", "").await;
    assert_eq!(pressed.status(), StatusCode::OK);
    let page = body_of(pressed).await;
    assert_eq!(stayed(&page).as_deref(), Some("past_cap"));
    assert!(!page.contains("7 days"), "{page}");
    assert!(page.contains("Sign in again as Ada Park"), "{page}");
    assert_eq!(outcomes(&h), one("past_cap"));
}

#[tokio::test]
async fn an_extension_is_spent_once() {
    let h = here().await;
    let key = h.near_its_end();
    let away = away(&h, &key).await;
    h.provider.asked_at(&away.url);
    let first = back(&h, &key, &away, "code=c-1").await;
    assert_eq!(stayed(&body_of(first).await).as_deref(), Some("extended"));
    let again = back(&h, &key, &away, "code=c-1").await;
    assert_eq!(
        again.status(),
        StatusCode::BAD_REQUEST,
        "its state is spent"
    );
    assert_eq!(outcomes(&h), one("extended"));
}

#[tokio::test]
async fn an_extension_begun_for_one_session_extends_no_other() {
    let h = here().await;
    let (one_key, other) = (h.near_its_end(), h.near_its_end());
    let away = away(&h, &one_key).await;
    h.provider.asked_at(&away.url);
    let back = back(&h, &other, &away, "code=c-1").await;
    assert_eq!(back.status(), StatusCode::SEE_OTHER);
    assert_eq!(back.headers()[LOCATION], "/sign-in");
    for key in [&one_key, &other] {
        assert_eq!(h.session(key).extended_at_ns, 0);
    }
    assert!(outcomes(&h).is_empty());
}

#[tokio::test]
async fn the_12_hours_still_end_a_session_nobody_extended() {
    let h = here().await;
    let key = h.kept(T0 - ABSOLUTE_NS - SECOND, 0);
    let touched = send(
        &h.app,
        Request::post(TOUCH_PATH)
            .header("sec-fetch-site", "same-origin")
            .header(COOKIE, cookie_of(&key))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(touched.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(touched.headers()[SESSION_ENDED_HEADER], "true");
}

/// Sessions until sign-out, in a development deployment (decisions/015,
/// amended 2026-12-10): on a provider a person's delegations still end 7
/// days after the sign-in (decisions/029), while the browser's session
/// goes on.
#[tokio::test]
async fn until_sign_out_a_delegation_on_a_provider_is_still_refused_7_days_after_the_sign_in() {
    let h = here_by(SessionBounds::UNTIL_SIGN_OUT).await;
    let signed_in = T0 - 8 * 24 * HOUR;
    h.delegations
        .register(
            &Client {
                client_id: "cli".into(),
                name: "meridian".into(),
                redirect_uris: vec!["http://127.0.0.1/callback".into()],
                software_id: String::new(),
                registered_at_ns: signed_in,
                consented: false,
            },
            10,
        )
        .unwrap();
    let made = h
        .delegations
        .grant(
            &Grant {
                subject: h.ada(),
                display_name: "Ada Park".into(),
                client_id: "cli".into(),
                covers: Covers::everything(),
                directory_groups: vec!["Admins".into()],
                expires_at_ns: signed_in + 90 * 24 * HOUR,
            },
            signed_in,
        )
        .unwrap();
    let key = h.kept(signed_in, 0);
    assert!(
        h.app.sessions.peek(&key, T0).unwrap().is_some(),
        "the browser's session goes on"
    );
    // A token issued just now on that delegation, presented at /mcp on day
    // 8, as a client would present it.
    let token = h
        .app
        .delegations
        .issue(made, delegation::Resource::Mcp, T0)
        .await
        .unwrap()
        .access_token;
    let called = send(
        &h.app,
        Request::post("/mcp")
            .header("content-type", "application/json")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::from(
                r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(called.status(), StatusCode::UNAUTHORIZED);
    let said: serde_json::Value = serde_json::from_str(&body_of(called).await).unwrap();
    assert_eq!(
        said["reason"], "groups",
        "the delegation's groups are older than 7 days: {said}"
    );
}
