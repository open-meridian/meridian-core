//! A sign-in, a sign-out and "Sign in as someone else" that did not come from
//! this dashboard's own pages (decisions-log 2026-12-11, "Sign-in CSRF
//! fixes"): another site's form, or a plugin's host, which is the same site
//! but not the same origin. And a sign-out whose session's table cannot
//! answer: never a skipped check, never an end said that was not made.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::header::LOCATION;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use tower::ServiceExt;

use super::again::{cookie_pair, hint_for, reshaped, session_cookie, set_cookies};
use super::{admins, app_holding_ada, app_with, T0};
use crate::admin::App;
use crate::router::router;
use crate::session::{Ending, InMemory, Resumed, Session, SessionStore, Sessions};
use crate::web::{SESSION_COOKIE, SOMEONE_ELSE_PATH};

const HINT: &str = "__Host-meridian_signin_hint";
const ADA_SIGNS_IN: &str = "name=ada&password=correct+horse+battery";

async fn post(app: &Arc<App>, path: &str, headers: &[(&str, &str)], body: &str) -> Response {
    let mut request =
        Request::post(path).header("content-type", "application/x-www-form-urlencoded");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    router(Arc::clone(app))
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .expect("a response")
}

/// Whether a response sets, or clears, the session's cookie or the hint.
fn touches_a_cookie(response: &Response) -> bool {
    set_cookies(response).iter().any(|set| {
        set.starts_with(&format!("__Host-{SESSION_COOKIE}="))
            || set.starts_with(&format!("{HINT}="))
    })
}

/// Ada signed in: her session's cookie, her hint and her form token.
async fn ada_signed_in(app: &Arc<App>) -> (String, String, String) {
    let first = post(app, "/sign-in", &[], ADA_SIGNS_IN).await;
    assert_eq!(first.status(), StatusCode::SEE_OTHER);
    let session = session_cookie(&first);
    let hint = set_cookies(&first)
        .into_iter()
        .find(|set| set.starts_with(&format!("{HINT}=")))
        .map(|set| cookie_pair(&set))
        .expect("a hint");
    let key = session.split_once('=').unwrap().1.to_string();
    let token = app.sessions.find(&key, T0).expect("live").form_token;
    (session, hint, token)
}

// ── F1, F4: a sign-in posted from anywhere but this dashboard's own page ─────

#[tokio::test]
async fn a_sign_in_posted_from_another_site_is_refused_and_sets_no_cookie() {
    let app = app_holding_ada();
    let answer = post(
        &app,
        "/sign-in",
        &[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "navigate"),
            ("origin", "https://elsewhere.example"),
        ],
        ADA_SIGNS_IN,
    )
    .await;
    assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    assert!(!touches_a_cookie(&answer), "{:?}", set_cookies(&answer));
}

#[tokio::test]
async fn a_sign_in_posted_from_a_plugins_host_is_refused_and_ends_nobodys_session() {
    let app = app_holding_ada();
    let (session, hint, _) = ada_signed_in(&app).await;
    let key = session.split_once('=').unwrap().1.to_string();
    // A plugin's page, the same site: the browser's Lax cookies go with it.
    let answer = post(
        &app,
        "/sign-in",
        &[
            ("sec-fetch-site", "same-site"),
            ("sec-fetch-mode", "navigate"),
            ("origin", "https://a-plugin.localhost"),
            ("cookie", &format!("{session}; {hint}")),
        ],
        ADA_SIGNS_IN,
    )
    .await;
    assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    assert!(!touches_a_cookie(&answer), "{:?}", set_cookies(&answer));
    assert!(
        app.sessions.is_live(&key, T0).unwrap(),
        "her session is not replaced"
    );
    // Nor typed into the address bar as a post: never a sign-in's way.
    let typed = post(
        &app,
        "/sign-in",
        &[("sec-fetch-site", "none")],
        ADA_SIGNS_IN,
    )
    .await;
    assert_eq!(typed.status(), StatusCode::FORBIDDEN);
    assert!(!touches_a_cookie(&typed));
}

#[tokio::test]
async fn without_fetch_metadata_a_sign_in_from_another_origin_is_refused() {
    let app = app_holding_ada();
    let answer = post(
        &app,
        "/sign-in",
        &[("origin", "https://elsewhere.example")],
        ADA_SIGNS_IN,
    )
    .await;
    assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    assert!(!touches_a_cookie(&answer));
    // An opaque origin is not this dashboard's either.
    let opaque = post(&app, "/sign-in", &[("origin", "null")], ADA_SIGNS_IN).await;
    assert_eq!(opaque.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_sign_in_from_the_dashboards_own_page_still_signs_in() {
    let app = app_holding_ada();
    // A browser that says it: same-origin. With no address configured, the
    // dashboard's own origin is where it was reached.
    let own = post(
        &app,
        "/sign-in",
        &[
            ("sec-fetch-site", "same-origin"),
            ("sec-fetch-mode", "navigate"),
            ("origin", "https://dashboard.example.org"),
            ("host", "dashboard.example.org"),
        ],
        ADA_SIGNS_IN,
    )
    .await;
    assert_eq!(own.status(), StatusCode::SEE_OTHER);
    assert!(set_cookies(&own)
        .iter()
        .any(|set| set.starts_with(&format!("__Host-{SESSION_COOKIE}="))));
    // One that says no Fetch Metadata, with its own origin.
    let older = post(
        &app,
        "/sign-in",
        &[
            ("origin", "https://dashboard.example.org"),
            ("host", "dashboard.example.org"),
        ],
        ADA_SIGNS_IN,
    )
    .await;
    assert_eq!(older.status(), StatusCode::SEE_OTHER);
    // And a client that sends neither, as the terminal and the tests do.
    let neither = post(&app, "/sign-in", &[], ADA_SIGNS_IN).await;
    assert_eq!(neither.status(), StatusCode::SEE_OTHER);
}

// ── F3: a sign-out or someone-else that carries no cookie clears none ────────

#[tokio::test]
async fn a_sign_out_from_another_site_clears_no_cookie_and_ends_nothing() {
    let app = app_holding_ada();
    let (session, _, _) = ada_signed_in(&app).await;
    let key = session.split_once('=').unwrap().1.to_string();
    for path in ["/sign-out", SOMEONE_ELSE_PATH] {
        // Another site's form: no Lax cookie travels with it.
        let answer = post(
            &app,
            path,
            &[
                ("sec-fetch-site", "cross-site"),
                ("sec-fetch-mode", "navigate"),
                ("origin", "https://elsewhere.example"),
            ],
            "form_token=",
        )
        .await;
        assert!(
            !touches_a_cookie(&answer),
            "{path}: {:?}",
            set_cookies(&answer)
        );
        // And the same from a browser without Fetch Metadata.
        let older = post(&app, path, &[], "form_token=").await;
        assert!(
            !touches_a_cookie(&older),
            "{path}: {:?}",
            set_cookies(&older)
        );
        assert!(app.sessions.is_live(&key, T0).unwrap(), "{path}");
    }
}

#[tokio::test]
async fn a_sign_out_clears_only_what_it_carried_and_only_with_its_token() {
    let app = app_holding_ada();
    let (session, hint, token) = ada_signed_in(&app).await;
    let key = session.split_once('=').unwrap().1.to_string();
    // A plugin's host posting with her cookies and without her token:
    // refused, and nothing cleared.
    let forged = post(
        &app,
        "/sign-out",
        &[("cookie", &format!("{session}; {hint}"))],
        "form_token=",
    )
    .await;
    assert_eq!(forged.status(), StatusCode::BAD_REQUEST);
    assert!(!touches_a_cookie(&forged));
    assert!(app.sessions.is_live(&key, T0).unwrap());
    // Hers, carrying only the session's cookie: that one cleared, the hint
    // it did not carry left alone.
    let out = post(
        &app,
        "/sign-out",
        &[("cookie", session.as_str())],
        &format!("form_token={token}"),
    )
    .await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    let set = set_cookies(&out);
    assert!(
        set.iter().any(
            |c| c.starts_with(&format!("__Host-{SESSION_COOKIE}=;")) && c.contains("Max-Age=0")
        ),
        "{set:?}"
    );
    assert!(
        !set.iter().any(|c| c.starts_with(&format!("{HINT}="))),
        "{set:?}"
    );
    assert!(!app.sessions.is_live(&key, T0).unwrap());
}

#[tokio::test]
async fn an_ended_sessions_cookie_is_cleared_by_its_own_token_and_only_by_it() {
    let app = app_holding_ada();
    let (session, hint, token) = ada_signed_in(&app).await;
    let key = session.split_once('=').unwrap().1.to_string();
    app.sessions
        .end(
            &key,
            Ending::new(crate::session::Ended::SignOut, "local|ada", T0),
        )
        .expect("ended");
    let cookies = format!("{session}; {hint}");
    // The sign-in page, for a browser whose session has ended: "Sign in as
    // someone else" still carries the token its cookie answers to.
    let page = super::body_of(super::again::get_with(&app, "/sign-in", &cookies).await).await;
    assert!(
        page.contains(&format!("name=\"form_token\" value=\"{token}\"")),
        "{page}"
    );
    let forged = post(
        &app,
        SOMEONE_ELSE_PATH,
        &[("cookie", &cookies)],
        "form_token=x",
    )
    .await;
    assert_eq!(forged.status(), StatusCode::BAD_REQUEST);
    assert!(!touches_a_cookie(&forged));
    let out = post(
        &app,
        SOMEONE_ELSE_PATH,
        &[("cookie", &cookies)],
        &format!("form_token={token}"),
    )
    .await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(out.headers()[LOCATION], "/sign-in");
    assert_eq!(set_cookies(&out).len(), 2, "{:?}", set_cookies(&out));
}

#[tokio::test]
async fn a_sign_out_from_a_plugins_host_is_refused_even_with_the_right_token() {
    let app = app_holding_ada();
    let (session, hint, token) = ada_signed_in(&app).await;
    let key = session.split_once('=').unwrap().1.to_string();
    for path in ["/sign-out", SOMEONE_ELSE_PATH] {
        let answer = post(
            &app,
            path,
            &[
                ("sec-fetch-site", "same-site"),
                ("cookie", &format!("{session}; {hint}")),
            ],
            &format!("form_token={token}"),
        )
        .await;
        assert_eq!(answer.status(), StatusCode::FORBIDDEN, "{path}");
        assert!(!touches_a_cookie(&answer), "{path}");
        assert!(app.sessions.is_live(&key, T0).unwrap(), "{path}");
    }
    // A hint alone, from a plugin's host: left as it is.
    let hinted = post(
        &app,
        SOMEONE_ELSE_PATH,
        &[
            ("sec-fetch-site", "same-site"),
            ("cookie", &hint_for("ada")),
        ],
        "",
    )
    .await;
    assert_eq!(hinted.status(), StatusCode::FORBIDDEN);
    assert!(!touches_a_cookie(&hinted));
}

// ── F5 and S25: a table that cannot answer, or cannot end it ────────────────

/// Sessions kept in memory, as a table that can be away (`away`: every
/// call fails), or that keeps answering but cannot remove a session
/// (`ending_fails`).
#[derive(Default)]
struct Faltering {
    inner: InMemory,
    away: AtomicBool,
    ending_fails: AtomicBool,
}

impl Faltering {
    fn answers(&self) -> Result<(), String> {
        if self.away.load(Ordering::SeqCst) {
            Err("the sessions' table is away".into())
        } else {
            Ok(())
        }
    }
}

impl SessionStore for Faltering {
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
        if self.ending_fails.load(Ordering::SeqCst) {
            return Err("the session's row could not be removed".into());
        }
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

/// A dashboard holding Ada's account, its sessions kept in `store`.
fn over(store: &Arc<Faltering>) -> Arc<App> {
    let kept = Arc::clone(store) as Arc<dyn SessionStore>;
    let accounts = app_holding_ada();
    let held = accounts.accounts.clone();
    reshaped(app_with(Some(admins()), T0, T0), move |sign_in| {
        sign_in.accounts = held;
        sign_in.sessions =
            Arc::new(Sessions::keeping(kept, T0).expect("the sessions' latest use is read"));
    })
}

#[tokio::test]
async fn with_the_table_away_and_nothing_held_a_sign_out_is_unavailable_and_clears_nothing() {
    let store = Arc::new(Faltering::default());
    let (session, hint, token) = ada_signed_in(&over(&store)).await;
    // Another replica, holding nothing of hers; the table goes away.
    let other = over(&store);
    store.away.store(true, Ordering::SeqCst);
    // The token is checked without the table, so a forged one is refused
    // as forged; the right one is told to try again, never signed out.
    for (path, body, status) in [
        (
            "/sign-out",
            "form_token=x".to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/sign-out",
            format!("form_token={token}"),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            SOMEONE_ELSE_PATH,
            format!("form_token={token}"),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let answer = post(
            &other,
            path,
            &[("cookie", &format!("{session}; {hint}"))],
            &body,
        )
        .await;
        assert_eq!(answer.status(), status, "{path} {body}");
        assert!(!touches_a_cookie(&answer), "{path} {body}");
    }
    store.away.store(false, Ordering::SeqCst);
    let key = session.split_once('=').unwrap().1.to_string();
    assert!(other.sessions.is_live(&key, T0).unwrap(), "nothing ended");
}

#[tokio::test]
async fn a_sign_out_whose_row_cannot_be_removed_is_not_answered_as_signed_out() {
    let store = Arc::new(Faltering::default());
    let here = over(&store);
    let (session, hint, token) = ada_signed_in(&here).await;
    let key = session.split_once('=').unwrap().1.to_string();
    let elsewhere = over(&store);
    assert!(elsewhere.sessions.find(&key, T0).is_some());
    store.ending_fails.store(true, Ordering::SeqCst);
    for path in ["/sign-out", SOMEONE_ELSE_PATH] {
        let answer = post(
            &here,
            path,
            &[("cookie", &format!("{session}; {hint}"))],
            &format!("form_token={token}"),
        )
        .await;
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert!(!touches_a_cookie(&answer), "{path}");
    }
    // Not ended anywhere: no record of an end that was not made, and the
    // other replica, past its recheck, still finds it.
    assert!(store.inner.records().is_empty());
    assert!(elsewhere
        .sessions
        .find(&key, T0 + crate::session::RECHECK_NS)
        .is_some());
    assert!(here.sessions.find(&key, T0).is_some());
    // The table able again: her sign-out ends it.
    store.ending_fails.store(false, Ordering::SeqCst);
    let out = post(
        &here,
        "/sign-out",
        &[("cookie", &format!("{session}; {hint}"))],
        &format!("form_token={token}"),
    )
    .await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert!(touches_a_cookie(&out));
}

/// A sign-in in a browser whose session is live ends that session first
/// (access spec, "A sign-in completed in a browser whose session is live
/// ends that session"), and is refused when the end cannot be made: its
/// plugin pages, which name it by its hash, would serve on as the person
/// before (ruling 855).
async fn a_sign_in_that_cannot_end_the_session_it_replaces_is_refused(held_here: bool) {
    let store = Arc::new(Faltering::default());
    let (session, hint, _) = ada_signed_in(&over(&store)).await;
    let key = session.split_once('=').unwrap().1.to_string();
    let other = over(&store);
    if held_here {
        // Held on this replica; the table reads but cannot remove it.
        assert!(other.sessions.find(&key, T0).is_some());
        store.ending_fails.store(true, Ordering::SeqCst);
    } else {
        // Nothing held here, and the table away.
        store.away.store(true, Ordering::SeqCst);
    }
    let headers = [
        ("cookie", format!("{session}; {hint}")),
        ("sec-fetch-site", "same-origin".to_string()),
    ];
    let headers: Vec<(&str, &str)> = headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
    let refused = post(&other, "/sign-in", &headers, ADA_SIGNS_IN).await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!touches_a_cookie(&refused), "no cookie set or cleared");
    store.away.store(false, Ordering::SeqCst);
    store.ending_fails.store(false, Ordering::SeqCst);
    assert!(other.sessions.is_live(&key, T0).unwrap(), "nothing ended");
    assert!(
        store.inner.records().is_empty(),
        "no record of an end not made"
    );
    // The table able again: the sign-in replaces it, with its record.
    let signed = post(&other, "/sign-in", &headers, ADA_SIGNS_IN).await;
    assert_eq!(signed.status(), StatusCode::SEE_OTHER);
    assert!(!other.sessions.is_live(&key, T0).unwrap(), "replaced");
    let records = store.inner.records();
    assert!(
        records.iter().any(
            |record| record.session_hash == crate::terminal::hashed(&key)
                && record.reason == "replaced"
        ),
        "{records:?}"
    );
}

#[tokio::test]
async fn a_sign_in_over_a_session_the_table_cannot_answer_for_is_refused() {
    a_sign_in_that_cannot_end_the_session_it_replaces_is_refused(false).await;
}

#[tokio::test]
async fn a_sign_in_over_a_session_whose_row_cannot_be_removed_is_refused() {
    a_sign_in_that_cannot_end_the_session_it_replaces_is_refused(true).await;
}
