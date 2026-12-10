//! A session kept alive while the person is there (decisions/015, amended
//! 2026-12-09): the visible page's request, the warning before the nearer
//! end, and "Stay signed in".
//!
//! - [`TOUCH_PATH`]: a visible page says so, at once on becoming visible and
//!   then at the interval its answer names. It touches the session, written
//!   through at once so another replica sees it, and is the idle warning's
//!   press.
//! - [`STAY_PATH`]: "Stay signed in" for the absolute end. Inside the
//!   warning window, and within 7 days of the last fresh sign-in, it extends
//!   the session on the directory's present answer: an account this
//!   deployment holds looked for, or LDAP read again by the dashboard's own
//!   bind. A person no longer found ends the session at once; a directory
//!   that cannot be reached changes nothing. No password is asked, and the
//!   session's token and form token stay. Each one asked inside the window
//!   is recorded, refusals included; one outside it changes nothing and
//!   writes nothing. Through a provider (OpenID Connect) the warning offers
//!   signing in again instead, until that branch is built.
//! - [`WARNING_PATH`]: the warning as a page of its own, for the desktop's one
//!   small window per deployment. Every dashboard page draws the same
//!   warning in place unless this page is open on the origin
//!   ([`SESSION_SCRIPT`]).

use std::sync::Arc;

use axum::extract::{Form, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;

use super::{bad_request, cookie, redirect, App, SESSION_COOKIE};
use crate::html::{escape, page};
use crate::present::{self, Present};
use crate::session::{
    self, Ended, Ending, Record, Session, ABSOLUTE_WARNING_NS, EXTENSION_CAP_NS, TOUCH_PATH,
};

/// Where "Stay signed in" is pressed for the absolute end.
pub const STAY_PATH: &str = "/stay-signed-in";

pub use crate::session::WARNING_PATH;

/// The dashboard's own page script for the session: the visible page's
/// request, the warning, and going to sign-in when the session ends. Served
/// with every dashboard page's script.
pub const SESSION_SCRIPT: &str = include_str!("session.js");

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route(TOUCH_PATH, post(touch))
        .route(STAY_PATH, post(stay))
        .route(WARNING_PATH, get(warning))
}

/// The visible page's request: same-origin, no body, the session touched
/// and written through. The marked 401 once the session has ended; 503 with
/// a retry while its table is away and nothing is held.
async fn touch(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    if !session::same_origin(&headers) {
        return session::not_from_here();
    }
    let Some(key) = cookie(&app, &headers, SESSION_COOKIE) else {
        return session::session_ended();
    };
    let now = app.clock.now_ns();
    match app.sessions.touch_through(&key, now) {
        Ok(Some(session)) => no_store(axum::Json(facts(&app, &session, now, None)).into_response()),
        Ok(None) => session::session_ended(),
        Err(unavailable) => session::unavailable(&unavailable),
    }
}

#[derive(serde::Deserialize)]
struct Pressed {
    form_token: String,
}

/// What a press of "Stay signed in" came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// Its 12 hours start again from now.
    Extended,
    /// The absolute end is not yet inside the warning window: nothing done.
    NotYet,
    /// Seven days since the last fresh sign-in: sign in again.
    PastCap,
    /// The directory no longer finds the person: the session has ended.
    PersonNotFound,
    /// The directory could not be asked: nothing changed.
    Unreachable,
    /// This deployment signs people in through a provider: sign in again.
    SignInAgain,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Outcome::Extended => "extended",
            Outcome::NotYet => "not_yet",
            Outcome::PastCap => "past_cap",
            Outcome::PersonNotFound => "person_not_found",
            Outcome::Unreachable => "unreachable",
            Outcome::SignInAgain => "sign_in_again",
        }
    }

    /// What the warning says after it, if anything.
    fn sentence(self) -> &'static str {
        match self {
            Outcome::Extended | Outcome::NotYet => "",
            Outcome::PastCap | Outcome::SignInAgain | Outcome::PersonNotFound => {
                "The directory did not confirm you. Sign in again to continue."
            }
            Outcome::Unreachable => {
                "The directory could not be checked just now. Your session ends at its time."
            }
        }
    }
}

/// Whether this deployment can extend a session without the person: its
/// own accounts or LDAP. Through a provider, not yet.
pub fn can_extend(app: &App) -> bool {
    app.oidc.is_none() && (app.directory.is_some() || app.accounts.is_some())
}

/// "Stay signed in". A press is the person's use, so it touches the
/// session whatever it comes to.
async fn stay(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Form(pressed): Form<Pressed>,
) -> Response {
    // Never from a plugin's origin, which is the same site but not the same
    // origin, nor from another site.
    if headers.get("sec-fetch-site").is_some() && !session::same_origin(&headers) {
        return session::not_from_here();
    }
    let a_script = headers
        .get("sec-fetch-mode")
        .is_some_and(|mode| mode != "navigate");
    let now = app.clock.now_ns();
    let Some(key) = cookie(&app, &headers, SESSION_COOKIE) else {
        return ended(a_script);
    };
    let session = match app.sessions.touch_through(&key, now) {
        Ok(Some(session)) => session,
        Ok(None) => return ended(a_script),
        Err(unavailable) => return session::unavailable(&unavailable),
    };
    if session.form_token != pressed.form_token {
        return bad_request("this form did not come from your session");
    }
    let outcome = extend(&app, &key, &session, now).await;
    if outcome == Outcome::PersonNotFound {
        return ended(a_script);
    }
    if a_script {
        let session = app
            .sessions
            .peek(&key, now)
            .ok()
            .flatten()
            .unwrap_or(session);
        return no_store(axum::Json(facts(&app, &session, now, Some(outcome))).into_response());
    }
    redirect(&format!("{WARNING_PATH}?said={}", outcome.as_str()))
}

/// Extend the session if it may be, and record what was asked.
async fn extend(app: &App, key: &str, session: &Session, now: i64) -> Outcome {
    if now < session.absolute_ends_at_ns() - ABSOLUTE_WARNING_NS {
        return Outcome::NotYet;
    }
    if !can_extend(app) {
        return Outcome::SignInAgain;
    }
    let branch = present::branch(app);
    let record = |outcome: Outcome| Record {
        session_hash: crate::terminal::hashed(key),
        subject: session.subject.clone(),
        started_at_ns: session.started_at_ns,
        last_seen_at_ns: session.last_seen_at_ns,
        at_ns: now,
        recorded_at_ns: now,
        kind: "extended".into(),
        reason: branch.into(),
        outcome: outcome.as_str().into(),
        by: session.subject.clone(),
    };
    // At the cap already: no press moves the end further.
    if session.absolute_ends_at_ns() >= session.started_at_ns + EXTENSION_CAP_NS {
        app.sessions.record(&record(Outcome::PastCap));
        return Outcome::PastCap;
    }
    let outcome = match present::of(app, &session.subject).await {
        Present::Found(groups) => match app.sessions.extend(key, groups, now) {
            Ok(true) => Outcome::Extended,
            Ok(false) => Outcome::PersonNotFound,
            Err(unavailable) => {
                tracing::warn!(%unavailable, "a session could not be extended");
                Outcome::Unreachable
            }
        },
        Present::Gone(why) => {
            tracing::info!(subject = %session.subject, why, "a session ended: its person is gone");
            app.sessions.record(&record(Outcome::PersonNotFound));
            app.sessions
                .end(key, Ending::new(Ended::PersonNotFound, "", now));
            return Outcome::PersonNotFound;
        }
        Present::Unreachable(failed) => {
            tracing::warn!(%failed, "a session's directory could not be asked");
            Outcome::Unreachable
        }
        Present::NotAsked => return Outcome::SignInAgain,
    };
    app.sessions.record(&record(outcome));
    outcome
}

/// What the page's script is told: when to send the next, the session's
/// two ends, the server's time, whether "Stay signed in" can extend it here,
/// the name the warning offers to sign in again as, and what a press came
/// to.
fn facts(app: &App, session: &Session, now: i64, outcome: Option<Outcome>) -> serde_json::Value {
    serde_json::json!({
        "again_in_ms": session::TOUCH_AGAIN_NS / 1_000_000,
        "idle_ends_at_ms": session.idle_ends_at_ns() / 1_000_000,
        "absolute_ends_at_ms": session.absolute_ends_at_ns() / 1_000_000,
        "now_ms": now / 1_000_000,
        "extends": can_extend(app),
        "name": session.display_name,
        "outcome": outcome.map(Outcome::as_str),
    })
}

fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response
}

/// No live session: the marked 401 to a script, sign-in to a page.
fn ended(a_script: bool) -> Response {
    if a_script {
        session::session_ended()
    } else {
        redirect("/sign-in")
    }
}

#[derive(serde::Deserialize)]
struct Said {
    #[serde(default)]
    said: String,
}

/// The warning as a page of its own: the desktop shows it in one small
/// window per deployment, so a full-page plugin window is warned too. The
/// times are drawn by [`SESSION_SCRIPT`], which knows this page by
/// `data-session-warning` and tells the origin's other pages it is open.
async fn warning(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(said): Query<Said>,
) -> Response {
    let now = app.clock.now_ns();
    let Some(key) = cookie(&app, &headers, SESSION_COOKIE) else {
        return redirect("/sign-in");
    };
    // Reading the page is not the person's use.
    let session = match app.sessions.peek(&key, now) {
        Ok(Some(session)) => session,
        Ok(None) => return redirect("/sign-in"),
        Err(unavailable) => return session::unavailable(&unavailable),
    };
    let form_token = session.form_token.clone();
    let sentence = [
        Outcome::PastCap,
        Outcome::SignInAgain,
        Outcome::PersonNotFound,
        Outcome::Unreachable,
    ]
    .into_iter()
    .find(|outcome| outcome.as_str() == said.said)
    .map(Outcome::sentence)
    .unwrap_or_default();
    let told = if sentence.is_empty() {
        String::new()
    } else {
        format!("<p class=\"refused\">{}</p>", escape(sentence))
    };
    let minutes = ((session.absolute_ends_at_ns().min(session.idle_ends_at_ns()) - now).max(0)
        / (60 * 1_000_000_000))
        .max(1);
    let body = format!(
        "<section class=\"session-warning-page\" data-session-warning>\
         <h1>Your session ends in <span data-session-minutes>{minutes}</span> minutes.</h1>{told}\
         <form method=\"post\" action=\"{STAY_PATH}\">\
         <input type=\"hidden\" name=\"form_token\" value=\"{token}\">\
         <button type=\"submit\" class=\"primary\">Stay signed in</button></form>\
         <p class=\"hint\"><a href=\"/sign-in\">Sign in again</a></p></section>",
        token = escape(&form_token),
    );
    let mut response = Html(page("Your session", &body)).into_response();
    *response.status_mut() = StatusCode::OK;
    no_store(response)
}
