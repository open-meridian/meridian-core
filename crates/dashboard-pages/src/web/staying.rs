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
//!   is recorded, refusals included, an extension in the same write as its
//!   record; one outside it changes nothing and writes nothing, and neither
//!   does one whose sessions' table is away (a 503) or whose session has
//!   ended meanwhile. At the 7-day cap the warning offers only signing in
//!   again.
//! - Through a provider (OpenID Connect) the press is a navigation in a small
//!   top-level window the page opens, never a hidden frame: [`STAY_PATH`]
//!   sends it to the provider with `prompt=none` ([`Oidc::begin_extension`]),
//!   and the answer comes back to `/callback`, which hands it to
//!   [`returned`]. It extends only when the issuer and subject are the
//!   session's and the provider's `auth_time` is no earlier than the moment
//!   the session's own fresh sign-in began, less the skew. Its groups
//!   replace the session's. Any refusal or failure leaves the session as it was, and the
//!   warning offers signing in again. An extension is not a sign-in: no
//!   sign-in record, no delegation's groups refreshed. The window's page
//!   tells the origin's pages what came of it, and closes.
//! - [`WARNING_PATH`]: the warning as a page of its own, for the desktop's one
//!   small window per deployment. Every dashboard page draws the same
//!   warning in place unless this page is open on the origin
//!   ([`SESSION_SCRIPT`]).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Form, Query, State};
use axum::http::header::SET_COOKIE;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;

use super::{bad_request, cookie, redirect, set_cookie, App, SESSION_COOKIE, SIGN_IN_COOKIE};
use crate::delegation::DAY_NS;
use crate::html::{escape, page};
use crate::present::{self, Present};
use crate::session::{self, Ended, Ending, Record, Session, SessionBounds, TOUCH_PATH};
use meridian_dashboard_sign_in::oidc::{self, Answered, Extending, Oidc};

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
    /// The session has reached its 7 days from the fresh sign-in: sign in
    /// again.
    PastCap,
    /// The directory no longer finds the person: the session has ended.
    PersonNotFound,
    /// The directory could not be asked: nothing changed.
    Unreachable,
    /// This deployment signs nobody in without them: sign in again.
    SignInAgain,
    /// The provider did not confirm the person: it would have asked them
    /// (`login_required`, `interaction_required`, `consent_required`), it
    /// said another error, or its answer did not verify. Nothing changed.
    NotConfirmed,
    /// The provider answered for somebody other than the session's person.
    /// Nothing changed, the groups included.
    AnotherPerson,
    /// The provider's authentication predates the moment the session's own
    /// fresh sign-in began, beyond the skew. Nothing changed.
    BeforeSignIn,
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
            Outcome::NotConfirmed => "not_confirmed",
            Outcome::AnotherPerson => "another_person",
            Outcome::BeforeSignIn => "before_sign_in",
        }
    }

    /// What the warning says after it, if anything, under `bounds`.
    fn sentence(self, bounds: &SessionBounds) -> String {
        match self {
            Outcome::Extended | Outcome::NotYet | Outcome::SignInAgain => String::new(),
            Outcome::PastCap => cap_sentence(bounds),
            Outcome::PersonNotFound
            | Outcome::NotConfirmed
            | Outcome::AnotherPerson
            | Outcome::BeforeSignIn => NOT_CONFIRMED_SENTENCE.into(),
            Outcome::Unreachable => {
                "The directory could not be checked just now. Your session ends at its time.".into()
            }
        }
    }
}

/// What the warning says when the directory did not confirm the person.
const NOT_CONFIRMED_SENTENCE: &str =
    "The directory did not confirm you. Sign in again to continue.";

/// What the warning says at the cap, by the bounds in force: how long after
/// the sign-in a session can be extended, or, where the cap is the absolute
/// end and no press extends a session (sessions until sign-out), only to
/// sign in again.
fn cap_sentence(bounds: &SessionBounds) -> String {
    const SIGN_IN_AGAIN: &str = "Sign in again to continue.";
    if bounds.cap_ns <= bounds.absolute_ns {
        return SIGN_IN_AGAIN.into();
    }
    let days = bounds.cap_ns / DAY_NS;
    format!("A session can be extended for up to {days} days after you sign in. {SIGN_IN_AGAIN}")
}

/// Whether this deployment can extend a session without a password: its
/// own accounts or LDAP, asked by the dashboard; or a provider, asked in a
/// window of its own.
pub fn can_extend(app: &App) -> bool {
    app.directory.is_some() || app.accounts.is_some() || app.oidc.is_some()
}

/// The provider this deployment signs people in through, if that is its way
/// in: then "Stay signed in" asks it, in a window of its own.
fn through_provider(app: &App) -> Option<&Arc<Oidc>> {
    if app.directory.is_some() || app.accounts.is_some() {
        return None;
    }
    app.oidc.as_ref()
}

/// The name of the window "Stay signed in" opens to ask a provider.
pub const STAY_WINDOW: &str = "meridian-stay-signed-in";

/// Whether its absolute end is the cap, which no press moves.
fn at_cap(app: &App, session: &Session) -> bool {
    app.sessions.bounds().at_cap(session)
}

/// Whether its absolute end's warning window has yet to open at `now`.
fn before_the_warning(app: &App, session: &Session, now: i64) -> bool {
    let bounds = app.sessions.bounds();
    now < bounds.absolute_end(session) - bounds.absolute_warning_ns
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
    if let Some(oidc) = through_provider(&app) {
        // The provider is asked by a navigation the person's press opened,
        // which a script cannot make.
        if a_script {
            return bad_request("this deployment's directory is asked in a window of its own");
        }
        return ask_provider(&app, &headers, oidc, &key, &session, now);
    }
    let outcome = match extend(&app, &key, &session, now).await {
        Ok(Some(outcome)) => outcome,
        // Ended meanwhile, or the person is gone: nothing is left to stay in.
        Ok(None) | Err(None) => return ended(a_script),
        Err(Some(unavailable)) => return session::unavailable(&unavailable),
    };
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

/// Extend the session if it may be, and record what was asked: what it came
/// to; `None` when the session had ended meanwhile, which writes nothing;
/// `Err(None)` when the directory no longer finds the person, which ends it;
/// `Err(Some(_))` when the sessions' table could not be written, which
/// changes nothing.
async fn extend(
    app: &App,
    key: &str,
    session: &Session,
    now: i64,
) -> Result<Option<Outcome>, Option<crate::terminal::Unavailable>> {
    if before_the_warning(app, session, now) {
        return Ok(Some(Outcome::NotYet));
    }
    if !can_extend(app) {
        return Ok(Some(Outcome::SignInAgain));
    }
    let record = |outcome: Outcome| record_of(app, key, session, now, outcome);
    // At the cap already: no press moves the end further.
    if at_cap(app, session) {
        app.sessions.record(&record(Outcome::PastCap));
        return Ok(Some(Outcome::PastCap));
    }
    match present::of(app, &session.subject).await {
        // The extension and its record are one write.
        Present::Found(groups) => {
            match app
                .sessions
                .extend(key, groups, now, &record(Outcome::Extended))
            {
                Ok(true) => Ok(Some(Outcome::Extended)),
                Ok(false) => Ok(None),
                Err(unavailable) => {
                    tracing::warn!(%unavailable, "a session could not be extended");
                    Err(Some(unavailable))
                }
            }
        }
        Present::Gone(why) => {
            tracing::info!(subject = %session.subject, why, "a session ended: its person is gone");
            app.sessions.record(&record(Outcome::PersonNotFound));
            // Ended only once the table has removed it: otherwise said as
            // unavailable, not as ended (S25).
            match app
                .sessions
                .end(key, Ending::new(Ended::PersonNotFound, "", now))
            {
                Ok(()) => Err(None),
                Err(unavailable) => Err(Some(unavailable)),
            }
        }
        Present::Unreachable(failed) => {
            tracing::warn!(%failed, "a session's directory could not be asked");
            app.sessions.record(&record(Outcome::Unreachable));
            Ok(Some(Outcome::Unreachable))
        }
        Present::NotAsked => Ok(Some(Outcome::SignInAgain)),
    }
}

/// An extension's own record (decisions/031): who, when, which branch and
/// what it came to.
fn record_of(app: &App, key: &str, session: &Session, now: i64, outcome: Outcome) -> Record {
    Record {
        session_hash: crate::terminal::hashed(key),
        subject: session.subject.clone(),
        started_at_ns: session.started_at_ns,
        last_seen_at_ns: session.last_seen_at_ns,
        at_ns: now,
        recorded_at_ns: now,
        kind: "extended".into(),
        reason: present::branch(app).into(),
        outcome: outcome.as_str().into(),
        by: session.subject.clone(),
    }
}

/// "Stay signed in" through a provider: outside the warning window, or at
/// the cap, said in the window at once; otherwise the window is sent to the
/// provider with `prompt=none`, the hint as `login_hint`, `max_age` the
/// cap, its state bound to this browser as a sign-in's is.
fn ask_provider(
    app: &App,
    headers: &HeaderMap,
    oidc: &Oidc,
    key: &str,
    session: &Session,
    now: i64,
) -> Response {
    if before_the_warning(app, session, now) {
        return told(app, session, now, Outcome::NotYet);
    }
    if at_cap(app, session) {
        app.sessions
            .record(&record_of(app, key, session, now, Outcome::PastCap));
        return told(app, session, now, Outcome::PastCap);
    }
    let hint = crate::hint::of(app, headers);
    let (url, state) = oidc.begin_extension(
        now,
        hint.as_deref(),
        &crate::terminal::hashed(key),
        Duration::from_secs(app.sessions.bounds().cookie_max_age_s() as u64),
    );
    let mut response = redirect(&url);
    response.headers_mut().insert(
        SET_COOKIE,
        set_cookie(app, SIGN_IN_COOKIE, &state, "/callback", 600),
    );
    no_store(response)
}

/// The provider's answer to "Stay signed in", at `/callback` under a state
/// of the extension's own kind: judged against the session it was begun
/// for, and said in the window's page, which tells the origin's pages and
/// closes. A browser that no longer carries that session goes to sign-in.
pub(crate) async fn returned(
    app: &Arc<App>,
    headers: &HeaderMap,
    oidc: &Oidc,
    extending: Extending,
    query: &HashMap<String, String>,
    now: i64,
) -> Response {
    let mut response = answered(app, headers, oidc, extending, query, now).await;
    // The state has done its work, as a sign-in's does.
    response.headers_mut().append(
        SET_COOKIE,
        set_cookie(app, SIGN_IN_COOKIE, "", "/callback", 0),
    );
    response
}

async fn answered(
    app: &Arc<App>,
    headers: &HeaderMap,
    oidc: &Oidc,
    extending: Extending,
    query: &HashMap<String, String>,
    now: i64,
) -> Response {
    let Some(key) = cookie(app, headers, SESSION_COOKIE)
        .filter(|key| crate::terminal::hashed(key) == extending.session)
    else {
        return redirect("/sign-in");
    };
    // Coming back is the person's press, as the press was.
    let session = match app.sessions.touch_through(&key, now) {
        Ok(Some(session)) => session,
        Ok(None) => return redirect("/sign-in"),
        Err(unavailable) => return session::unavailable(&unavailable),
    };
    let outcome = match judged(app, oidc, &key, &session, extending, query, now).await {
        Ok(outcome) => outcome,
        Err(None) => return redirect("/sign-in"),
        Err(Some(unavailable)) => return session::unavailable(&unavailable),
    };
    let session = app
        .sessions
        .peek(&key, now)
        .ok()
        .flatten()
        .unwrap_or(session);
    told(app, &session, now, outcome)
}

/// What the provider's answer comes to, recorded as an extension asked for
/// is; `Err(None)` where the session ended meanwhile, `Err(Some(_))` where
/// its table could not be written. A refusal of any kind changes nothing.
async fn judged(
    app: &App,
    oidc: &Oidc,
    key: &str,
    session: &Session,
    extending: Extending,
    query: &HashMap<String, String>,
    now: i64,
) -> Result<Outcome, Option<crate::terminal::Unavailable>> {
    if before_the_warning(app, session, now) {
        return Ok(Outcome::NotYet);
    }
    let refused = |outcome: Outcome, why: &str| {
        tracing::info!(subject = %session.subject, outcome = outcome.as_str(), why,
            "a session was not extended");
        app.sessions
            .record(&record_of(app, key, session, now, outcome));
        Ok(outcome)
    };
    if at_cap(app, session) {
        return refused(Outcome::PastCap, "at the cap");
    }
    if let Some(error) = query.get("error") {
        let error: String = error.chars().take(64).collect();
        return refused(Outcome::NotConfirmed, &format!("the provider said {error}"));
    }
    let Some(code) = query.get("code") else {
        return refused(
            Outcome::NotConfirmed,
            "the provider's reply carried no code",
        );
    };
    let answer = match oidc.finish_extension(extending, code).await {
        Ok(answer) => answer,
        Err(failed) => return refused(Outcome::NotConfirmed, &failed),
    };
    if let Err(outcome) = accepted(session, &answer) {
        return refused(outcome, "the provider's answer was not this session's");
    }
    // The extension and its record are one write; the groups replace the
    // session's.
    match app.sessions.extend(
        key,
        answer.identity.groups,
        now,
        &record_of(app, key, session, now, Outcome::Extended),
    ) {
        Ok(true) => Ok(Outcome::Extended),
        Ok(false) => Err(None),
        Err(unavailable) => {
            tracing::warn!(%unavailable, "a session could not be extended");
            Err(Some(unavailable))
        }
    }
}

/// Whether a provider's verified answer may extend `session`: the same
/// issuer and subject, and an authentication no earlier than the moment the
/// session's own fresh sign-in began, less the skew (decisions/015, amended
/// 2026-12-09): any answer that passed the sign-in passes this.
fn accepted(session: &Session, answer: &Answered) -> Result<(), Outcome> {
    if answer.identity.subject != session.subject {
        return Err(Outcome::AnotherPerson);
    }
    let Some(authenticated_at_ns) = answer.authenticated_at_ns else {
        return Err(Outcome::NotConfirmed);
    };
    oidc::fresh(authenticated_at_ns, session.sign_in_began_ns()).map_err(|_| Outcome::BeforeSignIn)
}

/// The window's page: what the press came to, for the window that asked the
/// provider. Its script tells the origin's pages and closes the window; a
/// window it cannot close shows it, and the way to sign in again.
fn told(app: &App, session: &Session, now: i64, outcome: Outcome) -> Response {
    let heading = match outcome {
        Outcome::Extended => "Your session is extended.".to_string(),
        _ => format!(
            "Your session ends in {} minutes.",
            minutes_left(app, session, now)
        ),
    };
    let sentence = outcome.sentence(&app.sessions.bounds());
    let told = if sentence.is_empty() {
        String::new()
    } else {
        format!(
            "<p class=\"refused\">{}</p>\
             <p><a class=\"button primary\" href=\"/sign-in\">Sign in again as {}</a></p>",
            escape(&sentence),
            escape(&session.display_name),
        )
    };
    let body = format!(
        "<section class=\"session-warning-page\" data-session-stayed=\"{said}\">\
         <h1>{heading}</h1>{told}</section>",
        said = outcome.as_str(),
        heading = escape(&heading),
    );
    no_store(Html(page("Your session", &body)).into_response())
}

/// Minutes to the nearer end, at least one.
fn minutes_left(app: &App, session: &Session, now: i64) -> i64 {
    let bounds = app.sessions.bounds();
    ((bounds.absolute_end(session).min(bounds.idle_end(session)) - now).max(0)
        / (60 * 1_000_000_000))
        .max(1)
}

/// What the page's script is told: when to send the next, the session's
/// two ends, the server's time, whether "Stay signed in" can extend it here,
/// the name the warning offers to sign in again as, and what a press came
/// to.
fn facts(app: &App, session: &Session, now: i64, outcome: Option<Outcome>) -> serde_json::Value {
    let bounds = app.sessions.bounds();
    serde_json::json!({
        "again_in_ms": session::TOUCH_AGAIN_NS / 1_000_000,
        "idle_ends_at_ms": bounds.idle_end(session) / 1_000_000,
        "absolute_ends_at_ms": bounds.absolute_end(session) / 1_000_000,
        "now_ms": now / 1_000_000,
        "extends": can_extend(app) && !at_cap(app, session),
        "extends_in_window": through_provider(app).is_some(),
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
    // Where the absolute end is the nearer and no press can move it, through
    // a provider or at the cap, only signing in again is offered.
    let bounds = app.sessions.bounds();
    let absolute_nearer = bounds.absolute_end(&session) <= bounds.idle_end(&session);
    let capped = at_cap(&app, &session);
    // A provider that has just not confirmed the person would not confirm
    // them on a second press either.
    let refused = [
        Outcome::NotConfirmed,
        Outcome::AnotherPerson,
        Outcome::BeforeSignIn,
    ]
    .iter()
    .any(|outcome| outcome.as_str() == said.said);
    let only_again = absolute_nearer && (capped || refused || !can_extend(&app));
    let sentence = [
        Outcome::PastCap,
        Outcome::SignInAgain,
        Outcome::PersonNotFound,
        Outcome::Unreachable,
        Outcome::NotConfirmed,
        Outcome::AnotherPerson,
        Outcome::BeforeSignIn,
    ]
    .into_iter()
    .find(|outcome| outcome.as_str() == said.said)
    .map(|outcome| outcome.sentence(&bounds))
    .filter(|sentence| !sentence.is_empty())
    .unwrap_or_else(|| {
        if only_again && capped {
            cap_sentence(&bounds)
        } else {
            String::new()
        }
    });
    let told = if sentence.is_empty() {
        String::new()
    } else {
        format!("<p class=\"refused\">{}</p>", escape(&sentence))
    };
    let minutes = minutes_left(&app, &session, now);
    // The form token is kept on the page either way: the page's script
    // finds the session by it.
    let offer = if only_again {
        format!(
            "<input type=\"hidden\" name=\"form_token\" value=\"{token}\">\
             <p><a class=\"button primary\" href=\"/sign-in\">Sign in again as {name}</a></p>",
            token = escape(&form_token),
            name = escape(&session.display_name),
        )
    } else {
        // Through a provider, the press opens a window of its own to ask it.
        let window = if through_provider(&app).is_some() {
            format!(" target=\"{STAY_WINDOW}\" data-session-window")
        } else {
            String::new()
        };
        format!(
            "<form method=\"post\" action=\"{STAY_PATH}\"{window}>\
             <input type=\"hidden\" name=\"form_token\" value=\"{token}\">\
             <button type=\"submit\" class=\"primary\">Stay signed in</button></form>\
             <p class=\"hint\"><a href=\"/sign-in\">Sign in again</a></p>",
            token = escape(&form_token),
        )
    };
    let body = format!(
        "<section class=\"session-warning-page\" data-session-warning>\
         <h1>Your session ends in <span data-session-minutes>{minutes}</span> minutes.</h1>{told}\
         {offer}</section>"
    );
    let mut response = Html(page("Your session", &body)).into_response();
    *response.status_mut() = StatusCode::OK;
    no_store(response)
}
