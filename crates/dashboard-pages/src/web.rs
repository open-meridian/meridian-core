//! The dashboard's HTTP surface.
//!
//! Every page that shows anything about the deployment first asks
//! [`RecordsCache::current`], and refuses with its sentence when the records
//! are stale: a dashboard past the ceiling serves nothing but that refusal
//! and its own health. That includes signing in.
//!
//! Cookies are HttpOnly and SameSite=Lax, and Secure whenever the dashboard's
//! own address is HTTPS. Lax rather than Strict because the directory sends
//! the person back with a top-level redirect, which Strict would strip the
//! sign-in cookie from. Every form posts a token bound to its session, so Lax
//! costs nothing a form could be tricked into. The sign-in form has no
//! session yet: it, the sign-out and "Sign in as someone else" are refused
//! unless they come from this dashboard's own page ([`from_own_page`]), so
//! neither another site nor a plugin's host, the same site, can sign a
//! browser in as somebody else or out of its session.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Form, Query, State};
use axum::http::header::SET_COOKIE;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use meridian_domain::v1::SignInRecord;
use prost::Message;

use crate::accounts;
use crate::admin::App;
use crate::html::{escape, page, page_with, Chrome, Viewer};
use crate::records::refresh;
use crate::session::{Ended, Ending};

pub mod bar;
pub mod delegations;
pub mod oauth;
pub mod reset;
pub mod staying;
pub use crate::admin::terminal::{caller_of, Caller, Through};
pub(crate) use crate::admin::{monogram, redirect};
use crate::admin::{query_value, returnable, RETURN_TO};
pub use crate::admin::{refused, session_of, SESSION_COOKIE};

pub use crate::session::cookie_name;
pub(crate) use crate::session::{cookie, set_cookie};

pub const SIGN_IN_COOKIE: &str = "meridian_signin";
pub const PERSON_SIGNED_IN: &str = "platform.config.event.person-signed-in";

/// "Sign in as someone else" ([`someone_else`]): a post, since it ends the
/// session it carries.
pub const SOMEONE_ELSE_PATH: &str = "/sign-in/someone-else";

/// Where a live session reads its own facts ([`session_facts`]).
pub use crate::session::SESSION_PATH;

/// The pages' routes, for the router to compose with the MCP surface's.
pub fn routes(app: &App) -> Router<Arc<App>> {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/", get(home))
        .route("/sign-in", get(sign_in).post(sign_in_with_password))
        .route("/callback", get(callback))
        .route(SOMEONE_ELSE_PATH, post(someone_else))
        .route("/sign-out", post(sign_out))
        .route(SESSION_PATH, get(session_facts))
        .route("/mode", get(mode))
        .route("/.meridian/ui/{*file}", get(kit))
        .route(crate::html::ACTS_PATH, get(acts))
        .route("/favicon.ico", get(icon))
        .route("/favicon.svg", get(icon))
        .route("/favicon-32.png", get(icon))
        .route("/apple-touch-icon.png", get(icon))
        .merge(oauth::routes())
        .merge(crate::tickets::pages::routes().with_state(Arc::clone(&app.admin)))
        .merge(crate::prepared::pages::routes().with_state(Arc::clone(&app.admin)))
        .merge(crate::service_accounts::pages::routes().with_state(Arc::clone(&app.admin)))
        // Contract v28 (W10.1, W10.13): the professional test, a status
        // changed, the counts exported.
        .merge(crate::data_use::pages::routes().with_state(Arc::clone(&app.admin)))
        .merge(bar::routes())
        .merge(delegations::routes())
        .merge(reset::routes())
        .merge(staying::routes())
        .merge(crate::catalogue::routes().with_state(Arc::clone(&app.admin)))
        .merge(crate::admin::routes().with_state(Arc::clone(&app.admin)))
        .merge(crate::documentation::routes().with_state(Arc::clone(&app.admin)))
        .merge(crate::registry::routes().with_state(Arc::clone(&app.admin)))
        .merge(crate::first_run::routes().with_state(Arc::clone(&app.sign_in)))
        .route(
            "/plugins/{instance}",
            get(crate::plugins::frame).with_state(Arc::clone(&app.admin)),
        )
        // Its archive, a deployment admin's to allow and withdraw from its
        // Manage page (W8.7, contract v16).
        .route(
            "/plugins/{instance}/archive",
            axum::routing::post(crate::archive::allow).with_state(Arc::clone(&app.admin)),
        )
        .route(
            "/plugins/{instance}/archive/withdraw",
            axum::routing::post(crate::archive::withdraw).with_state(Arc::clone(&app.admin)),
        )
        .route(
            "/plugins/{instance}/enter",
            get(crate::plugins::open).with_state(Arc::clone(&app.admin)),
        )
}

/// The Open Meridian icon, on the dashboard's own host ([`crate::brand`]).
/// The chrome's popovers and destructive-act dialogs (351's audit), one
/// script every page names, the same for everyone.
async fn acts() -> Response {
    (
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/javascript; charset=utf-8",
            ),
            (axum::http::header::CACHE_CONTROL, "public, max-age=300"),
        ],
        [crate::html::ACTS_SCRIPT, staying::SESSION_SCRIPT].concat(),
    )
        .into_response()
}

async fn icon(request: axum::extract::Request) -> Response {
    crate::brand::serve(request.method(), request.uri().path())
}

/// The kit, on the dashboard's own host, for the dashboard's own pages.
async fn kit(State(app): State<Arc<App>>, request: axum::extract::Request) -> Response {
    match &app.kit {
        Some(kit) => kit.serve(request.method(), request.uri().path()).await,
        None => (StatusCode::NOT_FOUND, "this dashboard carries no kit\n").into_response(),
    }
}

/// The person's mode, where no script set it: remembered for this browser
/// and back to the page they chose it on. Every value but the three is
/// ignored.
async fn mode(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(asked): Query<HashMap<String, String>>,
) -> Response {
    let chosen = asked.get("set").map(String::as_str).unwrap_or_default();
    let back = headers
        .get(axum::http::header::REFERER)
        .and_then(|value| value.to_str().ok())
        .and_then(|referer| reqwest::Url::parse(referer).ok())
        .map(|url| match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_string(),
        })
        .filter(|path| path.starts_with('/') && !path.starts_with("//"))
        .unwrap_or_else(|| "/".into());
    let mut response = redirect(&back);
    let (value, age) = match chosen {
        "light" | "dark" => (chosen, 31_536_000),
        "system" => ("", 0),
        _ => return response,
    };
    let (name, secure) = (
        cookie_name(app.secure_cookies, crate::html::MODE_COOKIE),
        if app.secure_cookies { "; Secure" } else { "" },
    );
    if let Ok(cookie) = HeaderValue::from_str(&format!(
        "{name}={value}; Path=/; Max-Age={age}; SameSite=Lax{secure}"
    )) {
        response.headers_mut().insert(SET_COOKIE, cookie);
    }
    response
}

/// Alive, and whether the records are fresh enough to serve. A load balancer
/// takes a stale dashboard out rather than sending people to a refusal.
/// Where the store's announcements of access changes are not heard, it
/// still serves -- the 30-second read holds the records fresh -- and says
/// why, where whoever watches deployments looks.
async fn healthz(State(app): State<Arc<App>>) -> Response {
    let unheard = app
        .records
        .unheard()
        .map(|why| format!("{why}\n"))
        .unwrap_or_default();
    match app.records.current(app.clock.now_ns()) {
        // Said in health too, where whoever watches deployments looks.
        Ok(_) if crate::html::is_development() => (
            StatusCode::OK,
            format!("serving, for development\n{unheard}"),
        )
            .into_response(),
        Ok(_) => (StatusCode::OK, format!("serving\n{unheard}")).into_response(),
        Err(stale) => (StatusCode::SERVICE_UNAVAILABLE, format!("{stale}\n")).into_response(),
    }
}

async fn home(State(app): State<Arc<App>>, headers: HeaderMap, uri: axum::http::Uri) -> Response {
    // Before first run there is nobody to sign in and nothing to sign in
    // with: what there is to do is the wizard.
    if app.first_run {
        return Html(page(
            "Not set up yet",
            "<h1>Open Meridian</h1><p>This deployment is not set up yet.</p>\
             <p><a href=\"/first-run\">Set it up</a> with the first-run code from the \
             platform.</p>",
        ))
        .into_response();
    }
    let records = match app.records.current(app.clock.now_ns()) {
        Ok(records) => records,
        Err(stale) => return refused(&stale.to_string()),
    };
    let Some(session) = session_of(&app, &headers) else {
        return Html(page(
            "Sign in",
            &format!(
                "<h1>Open Meridian</h1><p><a href=\"{}\">Sign in</a> to this deployment.</p>",
                escape(&crate::admin::sign_in_address(&uri.to_string()))
            ),
        ))
        .into_response();
    };

    let access =
        meridian_access::person_access(&records, &session.subject, &session.directory_groups);
    // The page's head: the heading, Manage plugins for an admin on a wide
    // screen (the header's gear does it on a phone), and the view switch.
    let manage = if access.deployment_admin {
        "<a class=\"muted wide-only\" href=\"/admin#plugins\">Manage plugins</a>"
    } else {
        ""
    };
    let mut body = format!(
        "<div class=\"page-head\"><div><h1>Your plugins</h1></div><div class=\"actions\">{manage}\
         <div class=\"segmented\" role=\"group\" aria-label=\"View\">\
         <button type=\"button\" data-view=\"tiles\" aria-pressed=\"true\">{TILES_ICON}<span>Tiles</span></button>\
         <button type=\"button\" data-view=\"list\" aria-pressed=\"false\">{LIST_ICON}<span>List</span></button>\
         </div></div></div>",
    );
    if !access.deployment_admin
        && !records
            .permissions
            .iter()
            .any(|p| p.access_group_id == meridian_access::DEPLOYMENT_ADMIN)
    {
        body.push_str(
            "<p class=\"notice warn\">Nobody administers this deployment yet. \
             <a href=\"/claim\">Claim it</a> with a code from open-meridian.com.</p>",
        );
    }
    body.push_str(&delegations::notices(&app, &session.subject).await);
    // The service accounts the person answers for (W6.34, contract v21):
    // the way to what each does, and to stopping one.
    let owned = app
        .service_accounts
        .accounts()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|account| {
            account.owner_subject == session.subject
                && account.state != crate::service_accounts::store::State::Removed
        })
        .count();
    if owned > 0 {
        body.push_str(&format!(
            "<p class=\"notice\" data-owned-service-accounts=\"{owned}\">You answer for {owned} \
             service account{s}. <a href=\"/service-accounts\">See what {they} did</a>, and stop \
             one at once.</p>",
            s = if owned == 1 { "" } else { "s" },
            they = if owned == 1 { "it" } else { "they" },
        ));
    }
    // W3.11 and contract v24 (W3.11, W11.37): the records the book cannot
    // use yet and the provisional ones, for the deployment admin alone, said
    // as where each stands; a person is asked only for what the platform
    // cannot resolve (ruling 831). Then the live orders on local records --
    // a count, naming no account.
    if access.deployment_admin {
        let waiting = crate::admin::instruments::waiting_for_home(&app.bus).await;
        let provisional = crate::admin::instruments::provisional(&app.bus).await.ok();
        body.push_str(&crate::admin::instruments::home_status(
            waiting.as_ref(),
            provisional.as_ref(),
        ));
        // Contract v26 (W11.38): the agents' guard, on, with no switch.
        let guard = crate::admin::trading::read_agent_orders_demo_only(&app.bus)
            .await
            .ok();
        body.push_str(&crate::admin::trading::agent_orders_demo_only_line(
            guard.as_ref(),
        ));
        if let Ok(local) = crate::admin::trading::read_local_record_orders(&app.bus).await {
            let n = local.open_order_count;
            if n > 0 {
                body.push_str(&format!(
                    "<p class=\"notice\" id=\"local-record-orders\" data-open-order-count=\"{n}\">\
                     {n} live order{s} on local records, not priced. \
                     <a href=\"/admin/trading-instructions#local-records\">Orders on local records</a></p>",
                    s = if n == 1 { "" } else { "s" },
                ));
            }
        }
    }
    let items = openable(&app, &records, &session.subject, &access).await;
    if items.is_empty() {
        let line = if access.deployment_admin {
            "A plugin appears here once it is set up. See where each one stands in \
             <a href=\"/admin#plugins\">Settings › Plugins</a>."
        } else {
            "A plugin appears here once a deployment admin sets it up and gives you access."
        };
        body.push_str(&format!(
            "<section class=\"panel\"><div class=\"empty-state\">\
             <span class=\"empty-icon\" aria-hidden=\"true\">{TILES_ICON}</span>\
             <strong>Nothing to open yet</strong><p>{line}</p></div></section>"
        ));
    } else {
        let tiles: String = items.iter().map(|item| open_item(item, &items)).collect();
        body.push_str(&format!(
            "<om-pager label=\"\"><ul class=\"open-grid\" id=\"home-plugins\" aria-label=\"Your plugins\">\
             {tiles}</ul></om-pager>"
        ));
    }
    body.push_str(&format!("<script>{HOME_SCRIPT}</script>"));
    let viewer = Viewer {
        display_name: &session.display_name,
        form_token: &session.form_token,
        admin: access.deployment_admin,
    };
    Html(page_with(
        "Home",
        &format!("<div class=\"home\">{body}</div>"),
        &Chrome {
            viewer: Some(viewer),
            main: "page wide",
            ..Default::default()
        },
    ))
    .into_response()
}

/// One thing to open on the home page and on the bar page.
pub(crate) struct Item {
    pub instance: String,
    /// The level it opens at: the first of write, read and admin held.
    pub level: meridian_access::AccessLevel,
    href: String,
    /// The plugin's short name ("alpaca"), its whole ("open-meridian/alpaca")
    /// and its publisher; an instance not from the catalogue is its id.
    pub name: String,
    pub full: String,
    publisher: String,
}

/// W6.9: what a person may open, as the home page lists it and the bar
/// page does. The instances they hold any level on, `admin` included;
/// through All plugins (admin), every one running -- launched from the
/// catalogue, or reporting. Of those, the ones set up and not stopped (the
/// 2026-11-23 consensus), their status judged as Settings › Plugins and
/// list_plugins judge it; each at the first of write, read and admin held,
/// sorted by name.
pub(crate) async fn openable(
    app: &App,
    records: &meridian_domain::v1::AccessRecords,
    subject: &str,
    access: &meridian_access::Access,
) -> Vec<Item> {
    let every_launch = crate::catalogue::every_launch(app).await;
    // An instance's latest launch, live or ended: for its name.
    let name_of = |instance: &str| {
        every_launch
            .iter()
            .filter(|launch| launch.instance_id == instance)
            .max_by_key(|launch| launch.launched_at_ns)
            .map(|launch| launch.name.clone())
            .filter(|name| !name.is_empty())
    };
    let mut listed: std::collections::BTreeSet<String> = access
        .plugins
        .iter()
        .filter(|(_, held)| held.holds_any())
        .map(|(instance, _)| instance.clone())
        .collect();
    if access.all_plugins_admin {
        listed.extend(
            every_launch
                .iter()
                .filter(|launch| {
                    launch.state == meridian_domain::v1::PluginLaunchState::Launched as i32
                })
                .map(|launch| launch.instance_id.clone()),
        );
        listed.extend(app.health.view().into_keys());
    }
    let listed: Vec<String> = listed.into_iter().collect();
    let statuses =
        crate::plugin_status::every(app, records, subject, access.deployment_admin, &listed).await;
    let mut items: Vec<Item> = listed
        .iter()
        .filter(|instance| statuses.get(*instance).is_some_and(|s| s.on_home()))
        .filter(|instance| app.plugins.is_some() && crate::plugins::is_instance(instance))
        .filter_map(|instance| {
            let level = open_level(&access.plugin(instance).union().levels())?;
            let full = name_of(instance).unwrap_or_else(|| instance.clone());
            Some(Item {
                instance: instance.clone(),
                level,
                href: crate::area::href(instance, level, None),
                name: full.rsplit('/').next().unwrap_or(&full).to_string(),
                publisher: full
                    .rsplit_once('/')
                    .map(|(publisher, _)| publisher.to_string())
                    .unwrap_or_default(),
                full,
            })
        })
        .collect();
    items.sort_by_key(|item| (item.name.to_lowercase(), item.instance.clone()));
    items
}

/// The level a tile opens: the highest data level held (write, else read),
/// else admin; the area's level switch reaches the rest. None where the
/// person holds none.
fn open_level(levels: &[meridian_access::AccessLevel]) -> Option<meridian_access::AccessLevel> {
    use meridian_access::AccessLevel::{Admin, Read, Write};
    [Write, Read, Admin]
        .into_iter()
        .find(|wanted| levels.contains(wanted))
}

/// One tile (or list row): the whole of it a link, its mark, its short name
/// whole in its title, and Open, the link's look. Where another item reads
/// the same, a second line tells them apart: the publisher where theirs
/// differ, else the instance.
fn open_item(item: &Item, all: &[Item]) -> String {
    let twins: Vec<&Item> = all
        .iter()
        .filter(|other| other.name.eq_ignore_ascii_case(&item.name))
        .collect();
    let by = if twins.len() < 2 {
        String::new()
    } else if twins.iter().any(|other| other.publisher != item.publisher) {
        format!("<span class=\"hint\">{}</span>", escape(&item.publisher))
    } else {
        format!("<span class=\"hint\">{}</span>", escape(&item.instance))
    };
    format!(
        "<li data-instance=\"{id}\"><a class=\"open-item\" href=\"{href}\" aria-label=\"Open {name}\" title=\"{full}\">\
         <span class=\"monogram\" aria-hidden=\"true\">{mark}</span><strong>{name}</strong>{by}\
         <span class=\"button\" aria-hidden=\"true\">Open</span></a></li>",
        id = escape(&item.instance),
        href = escape(&item.href),
        name = escape(&item.name),
        full = escape(&item.full),
        mark = escape(&monogram(&item.name)),
    )
}

/// The kit's grid and list icons, for the view switch and the empty state.
const TILES_ICON: &str = "<svg viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.8\" \
    stroke-linecap=\"round\" stroke-linejoin=\"round\" aria-hidden=\"true\"><rect x=\"4\" y=\"4\" width=\"6\" height=\"6\" rx=\"1\"/>\
    <rect x=\"14\" y=\"4\" width=\"6\" height=\"6\" rx=\"1\"/><rect x=\"4\" y=\"14\" width=\"6\" height=\"6\" rx=\"1\"/>\
    <rect x=\"14\" y=\"14\" width=\"6\" height=\"6\" rx=\"1\"/></svg>";
const LIST_ICON: &str =
    "<svg viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.8\" \
    stroke-linecap=\"round\" stroke-linejoin=\"round\" aria-hidden=\"true\">\
    <path d=\"M9 6h11M9 12h11M9 18h11M4.5 6h.01M4.5 12h.01M4.5 18h.01\"/></svg>";

/// The tiles and the list, and the person's choice between them remembered
/// in this browser; until they choose, tiles from 40rem up and the list
/// below. Without script the tiles are shown and the switch is not.
const HOME_SCRIPT: &str = r#"(function () {
  var home = document.querySelector(".home");
  if (!home) return;
  home.classList.add("js");
  var grid = home.querySelector("ul.open-grid");
  var pager = home.querySelector("om-pager");
  var buttons = Array.prototype.slice.call(home.querySelectorAll(".segmented [data-view]"));
  function show(view) {
    if (grid) grid.classList.toggle("list", view === "list");
    buttons.forEach(function (b) { b.setAttribute("aria-pressed", b.getAttribute("data-view") === view ? "true" : "false"); });
    if (pager && pager.refit) pager.refit();
  }
  var saved = null;
  try { saved = localStorage.getItem("meridian.home.view"); } catch (e) {}
  if (saved !== "list" && saved !== "tiles") saved = window.matchMedia("(min-width: 40rem)").matches ? "tiles" : "list";
  show(saved);
  buttons.forEach(function (b) {
    b.addEventListener("click", function () {
      var view = b.getAttribute("data-view");
      try { localStorage.setItem("meridian.home.view", view); } catch (e) {}
      show(view);
    });
  });
})();"#;

async fn sign_in(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(asked): Query<HashMap<String, String>>,
) -> Response {
    let reset = asked.get("reset").map(String::as_str) == Some("done");
    let returning = asked.get(RETURN_TO).and_then(|page| returnable(page));
    let mut response = sign_in_answer(&app, &headers, &asked, reset, returning);
    // A hint not fit to offer is cleared where it is read, not carried to
    // its age; and so is one carried to the form after a password reset,
    // which may have been somebody else's.
    if crate::hint::carried(&app, &headers) && (reset || crate::hint::of(&app, &headers).is_none())
    {
        response
            .headers_mut()
            .append(SET_COOKIE, crate::hint::cleared(&app));
    }
    response
}

fn sign_in_answer(
    app: &Arc<App>,
    headers: &HeaderMap,
    asked: &HashMap<String, String>,
    reset: bool,
    returning: Option<&str>,
) -> Response {
    let now = app.clock.now_ns();
    if let Err(stale) = app.records.current(now) {
        return refused(&stale.to_string());
    }
    if app.first_run {
        // Somebody trying to sign in to a deployment nobody has set up yet is
        // looking for the wizard, and the wizard is where a directory comes
        // from. Refusing them with a sentence about configuration would be
        // true and useless.
        return redirect("/first-run");
    }
    // A directory we bind to ourselves has nowhere to send the browser, so
    // the form is here rather than at somebody else's address. That absence
    // is the point of 018: no redirect means no second address, and no issuer
    // whose URL has to resolve from a pod and a browser at once.
    if app.directory.is_some() || app.accounts.is_some() {
        // After a reset, the plain form: the name this browser offered may
        // be somebody else's than the account just reset.
        let (notice, again) = if reset {
            ("Your password is set. Sign in with it.", None)
        } else {
            ("", again_of(app, headers))
        };
        return Html(password_page(
            app,
            "",
            For::Browser,
            notice,
            again.as_ref(),
            returning,
        ))
        .into_response();
    }
    let Some(oidc) = &app.oidc else {
        return refused("no directory is configured for this deployment's dashboard");
    };
    // The browser offers who signed in last: the page names them first,
    // and offers somebody else, before anybody is sent to the directory.
    let again = again_of(app, headers);
    if let (Some(again), false) = (&again, asked.contains_key("again")) {
        return Html(again_page(again, returning)).into_response();
    }
    let (url, state) = oidc.begin(
        now,
        again.as_ref().map(|again| again.name.as_str()),
        returning,
    );
    let mut response = redirect(&url);
    response.headers_mut().insert(
        SET_COOKIE,
        set_cookie(app, SIGN_IN_COOKIE, &state, "/callback", 600),
    );
    response
}

/// Who this browser last signed in as, offered on the sign-in page; and,
/// where the browser carries a session's cookie, its form token, for "Sign
/// in as someone else", which ends that session and clears the cookie: the
/// token the cookie answers to, whether or not its session is still live.
pub(crate) struct Again {
    name: String,
    form_token: Option<String>,
}

fn again_of(app: &App, headers: &HeaderMap) -> Option<Again> {
    let name = crate::hint::of(app, headers)?;
    let form_token = carried_session(app, headers).map(|key| crate::session::form_token(&key));
    Some(Again { name, form_token })
}

/// "Sign in as someone else", as a form: a post, so no link from another
/// page ends anybody's session, carrying the live session's form token as
/// every post of a session does.
fn someone_else_form(again: &Again) -> String {
    let token = again.form_token.as_deref().map_or(String::new(), |token| {
        format!(
            "<input type=\"hidden\" name=\"form_token\" value=\"{}\">",
            escape(token)
        )
    });
    format!(
        "<form method=\"post\" action=\"{SOMEONE_ELSE_PATH}\">{token}\
         <button type=\"submit\">Sign in as someone else</button></form>"
    )
}

/// Signing in again through the firm's provider: who this browser last
/// signed in as, and the way to somebody else. The directory decides what
/// it asks, so nothing here promises only a password.
fn again_page(again: &Again, returning: Option<&str>) -> String {
    let onward = match returning {
        Some(page) => format!("/sign-in?again&{RETURN_TO}={}", query_value(page)),
        None => "/sign-in?again".to_string(),
    };
    page(
        "Sign in",
        &format!(
            "<h1>Sign in</h1>\
             <p><a class=\"button primary\" href=\"{onward}\">Sign in again as {name}</a></p>\
             {someone_else}",
            onward = escape(&onward),
            name = escape(&again.name),
            someone_else = someone_else_form(again),
        ),
    )
}

#[derive(serde::Deserialize)]
struct SomeoneElse {
    /// Absent where the browser carries no live session to end.
    #[serde(default)]
    form_token: String,
}

/// "Sign in as someone else" signs out fully: the session the browser
/// carries ended, as its own Sign out ends it, the hint cleared, and
/// today's sign-in with none. Our session and the name this browser offered
/// are gone; the directory's own session is the directory's, which this
/// does not end.
async fn someone_else(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Form(posted): Form<SomeoneElse>,
) -> Response {
    signed_out(
        &app,
        &headers,
        &posted.form_token,
        Ended::SomeoneElse,
        "/sign-in",
    )
}

/// A session's cookie as the request carries it, if it carries one.
fn carried_session(app: &App, headers: &HeaderMap) -> Option<String> {
    cookie(app, headers, SESSION_COOKIE).filter(|key| !key.is_empty())
}

/// Whether a form came from this dashboard's own page (decisions-log
/// 2026-12-11, "Sign-in CSRF fixes"): by its Fetch Metadata where the
/// browser sends it, same-origin only, so neither another site nor a
/// plugin's host, which is the same site, nor an address typed in; else by
/// its Origin, where one is sent, which must be this dashboard's own. A
/// client that sends neither is no browser's form: the terminal, a test. A
/// browser that sends neither is the limit the decisions log states.
fn from_own_page(app: &App, headers: &HeaderMap) -> bool {
    if headers.get("sec-fetch-site").is_some() {
        return crate::session::same_origin(headers);
    }
    match headers.get(axum::http::header::ORIGIN) {
        None => true,
        Some(origin) => origin.to_str().ok() == Some(crate::admin::issuer(app, headers).as_str()),
    }
}

/// A form refused because it did not come from this dashboard's own page:
/// nothing read, nothing set.
fn not_from_own_page() -> Response {
    said(
        StatusCode::FORBIDDEN,
        "this form was not sent from this dashboard's own page",
    )
}

/// Sign out, or "Sign in as someone else": the browser's session ended and
/// its cookie cleared, then on to `to`. Only from this dashboard's own page;
/// only the cookies the request carried are cleared, the session's only once
/// the form's token is the one its cookie answers to, whether or not its
/// session is still live. A session its table cannot answer for, or cannot
/// end, is said as such, and nothing is cleared: a cookie cleared over a
/// session the table still holds would leave it served on another replica,
/// and the person told they were signed out (S25).
fn signed_out(app: &App, headers: &HeaderMap, posted: &str, how: Ended, to: &str) -> Response {
    if !from_own_page(app, headers) {
        return not_from_own_page();
    }
    let mut response = redirect(to);
    if let Some(key) = carried_session(app, headers) {
        if crate::session::form_token(&key) != posted {
            return bad_request("this form did not come from your session");
        }
        let now = app.clock.now_ns();
        let ended = match app.sessions.peek(&key, now) {
            Ok(Some(session)) => app
                .sessions
                .end(&key, Ending::new(how, &session.subject, now)),
            // None, or past a bound: its clock's end removes and records it.
            Ok(None) => Ok(()),
            Err(unavailable) => Err(unavailable),
        };
        if let Err(unavailable) = ended {
            tracing::warn!(%unavailable, "a sign-out could not end its session");
            return refused(crate::terminal::Unavailable::SENTENCE);
        }
        response
            .headers_mut()
            .append(SET_COOKIE, set_cookie(app, SESSION_COOKIE, "", "/", 0));
    }
    if crate::hint::carried(app, headers) {
        response
            .headers_mut()
            .append(SET_COOKIE, crate::hint::cleared(app));
    }
    response
}

/// The sign-in form, for a directory this deployment binds to itself.
///
/// Deliberately plain about failure: one sentence, and the same one whether
/// the name is unknown or the password is wrong. Telling them apart would let
/// anybody who can reach this page enumerate a firm's staff.
///
/// The same form signs somebody in for a client's authorisation (W6.17),
/// carrying it so the sign-in ends in consent rather than a browser session.
///
/// With a sign-in hint, the name is shown as plain text, whose sign-in this
/// is, and carried in a hidden field; that is presentation only, and the
/// name is read from the form.
pub(crate) fn password_page(
    app: &App,
    refusal: &str,
    purpose: For<'_>,
    notice: &str,
    again: Option<&Again>,
    returning: Option<&str>,
) -> String {
    let told = if refusal.is_empty() {
        String::new()
    } else {
        format!("<p class=\"refused\">{}</p>", escape(refusal))
    };
    let told = if notice.is_empty() {
        told
    } else {
        format!("<p class=\"passed\">{}</p>{told}", escape(notice))
    };
    // Where this deployment holds the accounts: the way back in for an
    // administrator who lost their password (W6.16). A directory's password
    // is the directory's to reset.
    let lost = if app.accounts.is_some() && app.directory.is_none() {
        "<p class=\"hint\"><a href=\"/sign-in/reset\">Lost your password?</a></p>"
    } else {
        ""
    };
    let (heading, carried) = match purpose {
        For::Client(id) => (
            "Sign in to allow a client".to_string(),
            format!(
                "<input type=\"hidden\" name=\"authorize\" value=\"{}\">",
                escape(id)
            ),
        ),
        For::Browser => (
            match again {
                Some(again) => format!("Sign in again as {}", escape(&again.name)),
                None => "Sign in".to_string(),
            },
            returning.map_or(String::new(), |page| {
                format!(
                    "<input type=\"hidden\" name=\"{RETURN_TO}\" value=\"{}\">",
                    escape(page)
                )
            }),
        ),
    };
    // A remembered name is shown as plain text, never a greyed box, and
    // given to password managers by a hidden field; without one, the field
    // is the person's to fill in.
    let (name, password, someone_else) = match (purpose, again) {
        (For::Browser, Some(again)) => (
            format!(
                "<p class=\"signing-in-as\">Username <strong>{shown}</strong></p>\
                 <input type=\"hidden\" id=\"name\" name=\"name\" autocomplete=\"username\" \
                 value=\"{shown}\">",
                shown = escape(&again.name)
            ),
            " autofocus",
            someone_else_form(again),
        ),
        _ => (
            "<label>Username<input id=\"name\" name=\"name\" autocomplete=\"username\" \
             required></label>"
                .to_string(),
            "",
            String::new(),
        ),
    };
    page(
        "Sign in",
        &format!(
            "<h1>{heading}</h1>{told}\
             <form method=\"post\" action=\"/sign-in\">{carried}{name}\
             <label>Password<input id=\"password\" name=\"password\" type=\"password\" \
             autocomplete=\"current-password\"{password} required></label>\
             <button type=\"submit\" class=\"primary\">Sign in</button>\
             </form>{someone_else}{lost}"
        ),
    )
}

/// What a sign-in is for: a browser's session, or a client's authorisation
/// (W6.17). Only the first makes a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum For<'a> {
    Browser,
    Client(&'a str),
}

#[derive(serde::Deserialize)]
pub struct Credentials {
    name: String,
    password: String,
    /// A client's authorisation, when this sign-in is for one.
    #[serde(default)]
    authorize: String,
    /// The page a browser's sign-in returns to, when it was begun from one.
    #[serde(default)]
    return_to: String,
}

impl Credentials {
    fn purpose(&self) -> For<'_> {
        match self.authorize.as_str() {
            "" => For::Browser,
            id => For::Client(id),
        }
    }
}

/// The browser a sign-in is completed in: the login name it was made with,
/// for the sign-in hint, and the session its cookie names, which the new
/// one replaces.
struct Browser<'a> {
    login_name: Option<&'a str>,
    replacing: Option<String>,
    /// When a sign-in through a provider began; 0 for one by password.
    began_at_ns: i64,
    /// The page the sign-in was begun from, which it returns to.
    returning_to: Option<String>,
}

impl<'a> Browser<'a> {
    fn of(app: &App, headers: &HeaderMap, login_name: Option<&'a str>) -> Self {
        Self {
            login_name,
            replacing: cookie(app, headers, SESSION_COOKIE),
            began_at_ns: 0,
            returning_to: None,
        }
    }
}

/// Where a sign-in goes once the directory has vouched for somebody.
async fn signed_in_for(
    app: &Arc<App>,
    purpose: For<'_>,
    subject: &str,
    display_name: &str,
    groups: Vec<String>,
    now: i64,
    browser: Browser<'_>,
) -> Response {
    match purpose {
        For::Browser => began(app, subject, display_name, groups, now, browser).await,
        For::Client(id) => oauth::signed_in(app, id, subject, display_name, groups, now).await,
    }
}

/// A fresh sign-in, of any kind: the person's directory groups now, on every
/// delegation they hold (requirement 7 of
/// spec/clients-act-on-a-persons-delegation). A store that cannot be written
/// does not stop the sign-in; the delegation's groups age instead.
pub(crate) async fn afresh(app: &App, subject: &str, groups: Vec<String>, now: i64) {
    if let Err(failed) = app.delegations.signed_in_afresh(subject, groups, now).await {
        tracing::warn!(%failed, subject, "a sign-in's groups did not reach its delegations");
    }
}

/// W7.7 by the other route. The directory checks the password; we never do.
async fn sign_in_with_password(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Form(credentials): Form<Credentials>,
) -> Response {
    // Before anything is read: another site's form, or a plugin's page,
    // would sign this browser in as whoever's password it posted.
    if !from_own_page(&app, &headers) {
        return not_from_own_page();
    }
    let now = app.clock.now_ns();
    if let Err(stale) = app.records.current(now) {
        return refused(&stale.to_string());
    }
    let purpose = credentials.purpose();
    let returning = returnable(&credentials.return_to);
    let again = again_of(&app, &headers);
    // The same sentence for both halves, wherever the refusal came from.
    let no = |reason: &str, status: StatusCode| {
        let mut response = Html(password_page(
            &app,
            reason,
            purpose,
            "",
            again.as_ref(),
            returning,
        ))
        .into_response();
        *response.status_mut() = status;
        response
    };
    let browser = || Browser {
        returning_to: returning.map(str::to_string),
        ..Browser::of(&app, &headers, Some(&credentials.name))
    };
    let refused_them = || {
        no(
            "That username and password were not accepted.",
            StatusCode::UNAUTHORIZED,
        )
    };

    if let Some(directory) = &app.directory {
        return match directory
            .authenticate(&credentials.name, &credentials.password)
            .await
        {
            Ok(person) => {
                let subject = format!("{}|{}", directory.issuer(), person.subject);
                signed_in_for(
                    &app,
                    purpose,
                    &subject,
                    &person.name,
                    person.groups,
                    now,
                    browser(),
                )
                .await
            }
            Err(crate::directory::Failure::Refused) => refused_them(),
            Err(ours) => {
                // Not the person's fault and not something they can act on,
                // so it is said plainly here and loudly in the log.
                tracing::warn!(%ours, "a sign-in could not reach the directory");
                no(&ours.to_string(), StatusCode::SERVICE_UNAVAILABLE)
            }
        };
    }

    let Some(accounts) = &app.accounts else {
        return refused("this deployment does not sign people in with a password");
    };

    // On the blocking pool: this is the synchronous Postgres client, as every
    // store in this deployment is, and it makes a runtime of its own. Called
    // straight from an async handler it panics in a destructor, which arrives
    // at the browser as a connection closed with no response and in the log
    // as a backtrace with no cause.
    //
    // Argon2 belongs off the async threads anyway. It is deliberately slow,
    // and a handful of sign-ins would otherwise stall every other request.
    let asked = Arc::clone(accounts);
    let name = credentials.name.clone();
    let password = credentials.password.clone();
    let outcome = match tokio::task::spawn_blocking(move || {
        accounts::authenticate(asked.as_ref(), &name, &password, now)
    })
    .await
    {
        Ok(outcome) => outcome,
        Err(joined) => {
            tracing::error!(%joined, "a sign-in did not finish");
            return no(
                "This deployment could not check that sign-in. Try again shortly.",
                StatusCode::SERVICE_UNAVAILABLE,
            );
        }
    };

    match outcome {
        accounts::Outcome::SignedIn {
            subject,
            display_name,
            groups,
        } => {
            app.sign_in_failures.clear(&credentials.name);
            signed_in_for(
                &app,
                purpose,
                &subject,
                &display_name,
                groups,
                now,
                browser(),
            )
            .await
        }
        // With how many attempts are left once there have been three, by the
        // name typed, so the page reads the same whether or not it is one.
        accounts::Outcome::Refused => no(
            &format!(
                "That username and password were not accepted.{}",
                accounts::warning(app.sign_in_failures.failed(&credentials.name, now))
            ),
            StatusCode::UNAUTHORIZED,
        ),
        // Said plainly, and not as a refusal: somebody locked out and not
        // told keeps trying and cannot tell it from a wrong password.
        accounts::Outcome::Locked => no(
            "Too many attempts. Try again in a little while.",
            StatusCode::TOO_MANY_REQUESTS,
        ),
        accounts::Outcome::Unavailable(ours) => {
            tracing::warn!(%ours, "a sign-in could not be checked");
            no(
                "This deployment could not check that sign-in. Try again shortly.",
                StatusCode::SERVICE_UNAVAILABLE,
            )
        }
    }
}

/// Start the session, record who it was, and hand back the cookie, and
/// the sign-in hint: the login name used, kept in this browser alone. The
/// live session the browser's cookie named, whoever's, is ended first: a
/// sign-in replaces it, or is refused while it cannot, and the person's
/// other browsers, delegations and terminal sessions stand.
///
/// One place, because both ways in owe the same things afterwards and a
/// second copy is where they would drift: a person signed in through one
/// route appearing in the access table and not the other.
async fn began(
    app: &Arc<App>,
    subject: &str,
    display_name: &str,
    groups: Vec<String>,
    now: i64,
    browser: Browser<'_>,
) -> Response {
    // The access records read again, so a person lands holding what they
    // hold now rather than what they held at the last 30-second read. First
    // run is where that differs: the dashboard restarts and reads, then the
    // conductor writes the administrator the wizard named, and the page that
    // told them to sign in sent them to a dashboard that did not know yet.
    // Best effort: records that cannot be read now are the ones already held,
    // and the ceiling, not this, decides when they are too old to serve.
    if let Err(failed) = refresh(&app.bus, &app.records, app.clock.as_ref()).await {
        tracing::warn!("the access records could not be read at sign-in: {failed}");
    }
    // The session this browser holds is ended first, as replaced, and the
    // sign-in refused if it cannot be: its plugin pages name it by its hash
    // and would serve on as whoever it was (ruling 855). Only a session
    // still live: one past a bound is left for its clock's end to remove and
    // record.
    if let Some(replaced) = browser.replacing.filter(|old| !old.is_empty()) {
        let ended = match app.sessions.peek(&replaced, now) {
            Ok(Some(_)) => app
                .sessions
                .end(&replaced, Ending::new(Ended::Replaced, subject, now)),
            Ok(None) => Ok(()),
            Err(unavailable) => Err(unavailable),
        };
        if let Err(unavailable) = ended {
            tracing::warn!(%unavailable, "a sign-in could not end the session it replaces");
            return refused(crate::terminal::Unavailable::SENTENCE);
        }
    }
    let key = app.sessions.start_begun_at(
        subject,
        display_name,
        groups.clone(),
        now,
        browser.began_at_ns,
    );
    record_sign_in(app, subject, display_name, groups.clone(), now);
    afresh(app, subject, groups, now).await;
    tracing::info!(subject, "signed in");

    // Back to the page it was begun from (the access spec, "Where a sign-in
    // lands"), checked again here; else the home.
    let to = browser
        .returning_to
        .as_deref()
        .and_then(returnable)
        .unwrap_or("/");
    let mut response = redirect(to);
    response.headers_mut().append(
        SET_COOKIE,
        // As long as the session may last once extended: the server bounds
        // it, and a cookie that lapsed first would end an extended session.
        set_cookie(
            app,
            SESSION_COOKIE,
            &key,
            "/",
            app.sessions.bounds().cookie_max_age_s(),
        ),
    );
    response
        .headers_mut()
        .append(SET_COOKIE, crate::hint::set(app, browser.login_name));
    response
}

/// Say who signed in, for the access table and the count. Every sign-in,
/// a browser's or a terminal's, because W6.1 records them all.
pub(crate) fn record_sign_in(
    app: &App,
    subject: &str,
    display_name: &str,
    groups: Vec<String>,
    now: i64,
) {
    let record = SignInRecord {
        subject: subject.to_string(),
        display_name: display_name.to_string(),
        directory_groups: groups,
        signed_in_at_ns: now,
    };
    if let Err(failed) = app.bus.publish(
        PERSON_SIGNED_IN,
        "meridian.v1.SignInRecord",
        record.encode_to_vec(),
        None,
        None,
    ) {
        // The session stands: recording who signed in is for the access table
        // and the count, and a person should not be locked out because a
        // broker hiccupped.
        tracing::warn!("a sign-in was not recorded: {failed}");
    }
}

async fn callback(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let now = app.clock.now_ns();
    if let Err(stale) = app.records.current(now) {
        return refused(&stale.to_string());
    }
    let Some(oidc) = &app.oidc else {
        return refused("no directory is configured for this deployment's dashboard");
    };
    // "Stay signed in" asked of the provider comes back here too, under a
    // state of the extension's own kind, its "no" included: it extends the
    // session it was begun for, and signs nobody in.
    if let Some(state) = query.get("state") {
        if cookie(&app, &headers, SIGN_IN_COOKIE).as_deref() == Some(state.as_str()) {
            match oidc.take_extension(state, now) {
                Ok(Some(extending)) => {
                    return staying::returned(&app, &headers, oidc, extending, &query, now).await
                }
                Ok(None) => {}
                Err(failed) => tracing::warn!("{failed}"),
            }
        }
    }
    if let Some(error) = query.get("error") {
        return bad_request(&format!("the directory declined the sign-in: {error}"));
    }
    let (Some(state), Some(code)) = (query.get("state"), query.get("code")) else {
        return bad_request("the directory's reply is missing its state or code");
    };
    // The state must come back to the browser that started it. Without this,
    // someone could send a person a link that signs them in as someone else.
    if cookie(&app, &headers, SIGN_IN_COOKIE).as_deref() != Some(state.as_str()) {
        return bad_request("this sign-in was started in another browser; start again here");
    }

    // Whether this sign-in was a client's, asked before it is finished so a
    // state is matched to at most one request, whatever happens next.
    let client = app.delegations.for_provider_state(state, now);
    let identity = match oidc.finish(state, code, now).await {
        Ok(identity) => identity,
        Err(failed) => return bad_request(&failed),
    };
    let purpose = match &client {
        Some(id) => For::Client(id),
        None => For::Browser,
    };
    let mut response = signed_in_for(
        &app,
        purpose,
        &identity.subject,
        &identity.display_name,
        identity.groups,
        now,
        Browser {
            began_at_ns: identity.sign_in_began_at_ns,
            returning_to: identity.returning_to,
            ..Browser::of(&app, &headers, identity.login_name.as_deref())
        },
    )
    .await;
    // And the one cookie only this route sets: the state it was matched
    // against has done its work and should not outlive it.
    response.headers_mut().append(
        SET_COOKIE,
        set_cookie(&app, SIGN_IN_COOKIE, "", "/callback", 0),
    );
    response
}

#[derive(serde::Deserialize)]
struct Posted {
    form_token: String,
}

async fn sign_out(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Form(posted): Form<Posted>,
) -> Response {
    // The person's own Sign out: the name this browser offered goes too, so
    // the next sign-in here, perhaps somebody else's, starts fresh.
    signed_out(&app, &headers, &posted.form_token, Ended::SignOut, "/")
}

/// When to ask for a session's own facts again after its table could not
/// be read, in seconds.
const UNAVAILABLE_RETRY_AFTER_S: &str = "5";

/// What the session's own facts say when its table could not be read.
const UNAVAILABLE_SENTENCE: &str = "the sessions could not be read just now; try again shortly";

/// The session's own facts: `person_marker`, a value only the person signed in
/// has in this deployment, for the desktop to tell whether whoever signs in
/// again is the person whose windows it closed; `idle_ends_at_ms` and
/// `absolute_ends_at_ms`, when the session ends; and `now_ms`, the server's
/// clock, each in milliseconds since the Unix epoch, so a reader counts down by
/// the server's time and not its own. A live session's, same origin only -- a
/// plugin's host is the same site, not the same origin -- and never cached,
/// drawn or logged. Reading it is not the person's use: the session is neither
/// touched nor ended here. A table that cannot be read is said as a 503, never
/// as "not signed in"; no live session, as the marked 401. With no deployment
/// ID, no `person_marker` is served. A navigation to it is refused, so its
/// answer is never drawn.
async fn session_facts(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    let fetch = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let site = fetch("sec-fetch-site");
    // A typed or bookmarked address is a navigation, and its answer would be
    // drawn. A read with no Fetch Metadata at all -- the desktop's own
    // process -- is not one.
    let navigated = fetch("sec-fetch-mode") == Some("navigate");
    let mut response = if navigated
        || site.is_some_and(|site| site != "same-origin" && site != "none")
    {
        (
            StatusCode::FORBIDDEN,
            axum::Json(serde_json::json!({"error": "read from this dashboard's own pages only"})),
        )
            .into_response()
    } else {
        let now = app.clock.now_ns();
        let peeked = match cookie(&app, &headers, SESSION_COOKIE) {
            Some(key) => app.sessions.peek(&key, now),
            None => Ok(None),
        };
        match peeked {
            Ok(Some(session)) => {
                let bounds = app.sessions.bounds();
                let mut facts = serde_json::json!({
                    "idle_ends_at_ms": bounds.idle_end(&session) / 1_000_000,
                    "absolute_ends_at_ms": bounds.absolute_end(&session) / 1_000_000,
                    "now_ms": now / 1_000_000,
                });
                // Without the deployment's ID one person's marker would be
                // the same in every deployment that lacks one: none is served.
                if !app.deployment_id.is_empty() {
                    facts["person_marker"] =
                        crate::session::marker(&app.deployment_id, &session.subject).into();
                }
                axum::Json(facts).into_response()
            }
            // The marked 401, as for a script's request with no live session.
            Ok(None) => (
                StatusCode::UNAUTHORIZED,
                [(
                    axum::http::HeaderName::from_static(crate::session::SESSION_ENDED_HEADER),
                    HeaderValue::from_static("true"),
                )],
                axum::Json(serde_json::json!({"error": "not signed in"})),
            )
                .into_response(),
            // Not "not signed in": that sends a page to sign-in and makes the
            // desktop drop what it would reopen, for a table briefly away.
            Err(unavailable) => {
                tracing::warn!(%unavailable, "a session's own facts could not be read");
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [(
                        axum::http::header::RETRY_AFTER,
                        HeaderValue::from_static(UNAVAILABLE_RETRY_AFTER_S),
                    )],
                    // A fixed sentence: what the store's driver said is the
                    // log's, not a reader's (batch o, o3).
                    axum::Json(serde_json::json!({
                        "error": "temporarily_unavailable",
                        "error_description": UNAVAILABLE_SENTENCE,
                    })),
                )
                    .into_response()
            }
        }
    };
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    headers.insert(
        axum::http::HeaderName::from_static("cross-origin-resource-policy"),
        HeaderValue::from_static("same-origin"),
    );
    response
}

fn bad_request(sentence: &str) -> Response {
    said(StatusCode::BAD_REQUEST, sentence)
}

/// A sign-in step refused, with what to do: start again.
fn said(status: StatusCode, sentence: &str) -> Response {
    (
        status,
        Html(page(
            "Not signed in",
            &format!(
                "<h1>Not signed in</h1><p class=\"refused\">{}</p><p><a href=\"/sign-in\">Start again</a></p>",
                escape(sentence)
            ),
        )),
    )
        .into_response()
}
