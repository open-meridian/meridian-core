//! The bar page, `GET /bar` (spec/a-plugin-declares-widgets-and-windows-link,
//! requirements 18 to 24; spec/the-desktop-shows-the-same-pages,
//! requirement 7): the widget catalogue, which is everything the person may
//! open, with its search; Connect an agent; a link to Connected clients; and
//! Sign out. Nothing else: favourites, desktop layouts and Quit are the
//! desktop's own part, drawn by it, never here.
//!
//! Server-rendered for the signed-in person, under the checks the plugins
//! home runs ([`super::openable`]), so it lists what the home lists and what
//! `dashboard__list_plugins` says is on the home. In a browser it is a small
//! page like any other; the desktop shows it in a panel beneath its strip,
//! 420 px wide and no less than [`HEIGHT`] high. Every entry is an ordinary
//! link that opens a new window or tab and names its level; search, one
//! instance and the page are ordinary GET parameters. It reads what the
//! home reads, writes nothing and so leaves no record.
//!
//! Until plugins declare widgets (contract 32), the widget catalogue lists
//! plugins only: each entry stands alone.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use meridian_access::level_name;

use super::{openable, redirect, refused, session_of, App, Item};
use crate::admin::token_input;
use crate::delegation::Resource;
use crate::html::{crumb_here, escape, page_with, Chrome};

/// Where the bar page is.
pub const PATH: &str = "/bar";

/// Rows a page holds at most (N, the product owner, 2026-12-08): a plugin's
/// row and, from contract 32, each widget's row counting one.
pub const ROWS: usize = 10;

/// The height the page fits without scrolling, at 420 and 320 px wide (H,
/// the product owner, 2026-12-08): the bar's panel height.
pub const HEIGHT: u32 = 640;

pub fn routes() -> Router<Arc<App>> {
    Router::new().route(PATH, get(bar))
}

/// GET /bar?search=&instance=&cursor=: the widget catalogue for the person
/// signed in. Nobody signed in is sent to sign in, as every page sends them.
async fn bar(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(asked): Query<HashMap<String, String>>,
) -> Response {
    let records = match app.records.current(app.clock.now_ns()) {
        Ok(records) => records,
        Err(stale) => return refused(&stale.to_string()),
    };
    let Some(session) = session_of(&app, &headers) else {
        return redirect("/sign-in");
    };
    let access =
        meridian_access::person_access(&records, &session.subject, &session.directory_groups);
    let every = openable(&app, &records, &session.subject, &access).await;
    let asked_for = |name: &str| asked.get(name).map(|v| v.trim().to_string());
    let search = asked_for("search").unwrap_or_default();
    let instance = asked_for("instance").unwrap_or_default();
    let shown: Vec<&Item> = every
        .iter()
        .filter(|item| instance.is_empty() || item.instance == instance)
        .filter(|item| matches(item, &search))
        .collect();
    let (first, last_first) = page_of(asked.get("cursor"), shown.len());
    let rows: String = shown
        .iter()
        .skip(first)
        .take(ROWS)
        .map(|item| row(item))
        .collect();
    let entries = if shown.is_empty() {
        let line = if !every.is_empty() {
            "Nothing you may open matches."
        } else if access.deployment_admin {
            "A plugin appears here once it is set up. See where each one stands in \
             <a href=\"/admin#plugins\" target=\"_blank\">Settings › Plugins</a>."
        } else {
            "A plugin appears here once a deployment admin sets it up and gives you access."
        };
        format!("<p class=\"empty\" data-entries=\"0\">{line}</p>")
    } else {
        format!(
            "<ul class=\"bar-entries panel\" aria-label=\"Widget catalogue\" data-entries=\"{}\">{rows}</ul>",
            shown.len()
        )
    };
    let paging = paging(first, last_first, shown.len(), &search, &instance);
    let instance_kept = if instance.is_empty() {
        String::new()
    } else {
        format!(
            "<input type=\"hidden\" name=\"instance\" value=\"{}\">",
            escape(&instance)
        )
    };
    let body = format!(
        "<style>{STYLE}</style><div class=\"bar-page\">\
         <h1 class=\"visually-hidden\">Widget catalogue</h1>\
         <form class=\"om-search\" method=\"get\" action=\"{PATH}\" role=\"search\">{instance_kept}\
         <input type=\"search\" name=\"search\" value=\"{search}\" placeholder=\"Search\" \
         aria-label=\"Search the widget catalogue\"><button type=\"submit\">Find</button></form>\
         {entries}{paging}{agent}\
         <div class=\"bar-foot\"><a href=\"/delegations\" target=\"_blank\">Connected clients</a>\
         <form method=\"post\" action=\"/sign-out\">{token}<button type=\"submit\">Sign out</button></form>\
         </div></div><script>{SELECT_WHOLE}</script>",
        search = escape(&search),
        agent = connect_an_agent(&app, &headers),
        token = token_input(&session),
    );
    Html(page_with(
        "Widget catalogue",
        &body,
        &Chrome {
            crumbs: crumb_here("Widget catalogue", None),
            main: "page",
            ..Default::default()
        },
    ))
    .into_response()
}

/// Whether every word searched is in the plugin's name or its instance, in
/// any case (requirement 20): on the server, over what the person may open
/// and nothing else.
fn matches(item: &Item, search: &str) -> bool {
    let said = format!("{} {}", item.full, item.instance).to_lowercase();
    search
        .split_whitespace()
        .all(|word| said.contains(&word.to_lowercase()))
}

/// The first row of the page asked for, and of the last page: a cursor is
/// the first row's place, taken down to a page's start and held to the
/// last page; anything else is the first page.
fn page_of(cursor: Option<&String>, rows: usize) -> (usize, usize) {
    let last = rows.saturating_sub(1) / ROWS * ROWS;
    let asked = cursor
        .and_then(|cursor| cursor.trim().parse::<usize>().ok())
        .unwrap_or(0);
    ((asked / ROWS * ROWS).min(last), last)
}

/// One plugin's row: its name, opening its full page at its level, and its
/// instance; then its area page, for Manage, Summary and Settings. Each opens
/// in a new window or tab (requirement 19).
fn row(item: &Item) -> String {
    format!(
        "<li class=\"list-row one-line\" data-instance=\"{id}\"><span class=\"grow\">\
         <a class=\"title\" href=\"/plugins/{id}/enter?level={level}\" target=\"_blank\" \
         title=\"{full}\">{name}</a><span class=\"meta\">{id}</span></span>\
         <a class=\"button small\" href=\"/plugins/{id}\" target=\"_blank\" \
         title=\"Open {name} in the dashboard\">Dashboard</a></li>",
        id = escape(&item.instance),
        level = level_name(item.level),
        full = escape(&item.full),
        name = escape(&item.name),
    )
}

/// Previous and Next, keeping the words searched and the instance; the
/// desktop follows the page's own next link (`rel="next"`).
fn paging(first: usize, last_first: usize, rows: usize, search: &str, instance: &str) -> String {
    if rows <= ROWS {
        return String::new();
    }
    let href = |cursor: usize| {
        let mut asked = Vec::new();
        if !search.is_empty() {
            asked.push(format!(
                "search={}",
                crate::documentation::urlencode(search)
            ));
        }
        if !instance.is_empty() {
            asked.push(format!(
                "instance={}",
                crate::documentation::urlencode(instance)
            ));
        }
        if cursor > 0 {
            asked.push(format!("cursor={cursor}"));
        }
        if asked.is_empty() {
            PATH.to_string()
        } else {
            format!("{PATH}?{}", asked.join("&"))
        }
    };
    let previous = if first == 0 {
        "<span class=\"faint\">Previous</span>".to_string()
    } else {
        format!(
            "<a rel=\"prev\" href=\"{}\">Previous</a>",
            escape(&href(first - ROWS))
        )
    };
    let next = if first >= last_first {
        "<span class=\"faint\">Next</span>".to_string()
    } else {
        format!(
            "<a rel=\"next\" href=\"{}\">Next</a>",
            escape(&href(first + ROWS))
        )
    };
    format!(
        "<nav class=\"bar-paging\" aria-label=\"Pages\">{previous}\
         <span class=\"muted\">Page {page} of {pages}</span>{next}</nav>",
        page = first / ROWS + 1,
        pages = last_first / ROWS + 1,
    )
}

/// Connect an agent (requirement 23): the deployment's MCP address, as its
/// protected-resource metadata says it, to select and copy, and one line on
/// what a client given it does. No token, and nothing started: a client
/// connects by the standard OAuth flow in the person's browser. The same item
/// is on Connected clients.
pub fn connect_an_agent(app: &App, headers: &HeaderMap) -> String {
    format!(
        "<label class=\"field connect-agent\"><span class=\"label-text\">Connect an agent</span>\
         <input type=\"text\" readonly value=\"{}\" data-select-whole spellcheck=\"false\">\
         <span class=\"hint\">An MCP client given this address opens sign-in and consent in \
         your browser.</span></label>",
        escape(&super::oauth::resource_address(app, headers, Resource::Mcp))
    )
}

/// Connect an agent's address, selected whole when it takes the focus.
pub const SELECT_WHOLE: &str = r#"document.querySelectorAll("input[data-select-whole]").forEach(function (i) {
  i.addEventListener("focus", function () { setTimeout(function () { i.select(); }); });
});"#;

/// The bar page's own layout over the kit's: a narrow column of one-line
/// rows that fits the bar's panel without scrolling.
const STYLE: &str = "\
.bar-page{max-width:32rem;margin:0 auto;display:flex;flex-direction:column;gap:.4rem}\
.bar-page .om-search{margin:0}\
.bar-page button{margin:0}\
.bar-page .om-search button{flex:none}\
.bar-entries{list-style:none;margin:0;padding:0;overflow:hidden}\
.bar-entries .list-row.one-line{min-height:2rem;padding:.15rem .75rem;gap:.6rem}\
.bar-entries .title{color:var(--ink)}\
.bar-page .empty{margin:0;padding:1rem}\
.bar-paging{display:flex;align-items:center;justify-content:space-between;gap:.75rem;font-size:.9rem}\
.connect-agent{display:flex;flex-direction:column;gap:.25rem;margin:0}\
.connect-agent .label-text{margin:0}\
.connect-agent input{width:100%;min-width:0;padding:.3rem .55rem;font-family:var(--mono);font-size:.85rem}\
.connect-agent .hint{margin:0;font-size:.8rem}\
.bar-foot{display:flex;align-items:center;justify-content:space-between;gap:.75rem}\
.bar-foot form{margin:0}\
.bar-foot button{padding:.2rem .7rem;font-size:.84rem}";
