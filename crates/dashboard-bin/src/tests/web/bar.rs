//! The bar page, `GET /bar` (spec/a-plugin-declares-widgets-and-windows-link,
//! requirements 18 to 24 and 26; its tests 6 to 11 and 31, for plugins, which
//! are all the widget catalogue lists until plugins declare widgets).

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::header::{AUTHORIZATION, COOKIE, HOST, LOCATION};
use axum::http::{Request, StatusCode};
use ed25519_dalek::SigningKey;
use meridian_bus::{Bus, MemoryBackend};
use meridian_clock::SystemClock;
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccessRecords, Permission, PluginReport, UserGroup,
};
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::admin::App;
use crate::clock::Clock;
use crate::delegation::{check_asked, Consent, Covers, Registration, Resource};
use crate::plugins::Plugins;
use crate::records::RecordsCache;
use crate::router::router;
use crate::session::Sessions;
use crate::signing::Signer;
use crate::terminal::Person;
use crate::web::SESSION_COOKIE;

const ADA: &str = "https://directory.example.org|ada";
const MAX: &str = "https://directory.example.org|max";
const DASHBOARD: &str = "meridian.test:8443";
const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
const BACK: &str = "http://127.0.0.1:53682/callback";

/// One user group, holding `entries` and the permissions named by their
/// access groups' ids.
fn group(
    id: &str,
    login: &str,
    entries: &[(&str, meridian_access::AccessLevel)],
    extra: &[&str],
) -> (UserGroup, Vec<AccessGroup>, Vec<Permission>) {
    let users = UserGroup {
        user_group_id: format!("UG-{id}"),
        name: id.into(),
        directory_groups: vec![],
        logins: vec![login.into()],
    };
    let held = AccessGroup {
        access_group_id: format!("AX-{id}"),
        name: id.into(),
        entries: entries
            .iter()
            .map(|(instance, level)| AccessEntry {
                plugin_instance_id: (*instance).into(),
                level: *level as i32,
                role: String::new(),
            })
            .collect(),
        built_in: false,
    };
    let mut permissions = vec![Permission {
        permission_id: format!("P-{id}"),
        user_group_id: format!("UG-{id}"),
        account_group_id: String::new(),
        access_group_id: format!("AX-{id}"),
    }];
    for (n, access_group) in extra.iter().enumerate() {
        permissions.push(Permission {
            permission_id: format!("P-{id}-{n}"),
            user_group_id: format!("UG-{id}"),
            account_group_id: String::new(),
            access_group_id: (*access_group).into(),
        });
    }
    (users, vec![held], permissions)
}

/// Ada: a deployment admin linked to All plugins (admin), writing and
/// administering oanda-1. Max: reading alpaca-1 alone.
fn records() -> AccessRecords {
    use meridian_access::AccessLevel::{Admin, Read, Write};
    let mut records = AccessRecords::default();
    for (users, held, permissions) in [
        group(
            "ada",
            ADA,
            &[("oanda-1", Write), ("oanda-1", Admin)],
            &[
                meridian_access::DEPLOYMENT_ADMIN,
                meridian_access::ALL_PLUGINS_ADMIN,
            ],
        ),
        group("max", MAX, &[("alpaca-1", Read)], &[]),
    ] {
        records.user_groups.push(users);
        records.access_groups.extend(held);
        records.permissions.extend(permissions);
    }
    records
}

/// A dashboard at https://meridian.test:8443, or at `public_url` where one
/// is configured, hearing a report from each instance named.
fn app(instances: &[&str], public_url: &str) -> Arc<App> {
    let now = SystemClock.now_ns();
    let cache = Arc::new(RecordsCache::default());
    cache.store(records(), now);
    let health: Arc<crate::health::Health> = Arc::default();
    for instance in instances {
        health.hear(
            instance,
            PluginReport {
                plugin_instance_id: (*instance).into(),
                registered: true,
                healthy: true,
                reported_at_ns: now,
                ..Default::default()
            },
        );
    }
    let plugins = Plugins::new(
        &format!("https://{DASHBOARD}"),
        "http://{instance}.sidecars.invalid:9",
        Signer::holding("dashboard-test", SigningKey::from_bytes(&[7; 32])),
    )
    .unwrap();
    Arc::new(App {
        admin: Arc::new(crate::admin::Admin {
            sign_in: Arc::new(crate::sign_in::SignIn {
                first_run: false,
                wizard: Arc::new(crate::first_run::WizardSession::default()),
                records: cache,
                sessions: Arc::new(Sessions::default()),
                delegations: Arc::new(crate::delegation::Delegations::default()),
                public_url: public_url.into(),
                clock: Arc::new(SystemClock),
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
                health,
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
    })
}

/// A browser session for `subject`: its cookie and its form token.
fn signed_in(app: &App, subject: &str) -> (String, String) {
    let key = app
        .sessions
        .start(subject, "Someone", vec![], app.clock.now_ns());
    let session = app.sessions.find(&key, app.clock.now_ns()).unwrap();
    (format!("__Host-{SESSION_COOKIE}={key}"), session.form_token)
}

async fn get(
    app: &Arc<App>,
    host: &str,
    path: &str,
    cookie: Option<&str>,
) -> (StatusCode, String, Option<String>) {
    let mut request = Request::get(path).header(HOST, host);
    if let Some(cookie) = cookie {
        request = request.header(COOKIE, cookie);
    }
    let response = router(Arc::clone(app))
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let location = response
        .headers()
        .get(LOCATION)
        .map(|v| v.to_str().unwrap().to_string());
    let body = to_bytes(response.into_body(), 1 << 22).await.unwrap();
    (
        status,
        String::from_utf8_lossy(&body).into_owned(),
        location,
    )
}

async fn bar(app: &Arc<App>, path: &str, cookie: &str) -> String {
    let (status, body, _) = get(app, DASHBOARD, path, Some(cookie)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The instances a page's rows open, in order, read from each row's first
/// link: the page carries no data attribute for them.
fn rows(page: &str) -> Vec<String> {
    page.split("<li class=\"list-row one-line\">")
        .skip(1)
        .map(|row| {
            let link = row.split("href=\"/plugins/").nth(1).unwrap();
            link.split('/').next().unwrap().to_string()
        })
        .collect()
}

/// Every row of the widget catalogue, following its own next links.
async fn every_row(app: &Arc<App>, cookie: &str) -> Vec<String> {
    let mut path = "/bar".to_string();
    let mut seen = Vec::new();
    for _ in 0..10 {
        let page = bar(app, &path, cookie).await;
        seen.extend(rows(&page));
        match page.split("<a rel=\"next\" href=\"").nth(1) {
            Some(rest) => path = rest.split('"').next().unwrap().replace("&amp;", "&"),
            None => return seen,
        }
    }
    panic!("more pages than ten");
}

#[tokio::test]
async fn nobody_signed_in_is_sent_to_sign_in() {
    let app = app(&["alpaca-1"], "");
    let (status, _, location) = get(&app, DASHBOARD, "/bar", None).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(location.as_deref(), Some("/sign-in?return_to=%2Fbar"));
}

/// Test 6, 7 and 8: a reader sees the plugin they read, at read, linked to
/// its full page and its area page, and nothing of one they cannot open, by
/// search or by instance either.
#[tokio::test]
async fn a_reader_sees_what_they_may_open_at_their_level_and_nothing_else() {
    let app = app(&["alpaca-1", "hidden-1"], "");
    let (cookie, _) = signed_in(&app, MAX);
    let page = bar(&app, "/bar", &cookie).await;
    assert_eq!(rows(&page), vec!["alpaca-1"], "{page}");
    assert!(
        page.contains("href=\"/plugins/alpaca-1/enter?level=read\" target=\"_blank\""),
        "{page}"
    );
    assert!(
        page.contains("href=\"/plugins/alpaca-1\" target=\"_blank\""),
        "its area page: {page}"
    );
    assert!(!page.contains("hidden-1"), "{page}");
    for path in ["/bar?search=hidden", "/bar?instance=hidden-1"] {
        let page = bar(&app, path, &cookie).await;
        assert!(rows(&page).is_empty(), "{path}: {page}");
        assert!(page.contains("Nothing you may open matches."), "{page}");
        assert!(!page.contains("/plugins/hidden-1"), "{page}");
    }
    for path in [
        "/bar?search=ALP",
        "/bar?search=alpaca+1",
        "/bar?instance=alpaca-1",
    ] {
        assert_eq!(
            rows(&bar(&app, path, &cookie).await),
            vec!["alpaca-1"],
            "{path}"
        );
    }
}

/// Test 31: a person holding admin and write opens the full page at write.
#[tokio::test]
async fn admin_and_write_held_opens_the_full_page_at_write() {
    let app = app(&["oanda-1"], "");
    let (cookie, _) = signed_in(&app, ADA);
    let page = bar(&app, "/bar?instance=oanda-1", &cookie).await;
    assert_eq!(rows(&page), vec!["oanda-1"], "{page}");
    assert!(
        page.contains("href=\"/plugins/oanda-1/enter?level=write\""),
        "{page}"
    );
}

/// Test 9 and requirement 22: no favourite, desktop layout or Quit control;
/// Connected clients linked; Sign out the dashboard's, with the session's
/// form token.
#[tokio::test]
async fn the_page_offers_connected_clients_and_sign_out_and_no_desktop_control() {
    let app = app(&["alpaca-1"], "");
    let (cookie, token) = signed_in(&app, MAX);
    let page = bar(&app, "/bar", &cookie).await;
    let lower = page.to_lowercase();
    for absent in ["favourite", "quit", "desktop layout", "layouts"] {
        assert!(!lower.contains(absent), "{absent}: {page}");
    }
    // Requirement 29's markup comes whole with contract 32; until then the
    // desktop finds none of it and fails closed.
    assert!(!page.contains("data-om-bar"), "{page}");
    assert!(
        page.contains("<a href=\"/delegations\" target=\"_blank\">Connected clients</a>"),
        "{page}"
    );
    assert!(
        page.contains(&format!(
            "<form method=\"post\" action=\"/sign-out\"><input type=\"hidden\" name=\"form_token\" \
             value=\"{token}\"><button type=\"submit\">Sign out</button></form>"
        )),
        "{page}"
    );
}

/// Requirement 21 and test 28's paging: at most ten rows a page, the pages
/// linked both ways keeping the words searched, a cursor past the end held
/// to the last page.
#[tokio::test]
async fn ten_rows_a_page_and_the_pages_keep_the_search() {
    let instances: Vec<String> = (1..=23).map(|n| format!("p{n:02}-1")).collect();
    let named: Vec<&str> = instances.iter().map(String::as_str).collect();
    let app = app(&named, "");
    let (cookie, _) = signed_in(&app, ADA);
    let first = bar(&app, "/bar", &cookie).await;
    assert_eq!(rows(&first).len(), 10, "{first}");
    assert!(
        first.contains("<a rel=\"next\" href=\"/bar?cursor=10\">Next</a>"),
        "{first}"
    );
    assert!(!first.contains("rel=\"prev\""), "{first}");
    assert!(first.contains("Page 1 of 3"), "{first}");
    let last = bar(&app, "/bar?cursor=20", &cookie).await;
    assert_eq!(rows(&last), vec!["p21-1", "p22-1", "p23-1"], "{last}");
    assert!(
        last.contains("<a rel=\"prev\" href=\"/bar?cursor=10\">Previous</a>"),
        "{last}"
    );
    assert!(!last.contains("rel=\"next\""), "{last}");
    assert_eq!(
        rows(&bar(&app, "/bar?cursor=999", &cookie).await),
        rows(&last)
    );
    assert_eq!(
        rows(&bar(&app, "/bar?cursor=nonsense", &cookie).await),
        rows(&first)
    );
    let searched = bar(&app, "/bar?search=p", &cookie).await;
    assert!(
        searched.contains("<a rel=\"next\" href=\"/bar?search=p&amp;cursor=10\">Next</a>"),
        "{searched}"
    );
    assert!(
        searched.contains("value=\"p\""),
        "the words searched kept: {searched}"
    );
    // Every one once, over the pages.
    let every = every_row(&app, &cookie).await;
    assert_eq!(every, instances);
}

/// Test 10 and requirement 23: Connect an agent shows the configured public
/// address followed by /mcp, the protected resource's own, whatever Host
/// the request named, and no token; the same item is on Connected clients.
#[tokio::test]
async fn connect_an_agent_shows_the_mcp_resource_and_no_token() {
    let app = app(&["alpaca-1"], "https://dash.firm.example");
    let (cookie, _) = signed_in(&app, MAX);
    let (_, metadata, _) = get(
        &app,
        "elsewhere.example",
        "/.well-known/oauth-protected-resource/mcp",
        None,
    )
    .await;
    let resource = serde_json::from_str::<Value>(&metadata).unwrap()["resource"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(resource, "https://dash.firm.example/mcp");
    let field = format!(
        "<span class=\"label-text\">Connect an agent</span><input type=\"text\" readonly value=\"{resource}\""
    );
    for path in ["/bar", "/delegations"] {
        let (status, page, _) = get(&app, "elsewhere.example", path, Some(&cookie)).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(page.contains(&field), "{path}: {page}");
        assert!(!page.contains("elsewhere.example"), "{path}: {page}");
        assert!(!page.to_lowercase().contains("bearer"), "{path}: {page}");
    }
}

/// A delegation for `subject` covering everything they hold, and its access
/// token for /mcp, as the OAuth flow makes one.
async fn token(app: &App, subject: &str, deployment_admin: bool) -> String {
    let now = app.clock.now_ns();
    let client = app
        .delegations
        .register(
            Registration {
                name: "Claude".into(),
                redirect_uris: vec![BACK.into()],
                software_id: String::new(),
            },
            now,
        )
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
    let person = Person {
        subject: subject.into(),
        display_name: "Someone".into(),
        directory_groups: vec![],
        signed_in_at_ns: now,
    };
    let (_, confirm) = app.delegations.signed_in(&id, person, now).unwrap();
    let covers = Covers {
        everything: true,
        deployment_admin,
        ..Default::default()
    };
    let (_, code) = app
        .delegations
        .decide(&id, &confirm, Some(Consent { covers, days: 30 }), now)
        .await
        .unwrap()
        .unwrap();
    let (delegation, resource) = app
        .delegations
        .redeem(&code.unwrap(), VERIFIER, BACK, &client.client_id, None, now)
        .await
        .unwrap()
        .unwrap();
    app.delegations
        .issue(delegation, resource, now)
        .await
        .unwrap()
        .access_token
}

/// What list_plugins says is on the home, of what the person holds.
async fn listed(app: &Arc<App>, bearer: &str) -> Vec<String> {
    let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "dashboard__list_plugins", "arguments": {}}});
    let response = router(Arc::clone(app))
        .oneshot(
            Request::post("/mcp")
                .header(HOST, DASHBOARD)
                .header("content-type", "application/json")
                .header(AUTHORIZATION, format!("Bearer {bearer}"))
                .body(Body::from(call.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let said: Value = serde_json::from_slice(&bytes).unwrap();
    let plugins = said["result"]["structuredContent"]["data"]["plugins"]
        .as_array()
        .unwrap_or_else(|| panic!("{said}"))
        .clone();
    let mut on_home: Vec<String> = plugins
        .iter()
        .filter(|p| p["on_home"] == json!(true))
        .filter(|p| p["entries"].as_array().is_some_and(|e| !e.is_empty()))
        .map(|p| p["plugin_instance_id"].as_str().unwrap().to_string())
        .collect();
    on_home.sort();
    on_home
}

/// Requirement 26 and test 11: the bar page's rows are what list_plugins
/// says is on the home, for the same person, an admin of every plugin and a
/// reader of one.
#[tokio::test]
async fn the_bar_page_lists_what_list_plugins_puts_on_the_home() {
    let instances: Vec<String> = (1..=12).map(|n| format!("p{n:02}-1")).collect();
    let mut named: Vec<&str> = instances.iter().map(String::as_str).collect();
    named.extend(["alpaca-1", "oanda-1"]);
    let app = app(&named, "");
    for (subject, admin) in [(ADA, true), (MAX, false)] {
        let (cookie, _) = signed_in(&app, subject);
        let mut shown = every_row(&app, &cookie).await;
        shown.sort();
        let bearer = token(&app, subject, admin).await;
        assert_eq!(shown, listed(&app, &bearer).await, "{subject}");
        let unique: BTreeSet<&String> = shown.iter().collect();
        assert_eq!(unique.len(), shown.len(), "each once: {shown:?}");
    }
}
