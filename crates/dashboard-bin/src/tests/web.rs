use axum::body::{to_bytes, Body};
use axum::http::header::COOKIE;
use axum::http::Request;
use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::v1::{AccessRecords, Permission, UserGroup};
use tower::ServiceExt;

use crate::accounts::Accounts;
use crate::admin::App;
use crate::clock::Clock;
use crate::records::{RecordsCache, CEILING_NS};
use crate::router::router;
use crate::session::{cookie, set_cookie};
use crate::session::{named, Sessions};
use crate::web::*;
use axum::http::header::SET_COOKIE;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use prost::Message;
use std::sync::Arc;

/// The bar page, the delegations' pages, the OAuth endpoints and the
/// password reset.
mod again;
mod bar;
mod delegations;
mod ending;
mod extending;
mod from_elsewhere;
mod oauth;
mod reset;
mod returning;
mod until_sign_out;

pub(in crate::tests::web) struct At(pub i64);
impl Clock for At {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

pub(in crate::tests::web) const T0: i64 = 1_790_380_800_000_000_000;
pub(in crate::tests::web) const ADA: &str = "https://directory.example.org|8812";

pub(in crate::tests::web) fn app_with(
    records: Option<AccessRecords>,
    read_at: i64,
    now: i64,
) -> Arc<App> {
    let cache = Arc::new(RecordsCache::default());
    if let Some(records) = records {
        cache.store(records, read_at);
    }
    Arc::new(App {
        admin: Arc::new(crate::admin::Admin {
            sign_in: Arc::new(crate::sign_in::SignIn {
                first_run: false,
                wizard: Arc::new(crate::first_run::WizardSession::default()),
                records: cache,
                sessions: Arc::new(Sessions::default()),
                delegations: Arc::new(crate::delegation::Delegations::default()),
                public_url: String::new(),
                clock: Arc::new(At(now)),
                bus: Arc::new(Bus::single(
                    "dashboard-1",
                    Arc::new(MemoryBackend::new()),
                    Arc::new(meridian_clock::SystemClock),
                )),
                oidc: None,
                directory: None,
                accounts: None,
                sign_in_failures: Default::default(),
                secure_cookies: true,
                deployment_id: "DEP-test".into(),
                custody: Arc::default(),
                health: Arc::default(),
                kit: None,
            }),
            plugins: None,
            registry: None,
            tickets: Arc::default(),
            prepared: Arc::default(),
            service_accounts: Arc::default(),
        }),
        bounds: Arc::default(),
        turns: Arc::default(),
    })
}

pub(in crate::tests::web) fn admins() -> AccessRecords {
    AccessRecords {
        user_groups: vec![UserGroup {
            user_group_id: "UG-1".into(),
            name: "Admins".into(),
            directory_groups: vec![],
            logins: vec![ADA.into()],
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

async fn get(app: Arc<App>, path: &str, cookie: Option<&str>) -> (StatusCode, String) {
    let mut request = Request::get(path);
    if let Some(cookie) = cookie {
        request = request.header(COOKIE, cookie);
    }
    let response = router(app)
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn a_dashboard_with_fresh_records_serves() {
    let app = app_with(Some(AccessRecords::default()), T0, T0);
    assert_eq!(get(app.clone(), "/", None).await.0, StatusCode::OK);
    assert_eq!(get(app, "/healthz", None).await.0, StatusCode::OK);
}

/// The review of C1 part 3, M2: a subscription to the store's
/// announcements the broker would not make is said in health, which still
/// serves.
#[tokio::test]
async fn announcements_not_heard_are_said_in_health_which_still_serves() {
    let app = app_with(Some(AccessRecords::default()), T0, T0);
    app.records
        .not_heard("the configuration store's announcements are not heard (refused)");
    let (status, body) = get(app, "/healthz", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("announcements are not heard (refused)"),
        "{body}"
    );
}

#[tokio::test]
async fn a_dashboard_past_the_ceiling_refuses_every_page_and_says_so() {
    let stale = || app_with(Some(AccessRecords::default()), T0, T0 + CEILING_NS + 1);
    let (status, body) = get(stale(), "/", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("over 10 minutes"));
    assert_eq!(
        get(stale(), "/healthz", None).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        get(stale(), "/sign-in", None).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn a_dashboard_that_has_never_read_serves_nothing() {
    assert_eq!(
        get(app_with(None, 0, T0), "/", None).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn without_a_directory_configured_sign_in_says_so() {
    let (status, body) = get(
        app_with(Some(AccessRecords::default()), T0, T0),
        "/sign-in",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("no directory is configured"));
}

#[tokio::test]
async fn a_signed_in_person_sees_what_the_records_give_them_now() {
    let app = app_with(Some(admins()), T0, T0);
    let key = app.sessions.start(ADA, "Ada <Park>", vec![], T0);
    let (status, body) = get(
        app.clone(),
        "/",
        Some(&format!("__Host-{SESSION_COOKIE}={key}")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("Ada &lt;Park&gt;"), "names are escaped");
    assert!(body.contains("href=\"/admin\" aria-label=\"Settings\""));

    // Withdrawn in the records: the same live session loses it at once,
    // because access is evaluated per request and never kept in a session.
    app.records.store(AccessRecords::default(), T0);
    let (_, after) = get(app, "/", Some(&format!("__Host-{SESSION_COOKIE}={key}"))).await;
    assert!(!after.contains("href=\"/admin\" aria-label=\"Settings\""));
}

#[test]
fn cookies_are_http_only_lax_and_secure_over_https() {
    let app = app_with(None, 0, T0);
    let value = set_cookie(&app, SIGN_IN_COOKIE, "k", "/callback", 60);
    let text = value.to_str().unwrap();
    assert!(text.contains("HttpOnly") && text.contains("SameSite=Lax") && text.contains("Secure"));
    // Prefixed, so no subdomain -- a plugin's page -- can set one for us.
    assert!(
        text.starts_with("__Host-meridian_signin=k; Path=/;"),
        "{text}"
    );
    assert!(!text.contains("Domain"), "{text}");
}

#[test]
fn over_plain_http_cookies_are_neither_secure_nor_prefixed() {
    let mut app = Arc::try_unwrap(app_with(None, 0, T0)).ok().unwrap();
    let sign_in = Arc::get_mut(&mut Arc::get_mut(&mut app.admin).expect("one reference").sign_in)
        .expect("one reference");
    sign_in.secure_cookies = false;
    let text = set_cookie(&app, SIGN_IN_COOKIE, "k", "/callback", 60);
    assert_eq!(
        text.to_str().unwrap(),
        "meridian_signin=k; Path=/callback; Max-Age=60; HttpOnly; SameSite=Lax"
    );
}

#[test]
fn over_https_an_unprefixed_cookie_is_not_ours() {
    // One a plugin's script set for the parent domain, beside nothing of ours.
    let app = app_with(None, 0, T0);
    let mut headers = HeaderMap::new();
    headers.insert(COOKIE, HeaderValue::from_static("meridian_session=tossed"));
    assert_eq!(cookie(&app, &headers, SESSION_COOKIE), None);
}

#[test]
fn a_cookie_is_read_by_name_among_others() {
    let mut headers = HeaderMap::new();
    headers.insert(
        COOKIE,
        HeaderValue::from_static("a=1; meridian_session=abc; b=2"),
    );
    assert_eq!(named(&headers, SESSION_COOKIE).as_deref(), Some("abc"));
    assert_eq!(named(&headers, "missing"), None);
}

// ── Signing in against a directory this deployment binds itself ────────────
//
// Decision 018. The sign-in page is here rather than at somebody else's
// address, which is what removes the second address and the issuer whose URL
// had to resolve from a pod and a browser at once.

fn app_with_a_directory() -> Arc<App> {
    let app = app_with(Some(admins()), T0, T0);
    let mut built = Arc::try_unwrap(app).ok().expect("one reference");
    let sign_in = Arc::get_mut(
        &mut Arc::get_mut(&mut built.admin)
            .expect("one reference")
            .sign_in,
    )
    .expect("one reference");
    sign_in.directory = Some(Arc::new(crate::directory::Directory {
        // No servers: every test here refuses before anything is dialled, and
        // a test that reached the network would be an e2e wearing a disguise.
        base_dn: "ou=people,dc=example,dc=org".into(),
        user_filter: "(uid={})".into(),
        group_attribute: "memberOf".into(),
        ..Default::default()
    }));
    Arc::new(built)
}

pub(crate) async fn body_of(response: Response) -> String {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("a body");
    String::from_utf8(bytes.to_vec()).expect("utf-8")
}

#[tokio::test]
async fn sign_in_serves_a_form_rather_than_sending_the_browser_away() {
    let response = router(app_with_a_directory())
        .oneshot(
            Request::builder()
                .uri("/sign-in")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("a response");

    // Not a redirect. There is nowhere to redirect to, and that absence is
    // the point of 018.
    assert_eq!(response.status(), StatusCode::OK);
    let page = body_of(response).await;
    assert!(page.contains("name=\"password\""), "{page}");
    assert!(page.contains("action=\"/sign-in\""), "{page}");
}

#[tokio::test]
async fn a_refused_sign_in_does_not_say_which_half_was_wrong() {
    // An empty password is refused before anything is dialled, which is what
    // lets this exercise the refusal without a server standing up.
    let response = router(app_with_a_directory())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/sign-in")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from("name=alice&password="))
                .unwrap(),
        )
        .await
        .expect("a response");

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let page = body_of(response).await;
    assert!(page.contains("were not accepted"), "{page}");
    // Naming the person back would confirm the name exists, which is how a
    // sign-in page becomes a way to enumerate a firm's staff.
    assert!(!page.contains("alice"), "{page}");
}

#[tokio::test]
async fn a_password_post_where_no_directory_is_bound_is_refused() {
    let response = router(app_with(Some(admins()), T0, T0))
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/sign-in")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from("name=alice&password=whatever"))
                .unwrap(),
        )
        .await
        .expect("a response");

    assert_ne!(response.status(), StatusCode::SEE_OTHER);
    let page = body_of(response).await;
    assert!(
        page.contains("does not sign people in with a password"),
        "{page}"
    );
}

// ── And the branch where this deployment holds the account ──────────────────

pub(crate) fn app_holding_ada() -> Arc<App> {
    let accounts = crate::accounts::InMemory::default();
    accounts
        .put(&crate::accounts::LocalAccount {
            name: "ada".into(),
            display_name: "Ada Park".into(),
            password_hash: crate::accounts::hash_password("correct horse battery").expect("hashed"),
            groups: vec!["Admins".into()],
            created_at_ns: T0,
            ..Default::default()
        })
        .expect("stored");

    let app = app_with(Some(admins()), T0, T0);
    let mut built = Arc::try_unwrap(app).ok().expect("one reference");
    let sign_in = Arc::get_mut(
        &mut Arc::get_mut(&mut built.admin)
            .expect("one reference")
            .sign_in,
    )
    .expect("one reference");
    sign_in.accounts = Some(Arc::new(accounts));
    Arc::new(built)
}

async fn posting(app: Arc<App>, body: &'static str) -> Response {
    router(app)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/sign-in")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .expect("a response")
}

#[tokio::test]
async fn the_right_password_starts_a_session() {
    let response = posting(app_holding_ada(), "name=ada&password=correct+horse+battery").await;

    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let cookie = response
        .headers()
        .get(SET_COOKIE)
        .expect("a session cookie")
        .to_str()
        .expect("ascii")
        .to_string();
    assert!(
        cookie.starts_with(&format!("__Host-{SESSION_COOKIE}=")),
        "{cookie}"
    );
}

#[tokio::test]
async fn a_locked_account_is_told_so_rather_than_refused() {
    let app = app_holding_ada();
    for _ in 0..crate::accounts::LOCK_AFTER {
        posting(Arc::clone(&app), "name=ada&password=not+it").await;
    }

    // Even with the right password, and said plainly: somebody locked out and
    // not told keeps trying and cannot tell it from a wrong password.
    let response = posting(app, "name=ada&password=correct+horse+battery").await;

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let page = body_of(response).await;
    assert!(page.contains("Too many attempts"), "{page}");
}

#[tokio::test]
async fn a_wrong_password_here_reads_as_it_does_on_the_other_branch() {
    let response = posting(app_holding_ada(), "name=ada&password=not+it").await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    // No session, checked on the headers. An earlier version of this looked
    // for the cookie's name in the page body, where a cookie never appears,
    // so it passed whatever the handler did.
    assert!(
        response.headers().get(SET_COOKIE).is_none(),
        "a refused sign-in set a cookie: {:?}",
        response.headers().get(SET_COOKIE)
    );

    let page = body_of(response).await;
    assert!(page.contains("were not accepted"), "{page}");
}

#[tokio::test]
async fn a_person_signing_in_sees_the_access_they_hold_now() {
    // The records this dashboard read last were read before the conductor
    // wrote ada's permission -- which is the order a first run goes in: the
    // dashboard restarts, reads, and the conductor writes the administrator
    // the wizard named a moment later. Records are read every 30 seconds, so
    // the administrator the wizard's last page told to sign in signed in and
    // was not one. Found on a fresh cluster, where the timing lands there.
    let app = app_holding_ada();
    app.records.store(AccessRecords::default(), T0);
    let mut now_held = admins();
    now_held.user_groups[0].logins = vec![meridian_access::local_login("ada")];
    app.bus.serve(crate::records::ACCESS_RECORDS, move |_| {
        Ok((
            "meridian.v1.AccessRecords".to_string(),
            now_held.encode_to_vec(),
        ))
    });

    let response = posting(Arc::clone(&app), "name=ada&password=correct+horse+battery").await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let cookie = response
        .headers()
        .get(SET_COOKIE)
        .expect("a session cookie")
        .to_str()
        .expect("ascii")
        .split(';')
        .next()
        .expect("a name and value")
        .to_string();

    let (_, page) = get(app, "/", Some(&cookie)).await;
    assert!(
        page.contains("href=\"/admin\" aria-label=\"Settings\""),
        "{page}"
    );
}
