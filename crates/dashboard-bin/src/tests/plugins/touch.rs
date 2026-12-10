//! The visible page's request on a plugin's host (decisions/015, amended
//! 2026-12-09): it touches the dashboard session the host's session came
//! from, written through, and is never relayed to the plugin.

use super::*;
use crate::session::{SessionStore as _, TOUCH_PATH};

async fn touch(h: &Harness, cookies: &[String], site: Option<&str>) -> Answer {
    let mut request = HttpRequest::post(TOUCH_PATH).header(HOST, PLUGIN_HOST);
    if let Some(site) = site {
        request = request.header("sec-fetch-site", site);
    }
    if !cookies.is_empty() {
        request = request.header(COOKIE, cookies.join("; "));
    }
    let response = router(Arc::clone(&h.app))
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Answer {
        status,
        headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    }
}

fn last_seen(h: &Harness) -> i64 {
    let stores = h.stores.as_ref().expect("kept in a table");
    stores
        .sessions
        .kept(&crate::terminal::hashed(&h.session))
        .unwrap()
        .expect("the session's row")
        .last_seen_at_ns
}

#[tokio::test]
async fn a_visible_plugin_page_touches_the_dashboard_session_it_came_from() {
    let h = harness_full(&[INSTANCE], None, Some(Stores::default())).await;
    let plugin_session = entered(&h).await;
    let before = last_seen(&h);
    let reached = h.reached.lock().unwrap().len();
    let answer = touch(&h, &[plugin_session], Some("same-origin")).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    assert_eq!(answer.headers["cache-control"], "no-store");
    let body: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(body["again_in_ms"], 300_000);
    assert!(last_seen(&h) > before, "written through to the table");
    assert_eq!(
        h.reached.lock().unwrap().len(),
        reached,
        "never the plugin's"
    );
}

#[tokio::test]
async fn a_plugin_hosts_touch_from_another_origin_is_refused_and_moves_nothing() {
    let h = harness_full(&[INSTANCE], None, Some(Stores::default())).await;
    let plugin_session = entered(&h).await;
    let before = last_seen(&h);
    for site in [Some("same-site"), Some("cross-site"), None] {
        let answer = touch(&h, std::slice::from_ref(&plugin_session), site).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{site:?}");
    }
    assert_eq!(last_seen(&h), before);
}

#[tokio::test]
async fn a_plugin_hosts_touch_with_no_session_is_the_marked_401() {
    let h = harness(&[INSTANCE]).await;
    let answer = touch(&h, &[], Some("same-origin")).await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    assert_eq!(answer.headers[SESSION_ENDED_HEADER], "true");
}

fn held_use(h: &Harness) -> i64 {
    h.app
        .sessions
        .peek(&h.session, h.app.clock.now_ns())
        .unwrap()
        .expect("live")
        .last_seen_at_ns
}

async fn page(h: &Harness, plugin_session: &str, mode: &str) -> StatusCode {
    let request = HttpRequest::get("/holdings")
        .header(HOST, PLUGIN_HOST)
        .header("sec-fetch-mode", mode)
        .header(COOKIE, plugin_session);
    router(Arc::clone(&h.app))
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn a_scripts_read_on_a_plugin_host_does_not_touch_the_dashboard_session() {
    let h = harness(&[INSTANCE]).await;
    let plugin_session = entered(&h).await;
    let before = held_use(&h);
    assert_eq!(page(&h, &plugin_session, "cors").await, StatusCode::OK);
    assert_eq!(held_use(&h), before, "a script's GET");
    assert_eq!(page(&h, &plugin_session, "navigate").await, StatusCode::OK);
    assert!(held_use(&h) > before, "a navigation");
}
