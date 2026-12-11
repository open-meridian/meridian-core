//! Where a sign-in lands (access spec, "Where a sign-in lands"): an
//! ordinary sign-in returns to the page it was on, a page of this
//! dashboard's own, and never anywhere else.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header::LOCATION;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use tower::ServiceExt;

use super::again::{get_with, hint_for, signed_in, stand_in, through};
use super::{admins, app_holding_ada, app_with, body_of, T0};
use crate::admin::App;
use crate::router::router;

async fn post(app: &Arc<App>, body: &str) -> Response {
    router(Arc::clone(app))
        .oneshot(
            Request::post("/sign-in")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("a response")
}

fn landed(response: &Response) -> String {
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    response.headers()[LOCATION].to_str().unwrap().to_string()
}

/// Addresses no sign-in returns to, as a form or a query carries them:
/// another site, written every way a browser reads as one; a script; a
/// path that is not a path; and the sign-in's own steps.
const NOT_RETURNED_TO: &[&str] = &[
    "https%3A%2F%2Felsewhere.example%2Fadmin",
    "%2F%2Felsewhere.example",
    "%2F%5Celsewhere.example",
    "%2F%09%2Felsewhere.example",
    "%2Fadmin%0D%0ASet-Cookie%3A+x%3Dy",
    "javascript%3Aalert(1)",
    "admin",
    "%2Fsign-out",
    "%2Fsign-in%3Fagain",
    "%2Fcallback%3Fstate%3Dx",
    "%2Fsession%2Fwarning",
    "%2Fadmin+page",
    "",
];

#[tokio::test]
async fn a_password_sign_in_returns_to_the_page_it_was_on() {
    let app = app_holding_ada();
    let form =
        body_of(get_with(&app, "/sign-in?return_to=%2Fadmin%3Ftab%3Dplugins", "").await).await;
    assert!(
        form.contains("<input type=\"hidden\" name=\"return_to\" value=\"/admin?tab=plugins\">"),
        "{form}"
    );
    // A refused attempt keeps where it was going.
    let refused = post(
        &app,
        "name=ada&password=not+it&return_to=%2Fadmin%3Ftab%3Dplugins",
    )
    .await;
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    let refused = body_of(refused).await;
    assert!(
        refused.contains("name=\"return_to\" value=\"/admin?tab=plugins\""),
        "{refused}"
    );
    let signed_in = post(
        &app,
        "name=ada&password=correct+horse+battery&return_to=%2Fadmin%3Ftab%3Dplugins",
    )
    .await;
    assert_eq!(landed(&signed_in), "/admin?tab=plugins");
    // With nothing to return to, the home, as before.
    let home = post(&app, "name=ada&password=correct+horse+battery").await;
    assert_eq!(landed(&home), "/");
}

#[tokio::test]
async fn a_sign_in_returns_to_nothing_but_this_dashboards_own_pages() {
    let app = app_holding_ada();
    for asked in NOT_RETURNED_TO {
        let form = body_of(get_with(&app, &format!("/sign-in?return_to={asked}"), "").await).await;
        assert!(!form.contains("name=\"return_to\""), "{asked}: {form}");
        let signed_in = post(
            &app,
            &format!("name=ada&password=correct+horse+battery&return_to={asked}"),
        )
        .await;
        assert_eq!(landed(&signed_in), "/", "{asked}");
    }
}

#[tokio::test]
async fn a_directory_sign_in_returns_to_the_page_it_was_on() {
    let provider = stand_in().await;
    let (app, _) = through(&provider, "DEP-returning").await;
    let back = signed_in(&app, &provider, "/sign-in?return_to=%2Fadmin%23plugins", "").await;
    assert_eq!(landed(&back), "/admin#plugins");
    for asked in NOT_RETURNED_TO {
        let back = signed_in(&app, &provider, &format!("/sign-in?return_to={asked}"), "").await;
        assert_eq!(landed(&back), "/", "{asked}");
    }
    // Offered again by name first: the way on carries where it returns to.
    let hint = hint_for("apark-login-7");
    let page = body_of(get_with(&app, "/sign-in?return_to=%2Fadmin", &hint).await).await;
    assert!(
        page.contains("href=\"/sign-in?again&amp;return_to=%2Fadmin\""),
        "{page}"
    );
    let back = signed_in(&app, &provider, "/sign-in?again&return_to=%2Fadmin", &hint).await;
    assert_eq!(landed(&back), "/admin");
}

#[tokio::test]
async fn a_page_that_sends_its_reader_to_sign_in_says_which_page_it_was() {
    let app = app_with(Some(admins()), T0, T0);
    for (page, sent) in [
        (
            "/plugins/sample-1",
            "/sign-in?return_to=%2Fplugins%2Fsample-1",
        ),
        (
            "/bar?search=fx&instance=sample-1",
            "/sign-in?return_to=%2Fbar%3Fsearch%3Dfx%26instance%3Dsample-1",
        ),
    ] {
        let answer = get_with(&app, page, "").await;
        assert_eq!(answer.status(), StatusCode::SEE_OTHER, "{page}");
        assert_eq!(answer.headers()[LOCATION], sent, "{page}");
    }
}

#[tokio::test]
async fn every_sign_in_first_carries_the_page_it_was_on() {
    let app = app_with(Some(admins()), T0, T0);
    // An admin page met with no session: told to sign in first, by a link
    // that comes back to it, its query kept.
    let answer = get_with(&app, "/admin?tab=plugins", "").await;
    assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);
    let page = body_of(answer).await;
    assert!(
        page.contains("href=\"/sign-in?return_to=%2Fadmin%3Ftab%3Dplugins\""),
        "{page}"
    );
    // A plugin's page and its enter route, their level, tab and path kept.
    for (page, sent) in [
        (
            "/plugins/sample-1?level=manage&tab=settings",
            "/sign-in?return_to=%2Fplugins%2Fsample-1%3Flevel%3Dmanage%26tab%3Dsettings",
        ),
        (
            "/plugins/sample-1/enter?path=%2Forders&level=read",
            "/sign-in?return_to=%2Fplugins%2Fsample-1%2Fenter%3Fpath%3D%252Forders%26level%3Dread",
        ),
    ] {
        let answer = get_with(&app, page, "").await;
        assert_eq!(answer.status(), StatusCode::SEE_OTHER, "{page}");
        assert_eq!(answer.headers()[LOCATION], sent, "{page}");
    }
    // A form posted once the session is gone: back to the page it was on.
    let answer = router(Arc::clone(&app))
        .oneshot(
            Request::post("/delegations/d-1/revoke")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from("form_token=x"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(answer.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        answer.headers()[LOCATION],
        "/sign-in?return_to=%2Fdelegations"
    );
}
