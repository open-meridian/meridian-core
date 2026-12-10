//! What counts as a session's use, and the answers the visible page's
//! request and a script with no live session are given, on the dashboard
//! and every plugin host alike (decisions/015, amended 2026-12-09).

use axum::http::{HeaderMap, HeaderValue};

use super::{SESSION_ENDED_HEADER, TOUCH_AGAIN_NS};
use crate::terminal::Unavailable;

/// Whether a request is the person's use of their session (decisions/015,
/// amended 2026-12-09): a navigation, a request that says no
/// `Sec-Fetch-Mode`, and any that is not a GET or a HEAD. A script's read or
/// event stream -- a GET or HEAD whose mode is said and is not `navigate` --
/// is not. One test, for the dashboard and every plugin host alike.
pub fn touches(method: &axum::http::Method, headers: &HeaderMap) -> bool {
    let a_script = headers
        .get("sec-fetch-mode")
        .is_some_and(|mode| mode != "navigate");
    !(a_script && (method == axum::http::Method::GET || method == axum::http::Method::HEAD))
}

/// Where a visible page says it is visible, on the dashboard and on every
/// plugin host: a POST with no body, same-origin only, which touches the
/// session and answers when to send the next (decisions/015, amended
/// 2026-12-09).
pub const TOUCH_PATH: &str = "/.meridian/touch";

/// The warning as a page of its own, for the desktop's one small window per
/// deployment: reading it is not the person's use.
pub const WARNING_PATH: &str = "/session/warning";

/// Whether a request came from a page of the origin it was sent to, by its
/// Fetch Metadata: a plugin's host is the same site as the dashboard, not
/// the same origin.
pub fn same_origin(headers: &HeaderMap) -> bool {
    headers
        .get("sec-fetch-site")
        .is_some_and(|site| site == "same-origin")
}

/// Kept by no cache, as every answer about a session is.
fn no_store(mut response: axum::response::Response) -> axum::response::Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    response
}

/// The marked 401: no live session behind a script's request.
pub fn session_ended() -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let mut response = (
        axum::http::StatusCode::UNAUTHORIZED,
        axum::Json(serde_json::json!({ "error": "not signed in" })),
    )
        .into_response();
    response.headers_mut().insert(
        axum::http::HeaderName::from_static(SESSION_ENDED_HEADER),
        HeaderValue::from_static("true"),
    );
    no_store(response)
}

/// The touch route's answer: when the page sends the next, in ms.
pub fn touched() -> axum::response::Response {
    use axum::response::IntoResponse as _;
    no_store(
        axum::Json(serde_json::json!({ "again_in_ms": TOUCH_AGAIN_NS / 1_000_000 }))
            .into_response(),
    )
}

/// A request from anywhere but a page of this origin: refused, and nothing
/// moved.
pub fn not_from_here() -> axum::response::Response {
    use axum::response::IntoResponse as _;
    no_store(
        (
            axum::http::StatusCode::FORBIDDEN,
            axum::Json(serde_json::json!({"error": "sent from this origin's own pages only"})),
        )
            .into_response(),
    )
}

/// The sessions' table briefly away, with nothing held: try again shortly,
/// never "not signed in". A fixed sentence; what the driver said is the
/// log's.
pub fn unavailable(failed: &Unavailable) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    tracing::warn!(%failed, "a session could not be read");
    let mut response = (
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(serde_json::json!({
            "error": "temporarily_unavailable",
            "error_description": Unavailable::SENTENCE,
        })),
    )
        .into_response();
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        HeaderValue::from_static("5"),
    );
    no_store(response)
}
