//! The visible page's request on a plugin's host (decisions/015, amended
//! 2026-12-09): a POST with no body to [`TOUCH_PATH`], same-origin only,
//! which touches the dashboard session the host's session came from,
//! written through at once. A delegation's page has no idle clock: answered,
//! and nothing moved. Answered here and never relayed to the plugin.

use axum::http::{HeaderMap, Method};
use axum::response::Response;

use super::{not_now, signed_out, Came};
use crate::session::{self, Sessions};

pub use crate::session::TOUCH_PATH;

/// The host's answer to its touch route, or None for any other request.
pub fn answer(
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    came: Option<&Came>,
    sessions: &Sessions,
    now_ns: i64,
) -> Option<Response> {
    if path != TOUCH_PATH || method != Method::POST {
        return None;
    }
    if !session::same_origin(headers) {
        return Some(session::not_from_here());
    }
    Some(match came {
        None => signed_out(),
        Some(Came::Delegation(_)) => session::touched(),
        Some(Came::Browser(hash)) => match sessions.touch_through_hashed(hash, now_ns) {
            Ok(Some(_)) => session::touched(),
            Ok(None) => signed_out(),
            Err(unavailable) => not_now(&unavailable),
        },
    })
}
