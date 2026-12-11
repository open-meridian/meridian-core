//! The dashboard's router: its pages and its MCP surface, composed with
//! what every request passes through on its way to either.

use std::sync::Arc;

use axum::http::HeaderValue;
use axum::response::Response;
use axum::Router;

use crate::admin::App;

pub fn router(app: Arc<App>) -> Router {
    crate::web::routes(&app)
        .merge(crate::mcp::routes())
        .with_state(Arc::clone(&app))
        // The route each request matched, for its timing line (ruling 798).
        .route_layer(axum::middleware::from_fn(crate::timing::named))
        // Each request in its caller's turn (section 10a's fair shares).
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&app),
            crate::fair::in_turn,
        ))
        // A page that answered "Sign in first" links the sign-in back to
        // itself (the access spec, "Where a sign-in lands").
        .layer(axum::middleware::from_fn(
            crate::admin::sign_in_first_from_here,
        ))
        // The dashboard's pages are framed by nobody but itself: a plugin's
        // page, on a host below this one, could otherwise frame the admin
        // portal under something of its own and have a click land on it.
        .layer(axum::middleware::map_response(framed_only_here))
        // A CLI this does not serve is told so before any terminal path
        // reads what it sent (W6.13).
        .layer(axum::middleware::from_fn(
            crate::admin::terminal::cli_version,
        ))
        // Outermost, so a request for a plugin's host meets none of the
        // dashboard's pages, whatever its path.
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&app.admin),
            crate::plugins::on_plugin_host,
        ))
        // Outermost of all: each request's timing line (ruling 798), a
        // plugin's host's included.
        .layer(axum::middleware::from_fn_with_state(
            app,
            crate::timing::timed,
        ))
}

async fn framed_only_here(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::X_FRAME_OPTIONS,
        HeaderValue::from_static("SAMEORIGIN"),
    );
    headers
        .entry(axum::http::header::CONTENT_SECURITY_POLICY)
        .or_insert(HeaderValue::from_static("frame-ancestors 'self'"));
    response
}
