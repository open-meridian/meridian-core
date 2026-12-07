//! `/metrics`: a component's metrics for a Prometheus scraper, on a port of
//! its own, opened only where the deployment's admin names one. It answers
//! `GET /metrics` and nothing else.

use std::net::{Ipv4Addr, SocketAddr};

use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::openmetrics::CONTENT_TYPE;
use crate::Telemetry;

/// The listener, serving until it is stopped or dropped with its runtime.
pub struct Listening {
    /// Where it listens.
    pub address: SocketAddr,
    task: JoinHandle<std::io::Result<()>>,
}

impl Listening {
    /// Stops serving and closes the socket.
    pub fn stop(self) {
        self.task.abort();
    }
}

/// Serves `/metrics` on `telemetry`'s port, on every interface, where its
/// settings name one; `None`, and no socket opened, where they do not.
pub async fn listen(telemetry: &Telemetry) -> std::io::Result<Option<Listening>> {
    let Some(port) = telemetry.settings().metrics_port else {
        return Ok(None);
    };
    let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await?;
    serve(telemetry.clone(), listener).map(Some)
}

/// Serves `/metrics` on a socket already bound.
pub fn serve(telemetry: Telemetry, listener: TcpListener) -> std::io::Result<Listening> {
    let address = listener.local_addr()?;
    let app = Router::new()
        .route("/metrics", get(move || scrape(telemetry.clone())))
        .fallback(|| async { StatusCode::NOT_FOUND });
    let task = tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(Listening { address, task })
}

async fn scrape(telemetry: Telemetry) -> impl IntoResponse {
    match telemetry.render() {
        Ok(text) => ([(header::CONTENT_TYPE, CONTENT_TYPE)], text).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
