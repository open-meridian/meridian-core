//! The delegations' table away: a terminal path and `/mcp` refuse for now,
//! 503, in a fixed sentence -- what the store's driver said is the log's,
//! never a reader's (batch o, o3).

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::header::{AUTHORIZATION, HOST};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use tower::ServiceExt;

use crate::admin::terminal::caller_of;
use crate::admin::App;
use crate::delegation::{
    CallsOf, Client, Covers, Delegation, DelegationChange, DelegationStore, Delegations, Grant,
    Token, ToolCall, ACCESS_PREFIX,
};
use crate::router::router;
use crate::tests::web::app_holding_ada;

/// What the store's driver says while it is away.
const AWAY: &str = "the delegations' table is away";

/// A delegations' table that is away, every read and write failing.
struct Away;

impl DelegationStore for Away {
    fn register(&self, _: &Client, _: usize) -> Result<bool, String> {
        Err(AWAY.into())
    }
    fn client(&self, _: &str) -> Result<Option<Client>, String> {
        Err(AWAY.into())
    }
    fn grant(&self, _: &Grant, _: i64) -> Result<Delegation, String> {
        Err(AWAY.into())
    }
    fn delegation(&self, _: &str) -> Result<Option<Delegation>, String> {
        Err(AWAY.into())
    }
    fn issue(&self, _: &Token) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn token(&self, _: &str) -> Result<Option<Token>, String> {
        Err(AWAY.into())
    }
    fn spend(&self, _: &str, _: i64) -> Result<bool, String> {
        Err(AWAY.into())
    }
    fn revoke(&self, _: &str, _: &str, _: &str, _: i64) -> Result<bool, String> {
        Err(AWAY.into())
    }
    fn revoke_person(&self, _: &str, _: &str, _: &str, _: i64) -> Result<usize, String> {
        Err(AWAY.into())
    }
    fn of_person(&self, _: &str, _: i64) -> Result<Vec<Delegation>, String> {
        Err(AWAY.into())
    }
    fn holders(&self, _: i64) -> Result<Vec<(String, String, usize)>, String> {
        Err(AWAY.into())
    }
    fn used(&self, _: &str, _: i64) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn refused(&self, _: &str, _: &str, _: i64) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn backfill_acting(&self, _: &str, _: &[String], _: i64) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn narrowed(&self) -> Result<Vec<Delegation>, String> {
        Err(AWAY.into())
    }
    fn rewrite(&self, _: &str, _: &Covers, _: &Covers, _: i64) -> Result<bool, String> {
        Err(AWAY.into())
    }
    fn changes(&self, _: &str) -> Result<Vec<DelegationChange>, String> {
        Err(AWAY.into())
    }
    fn groups_read(&self, _: &str, _: &[String], _: i64) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn signed_in(&self, _: &str, _: &[String], _: i64) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn sweep(&self, _: i64) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn removals_owed(&self, _: i64) -> Result<usize, String> {
        Err(AWAY.into())
    }
    fn record_call(&self, _: &ToolCall) -> Result<(), String> {
        Err(AWAY.into())
    }
    fn calls(&self, _: &CallsOf, _: usize) -> Result<Vec<ToolCall>, String> {
        Err(AWAY.into())
    }
}

/// A dashboard whose delegations are kept in a table that is away.
fn away() -> Arc<App> {
    let mut built = Arc::try_unwrap(app_holding_ada())
        .ok()
        .expect("one reference");
    let admin = Arc::get_mut(&mut built.admin).expect("one reference");
    let sign_in = Arc::get_mut(&mut admin.sign_in).expect("one reference");
    sign_in.delegations = Arc::new(Delegations::keeping(Arc::new(Away)));
    Arc::new(built)
}

/// A 503 refusing for now, in the fixed sentence and not the store's words.
async fn refused_for_now(answer: axum::response::Response) {
    assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
    let said: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(said["error"], "temporarily_unavailable");
    assert_eq!(
        said["error_description"],
        crate::terminal::Unavailable::SENTENCE
    );
    assert!(!said.to_string().contains(AWAY), "{said}");
}

#[tokio::test]
async fn a_terminal_path_says_the_delegations_table_away_in_a_fixed_sentence() {
    let app = away();
    let probed = Arc::clone(&app);
    let routes = router(app).route(
        "/terminal/probe",
        get(move |headers: HeaderMap| async move {
            match caller_of(&probed, &headers).await {
                Ok(caller) => caller.person.subject.into_response(),
                Err(refusal) => *refusal,
            }
        }),
    );
    let answer = routes
        .oneshot(
            Request::get("/terminal/probe")
                .header(AUTHORIZATION, format!("Bearer {ACCESS_PREFIX}anything"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    refused_for_now(answer).await;
}

#[tokio::test]
async fn mcp_says_the_delegations_table_away_in_a_fixed_sentence() {
    let answer = router(away())
        .oneshot(
            Request::post("/mcp")
                .header(HOST, "meridian.test:8443")
                .header("content-type", "application/json")
                .header(AUTHORIZATION, format!("Bearer {ACCESS_PREFIX}anything"))
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    refused_for_now(answer).await;
}
