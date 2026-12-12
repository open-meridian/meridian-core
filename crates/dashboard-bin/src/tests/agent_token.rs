//! The agent token (contract 31; v32 item 19), through the real sidecar and
//! the dashboard's handler on one bus, and the token at this router's
//! `/mcp`: issued only inside the person's own page request, for ten
//! minutes, with no refresh token; refused outside one, for another
//! instance, on an act assertion, on a request that came through a
//! delegation, for an instance declaring no agent, and to a person who has
//! not connected it (with where to connect); revocation refusing the next
//! call; the token in no log line.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::http::header::{AUTHORIZATION, HOST};
use axum::http::Request as HttpRequest;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer as _, SigningKey};
use meridian_bus::{Bus, MemoryBackend};
use meridian_clock::SystemClock;
use meridian_domain::v1::{
    AccessRecords, PluginCatalogue, PluginLaunch, PluginLaunchState, PluginMetadata, PluginVersion,
    ReadPluginCatalogueRequest, SignInRecord,
};
use meridian_pb::v1::refusal_facts::Kind as Facts;
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::{
    ActClaims, AgentDeclaration, CallerAssertion, CallerClaims, IssueAgentTokenReply,
    IssueAgentTokenRequest, PluginDeclaration, Refusal, RefusalReason, RegisterRequest,
    StatementKind,
};
use meridian_sidecar::front_door::Verifier;
use meridian_sidecar::{Contract, Identity, Sidecar, REFUSAL_METADATA};
use prost::Message;
use serde_json::{json, Value};
use tonic::{Code, Request, Status};
use tower::ServiceExt;

use crate::admin::App;
use crate::delegation::{Covers, Grant, Refusal as Refused, Resource, DAY_NS};
use crate::plugins::Plugins;
use crate::records::RecordsCache;
use crate::router::router;
use crate::signing::Signer;
use crate::Clock;

const INSTANCE: &str = "desk-1";
const KEY_ID: &str = "dashboard-2026-12-0a1b2c3d";
const ADA: &str = "local|ada";
const BEA: &str = "local|bea";
const DASHBOARD: &str = "meridian.test:8443";
const SECOND_NS: i64 = 1_000_000_000;

struct Harness {
    app: Arc<App>,
    sidecar: Arc<Sidecar>,
    key: SigningKey,
    /// Whether the instance's version declares an agent.
    declares: Arc<AtomicBool>,
}

fn now() -> i64 {
    SystemClock.now_ns()
}

/// The conductor's catalogue: desk-1 launched from desk 1.0.0, whose
/// declaration carries an agent while `declares` holds.
fn catalogue(bus: &Bus, declares: Arc<AtomicBool>) {
    bus.serve(crate::catalogue::PLUGIN_CATALOGUE, move |envelope| {
        let asked = ReadPluginCatalogueRequest::decode(&envelope.payload[..]).unwrap();
        let launch = PluginLaunch {
            instance_id: INSTANCE.into(),
            name: "desk".into(),
            version: "1.0.0".into(),
            state: PluginLaunchState::Launched as i32,
            ..Default::default()
        };
        let version = PluginVersion {
            metadata: Some(PluginMetadata {
                name: "desk".into(),
                version: "1.0.0".into(),
                declaration: Some(PluginDeclaration {
                    agent: declares
                        .load(Ordering::SeqCst)
                        .then_some(AgentDeclaration {}),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let held = PluginCatalogue {
            launches: vec![launch],
            versions: if asked.launches_only {
                Vec::new()
            } else {
                vec![version]
            },
            ..Default::default()
        };
        Ok(("meridian.v1.PluginCatalogue".into(), held.encode_to_vec()))
    });
}

async fn harness() -> Harness {
    let key = SigningKey::from_bytes(&rand::random());
    // One bus: the sidecar sends as desk-1, and the dashboard answers it.
    let bus = Arc::new(Bus::single(
        INSTANCE,
        Arc::new(MemoryBackend::new()),
        Arc::new(SystemClock),
    ));
    let declares = Arc::new(AtomicBool::new(true));
    catalogue(&bus, Arc::clone(&declares));
    bus.serve("platform.config.query.read-plugin-configuration", |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            meridian_domain::v1::PluginConfiguration::default().encode_to_vec(),
        ))
    });
    let contract = Contract::parse("topic\tkind\tpublisher\tsubscriber\n", "name\tkind\n").unwrap();
    let sidecar = Arc::new(
        Sidecar::under(
            &contract,
            Arc::clone(&bus),
            "dep-local-1",
            Identity::new(INSTANCE, vec![]),
        )
        .with_verifier(Arc::new(Verifier::holding(
            INSTANCE,
            KEY_ID,
            key.verifying_key(),
        ))),
    );
    let reply = sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.admitted, "{}", reply.refusal_reason);
    let plugins = Plugins::new(
        &format!("https://{DASHBOARD}"),
        "http://{instance}.sidecars.invalid:9",
        Signer::holding(KEY_ID, key.clone()),
    )
    .unwrap();
    let records = Arc::new(RecordsCache::default());
    records.store(
        AccessRecords {
            people: vec![SignInRecord {
                subject: ADA.into(),
                display_name: "Ada".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
        now(),
    );
    let app = Arc::new(App {
        admin: Arc::new(crate::admin::Admin {
            sign_in: Arc::new(crate::sign_in::SignIn {
                first_run: false,
                wizard: Arc::new(crate::first_run::WizardSession::default()),
                records,
                sessions: Arc::default(),
                delegations: Arc::new(crate::delegation::Delegations::default()),
                public_url: String::new(),
                clock: Arc::new(SystemClock),
                bus: Arc::clone(&bus),
                oidc: None,
                directory: None,
                accounts: None,
                sign_in_failures: Default::default(),
                secure_cookies: true,
                deployment_id: String::new(),
                custody: Arc::default(),
                health: Arc::default(),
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
    });
    crate::agent_token::serve(Arc::clone(&app.admin));
    Harness {
        app,
        sidecar,
        key,
        declares,
    }
}

/// The dashboard's page assertion for `subject` on `audience`, issued
/// `age_ns` ago, changed by `with`.
fn page(
    key: &SigningKey,
    subject: &str,
    audience: &str,
    age_ns: i64,
    with: impl FnOnce(&mut CallerClaims),
) -> CallerAssertion {
    let issued = now() - age_ns;
    let mut claims = CallerClaims {
        subject: subject.into(),
        display_name: subject.trim_start_matches("local|").into(),
        audience_instance_id: audience.into(),
        issued_at_ns: issued,
        expires_at_ns: issued + 60 * SECOND_NS,
        assertion_id: format!("a-{issued}-{subject}"),
        ..Default::default()
    };
    with(&mut claims);
    signed(key, claims.encode_to_vec())
}

fn signed(key: &SigningKey, claims: Vec<u8>) -> CallerAssertion {
    CallerAssertion {
        signature: key.sign(&claims).to_bytes().to_vec(),
        claims,
        key_id: KEY_ID.into(),
    }
}

/// The plugin's call, carrying `carried` as its `meridian-caller` and
/// setting `set` as the request's own `page_assertion`.
async fn ask(
    h: &Harness,
    carried: Option<&CallerAssertion>,
    set: Option<CallerAssertion>,
) -> Result<IssueAgentTokenReply, Status> {
    let mut request = Request::new(IssueAgentTokenRequest {
        page_assertion: set,
    });
    if let Some(assertion) = carried {
        request.metadata_mut().insert(
            "meridian-caller",
            URL_SAFE_NO_PAD
                .encode(assertion.encode_to_vec())
                .parse()
                .unwrap(),
        );
    }
    h.sidecar
        .issue_agent_token(request)
        .await
        .map(|reply| reply.into_inner())
}

fn refusal(status: &Status) -> Refusal {
    Refusal::decode(
        status
            .metadata()
            .get_bin(REFUSAL_METADATA)
            .expect("a refusal rides beside the status")
            .to_bytes()
            .unwrap(),
    )
    .unwrap()
}

/// Ada connects desk-1's agent: her delegation to its client, as her consent
/// at the dashboard makes it.
async fn connected(h: &Harness, subject: &str) -> String {
    let at = now();
    let client = h
        .app
        .delegations
        .agent_client(INSTANCE, at)
        .await
        .unwrap()
        .unwrap();
    h.app
        .delegations
        .grant(
            Grant {
                subject: subject.into(),
                display_name: subject.into(),
                client_id: client.client_id,
                covers: Covers::everything(),
                directory_groups: vec![],
                expires_at_ns: at + 30 * DAY_NS,
            },
            at,
        )
        .await
        .unwrap()
        .id
}

async fn mcp(app: &Arc<App>, bearer: &str) -> (u16, Value) {
    let request = HttpRequest::builder()
        .method("POST")
        .uri("/mcp")
        .header(HOST, DASHBOARD)
        .header("content-type", "application/json")
        .header(AUTHORIZATION, format!("Bearer {bearer}"))
        .body(Body::from(
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string(),
        ))
        .unwrap();
    let response = router(Arc::clone(app)).oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn assertion_refused(answered: Result<IssueAgentTokenReply, Status>, naming: &str) {
    let status = answered.expect_err("refused");
    assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::AssertionRefused as i32,
        "{status:?}"
    );
    assert!(status.message().contains(naming), "{status:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn outside_a_page_request_nothing_is_issued() {
    let h = harness().await;
    connected(&h, ADA).await;
    // No page request: the plugin as itself.
    assertion_refused(ask(&h, None, None).await, "meridian-caller");
    // Its own page_assertion set and nothing carried: still none.
    let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
    assertion_refused(ask(&h, None, Some(ada)).await, "meridian-caller");
    // A page request that has ended: its assertion past its 60 seconds.
    let old = page(&h.key, ADA, INSTANCE, 2 * 60 * SECOND_NS, |_| {});
    assertion_refused(ask(&h, Some(&old), None).await, "date");
    // Another instance's page request.
    let theirs = page(&h.key, ADA, "ops-1", 0, |_| {});
    assertion_refused(ask(&h, Some(&theirs), None).await, "ops-1");
    // Not the dashboard's signature.
    let forged = page(
        &SigningKey::from_bytes(&rand::random()),
        ADA,
        INSTANCE,
        0,
        |_| {},
    );
    assertion_refused(ask(&h, Some(&forged), None).await, "");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_act_assertion_or_a_page_claim_of_another_kind_is_refused_naming_it() {
    let h = harness().await;
    connected(&h, ADA).await;
    let at = now();
    let act = signed(
        &h.key,
        ActClaims {
            statement_kind: StatementKind::Act as i32,
            subject: ADA.into(),
            audience_instance_id: INSTANCE.into(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    assertion_refused(ask(&h, Some(&act), None).await, "an act assertion");
    let scope_kind = page(&h.key, ADA, INSTANCE, 0, |claims| {
        claims.statement_kind = StatementKind::Scope as i32;
    });
    assertion_refused(ask(&h, Some(&scope_kind), None).await, "a scope statement");
    // And at the dashboard again, were a sidecar to send one.
    let refused = crate::agent_token::issue(
        &h.app,
        INSTANCE,
        IssueAgentTokenRequest {
            page_assertion: Some(act),
        },
    )
    .await
    .expect_err("refused");
    assert_eq!(
        meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
        Some(RefusalReason::AssertionRefused as i32),
        "{refused} at {at}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_came_through_a_delegation_is_refused_naming_its_delegation() {
    let h = harness().await;
    connected(&h, ADA).await;
    let through = page(&h.key, ADA, INSTANCE, 0, |claims| {
        claims.delegation_id = "DLG-claude".into();
        claims.client_name = "Claude".into();
        claims.tool_name = "read_blotter".into();
    });
    let status = ask(&h, Some(&through), None).await.expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(
        refusal(&status).fields,
        vec!["page_assertion.delegation_id"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_instance_declaring_no_agent_is_refused_naming_the_declaration() {
    let h = harness().await;
    h.declares.store(false, Ordering::SeqCst);
    let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
    let status = ask(&h, Some(&ada), None).await.expect_err("refused");
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(refusal(&status).fields, vec!["declaration.agent"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_person_who_has_not_connected_the_agent_is_told_where_to() {
    let h = harness().await;
    let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
    let status = ask(&h, Some(&ada), None).await.expect_err("refused");
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    let refused = refusal(&status);
    assert_eq!(refused.reason, RefusalReason::DelegationRequired as i32);
    match refused.facts.and_then(|facts| facts.kind) {
        Some(Facts::DelegationRequired(facts)) => {
            assert_eq!(
                facts.connect_url,
                "/oauth/authorize?client_id=mdc_agent.desk-1"
            );
            assert!(facts.connect_url.starts_with('/'));
        }
        other => panic!("connect_url carried, not {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_ten_minutes_with_no_refresh_and_revocation_refuses_its_next_call() {
    let h = harness().await;
    let delegation = connected(&h, ADA).await;
    let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
    let issued = ask(&h, Some(&ada), None).await.expect("issued");
    let asked_at = now();
    assert!(issued.access_token.starts_with("mda_"));
    assert!(
        (599..=600).contains(&issued.expires_in_seconds),
        "{}",
        issued.expires_in_seconds
    );
    assert_eq!(crate::agent_token::AGENT_TOKEN_LIFE_SECONDS, 600);
    assert_eq!(issued.mcp_url, "", "the deployment's own /mcp");
    let standing = h
        .app
        .delegations
        .delegation(&delegation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(issued.delegation_expires_at_ns, standing.expires_at_ns);

    // Honoured at /mcp, on Ada's delegation to desk-1's agent.
    let (status, said) = mcp(&h.app, &issued.access_token).await;
    assert_eq!(status, 200, "{said}");
    // Lapsed past its ten minutes; there is nothing to refresh it with.
    let lapsed = h
        .app
        .delegations
        .check(
            &issued.access_token,
            Resource::Mcp,
            None,
            asked_at + 600 * SECOND_NS + SECOND_NS,
        )
        .await
        .unwrap();
    assert_eq!(lapsed.unwrap_err(), Refused::Expired);

    // Ada revokes it: the very next call is refused.
    h.app
        .delegations
        .revoke(&delegation, ADA, "not today", now())
        .await
        .unwrap();
    let (status, said) = mcp(&h.app, &issued.access_token).await;
    assert_eq!(status, 401, "{said}");
    assert_eq!(said["reason"], "revoked", "{said}");
    // And the next page request is told to connect again.
    let again = page(&h.key, ADA, INSTANCE, 0, |_| {});
    let status = ask(&h, Some(&again), None).await.expect_err("refused");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::DelegationRequired as i32
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_page_assertion_the_plugin_sets_is_replaced_by_the_one_its_request_carries() {
    let h = harness().await;
    connected(&h, ADA).await;
    let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
    let bea = page(&h.key, BEA, INSTANCE, 0, |_| {});
    // Bea has no delegation: were hers believed, this would be refused.
    let issued = ask(&h, Some(&ada), Some(bea.clone()))
        .await
        .expect("issued");
    let on = h
        .app
        .delegations
        .check(&issued.access_token, Resource::Mcp, None, now())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        on.subject, ADA,
        "the token is on the carried person's delegation"
    );
    // And Bea's own request, carrying hers, is told to connect.
    let status = ask(&h, Some(&bea), Some(ada)).await.expect_err("refused");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::DelegationRequired as i32
    );
}

/// Every event's and span's fields, on whichever thread they are logged.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<String>>>);

struct Visit<'a>(&'a mut String);

impl tracing::field::Visit for Visit<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl Lines {
    fn push(&self, record: impl FnOnce(&mut Visit<'_>)) {
        let mut line = String::new();
        record(&mut Visit(&mut line));
        self.0.lock().unwrap().push(line);
    }
}

impl tracing::Subscriber for Lines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        self.push(|visit| span.record(visit));
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        self.push(|visit| values.record(visit));
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        self.push(|visit| event.record(visit));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn the_token_is_in_no_log_line_the_sidecar_or_the_dashboard_writes() {
    let lines = Lines::default();
    let dispatch = tracing::Dispatch::new(lines.clone());
    let on_each = dispatch.clone();
    // Every thread the runtime starts -- its workers and the blocking pool
    // the bus answers on -- logs here.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(move || std::mem::forget(tracing::dispatcher::set_default(&on_each)))
        .build()
        .unwrap();
    let _held = tracing::dispatcher::set_default(&dispatch);
    let token = runtime.block_on(async {
        let h = harness().await;
        connected(&h, ADA).await;
        let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
        let issued = ask(&h, Some(&ada), None).await.expect("issued");
        let (status, _) = mcp(&h.app, &issued.access_token).await;
        assert_eq!(status, 200);
        issued.access_token
    });
    let logged = lines.0.lock().unwrap().join("\n");
    assert!(
        logged.contains("an agent token issued"),
        "the issue is logged: {logged}"
    );
    assert!(!logged.contains(&token), "the token was logged: {logged}");
    assert!(
        !logged.contains(&token[4..]),
        "part of the token was logged"
    );
}
