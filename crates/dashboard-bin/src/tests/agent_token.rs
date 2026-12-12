//! The agent token (contract 31; v32 item 19), through the real sidecar and
//! the dashboard's handler on one bus, and the token at this router's
//! `/mcp`: issued only inside the person's own page request, for ten
//! minutes, with no refresh token; refused outside one, for another
//! instance, on an act assertion, on a request that came through a
//! delegation, for an instance declaring no agent, and to a person who has
//! not connected it (with where to connect); revocation refusing the next
//! call; the token in no log line.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, HOST, LOCATION};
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
    StatementKind, SubjectKind,
};
use meridian_sidecar::front_door::Verifier;
use meridian_sidecar::{Contract, Identity, Sidecar, REFUSAL_METADATA};
use prost::Message;
use serde_json::{json, Value};
use tonic::{Code, Request, Status};
use tower::ServiceExt;

use crate::accounts::Accounts as _;
use crate::admin::App;
use crate::delegation::{
    CallsOf, Client, Covers, Delegation, DelegationChange, DelegationStore, Delegations, Grant,
    InMemory, Refusal as Refused, Registration, Resource, Token, ToolCall, DAY_NS,
};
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
const PASSWORD: &str = "correct horse battery";

struct Harness {
    app: Arc<App>,
    sidecar: Arc<Sidecar>,
    key: SigningKey,
    /// Whether the instance's version declares an agent.
    declares: Arc<AtomicBool>,
    /// Whether the catalogue answers.
    catalogue_fails: Arc<AtomicBool>,
    /// The dashboard's clock, which a test moves on.
    clock: Arc<Ahead>,
}

fn now() -> i64 {
    SystemClock.now_ns()
}

/// The dashboard's clock: the system's, moved on by what a test says.
#[derive(Default)]
struct Ahead(AtomicI64);

impl Clock for Ahead {
    fn now_ns(&self) -> i64 {
        SystemClock.now_ns() + self.0.load(Ordering::SeqCst)
    }
}

/// Ada, as the dashboard's records list her.
fn ada_records() -> AccessRecords {
    AccessRecords {
        people: vec![SignInRecord {
            subject: ADA.into(),
            display_name: "Ada".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// The conductor's catalogue: desk-1 launched from desk 1.0.0, whose
/// declaration carries an agent while `declares` holds; refusing while
/// `fails` does.
fn catalogue(bus: &Bus, declares: Arc<AtomicBool>, fails: Arc<AtomicBool>) {
    bus.serve(crate::catalogue::PLUGIN_CATALOGUE, move |envelope| {
        if fails.load(Ordering::SeqCst) {
            return Err("the configuration store is away".into());
        }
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
    harness_keeping(Delegations::default()).await
}

/// The harness, its delegations kept by `delegations`.
async fn harness_keeping(delegations: Delegations) -> Harness {
    harness_of(delegations, None).await
}

/// The harness, its delegations kept by `delegations`, signing people in
/// through `directory` where one is given.
async fn harness_of(
    delegations: Delegations,
    directory: Option<crate::directory::Directory>,
) -> Harness {
    let key = SigningKey::from_bytes(&rand::random());
    // One bus: the sidecar sends as desk-1, and the dashboard answers it.
    let bus = Arc::new(Bus::single(
        INSTANCE,
        Arc::new(MemoryBackend::new()),
        Arc::new(SystemClock),
    ));
    let declares = Arc::new(AtomicBool::new(true));
    let catalogue_fails = Arc::new(AtomicBool::new(false));
    catalogue(&bus, Arc::clone(&declares), Arc::clone(&catalogue_fails));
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
    records.store(ada_records(), now());
    // Ada's account, which she signs in with to consent.
    let accounts = crate::accounts::InMemory::default();
    accounts
        .put(&crate::accounts::LocalAccount {
            name: "ada".into(),
            display_name: "Ada".into(),
            password_hash: crate::accounts::hash_password(PASSWORD).expect("hashed"),
            created_at_ns: now(),
            ..Default::default()
        })
        .expect("stored");
    let clock = Arc::new(Ahead::default());
    let app = Arc::new(App {
        admin: Arc::new(crate::admin::Admin {
            sign_in: Arc::new(crate::sign_in::SignIn {
                first_run: false,
                wizard: Arc::new(crate::first_run::WizardSession::default()),
                records,
                sessions: Arc::default(),
                delegations: Arc::new(delegations),
                public_url: String::new(),
                clock: Arc::clone(&clock) as Arc<dyn Clock>,
                bus: Arc::clone(&bus),
                oidc: None,
                directory: directory.map(Arc::new),
                accounts: Some(Arc::new(accounts)),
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
        catalogue_fails,
        clock,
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
    // The plugin is told in words alone: the facts ride beside the status.
    assert!(
        !status.message().contains("facts=") && !status.message().contains("[refusal-reason"),
        "{status:?}"
    );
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
    // And at /mcp itself, ten minutes and a second on, the records read then.
    h.clock.0.store(601 * SECOND_NS, Ordering::SeqCst);
    h.app.records.store(ada_records(), h.clock.now_ns());
    let (status, said) = mcp(&h.app, &issued.access_token).await;
    assert_eq!(status, 401, "{said}");
    assert_eq!(said["reason"], "expired", "{said}");
    h.clock.0.store(0, Ordering::SeqCst);
    h.app.records.store(ada_records(), now());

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
    let observed = Arc::new(Mutex::new(Vec::<String>::new()));
    let token = runtime.block_on(async {
        let h = harness().await;
        // What the timing lines and the bus's call telemetry are made of:
        // every call's topic and time.
        let seen = Arc::clone(&observed);
        h.app.bus.observe_calls(Arc::new(move |topic, _, took| {
            seen.lock().unwrap().push(format!("{topic} {took:?}"));
        }));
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
    let observed = observed.lock().unwrap().join("\n");
    assert!(
        observed.contains(crate::agent_token::ISSUE_AGENT_TOKEN),
        "the call is in the telemetry: {observed}"
    );
    assert!(
        !observed.contains(&token[4..]),
        "the token is in the telemetry"
    );
}

// ── The person's consent, at the `connect_url` a refusal carries ──────────

/// An answer over HTTP: its status, where it sends the browser, its body.
async fn http(app: &Arc<App>, request: HttpRequest<Body>) -> (u16, Option<String>, String) {
    let response = router(Arc::clone(app)).oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let location = response
        .headers()
        .get(LOCATION)
        .map(|to| to.to_str().unwrap().to_string());
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, location, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn get(app: &Arc<App>, path: &str) -> (u16, Option<String>, String) {
    http(
        app,
        HttpRequest::get(path)
            .header(HOST, DASHBOARD)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn post(app: &Arc<App>, path: &str, form: String) -> (u16, Option<String>, String) {
    http(
        app,
        HttpRequest::post(path)
            .header(HOST, DASHBOARD)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(form))
            .unwrap(),
    )
    .await
}

fn hidden(page: &str, name: &str) -> String {
    let marker = format!("name=\"{name}\" value=\"");
    let start = page
        .find(&marker)
        .unwrap_or_else(|| panic!("no {name} in {page}"))
        + marker.len();
    page[start..start + page[start..].find('"').unwrap()].to_string()
}

/// Where the refusal of a page request says Ada connects desk-1's agent.
async fn told_to_connect(h: &Harness) -> String {
    let ada = page(&h.key, ADA, INSTANCE, 0, |_| {});
    let status = ask(h, Some(&ada), None).await.expect_err("not connected");
    match refusal(&status).facts.and_then(|facts| facts.kind) {
        Some(Facts::DelegationRequired(facts)) => facts.connect_url,
        other => panic!("connect_url carried, not {other:?}: {status:?}"),
    }
}

/// Ada follows `connect_url`, is answered the sign-in page as for any
/// client, and signs in: what she is answered then.
async fn signed_in_at(app: &Arc<App>, connect_url: &str) -> (u16, String) {
    let (status, sent_to, page) = get(app, connect_url).await;
    assert_eq!((status, sent_to), (200, None), "{connect_url}: {page}");
    assert!(page.contains("Sign in to allow a client"), "{page}");
    let id = hidden(&page, "authorize");
    let (status, _, page) = post(
        app,
        "/sign-in",
        format!("name=ada&password=correct+horse+battery&authorize={id}"),
    )
    .await;
    (status, page)
}

/// Ada follows `connect_url` and signs in: the consent page, its request
/// and its confirm.
async fn consenting(app: &Arc<App>, connect_url: &str) -> (String, String, String) {
    let (status, page) = signed_in_at(app, connect_url).await;
    assert_eq!(status, 200, "{page}");
    (hidden(&page, "request"), hidden(&page, "confirm"), page)
}

async fn agent_client(h: &Harness) -> Option<crate::delegation::Client> {
    h.app.delegations.client("mdc_agent.desk-1").await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_person_following_connect_url_consents_and_no_code_is_sent_anywhere() {
    let h = harness().await;
    let connect_url = told_to_connect(&h).await;
    let (request, confirm, page) = consenting(&h.app, &connect_url).await;
    assert!(
        page.contains("The agent of the plugin <strong>desk-1</strong>"),
        "{page}"
    );
    let (status, sent_to, page) = post(
        &h.app,
        "/oauth/authorize",
        format!("request={request}&confirm={confirm}&decision=allow&covers=everything&days=30"),
    )
    .await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(sent_to, None, "nothing is sent anywhere");
    assert!(page.contains("desk-1's agent is connected"), "{page}");
    assert!(!page.contains("code="), "{page}");
    // The next page request is issued a token, honoured at /mcp.
    let ada = page_assertion(&h);
    let issued = ask(&h, Some(&ada), None).await.expect("issued");
    let (status, said) = mcp(&h.app, &issued.access_token).await;
    assert_eq!(status, 200, "{said}");
    // The same answer twice: the authorisation is spent.
    let (status, _, _) = post(
        &h.app,
        "/oauth/authorize",
        format!("request={request}&confirm={confirm}&decision=allow&covers=everything&days=30"),
    )
    .await;
    assert_eq!(status, 400);
}

fn page_assertion(h: &Harness) -> CallerAssertion {
    page(&h.key, ADA, INSTANCE, 0, |_| {})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_person_who_declines_connects_nothing_and_is_sent_nowhere() {
    let h = harness().await;
    let connect_url = told_to_connect(&h).await;
    let (request, confirm, _) = consenting(&h.app, &connect_url).await;
    let (status, sent_to, page) = post(
        &h.app,
        "/oauth/authorize",
        format!("request={request}&confirm={confirm}&decision=deny&covers=everything&days=30"),
    )
    .await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(sent_to, None);
    assert!(page.contains("Not connected"), "{page}");
    let status = ask(&h, Some(&page_assertion(&h)), None)
        .await
        .expect_err("still not connected");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::DelegationRequired as i32
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_swept_agent_client_is_registered_again_at_consent_and_at_the_next_issue() {
    let h = harness().await;
    let connect_url = told_to_connect(&h).await;
    assert!(
        agent_client(&h).await.is_some(),
        "registered at the first issue"
    );
    // A day and more on, nobody consented: swept.
    h.app.delegations.sweep(now() + 2 * DAY_NS).await.unwrap();
    assert!(agent_client(&h).await.is_none(), "swept");
    // The day-old connect_url still leads to the sign-in and the consent,
    // which registers it again once Ada has signed in.
    let (_, _, page) = consenting(&h.app, &connect_url).await;
    assert!(
        page.contains("The agent of the plugin <strong>desk-1</strong>"),
        "{page}"
    );
    assert!(
        agent_client(&h).await.is_some(),
        "registered again at the consent"
    );
    // Swept again, and the next page request registers it again.
    h.app.delegations.sweep(now() + 2 * DAY_NS).await.unwrap();
    assert!(agent_client(&h).await.is_none(), "swept");
    assert_eq!(told_to_connect(&h).await, connect_url);
    assert!(
        agent_client(&h).await.is_some(),
        "registered again at the issue"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_id_for_an_instance_with_no_agent_registers_nothing() {
    let h = harness().await;
    h.declares.store(false, Ordering::SeqCst);
    for typed in [
        "/oauth/authorize?client_id=mdc_agent.desk-1",
        "/oauth/authorize?client_id=mdc_agent.ops-9",
        "/oauth/authorize?client_id=mdc_agent.Not%20One",
        "/oauth/authorize?client_id=mdc_agent.",
    ] {
        // Answered as for any agent before the sign-in (G6); told after it.
        let (status, page) = signed_in_at(&h.app, typed).await;
        assert_eq!(status, 400, "{typed}: {page}");
        assert!(page.contains("no agent to connect"), "{page}");
    }
    assert!(agent_client(&h).await.is_none());
    let status = ask(&h, Some(&page_assertion(&h)), None)
        .await
        .expect_err("no agent declared");
    assert_eq!(refusal(&status).fields, vec!["declaration.agent"]);
    assert!(agent_client(&h).await.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_assertion_buys_no_time_past_ten_minutes_from_its_page_request() {
    let h = harness().await;
    connected(&h, ADA).await;
    // Asked 50 seconds into the assertion's minute.
    let kept = page(&h.key, ADA, INSTANCE, 50 * SECOND_NS, |_| {});
    let issued = ask(&h, Some(&kept), None).await.expect("issued");
    assert!(
        issued.expires_in_seconds <= 550,
        "{}",
        issued.expires_in_seconds
    );
    let lapsed = h
        .app
        .delegations
        .check(
            &issued.access_token,
            Resource::Mcp,
            None,
            now() + 551 * SECOND_NS,
        )
        .await
        .unwrap();
    assert_eq!(lapsed.unwrap_err(), Refused::Expired);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tool_calls_assertion_is_refused_naming_its_tool() {
    let h = harness().await;
    connected(&h, ADA).await;
    // As the dashboard calls a tool route for a prepared change: a page's
    // assertion naming the tool, through no delegation.
    let tool_call = page(&h.key, ADA, INSTANCE, 0, |claims| {
        claims.tool_name = "book_order".into();
    });
    let status = ask(&h, Some(&tool_call), None).await.expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(refusal(&status).fields, vec!["page_assertion.tool_name"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_accounts_assertion_is_refused_naming_its_kind() {
    let h = harness().await;
    connected(&h, ADA).await;
    let robot = page(&h.key, "SA-desk-1-bot", INSTANCE, 0, |claims| {
        claims.subject_kind = SubjectKind::ServiceAccount as i32;
    });
    let status = ask(&h, Some(&robot), None).await.expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(refusal(&status).fields, vec!["page_assertion.subject_kind"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn records_past_their_bound_issue_nothing() {
    let h = harness().await;
    connected(&h, ADA).await;
    // Read eleven minutes ago, past the ten every request allows.
    h.app
        .records
        .store(ada_records(), now() - 11 * 60 * SECOND_NS);
    let status = ask(&h, Some(&page_assertion(&h)), None)
        .await
        .expect_err("refused");
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::DatabaseUnavailable as i32
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_catalogue_unread_is_unavailable_with_no_reason_and_a_retry_after_of_one() {
    let h = harness().await;
    connected(&h, ADA).await;
    h.catalogue_fails.store(true, Ordering::SeqCst);
    // As the dashboard answers it on the bus.
    let refused = crate::agent_token::issue(
        &h.app,
        INSTANCE,
        IssueAgentTokenRequest {
            page_assertion: Some(page_assertion(&h)),
        },
    )
    .await
    .expect_err("refused");
    assert_eq!(
        meridian_bus::read_refusal_status(&refused).map(|(status, fields, _)| (status, fields)),
        Some((meridian_bus::RefusalStatus::Unavailable, Vec::new())),
        "{refused}"
    );
    assert_eq!(meridian_bus::refusal_retry_after(&refused), Some(1));
    // And at the plugin: UNAVAILABLE, with no reason.
    let status = ask(&h, Some(&page_assertion(&h)), None)
        .await
        .expect_err("refused");
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    let said = refusal(&status);
    assert_eq!((said.reason, said.retry_after_seconds), (0, 1), "{said:?}");
}

// ── The second review's points (G1, G2, G5, G6) ───────────────────────────

/// G6: before anybody signs in, the GET answers every `mdc_agent.` ID alike
/// -- an instance running an agent, an ID naming no instance, one naming
/// nothing, the catalogue away -- and registers nothing; the agent check
/// runs once a person has signed in.
#[tokio::test(flavor = "multi_thread")]
async fn before_sign_in_every_agent_id_is_answered_alike_and_nothing_is_registered() {
    let h = harness().await;
    for typed in [
        "mdc_agent.desk-1",
        "mdc_agent.ops-9",
        "mdc_agent.Not%20One",
        "mdc_agent.",
    ] {
        let (status, sent_to, page) =
            get(&h.app, &format!("/oauth/authorize?client_id={typed}")).await;
        assert_eq!((status, sent_to), (200, None), "{typed}: {page}");
        assert!(
            page.contains("Sign in to allow a client"),
            "{typed}: {page}"
        );
    }
    h.catalogue_fails.store(true, Ordering::SeqCst);
    let (status, _, page) = get(&h.app, "/oauth/authorize?client_id=mdc_agent.desk-1").await;
    assert_eq!(
        status, 200,
        "the catalogue is not read before a sign-in: {page}"
    );
    assert!(
        agent_client(&h).await.is_none(),
        "nothing registered before a sign-in"
    );
}

/// G1: the client registered at the first issue, a day ago less a minute
/// when Ada signs in, is swept before she presses Allow: Allow registers it
/// again before spending her authorisation, and the agent is connected.
#[tokio::test(flavor = "multi_thread")]
async fn allow_registers_the_agents_client_again_where_the_sweep_took_it_after_sign_in() {
    let h = harness().await;
    let connect_url = told_to_connect(&h).await;
    let registered = now();
    let at = |offset_ns: i64| {
        h.clock.0.store(offset_ns, Ordering::SeqCst);
        h.app.records.store(ada_records(), h.clock.now_ns());
    };
    at(DAY_NS - 60 * SECOND_NS);
    let (request, confirm, _) = consenting(&h.app, &connect_url).await;
    // The day is out: nobody consented to it, so the sweep removes it.
    h.app
        .delegations
        .sweep(registered + DAY_NS + SECOND_NS)
        .await
        .unwrap();
    assert!(agent_client(&h).await.is_none(), "swept");
    at(DAY_NS + 60 * SECOND_NS);
    let (status, sent_to, page) = post(
        &h.app,
        "/oauth/authorize",
        format!("request={request}&confirm={confirm}&decision=allow&covers=everything&days=30"),
    )
    .await;
    assert_eq!((status, sent_to), (200, None), "{page}");
    assert!(page.contains("desk-1's agent is connected"), "{page}");
    let client = agent_client(&h).await.expect("registered again at Allow");
    assert!(client.consented);
    assert!(h
        .app
        .delegations
        .standing(ADA, "mdc_agent.desk-1", h.clock.now_ns())
        .await
        .unwrap()
        .is_some_and(|delegation| delegation.live(h.clock.now_ns())));
}

/// G2 (requirement 7): an agent token issued on a delegation reads the
/// person again, as `/oauth/token` does: their groups now are the
/// delegation's, and a person no longer found has it revoked and is told to
/// connect again.
#[tokio::test(flavor = "multi_thread")]
async fn an_issue_reads_the_person_again_and_revokes_a_delegation_whose_person_is_gone() {
    let h = harness().await;
    let ada = connected(&h, ADA).await;
    // Ada is put in the desk group since she consented.
    h.app
        .accounts
        .as_ref()
        .expect("accounts")
        .put(&crate::accounts::LocalAccount {
            name: "ada".into(),
            display_name: "Ada".into(),
            password_hash: crate::accounts::hash_password(PASSWORD).expect("hashed"),
            groups: vec!["desk".into()],
            created_at_ns: now(),
            ..Default::default()
        })
        .expect("stored");
    ask(&h, Some(&page_assertion(&h)), None)
        .await
        .expect("issued");
    let read = h.app.delegations.delegation(&ada).await.unwrap().unwrap();
    assert_eq!(read.directory_groups, vec!["desk".to_string()]);
    // Bea's delegation, whose account this deployment no longer holds.
    let bea = connected(&h, BEA).await;
    let status = ask(&h, Some(&page(&h.key, BEA, INSTANCE, 0, |_| {})), None)
        .await
        .expect_err("refused: Bea is no longer found");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::DelegationRequired as i32,
        "{status:?}"
    );
    let gone = h.app.delegations.delegation(&bea).await.unwrap().unwrap();
    assert!(gone.revoked.is_some(), "revoked");
}

/// What the delegations' table's driver says while one of its calls is
/// away: never a reader's (batch o, o3).
const DRIVER_SAID: &str = "connection to 10.0.0.7 reset by the table's host";

/// The delegations' table in memory, whose call named in `away` fails with
/// the driver's words.
#[derive(Default)]
struct Switched {
    kept: InMemory,
    away: Mutex<&'static str>,
}

macro_rules! switched {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
        impl DelegationStore for Switched {
            $(fn $name(&self, $($arg: $ty),*) -> $ret {
                if *self.away.lock().unwrap() == stringify!($name) {
                    return Err(DRIVER_SAID.into());
                }
                self.kept.$name($($arg),*)
            })*
        }
    };
}

switched! {
    register(client: &Client, max: usize) -> Result<bool, String>;
    client(client_id: &str) -> Result<Option<Client>, String>;
    grant(grant: &Grant, now_ns: i64) -> Result<Delegation, String>;
    delegation(id: &str) -> Result<Option<Delegation>, String>;
    issue(token: &Token) -> Result<(), String>;
    token(fingerprint: &str) -> Result<Option<Token>, String>;
    spend(fingerprint: &str, now_ns: i64) -> Result<bool, String>;
    revoke(id: &str, by: &str, why: &str, now_ns: i64) -> Result<bool, String>;
    revoke_person(subject: &str, by: &str, why: &str, now_ns: i64) -> Result<usize, String>;
    of_person(subject: &str, now_ns: i64) -> Result<Vec<Delegation>, String>;
    holders(now_ns: i64) -> Result<Vec<(String, String, usize)>, String>;
    used(id: &str, now_ns: i64) -> Result<(), String>;
    refused(id: &str, why: &str, now_ns: i64) -> Result<(), String>;
    backfill_acting(id: &str, acting: &[String], now_ns: i64) -> Result<(), String>;
    narrowed() -> Result<Vec<Delegation>, String>;
    rewrite(id: &str, from: &Covers, to: &Covers, now_ns: i64) -> Result<bool, String>;
    changes(id: &str) -> Result<Vec<DelegationChange>, String>;
    groups_read(id: &str, groups: &[String], now_ns: i64) -> Result<(), String>;
    signed_in(subject: &str, groups: &[String], now_ns: i64) -> Result<(), String>;
    sweep(now_ns: i64) -> Result<(), String>;
    removals_owed(now_ns: i64) -> Result<usize, String>;
    record_call(call: &ToolCall) -> Result<(), String>;
    calls(of: &CallsOf, limit: usize) -> Result<Vec<ToolCall>, String>;
}

/// A page refusing for now: 503, in the fixed sentence, and never the
/// driver's words.
fn refused_for_now(status: u16, page: &str) {
    assert_eq!(status, 503, "{page}");
    assert!(page.contains("could not be read just now"), "{page}");
    assert!(!page.contains(DRIVER_SAID), "the driver's words: {page}");
}

/// G5: the consent's two error pages -- the client not read, the consent
/// not kept -- say the store is away in the fixed sentence, never what its
/// driver said.
#[tokio::test(flavor = "multi_thread")]
async fn the_consents_error_pages_never_show_the_stores_words() {
    let table = Arc::new(Switched::default());
    let h = harness_keeping(Delegations::keeping(
        Arc::clone(&table) as Arc<dyn DelegationStore>
    ))
    .await;
    let connect_url = told_to_connect(&h).await;
    // The client not read, once Ada has signed in.
    *table.away.lock().unwrap() = "client";
    let (status, page) = signed_in_at(&h.app, &connect_url).await;
    refused_for_now(status, &page);
    // The consent not kept, at Allow.
    *table.away.lock().unwrap() = "";
    let (request, confirm, _) = consenting(&h.app, &connect_url).await;
    *table.away.lock().unwrap() = "grant";
    let (status, _, page) = post(
        &h.app,
        "/oauth/authorize",
        format!("request={request}&confirm={confirm}&decision=allow&covers=everything&days=30"),
    )
    .await;
    refused_for_now(status, &page);
}

// ── The third review's points (F1 to F4) ──────────────────────────────────

/// F1 and F4: the person read again at the issue, from a directory that
/// answers as a test says.
mod directory;

/// F2: a refusal for now once Ada has signed in -- the catalogue unread --
/// comes before her authorisation is marked signed in, so its "try again"
/// is true: the same sign-in again reaches the consent.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_for_now_after_the_sign_in_leaves_the_authorisation_to_sign_in_to_again() {
    let h = harness().await;
    let connect_url = told_to_connect(&h).await;
    let (status, _, page) = get(&h.app, &connect_url).await;
    assert_eq!(status, 200, "{page}");
    let signing_in = format!(
        "name=ada&password=correct+horse+battery&authorize={}",
        hidden(&page, "authorize")
    );
    h.catalogue_fails.store(true, Ordering::SeqCst);
    let (status, _, page) = post(&h.app, "/sign-in", signing_in.clone()).await;
    assert_eq!(status, 503, "{page}");
    assert!(page.contains("try again"), "{page}");
    h.catalogue_fails.store(false, Ordering::SeqCst);
    let (status, _, page) = post(&h.app, "/sign-in", signing_in).await;
    assert_eq!(status, 200, "tried again: {page}");
    assert!(
        page.contains("The agent of the plugin <strong>desk-1</strong>"),
        "{page}"
    );
}

/// F3: the consent page, the person's delegations unread, says the store
/// is away in the fixed sentence, never what its driver said.
#[tokio::test(flavor = "multi_thread")]
async fn the_consent_page_never_shows_the_stores_words_when_the_persons_delegations_are_unread() {
    let table = Arc::new(Switched::default());
    let h = harness_keeping(Delegations::keeping(
        Arc::clone(&table) as Arc<dyn DelegationStore>
    ))
    .await;
    let connect_url = told_to_connect(&h).await;
    *table.away.lock().unwrap() = "of_person";
    let (status, page) = signed_in_at(&h.app, &connect_url).await;
    refused_for_now(status, &page);
}

// ── A registered client's two error pages (C3 part 6) ─────────────────────

/// A client registered as the CLI registers, coming back to `BACK`.
async fn registered(h: &Harness) -> String {
    let asked = Registration {
        name: "meridian on ada-laptop".into(),
        redirect_uris: vec![BACK.into()],
        software_id: "meridian-cli".into(),
    };
    let client = h.app.delegations.register(asked, now()).await.unwrap();
    client.expect("registered").client_id
}

const BACK: &str = "http://127.0.0.1:53682/callback";

/// Where a registered client sends the person to authorise it.
fn authorising(client_id: &str) -> String {
    let encoded = |value: &str| -> String {
        value
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                    (b as char).to_string()
                }
                other => format!("%{other:02X}"),
            })
            .collect()
    };
    format!(
        "/oauth/authorize?response_type=code&client_id={client_id}&redirect_uri={}\
         &code_challenge=E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM\
         &code_challenge_method=S256&state=st-1&resource={}",
        encoded(BACK),
        encoded(&format!("https://{DASHBOARD}/terminal")),
    )
}

/// `/oauth/authorize`, the client unread: the store is away in the fixed
/// sentence, never what its driver said.
#[tokio::test(flavor = "multi_thread")]
async fn an_authorisation_whose_client_is_unread_never_shows_the_stores_words() {
    let table = Arc::new(Switched::default());
    let h = harness_keeping(Delegations::keeping(
        Arc::clone(&table) as Arc<dyn DelegationStore>
    ))
    .await;
    let client_id = registered(&h).await;
    *table.away.lock().unwrap() = "client";
    let (status, _, page) = get(&h.app, &authorising(&client_id)).await;
    refused_for_now(status, &page);
}

/// The consent to a registered client, not kept at Allow: the store is
/// away in the fixed sentence, never what its driver said.
#[tokio::test(flavor = "multi_thread")]
async fn a_consent_to_a_registered_client_not_kept_never_shows_the_stores_words() {
    let table = Arc::new(Switched::default());
    let h = harness_keeping(Delegations::keeping(
        Arc::clone(&table) as Arc<dyn DelegationStore>
    ))
    .await;
    let client_id = registered(&h).await;
    let (request, confirm, _) = consenting(&h.app, &authorising(&client_id)).await;
    *table.away.lock().unwrap() = "grant";
    let (status, _, page) = post(
        &h.app,
        "/oauth/authorize",
        format!("request={request}&confirm={confirm}&decision=allow&covers=everything&days=30"),
    )
    .await;
    refused_for_now(status, &page);
}
