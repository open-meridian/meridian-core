//! The agent's access token, the dashboard's half (contract 31; v32 item 19;
//! the agent-token spec, sections 1.3 and 1.4): the row
//! PluginRequestsAgentToken on `platform.config.command.issue-agent-token`,
//! which a sidecar sends as itself for the instance it serves, carrying the
//! page assertion of the person's request it was handed, stamped.
//!
//! **What is checked**, in order, refusing at the first that fails:
//!
//! - rule 1: the page assertion is this dashboard's own statement -- signed by its
//!   key, a page's, for the sending instance, in date (its own 60 seconds:
//!   the spec's point 5, as recommended; nothing here knows whether the
//!   person's request is still open) -- else UNAUTHENTICATED,
//!   REFUSAL_REASON_ASSERTION_REFUSED;
//! - rule 1a: it did not itself come through a delegation (an MCP tool call's
//!   claims name one): PERMISSION_DENIED naming
//!   `page_assertion.delegation_id`, so an outside client's delegation
//!   never buys a token on the person's delegation to the agent;
//! - rule 2: the instance is launched from a version declaring an agent
//!   (`PluginDeclaration.agent`): FAILED_PRECONDITION naming
//!   `declaration.agent`. Its client, named for the instance, is found or
//!   registered ([`crate::delegation::Delegations::agent_client`]);
//! - rule 3: the person holds a live delegation to that client -- made, not
//!   lapsed, not revoked, its directory groups in bound, as every `/mcp`
//!   request checks -- else FAILED_PRECONDITION,
//!   REFUSAL_REASON_DELEGATION_REQUIRED, carrying `connect_url`, where the
//!   person connects it, an absolute path on this dashboard's origin;
//! - rule 4: an access token for `/mcp` on that delegation is minted, for
//!   [`AGENT_TOKEN_LIFE_SECONDS`] or until the delegation lapses if sooner,
//!   kept by its fingerprint alone in the delegations' token table, with no
//!   refresh token.
//!
//! **Revoking the delegation refuses the next call** the token makes:
//! `/mcp` reads the delegation on every request.
//!
//! **No record kind of its own** (the spec's point 6, as recommended): the
//! token's row and the delegation's last use are what is kept. The token is
//! in no log line here.

use std::sync::Arc;
use std::time::Duration;

use meridian_bus::RefusalStatus;
use meridian_domain::v1::{Envelope, PluginLaunchState, ReadPluginCatalogueRequest};
use meridian_pb::v1::refusal_facts::Kind as Facts;
use meridian_pb::v1::{
    ActClaims, CallerClaims, DelegationRequiredFacts, IssueAgentTokenReply, IssueAgentTokenRequest,
    RefusalFacts, RefusalReason, StatementKind,
};
use prost::Message;

use crate::admin::Admin;
use crate::delegation::{Resource, ACCESS_NS};

/// PluginRequestsAgentToken (W6.19).
pub const ISSUE_AGENT_TOKEN: &str = "platform.config.command.issue-agent-token";

/// The agent token's life (`constants.tsv`'s AGENT_TOKEN_LIFE_SECONDS; the
/// roadmap's "ten minutes", ruled): an access token's, the delegation
/// spec's bound.
pub const AGENT_TOKEN_LIFE_SECONDS: u32 = (ACCESS_NS / 1_000_000_000) as u32;

/// A page assertion's longest life, and the clocks' allowance either side,
/// as every sidecar checks them.
const LIFETIME_NS: i64 = 60 * 1_000_000_000;
const SKEW_NS: i64 = 5 * 1_000_000_000;

/// Where a person connects an instance's agent: the consent at
/// `/oauth/authorize` for the client the deployment registered for it.
pub fn connect_url(client_id: &str) -> String {
    format!("/oauth/authorize?client_id={client_id}")
}

/// The kind of statement an assertion's claims are, by their first signed
/// field: a page's (`CallerClaims`, unset read as a page's), or an act's or a
/// scope's (their field 1).
fn statement_kind(claims: &[u8]) -> StatementKind {
    if let Ok(page) = CallerClaims::decode(claims) {
        return match StatementKind::try_from(page.statement_kind) {
            Ok(StatementKind::Unspecified) | Ok(StatementKind::Page) => StatementKind::Page,
            Ok(other) => other,
            Err(_) => StatementKind::Unspecified,
        };
    }
    ActClaims::decode(claims)
        .ok()
        .and_then(|act| StatementKind::try_from(act.statement_kind).ok())
        .unwrap_or(StatementKind::Unspecified)
}

fn assertion_refused(words: impl std::fmt::Display) -> String {
    meridian_bus::refusal(RefusalReason::AssertionRefused as i32, words)
}

fn unavailable(failed: impl std::fmt::Display) -> String {
    tracing::error!(%failed, "an agent token could not be issued: the store did not answer");
    meridian_bus::refusal(
        RefusalReason::DatabaseUnavailable as i32,
        crate::terminal::Unavailable::SENTENCE,
    )
}

/// Answer the row on the bus, from now on.
pub fn serve(app: Arc<Admin>) {
    let answering = Arc::clone(&app);
    app.bus.serve(ISSUE_AGENT_TOKEN, move |envelope: Envelope| {
        let instance = envelope
            .meta
            .as_ref()
            .map(|meta| meta.publisher_instance_id.clone())
            .unwrap_or_default();
        if !crate::plugins::is_instance(&instance) {
            return Err(meridian_bus::refusal_with_status(
                RefusalStatus::PermissionDenied,
                &[],
                "an agent token is issued to a plugin instance's sidecar",
            ));
        }
        let asked = IssueAgentTokenRequest::decode(&envelope.payload[..]).map_err(|failed| {
            meridian_bus::refusal_with_status(
                RefusalStatus::InvalidArgument,
                &[],
                format!("the request did not read: {failed}"),
            )
        })?;
        // Off the async runtime already: the bus runs each handler on the
        // blocking pool.
        let reply =
            tokio::runtime::Handle::current().block_on(issue(&answering, &instance, asked))?;
        Ok((
            "meridian.v1.IssueAgentTokenReply".to_string(),
            reply.encode_to_vec(),
        ))
    });
}

/// The person's page assertion checked as this dashboard's own statement
/// for `instance` (rules 1 and 1a), its claims; or the refusal as the bus
/// carries it.
fn vouched(
    app: &Admin,
    instance: &str,
    asked: &IssueAgentTokenRequest,
) -> Result<CallerClaims, String> {
    let Some(assertion) = asked.page_assertion.as_ref() else {
        return Err(assertion_refused(
            "the request carries no page assertion: a token is issued only inside a person's \
             page request",
        ));
    };
    let kind = statement_kind(&assertion.claims);
    if kind != StatementKind::Page {
        return Err(assertion_refused(format!(
            "the page assertion is {} in its place",
            match kind {
                StatementKind::Act => "an act assertion",
                StatementKind::Scope => "a scope statement",
                _ => "a statement of no known kind",
            }
        )));
    }
    let Some(plugins) = app.plugins.as_ref() else {
        return Err(assertion_refused(
            "this dashboard serves no plugin pages, so it made no page assertion",
        ));
    };
    plugins
        .signer
        .signed_here(assertion)
        .map_err(|why| assertion_refused(format!("the page assertion: {why}")))?;
    let claims = CallerClaims::decode(assertion.claims.as_slice()).map_err(|failed| {
        assertion_refused(format!("the page assertion does not read: {failed}"))
    })?;
    let now = app.clock.now_ns();
    if claims.audience_instance_id != instance {
        return Err(assertion_refused(format!(
            "the page assertion is for {}, not {instance}",
            claims.audience_instance_id
        )));
    }
    if claims.expires_at_ns - claims.issued_at_ns > LIFETIME_NS
        || now > claims.expires_at_ns + SKEW_NS
        || now + SKEW_NS < claims.issued_at_ns
    {
        return Err(assertion_refused(
            "the page assertion is out of date: a token is asked within the person's page \
             request",
        ));
    }
    if claims.subject.is_empty() {
        return Err(assertion_refused("the page assertion names nobody"));
    }
    if !claims.delegation_id.is_empty() {
        return Err(meridian_bus::refusal_with_status(
            RefusalStatus::PermissionDenied,
            &["page_assertion.delegation_id".into()],
            "page_assertion.delegation_id: the request came through a client's delegation, and \
             an agent token is issued only for a person's own page request at the dashboard",
        ));
    }
    Ok(claims)
}

/// Whether `instance` is launched from a version that declares an agent.
async fn declares_an_agent(app: &Admin, instance: &str) -> Result<bool, String> {
    let launches = crate::catalogue::pages_within(
        app,
        ReadPluginCatalogueRequest {
            launches_only: true,
            ..Default::default()
        },
        Duration::from_secs(3),
    )
    .await?;
    let Some(launch) = launches.launches.into_iter().find(|launch| {
        launch.instance_id == instance && launch.state == PluginLaunchState::Launched as i32
    }) else {
        return Ok(false);
    };
    let versions = crate::catalogue::pages_within(
        app,
        ReadPluginCatalogueRequest {
            name: launch.name.clone(),
            version: launch.version.clone(),
            ..Default::default()
        },
        Duration::from_secs(3),
    )
    .await?;
    Ok(versions.versions.iter().any(|version| {
        version.metadata.as_ref().is_some_and(|metadata| {
            metadata.name == launch.name
                && metadata.version == launch.version
                && metadata
                    .declaration
                    .as_ref()
                    .is_some_and(|declaration| declaration.agent.is_some())
        })
    }))
}

/// PluginRequestsAgentToken: the token, or the refusal as the bus carries it.
pub async fn issue(
    app: &Admin,
    instance: &str,
    asked: IssueAgentTokenRequest,
) -> Result<IssueAgentTokenReply, String> {
    let claims = vouched(app, instance, &asked)?;
    let declared = declares_an_agent(app, instance).await.map_err(|failed| {
        tracing::warn!(%failed, instance, "the catalogue could not be read for an agent token");
        meridian_bus::refusal_status_retrying(
            RefusalStatus::Unavailable,
            1,
            "the deployment's catalogue could not be read just now; ask again",
        )
    })?;
    if !declared {
        return Err(meridian_bus::refusal_with_status(
            RefusalStatus::FailedPrecondition,
            &["declaration.agent".into()],
            format!(
                "declaration.agent: {instance} is not launched from a version that declares an \
                 agent, so the deployment registers no client for one"
            ),
        ));
    }
    let now = app.clock.now_ns();
    let client = app
        .delegations
        .agent_client(instance, now)
        .await
        .map_err(unavailable)?
        .map_err(|full| meridian_bus::refusal_with_status(RefusalStatus::Unavailable, &[], full))?;
    let standing = app
        .delegations
        .standing(&claims.subject, &client.client_id, now)
        .await
        .map_err(unavailable)?
        .filter(|delegation| {
            delegation
                .refusal(now, crate::admin::groups_bound(app))
                .is_none()
        });
    let Some(delegation) = standing else {
        let facts = RefusalFacts {
            kind: Some(Facts::DelegationRequired(DelegationRequiredFacts {
                connect_url: connect_url(&client.client_id),
            })),
        };
        return Err(meridian_bus::refusal_with_facts(
            RefusalReason::DelegationRequired as i32,
            &facts,
            format!(
                "{} holds no live delegation to {instance}'s agent: they connect it at the \
                 dashboard first",
                claims.subject
            ),
        ));
    };
    let (access_token, expires_at_ns) = app
        .delegations
        .issue_access(&delegation, Resource::Mcp, ACCESS_NS, now)
        .await
        .map_err(unavailable)?;
    // Who, through which delegation, until when; never the token.
    tracing::info!(
        instance,
        subject = claims.subject,
        delegation = delegation.id,
        expires_at_ns,
        "an agent token issued"
    );
    Ok(IssueAgentTokenReply {
        access_token,
        expires_in_seconds: ((expires_at_ns - now).max(0) / 1_000_000_000) as u32,
        delegation_expires_at_ns: delegation.expires_at_ns,
        // The deployment's own `/mcp`: the token is honoured there, at
        // whichever address reaches it.
        mcp_url: String::new(),
    })
}
