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
//!   never buys a token on the person's delegation to the agent; nor is it a
//!   tool call's (a dashboard tool call or a prepared change names its tool):
//!   PERMISSION_DENIED naming `page_assertion.tool_name`; and its subject is a
//!   person, a service account refused naming `page_assertion.subject_kind`;
//! - the person evaluates on records read within their bound, as every
//!   `/mcp` request evaluates them, else UNAVAILABLE,
//!   REFUSAL_REASON_DATABASE_UNAVAILABLE;
//! - rule 2: the instance is launched from a version declaring an agent
//!   (`PluginDeclaration.agent`): FAILED_PRECONDITION naming
//!   `declaration.agent`. Its client, named for the instance, is found or
//!   registered ([`agent_client_for`], which the consent page also takes). The
//!   catalogue unread is UNAVAILABLE with a retry-after of 1, and a client
//!   table full of consented clients UNAVAILABLE with none, both reasonless
//!   (the spec's section 1.4, amended 2026-12-12);
//! - rule 3: the person holds a live delegation to that client -- made, not
//!   lapsed, not revoked, its directory groups in bound, as every `/mcp`
//!   request checks, once the person is read again from the directory as
//!   `/oauth/token` reads them (requirement 7: their groups now kept; one
//!   no longer found has it revoked; the directory away is UNAVAILABLE,
//!   REFUSAL_REASON_DATABASE_UNAVAILABLE) -- else FAILED_PRECONDITION,
//!   REFUSAL_REASON_DELEGATION_REQUIRED, carrying `connect_url`, where the
//!   person connects it, an absolute path on this dashboard's origin;
//! - rule 4: an access token for `/mcp` on that delegation is minted, for
//!   [`AGENT_TOKEN_LIFE_SECONDS`] from the ask and from the assertion's issue,
//!   whichever ends first, or until the delegation lapses if sooner,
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
use meridian_dashboard_sign_in::present::{self, NotRead};
use meridian_domain::v1::{Envelope, PluginLaunchState, ReadPluginCatalogueRequest};
use meridian_pb::v1::refusal_facts::Kind as Facts;
use meridian_pb::v1::{
    ActClaims, CallerClaims, DelegationRequiredFacts, IssueAgentTokenReply, IssueAgentTokenRequest,
    RefusalFacts, RefusalReason, StatementKind, SubjectKind,
};
use prost::Message;

use crate::admin::Admin;
use crate::delegation::{Client, Resource, ACCESS_NS};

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
    if !in_date(&claims, now) {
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
    // A tool call's assertion -- a dashboard tool call or a prepared
    // change's -- is not the plugin's page request: only inside the
    // person's own page request is a token issued (ruled 2026-12-12).
    if !claims.tool_name.is_empty() {
        return Err(meridian_bus::refusal_with_status(
            RefusalStatus::PermissionDenied,
            &["page_assertion.tool_name".into()],
            format!(
                "page_assertion.tool_name: the request is a call of the tool {}, and an agent \
                 token is issued only inside a person's own page request",
                claims.tool_name
            ),
        ));
    }
    // A person's (`person_required`): a service account holds no delegation
    // to an agent, and is told so by name rather than to connect one.
    let kind = meridian_bus::kind_of(&claims.subject, claims.subject_kind, &claims.owner_subject);
    if kind != SubjectKind::Person as i32 {
        return Err(meridian_bus::refusal_with_status(
            RefusalStatus::PermissionDenied,
            &["page_assertion.subject_kind".into()],
            format!(
                "page_assertion.subject_kind: {} is not a person, and an agent token is issued \
                 only on a person's delegation",
                claims.subject
            ),
        ));
    }
    Ok(claims)
}

/// Whether a page assertion is in date at `now`: a minute's life at most,
/// and the clocks allowed five seconds either side.
fn in_date(claims: &CallerClaims, now: i64) -> bool {
    claims.expires_at_ns - claims.issued_at_ns <= LIFETIME_NS
        && now <= claims.expires_at_ns + SKEW_NS
        && now + SKEW_NS >= claims.issued_at_ns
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

/// Why an instance's agent has no client to consent to or to issue on.
pub enum NoClient {
    /// Not launched from a version that declares an agent: nothing is
    /// registered for it.
    Undeclared,
    /// The catalogue could not be read just now: why.
    Unread(String),
    /// The deployment holds as many clients as it keeps, each consented to.
    Full(String),
    /// The delegations' store did not answer.
    Store(crate::terminal::Unavailable),
}

/// The client of `instance`'s agent (rule 2, as the spec's amendment A2
/// says it): only while the instance is launched from a version that
/// declares an agent, read from the catalogue now; then found, or
/// registered again where the sweep or the cap removed it. The issue and the
/// consent page both come here, so a day-old `connect_url` finds its client
/// and an ID typed for an instance with no agent registers nothing.
pub async fn agent_client_for(app: &Admin, instance: &str) -> Result<Client, NoClient> {
    if !crate::plugins::is_instance(instance) {
        return Err(NoClient::Undeclared);
    }
    if !declares_an_agent(app, instance)
        .await
        .map_err(NoClient::Unread)?
    {
        return Err(NoClient::Undeclared);
    }
    app.delegations
        .agent_client(instance, app.clock.now_ns())
        .await
        .map_err(NoClient::Store)?
        .map_err(NoClient::Full)
}

/// The issue's last moment: ten minutes from the ask, and no later than ten
/// minutes from the page request the assertion was made for, so a plugin
/// keeping an assertion gains nothing past the person's last request (the
/// review's F2, ruled 2026-12-12); the delegation's own lapse caps it again.
fn life_from(now: i64, issued_at_ns: i64) -> i64 {
    ACCESS_NS.min(issued_at_ns + ACCESS_NS - now)
}

/// PluginRequestsAgentToken: the token, or the refusal as the bus carries it.
pub async fn issue(
    app: &Admin,
    instance: &str,
    asked: IssueAgentTokenRequest,
) -> Result<IssueAgentTokenReply, String> {
    let claims = vouched(app, instance, &asked)?;
    // The person evaluated as every `/mcp` request evaluates them: on
    // records read within their bound, or not at all.
    app.records
        .current(app.clock.now_ns())
        .map_err(|stale| unavailable(stale.to_string()))?;
    let client = match agent_client_for(app, instance).await {
        Ok(client) => client,
        Err(NoClient::Undeclared) => {
            return Err(meridian_bus::refusal_with_status(
                RefusalStatus::FailedPrecondition,
                &["declaration.agent".into()],
                format!(
                    "declaration.agent: {instance} is not launched from a version that declares \
                     an agent, so the deployment registers no client for one"
                ),
            ))
        }
        Err(NoClient::Unread(failed)) => {
            tracing::warn!(%failed, instance, "the catalogue could not be read for an agent token");
            return Err(meridian_bus::refusal_status_retrying(
                RefusalStatus::Unavailable,
                1,
                "the deployment's catalogue could not be read just now; ask again",
            ));
        }
        Err(NoClient::Full(full)) => {
            return Err(meridian_bus::refusal_with_status(
                RefusalStatus::Unavailable,
                &[],
                full,
            ))
        }
        Err(NoClient::Store(failed)) => return Err(unavailable(failed)),
    };
    let now = app.clock.now_ns();
    let standing = match app
        .delegations
        .standing(&claims.subject, &client.client_id, now)
        .await
        .map_err(unavailable)?
    {
        None => None,
        // Its person read again, as `/oauth/token` reads them
        // (requirement 7): their groups now, and one no longer found
        // revoked (the second review's G2).
        Some(delegation) => {
            match present::delegation_now(app, delegation, crate::admin::groups_bound(app), now)
                .await
            {
                Ok(Ok(live)) => Some(live),
                Ok(Err(_)) => None,
                Err(NotRead::Store(failed)) => return Err(unavailable(failed)),
                Err(NotRead::Directory(failed)) => {
                    tracing::warn!(%failed, instance, "the person could not be read again for an agent token");
                    return Err(meridian_bus::refusal(
                        RefusalReason::DatabaseUnavailable as i32,
                        "the directory could not be asked about the person just now; ask again",
                    ));
                }
            }
        }
    };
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
        .issue_access(
            &delegation,
            Resource::Mcp,
            life_from(now, claims.issued_at_ns),
            now,
        )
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

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_800_000_000_000_000_000;

    #[test]
    fn an_assertion_one_nanosecond_past_its_expiry_and_the_skew_is_out_of_date() {
        let claims = CallerClaims {
            issued_at_ns: T0,
            expires_at_ns: T0 + LIFETIME_NS,
            ..Default::default()
        };
        assert!(in_date(&claims, T0 + LIFETIME_NS + SKEW_NS));
        assert!(!in_date(&claims, T0 + LIFETIME_NS + SKEW_NS + 1));
        assert!(in_date(&claims, T0 - SKEW_NS));
        assert!(!in_date(&claims, T0 - SKEW_NS - 1));
        let longer = CallerClaims {
            expires_at_ns: T0 + LIFETIME_NS + 1,
            ..claims
        };
        assert!(!in_date(&longer, T0));
    }

    #[test]
    fn a_token_lasts_ten_minutes_from_the_ask_or_from_the_page_request_if_sooner() {
        assert_eq!(life_from(T0, T0), ACCESS_NS);
        assert_eq!(
            life_from(T0 + 50 * 1_000_000_000, T0),
            ACCESS_NS - 50 * 1_000_000_000
        );
        // An assertion dated a little ahead, inside the skew: from the ask.
        assert_eq!(life_from(T0, T0 + SKEW_NS), ACCESS_NS);
    }
}
