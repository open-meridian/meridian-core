//! The agent's access token (contract 31; v32 item 19; the agent-token spec,
//! sections 1.1 to 1.4): `SidecarService.IssueAgentToken`, the row
//! SidecarIssueAgentToken, by which a plugin serving a person's page request
//! asks for a ten-minute access token for the deployment's `/mcp`, on that
//! person's delegation to the agent its version declares.
//!
//! **Only inside the person's own page request.** The call carries the page
//! assertion the plugin was handed for that request as its `meridian-caller`
//! metadata, and the sidecar checks it as its front door checks one: the
//! dashboard's signature, this instance as its audience, in date (its own
//! 60 seconds; spec section 6, point 5) -- and that it is a page's statement,
//! never an act assertion or a scope statement in its place (M7 T21). One
//! carrying no assertion, or one that fails any check, is refused
//! UNAUTHENTICATED with REFUSAL_REASON_ASSERTION_REFUSED, nothing sent.
//!
//! **The assertion is the sidecar's to stamp.** The request names no person,
//! delegation or client: what the plugin set as `page_assertion` is replaced
//! by the assertion the call carried, bytes unchanged, so a plugin can ask
//! only for the person whose request it is serving. The sidecar sends it on
//! `platform.config.command.issue-agent-token` as itself (the sender rule),
//! and the dashboard, which believes it only against its own signature,
//! answers the token or refuses ([`crate::typed::refused`] keeps the
//! refusal's reason and its facts: REFUSAL_REASON_DELEGATION_REQUIRED's
//! `connect_url`).
//!
//! **The token is never written down.** It passes through here in memory and
//! no line this sidecar logs carries it.

use meridian_bus::Stamp;
use meridian_pb::v1::{
    ActClaims, CallerAssertion, CallerClaims, IssueAgentTokenReply, IssueAgentTokenRequest,
    StatementKind,
};
use prost::Message;
use tonic::{Request, Response, Status};

use crate::service::Sidecar;
use crate::tickets::carried;
use crate::typed::{assertion_refused, refused};

/// PluginRequestsAgentToken: the bus leg, sidecar to dashboard.
pub const ISSUE_AGENT_TOKEN: &str = "platform.config.command.issue-agent-token";

/// The kind of statement an assertion's claims are, by their first signed
/// field: a page assertion's claims (`CallerClaims`, whose kind, unset, is
/// a page's), or an act's or a scope's, whose kind is their field 1.
pub fn statement_kind(claims: &[u8]) -> StatementKind {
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

/// What a statement other than a page's is called, in a refusal's words.
fn named(kind: StatementKind) -> &'static str {
    match kind {
        StatementKind::Act => "an act assertion",
        StatementKind::Scope => "a scope statement",
        StatementKind::Page => "a page assertion",
        StatementKind::Unspecified => "a statement of no known kind",
    }
}

// The tonic surface returns `Result<_, Status>` everywhere.
#[allow(clippy::result_large_err)]
impl Sidecar {
    /// The page assertion this call carries, vouched for as a page's; or
    /// ASSERTION_REFUSED, said in the sidecar's log, nothing sent.
    fn page_assertion(
        &self,
        carried: Option<CallerAssertion>,
        now_ns: i64,
    ) -> Result<(CallerAssertion, CallerClaims), Status> {
        let refuse = |words: String| {
            self.note_refusal(&words);
            Err(assertion_refused(words))
        };
        let Some(assertion) = carried else {
            return refuse(
                "IssueAgentToken is asked only inside a person's page request, and this call \
                 carries no meridian-caller"
                    .into(),
            );
        };
        let kind = statement_kind(&assertion.claims);
        if kind != StatementKind::Page {
            return refuse(format!(
                "the meridian-caller is {}; IssueAgentToken takes the page assertion of the \
                 person's request",
                named(kind)
            ));
        }
        let Some(verifier) = self.verifier.as_ref() else {
            return refuse(
                "this sidecar holds none of the dashboard's keys, so it can vouch for nobody"
                    .into(),
            );
        };
        match verifier.vouched(&assertion, now_ns) {
            Ok(claims) => Ok((assertion, claims)),
            Err(refusal) => refuse(refusal.said()),
        }
    }

    /// `SidecarService.IssueAgentToken` (SidecarIssueAgentToken, W6.19).
    pub(crate) async fn issue_agent_token_for_person(
        &self,
        request: Request<IssueAgentTokenRequest>,
    ) -> Result<Response<IssueAgentTokenReply>, Status> {
        self.admitted()?;
        let now = self.clock.now_ns();
        let (assertion, claims) = self.page_assertion(carried(request.metadata())?, now)?;
        // Stamped: whatever the plugin set is replaced by what it carried.
        let asked = IssueAgentTokenRequest {
            page_assertion: Some(assertion),
        };
        let (_, payload) = self
            .bus
            .call_stamped(
                ISSUE_AGENT_TOKEN,
                "meridian.v1.IssueAgentTokenRequest",
                asked.encode_to_vec(),
                None,
                None,
                // As itself: the person is the signed assertion's, believed
                // only against the dashboard's own signature.
                &Stamp::default(),
            )
            .await
            .map_err(|failed| {
                let status = refused(failed);
                self.note_refusal(status.message());
                status
            })?;
        let reply = IssueAgentTokenReply::decode(payload.as_slice()).map_err(|failed| {
            Status::internal(format!("the dashboard's answer did not read: {failed}"))
        })?;
        // Who and for how long; never the token.
        tracing::info!(
            instance = self.instance_id(),
            by = claims.subject,
            expires_in_seconds = reply.expires_in_seconds,
            "an agent token issued for a person's page request"
        );
        Ok(Response::new(reply))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use meridian_bus::{Bus, MemoryBackend};
    use meridian_pb::v1::sidecar_service_server::SidecarService;
    use meridian_pb::v1::{RefusalReason, RegisterRequest, ScopeStatement};
    use tonic::Code;

    use super::*;
    use crate::{Contract, Identity};

    async fn admitted() -> Sidecar {
        let bus = Arc::new(Bus::single(
            "sidecar-desk-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        crate::configuration::answer_unlaunched(&bus);
        let contract =
            Contract::parse("topic\tkind\tpublisher\tsubscriber\n", "name\tkind\n").unwrap();
        let sidecar = Sidecar::under(
            &contract,
            bus,
            "dep-local-1",
            Identity::new("desk-1", vec![]),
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
        sidecar
    }

    /// Contract 31 (v32 item 19): served now, and outside a person's page
    /// request refused as an assertion refused, nothing sent.
    #[tokio::test]
    async fn outside_a_page_request_the_token_is_refused_as_an_assertion_refused() {
        let status = admitted()
            .await
            .issue_agent_token(Request::new(Default::default()))
            .await
            .expect_err("refused");
        assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
        assert!(status.message().contains("meridian-caller"), "{status:?}");
        let refusal = meridian_pb::v1::Refusal::decode(
            status
                .metadata()
                .get_bin(crate::typed::REFUSAL_METADATA)
                .expect("a refusal beside the status")
                .to_bytes()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(refusal.reason, RefusalReason::AssertionRefused as i32);
    }

    #[test]
    fn a_statement_reads_as_the_kind_its_first_field_says() {
        let page = CallerClaims {
            subject: "local|ada".into(),
            ..Default::default()
        };
        assert_eq!(statement_kind(&page.encode_to_vec()), StatementKind::Page);
        let marked = CallerClaims {
            statement_kind: StatementKind::Scope as i32,
            ..page.clone()
        };
        assert_eq!(
            statement_kind(&marked.encode_to_vec()),
            StatementKind::Scope
        );
        let act = ActClaims {
            statement_kind: StatementKind::Act as i32,
            subject: "local|ada".into(),
            ..Default::default()
        };
        assert_eq!(statement_kind(&act.encode_to_vec()), StatementKind::Act);
        let scope = ScopeStatement {
            statement_kind: StatementKind::Scope as i32,
            ..Default::default()
        };
        assert_eq!(statement_kind(&scope.encode_to_vec()), StatementKind::Scope);
    }
}
