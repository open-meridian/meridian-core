//! A plugin's agent connected at `/oauth/authorize` (the agent-token spec,
//! section 3; v32 item 19): the consent to the client the deployment
//! registered for an instance's agent, `mdc_agent.<instance>`, reached by the
//! `connect_url` a refused agent token carries. The person signs in afresh
//! and consents as to any client; allowed, the delegation is made and no code
//! is sent anywhere, since the agent's tokens are issued to its instance's
//! sidecar inside the person's own page requests.
//!
//! The client is found or registered through the same check the issue makes
//! ([`meridian_dashboard_admin::agent_token::agent_client_for`]): a day-old
//! `connect_url` whose client the sweep removed finds it again, and an ID for
//! an instance not launched from a version declaring an agent registers
//! nothing.

use super::*;
use meridian_dashboard_admin::agent_token::{agent_client_for, NoClient};

/// The authorisation for `instance`'s agent, opened and taken to the
/// deployment's own sign-in; or why there is none, on a page.
pub(super) async fn authorize(app: &Arc<App>, instance: &str, now: i64) -> Response {
    let client = match agent_client_for(app, instance).await {
        Ok(client) => client,
        Err(NoClient::Undeclared) => {
            return not_accepted(
                "that is no plugin instance launched from a version that declares an agent, so \
                 there is no agent to connect",
            )
        }
        Err(NoClient::Unread(failed)) => {
            tracing::warn!(%failed, instance, "the catalogue could not be read for an agent's consent");
            return refused("the deployment's catalogue could not be read just now; try again");
        }
        Err(NoClient::Full(full)) => return refused(&full),
        Err(NoClient::Store(failed)) => return refused(&failed.to_string()),
    };
    // Nothing is sent back to it: no redirect address, no code, no state.
    let asked = Asked {
        client,
        redirect_uri: String::new(),
        challenge: String::new(),
        state: String::new(),
        resource: Resource::Mcp,
    };
    let id = app.delegations.open(asked, now);
    to_sign_in(app, &id, now)
}

/// Who asks, on the consent page, for an instance's agent.
pub(super) fn who(instance: &str, person: &str) -> String {
    format!(
        "<p>The agent of the plugin <strong>{instance}</strong> asked to act as \
         <strong>{person}</strong> on this deployment. It is given a token only while you use \
         {instance}'s page, each lasting ten minutes, and nothing is sent anywhere from \
         here.</p>",
        instance = escape(instance),
        person = escape(person),
    )
}

/// The person's answer to an agent's authorisation, on a page of the
/// dashboard's: connected, or not.
pub(super) async fn decided(
    app: &Arc<App>,
    id: &str,
    confirm: &str,
    consent: Option<Consent>,
    now: i64,
) -> Response {
    let (asked, delegation) = match app
        .delegations
        .consent_to_agent(id, confirm, consent, now)
        .await
    {
        Ok(Ok(decided)) => decided,
        Ok(Err(why)) => return not_accepted(why),
        Err(failed) => return refused(&failed.to_string()),
    };
    let instance = asked.client.agent_of().unwrap_or_default();
    let Some(delegation) = delegation else {
        return Html(page(
            "Not connected",
            &format!(
                "<h1>Not connected</h1><p>{instance}'s agent was not allowed to act as you, and \
                 nothing was sent anywhere.</p><p class=\"hint\">To connect it later, use \
                 {instance}'s page again.</p>",
                instance = escape(instance),
            ),
        ))
        .into_response();
    };
    tracing::info!(subject = %delegation.subject, client_id = %delegation.client_id, "an agent was connected");
    Html(page(
        "Agent connected",
        &format!(
            "<h1>{instance}'s agent is connected</h1><p>It may act as you, as you allowed, until \
             {until}, while you use {instance}'s page.</p><p class=\"hint\">Go back to \
             {instance}'s page to use it. You can revoke it at any time from \
             <a href=\"/delegations\">Connected clients</a>.</p>",
            instance = escape(instance),
            until = escape(&rfc3339(delegation.expires_at_ns)[..10]),
        ),
    ))
    .into_response()
}
