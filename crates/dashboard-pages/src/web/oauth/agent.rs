//! A plugin's agent connected at `/oauth/authorize` (the agent-token spec,
//! section 3; v32 item 19): the consent to the client the deployment
//! registered for an instance's agent, `mdc_agent.<instance>`, reached by the
//! `connect_url` a refused agent token carries. The person signs in afresh
//! and consents as to any client; allowed, the delegation is made and no code
//! is sent anywhere, since the agent's tokens are issued to its instance's
//! sidecar inside the person's own page requests.
//!
//! The client is found or registered through the same check the issue makes
//! ([`meridian_dashboard_admin::agent_token::agent_client_for`]) once the
//! person has signed in, and again at Allow: a day-old `connect_url` whose
//! client the sweep removed finds it again, and an ID for an instance not
//! launched from a version declaring an agent registers nothing. Before the
//! sign-in every such ID is answered alike.

use super::*;
use crate::delegation::Client;
use crate::terminal::Unavailable;
use meridian_dashboard_admin::agent_token::{agent_client_for, NoClient};

/// A person signed in to an agent's authorisation: its client found or
/// registered through the issue's own check, or the page saying why there
/// is none.
pub(super) async fn after_sign_in(app: &App, instance: &str) -> Result<(), Response> {
    checked(app, instance).await.map(|_| ())
}

/// The client of `instance`'s agent, found or registered through the
/// issue's own check; or the page saying why there is none.
async fn checked(app: &App, instance: &str) -> Result<Client, Response> {
    match agent_client_for(app, instance).await {
        Ok(client) => Ok(client),
        Err(NoClient::Undeclared) => Err(not_accepted(
            "that is no plugin instance launched from a version that declares an agent, so there \
             is no agent to connect",
        )),
        Err(NoClient::Unread(failed)) => {
            tracing::warn!(%failed, instance, "the catalogue could not be read for an agent's consent");
            Err(refused(
                "the deployment's catalogue could not be read just now; try again",
            ))
        }
        Err(NoClient::Full(full)) => Err(refused(&full)),
        Err(NoClient::Store(failed)) => Err(store_away(failed)),
    }
}

/// The authorisation for `instance`'s agent, opened and taken to the
/// deployment's own sign-in, alike for any instance: nobody is told whether
/// one runs an agent before they sign in (the second review's G6), and its
/// client is found or registered once they have ([`after_sign_in`]).
pub(super) fn authorize(app: &Arc<App>, instance: &str, now: i64) -> Response {
    // Nothing is sent back to it: no redirect address, no code, no state.
    let asked = Asked {
        client: Client::of_agent(instance, now),
        redirect_uri: String::new(),
        challenge: String::new(),
        state: String::new(),
        resource: Resource::Mcp,
    };
    let id = app.delegations.open(asked, now);
    to_sign_in(app, &id, now)
}

/// The delegations' store away, said in the fixed sentence: what its driver
/// said is the log's, never a reader's (the second review's G5; batch o, o3).
fn store_away(failed: Unavailable) -> Response {
    tracing::warn!(%failed, "an agent's consent: the delegations' store did not answer");
    refused(Unavailable::SENTENCE)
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
    instance: &str,
    id: &str,
    confirm: &str,
    consent: Option<Consent>,
    now: i64,
) -> Response {
    // Allowed: its client found, or registered again where the sweep or the
    // cap took it since the person signed in, before the authorisation is
    // spent (the second review's G1).
    if consent.is_some() {
        if let Err(page) = checked(app, instance).await {
            return page;
        }
    }
    let (_, delegation) = match app
        .delegations
        .consent_to_agent(id, confirm, consent, now)
        .await
    {
        Ok(Ok(decided)) => decided,
        Ok(Err(why)) => return not_accepted(why),
        Err(failed) => return store_away(failed),
    };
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
