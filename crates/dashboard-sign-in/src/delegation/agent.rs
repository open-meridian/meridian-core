//! A plugin's agent as a client of the deployment's (the delegation spec's
//! slice 3; the agent-token spec, v32 item 19): the client the deployment
//! registers for an instance's agent, the person's consent to it with no
//! code, and the access token alone its sidecar is issued.

use super::*;

/// The client the deployment registers for a plugin instance's agent (the
/// delegation spec's slice 3; the agent-token spec, rule 2 of 1.3): its ID
/// is this and the instance's, so the instance's agent has one client and
/// finds it again. A dynamic registration's ID is base64url, which holds no
/// `.`, so none can take it.
pub const AGENT_CLIENT_PREFIX: &str = "mdc_agent.";

impl Client {
    /// The plugin instance whose agent this client is, where the deployment
    /// registered it for one.
    pub fn agent_of(&self) -> Option<&str> {
        self.client_id.strip_prefix(AGENT_CLIENT_PREFIX)
    }

    /// The client for `instance`'s agent, as the deployment registers it:
    /// named for the instance, with no redirect address.
    pub fn of_agent(instance: &str, now_ns: i64) -> Client {
        Client {
            client_id: format!("{AGENT_CLIENT_PREFIX}{instance}"),
            name: instance.to_string(),
            redirect_uris: Vec::new(),
            software_id: String::new(),
            registered_at_ns: now_ns,
            consented: false,
        }
    }
}

impl Delegations {
    /// The client the deployment registers for `instance`'s agent, named for
    /// the instance: found, or registered now. It holds no redirect address,
    /// since nothing is ever sent to it; the person consents to it in the
    /// dashboard, and its tokens are issued to the instance's sidecar.
    pub async fn agent_client(
        &self,
        instance: &str,
        now_ns: i64,
    ) -> Result<Result<Client, String>, Unavailable> {
        let client = Client::of_agent(instance, now_ns);
        let client_id = client.client_id.clone();
        let id = client_id.clone();
        if let Some(found) = self.stored(move |store| store.client(&id)).await? {
            return Ok(Ok(found));
        }
        let kept = client.clone();
        let registered = self
            .stored(move |store| store.register(&kept, MAX_CLIENTS))
            .await;
        // Two copies of the dashboard registering it at once: one keeps it,
        // and the other finds it.
        let id = client_id.clone();
        match (
            registered,
            self.stored(move |store| store.client(&id)).await?,
        ) {
            (_, Some(found)) => Ok(Ok(found)),
            (Ok(false), None) => Ok(Err(
                "this deployment holds as many clients as it will; try again later".into(),
            )),
            (Ok(true), None) => Ok(Ok(client)),
            (Err(failed), None) => Err(failed),
        }
    }

    /// The person's delegation made or renewed with no code: the consent to
    /// a client the deployment registered (the agent-token spec, section 3),
    /// whose tokens no client redeems.
    pub async fn grant(&self, grant: Grant, now_ns: i64) -> Result<Delegation, Unavailable> {
        self.stored(move |store| store.grant(&grant, now_ns)).await
    }

    /// The person's answer to a plugin's agent's authorisation, which sends
    /// nothing anywhere: declined, nothing; allowed, the delegation made or
    /// renewed ([`Delegations::grant`]) and no code. Either way the
    /// authorisation is spent. Only for a client the deployment registered
    /// for an agent.
    pub async fn consent_to_agent(
        &self,
        id: &str,
        confirm: &str,
        consent: Option<Consent>,
        now_ns: i64,
    ) -> Result<Result<(Asked, Option<Delegation>), &'static str>, Unavailable> {
        let (asked, person) = match self.spend_authorisation(id, confirm, now_ns)? {
            Ok(spent) => spent,
            Err(why) => return Ok(Err(why)),
        };
        if asked.client.agent_of().is_none() {
            return Ok(Err("this client is sent a code, not connected here"));
        }
        let Some(consent) = consent else {
            return Ok(Ok((asked, None)));
        };
        let grant = super::answer::granted(&person, &asked, consent, now_ns);
        let delegation = self.grant(grant, now_ns).await?;
        Ok(Ok((asked, Some(delegation))))
    }

    /// An access token alone, for `resource`, on a delegation: no refresh
    /// token (the agent-token spec, 1.2). It lapses `life_ns` from now, or
    /// with the delegation if that is sooner. The token, the only copy, and
    /// when it lapses.
    pub async fn issue_access(
        &self,
        delegation: &Delegation,
        resource: Resource,
        life_ns: i64,
        now_ns: i64,
    ) -> Result<(String, i64), Unavailable> {
        let access_token = format!("{ACCESS_PREFIX}{}", token());
        let expires_at_ns = (now_ns + life_ns).min(delegation.expires_at_ns);
        let kept = Token {
            fingerprint: fingerprint(&access_token),
            kind: Kind::Access,
            resource: resource.name().to_string(),
            delegation_id: delegation.id.clone(),
            client_id: delegation.client_id.clone(),
            expires_at_ns,
            spent: false,
        };
        self.stored(move |store| store.issue(&kept)).await?;
        Ok((access_token, expires_at_ns))
    }
}
