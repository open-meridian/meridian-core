//! Signing a person in through the firm's directory, over OpenID Connect.
//!
//! The authorisation-code flow with PKCE, against whatever provider the
//! deployment names, which after decision 018 is always the firm's own: this
//! deployment runs no identity server, and where a firm has LDAP or no
//! directory at all the dashboard signs them in without a redirect.
//!
//! # Fresh, every time
//!
//! Every sign-in asks the directory to authenticate anew (`prompt=login`,
//! `max_age=0`), and the answer is refused when its `auth_time` is earlier
//! than the moment this sign-in began. The check is what the rule rests on,
//! not the parameters: a broker that answered from its own session instead of
//! returning to the directory would carry groups the directory may have since
//! withdrawn, and its `auth_time` gives it away (decisions/015). No refresh
//! token is asked for or kept.
//!
//! # Staying signed in, the one exception
//!
//! "Stay signed in" (decisions/015, amended 2026-12-09) asks the provider
//! with `prompt=none`, so a provider's own session is enough, for an
//! extension only: [`Oidc::begin_extension`] and [`Oidc::finish_extension`].
//! Bound as a sign-in is (state, nonce, PKCE), under an in-flight kind of its
//! own and to the session it was begun for; `max_age` set to the 7-day cap.
//! Whether its answer is accepted -- the same person, authenticated no
//! earlier than the moment the session's own fresh sign-in began -- is the
//! caller's to judge against that session. Every sign-in is still fresh.
//!
//! # What is kept
//!
//! The directory's word reduces at once to three things: a deployment-local
//! subject (issuer and subject), a name to show, and the directory groups
//! presented. Nothing else from the token is stored, and nothing in it
//! decides what the person may do. The login name the person used
//! (`preferred_username`, else `email`) goes back to their own browser as
//! the sign-in hint ([`crate::hint`]), and is held nowhere here.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use openidconnect::core::{
    CoreAuthPrompt, CoreAuthenticationFlow, CoreClient, CoreProviderMetadata,
};
use openidconnect::{
    AuthorizationCode, ClientId, ClientSecret, CsrfToken, EndpointMaybeSet, EndpointNotSet,
    EndpointSet, IssuerUrl, LoginHint, Nonce, PkceCodeChallenge, PkceCodeVerifier, RedirectUrl,
    Scope, TokenResponse,
};

use crate::clock::{MINUTE_NS, SECOND_NS};
use crate::in_flight::{kind, InFlightStore, InMemory};

/// How long a started sign-in may take to come back.
pub const PENDING_NS: i64 = 10 * MINUTE_NS;

/// How far the directory's clock may run behind this one before an
/// authentication that happened after the sign-in began looks as if it came
/// before. Small, because every second of it is a second a broker's cached
/// session could hide in.
pub const SKEW_NS: i64 = 30 * SECOND_NS;

#[derive(Clone)]
pub struct OidcConfig {
    pub issuer: String,
    pub client_id: String,
    /// None for a public client, which PKCE makes safe.
    pub client_secret: Option<String>,
    /// Where the directory sends the person back: this dashboard's `/callback`.
    pub redirect_url: String,
    /// The claim carrying directory groups. `groups` for Entra ID and for the
    /// most providers that carry them.
    pub groups_claim: String,
    /// Audiences besides the client id that an ID token may also name. Empty
    /// for most directories. Some providers add the id of the project the
    /// client belongs to, and a token naming an audience not listed here is
    /// refused, as OpenID Connect Core 3.1.3.7 says it must be.
    pub trusted_audiences: Vec<String>,
}

/// Who the directory says signed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub subject: String,
    pub display_name: String,
    pub groups: Vec<String>,
    /// The name the directory knows the person by, for the sign-in hint in
    /// their browser: never kept here, and deciding nothing.
    pub login_name: Option<String>,
    /// When the sign-in it answers began, by this dashboard's clock; 0 for
    /// an extension's answer.
    pub sign_in_began_at_ns: i64,
    /// The page the sign-in was begun from, to return to: as it was asked
    /// at the beginning, and checked again by whoever redirects to it.
    pub returning_to: Option<String>,
}

type Provider = CoreClient<
    EndpointSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointMaybeSet,
    EndpointMaybeSet,
>;

struct Pending {
    verifier: PkceCodeVerifier,
    nonce: Nonce,
    started_at_ns: i64,
    /// For an extension: the hash of the session it was begun for.
    session: Option<String>,
    /// For a sign-in: the page it returns to, if it was begun from one.
    returning_to: Option<String>,
}

/// An extension begun and come back: the session it was begun for, by its
/// token's hash, and what its answer needs to be exchanged.
pub struct Extending {
    pub session: String,
    pending: Pending,
}

/// What the provider answered an extension with, verified as a sign-in's
/// token is. Not yet accepted: that is judged against the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answered {
    pub identity: Identity,
    /// When the person last authenticated at the provider.
    pub authenticated_at_ns: Option<i64>,
}

pub struct Oidc {
    config: OidcConfig,
    /// Replaced whole by [`Oidc::refresh`], so a sign-in in flight keeps the
    /// provider it began with.
    provider: RwLock<Arc<Provider>>,
    http: reqwest::Client,
    groups_claim: String,
    trusted_audiences: Vec<String>,
    /// Sign-ins begun and not yet finished, by their state: in the
    /// dashboard's table where it has one, so a sign-in begun on one copy
    /// finishes on another (step 3b).
    pending: Arc<dyn InFlightStore>,
}

/// What a sign-in or an extension is begun for, kept with it in flight.
struct Begun {
    session: Option<String>,
    returning_to: Option<String>,
}

/// Most sign-ins in flight at once, as the map before the table kept.
const MOST_PENDING: usize = 4_096;

impl Pending {
    fn held(&self) -> serde_json::Value {
        let mut held = serde_json::json!({
            "verifier": self.verifier.secret(),
            "nonce": self.nonce.secret(),
            "started_at_ns": self.started_at_ns,
        });
        if let Some(session) = &self.session {
            held["session"] = serde_json::json!(session);
        }
        if let Some(page) = &self.returning_to {
            held["returning_to"] = serde_json::json!(page);
        }
        held
    }

    fn from_held(held: &serde_json::Value) -> Option<Pending> {
        Some(Pending {
            verifier: PkceCodeVerifier::new(held["verifier"].as_str()?.to_string()),
            nonce: Nonce::new(held["nonce"].as_str()?.to_string()),
            started_at_ns: held["started_at_ns"].as_i64()?,
            session: held["session"].as_str().map(str::to_string),
            returning_to: held["returning_to"].as_str().map(str::to_string),
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct HttpError(String);

/// The provider's HTTP, over the runtime's own client. Redirects are not
/// followed: a directory that answers discovery or the token exchange with a
/// redirect is refused, rather than sending the dashboard somewhere else.
async fn send(
    http: reqwest::Client,
    request: openidconnect::HttpRequest,
) -> Result<openidconnect::HttpResponse, HttpError> {
    let request =
        reqwest::Request::try_from(request).map_err(|failed| HttpError(failed.to_string()))?;
    let response = http
        .execute(request)
        .await
        .map_err(|failed| HttpError(failed.to_string()))?;
    let mut built = http::Response::builder().status(response.status());
    for (name, value) in response.headers() {
        built = built.header(name, value);
    }
    let body = response
        .bytes()
        .await
        .map_err(|failed| HttpError(failed.to_string()))?;
    built
        .body(body.to_vec())
        .map_err(|failed| HttpError(failed.to_string()))
}

impl Oidc {
    /// Read the provider's discovery document and keys.
    pub async fn discover(config: &OidcConfig) -> Result<Self, String> {
        let http = client()?;
        let provider = fetch(config, &http).await?;
        Ok(Self {
            config: config.clone(),
            provider: RwLock::new(Arc::new(provider)),
            http,
            groups_claim: config.groups_claim.clone(),
            trusted_audiences: config.trusted_audiences.clone(),
            pending: Arc::new(InMemory::default()),
        })
    }

    /// Sign-ins in flight kept in `store`, the dashboard's table, so any copy
    /// finishes one any other began (step 3b).
    pub fn in_flight(mut self, store: Arc<dyn InFlightStore>) -> Self {
        self.pending = store;
        self
    }

    /// Read the discovery document and keys again. A directory rotates the
    /// keys it signs with, and keys read once at start stop verifying the
    /// day it does; the binary calls this on a timer, and a sign-in whose
    /// token does not verify calls it once before refusing.
    pub async fn refresh(&self) -> Result<(), String> {
        let provider = fetch(&self.config, &self.http).await?;
        *self.provider.write().expect("provider lock poisoned") = Arc::new(provider);
        Ok(())
    }

    fn current(&self) -> Arc<Provider> {
        Arc::clone(&self.provider.read().expect("provider lock poisoned"))
    }

    /// Start a sign-in: where to send the browser, and the state that binds
    /// its return to this browser.
    ///
    /// `hint` is the login name the browser offers (the sign-in hint), sent
    /// as `login_hint` (OpenID Connect Core 3.1.2.1) so the directory can
    /// ask only for what it asks of that person. A suggestion: the
    /// directory may answer as anybody, and whoever it answers as is who
    /// signs in. Every sign-in still asks afresh, hint or none.
    ///
    /// `returning_to` is the page it was begun from, kept with it and given
    /// back with who signed in ([`Identity::returning_to`]).
    pub fn begin(
        &self,
        now_ns: i64,
        hint: Option<&str>,
        returning_to: Option<&str>,
    ) -> (String, String) {
        self.start(
            kind::SIGN_IN,
            CoreAuthPrompt::Login,
            Duration::ZERO,
            hint,
            Begun {
                session: None,
                returning_to: returning_to.map(str::to_string),
            },
            now_ns,
        )
    }

    /// Start an extension of the session whose token hashes to `session`
    /// ("Stay signed in", decisions/015 as amended 2026-12-09): the
    /// provider asked with `prompt=none`, to answer from its own session
    /// without asking the person anything, and `max_age` set to the cap,
    /// so it must say when the person authenticated. `hint` as for
    /// [`Oidc::begin`]. Where to send the browser, and the state.
    pub fn begin_extension(
        &self,
        now_ns: i64,
        hint: Option<&str>,
        session: &str,
        cap: Duration,
    ) -> (String, String) {
        self.start(
            kind::EXTENSION,
            CoreAuthPrompt::None,
            cap,
            hint,
            Begun {
                session: Some(session.to_string()),
                returning_to: None,
            },
            now_ns,
        )
    }

    fn start(
        &self,
        what: &str,
        prompt: CoreAuthPrompt,
        max_age: Duration,
        hint: Option<&str>,
        begun: Begun,
        now_ns: i64,
    ) -> (String, String) {
        let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
        let provider = self.current();
        let mut request = provider
            .authorize_url(
                CoreAuthenticationFlow::AuthorizationCode,
                CsrfToken::new_random,
                Nonce::new_random,
            )
            .add_scope(Scope::new("profile".into()))
            .add_scope(Scope::new("email".into()))
            .set_pkce_challenge(challenge)
            .add_prompt(prompt)
            .set_max_age(max_age);
        if let Some(hint) = hint.and_then(crate::hint::bounded) {
            request = request.set_login_hint(LoginHint::new(hint));
        }
        let (url, state, nonce) = request.url();
        let pending = Pending {
            verifier,
            nonce,
            started_at_ns: now_ns,
            session: begun.session,
            returning_to: begun.returning_to,
        };
        let kept = crate::session::blocking(|| {
            self.pending.put(
                what,
                state.secret(),
                &pending.held(),
                now_ns + PENDING_NS,
                MOST_PENDING,
            )
        });
        if let Err(failed) = kept {
            // Its callback will be refused as not started here, and the
            // person starts again: nothing proceeds unbound.
            tracing::warn!("a {what} in flight was not kept: {failed}");
        }
        (url.to_string(), state.secret().clone())
    }

    /// Finish one: exchange the code, verify the token, and insist it is a
    /// fresh authentication. A state is used once, whatever the outcome.
    pub async fn finish(&self, state: &str, code: &str, now_ns: i64) -> Result<Identity, String> {
        let held = crate::session::blocking(|| self.pending.take(kind::SIGN_IN, state, now_ns))
            .map_err(|failed| format!("the sign-ins in flight could not be read: {failed}"))?;
        let pending = held.as_ref().and_then(Pending::from_held).ok_or(
            "this sign-in was not started here, or has already been used, or took too long",
        )?;
        if now_ns - pending.started_at_ns > PENDING_NS {
            return Err("this sign-in took too long; start again".into());
        }
        let started_at_ns = pending.started_at_ns;
        let returning_to = pending.returning_to.clone();
        let answered = self.exchanged(pending, code).await?;
        let authenticated_at = answered
            .authenticated_at_ns
            .ok_or("the directory did not say when this person authenticated")?;
        fresh(authenticated_at, started_at_ns)?;
        Ok(Identity {
            sign_in_began_at_ns: started_at_ns,
            returning_to,
            ..answered.identity
        })
    }

    /// The extension a state was begun for, spent: used once, whatever
    /// comes of it. `None` where the state is no extension's -- a sign-in's,
    /// one already used, or one that took too long.
    pub fn take_extension(&self, state: &str, now_ns: i64) -> Result<Option<Extending>, String> {
        let held = crate::session::blocking(|| self.pending.take(kind::EXTENSION, state, now_ns))
            .map_err(|failed| {
            format!("the extensions in flight could not be read: {failed}")
        })?;
        Ok(held
            .as_ref()
            .and_then(Pending::from_held)
            .filter(|pending| now_ns - pending.started_at_ns <= PENDING_NS)
            .and_then(|pending| {
                Some(Extending {
                    session: pending.session.clone()?,
                    pending,
                })
            }))
    }

    /// Exchange an extension's code and verify its token as a sign-in's is:
    /// PKCE, the nonce, the keys, the audience. What it says is returned for
    /// the caller to judge against the session; freshness is not asked of it.
    pub async fn finish_extension(
        &self,
        extending: Extending,
        code: &str,
    ) -> Result<Answered, String> {
        self.exchanged(extending.pending, code).await
    }

    /// Exchange a code under `pending`'s verifier and verify the ID token
    /// against its nonce, reading the keys again once before refusing.
    async fn exchanged(&self, pending: Pending, code: &str) -> Result<Answered, String> {
        let client = self.http.clone();
        let tokens = self
            .current()
            .exchange_code(AuthorizationCode::new(code.to_string()))
            .map_err(|failed| failed.to_string())?
            .set_pkce_verifier(pending.verifier)
            .request_async(&move |request| send(client.clone(), request))
            .await
            .map_err(|failed| format!("the directory refused the sign-in: {failed}"))?;

        let id_token = tokens
            .id_token()
            .ok_or("the directory returned no ID token")?;
        let verify = |provider: &Provider| -> Result<(String, String, Option<i64>), String> {
            let trusted = self.trusted_audiences.clone();
            let verifier = provider
                .id_token_verifier()
                .set_other_audience_verifier_fn(move |audience| trusts(&trusted, audience));
            let claims = id_token
                .claims(&verifier, &pending.nonce)
                .map_err(|failed| format!("the directory's ID token did not verify: {failed}"))?;
            Ok((
                claims.issuer().as_str().to_string(),
                claims.subject().as_str().to_string(),
                claims.auth_time().and_then(|at| at.timestamp_nanos_opt()),
            ))
        };
        // Once more with fresh keys before refusing: a token signed with a key
        // the directory rotated in since the last read is not a bad token.
        let (issuer, subject, authenticated_at_ns) = match verify(&self.current()) {
            Ok(verified) => verified,
            Err(first) => {
                tracing::info!("{first}; reading the directory's keys again");
                self.refresh().await?;
                verify(&self.current())?
            }
        };

        // The token verified above; its payload is read again only for the
        // two claims the core claim set does not name.
        let payload = raw_payload(&id_token.to_string())?;
        Ok(Answered {
            identity: Identity {
                subject: format!("{issuer}|{subject}"),
                display_name: display_name(&payload, &subject),
                groups: groups(&payload, &self.groups_claim),
                login_name: crate::hint::login_name(&payload),
                sign_in_began_at_ns: 0,
                returning_to: None,
            },
            authenticated_at_ns,
        })
    }
}

/// The provider as its discovery document and keys describe it now.
fn client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|failed| failed.to_string())
}

/// Whether this dashboard could sign people in through this issuer: its
/// discovery document is there, names exactly this issuer, and its keys can
/// be read -- the half of `discover` that needs nothing but the issuer.
///
/// What first run tests a firm's answer with (W7.4). Exactly, because the
/// dashboard checks every token's `iss` against this string, and a provider
/// whose issuer ends in `/` and one whose does not are different issuers.
/// First run used to trim the slash, which guessed right for some providers
/// and left the others with a deployment nobody could sign in to; now the
/// provider is asked, and a wrong guess is a finding on the wizard's page.
pub async fn check(issuer: &str) -> Result<(), String> {
    let http = client()?;
    let issuer =
        IssuerUrl::new(issuer.to_string()).map_err(|failed| format!("the issuer: {failed}"))?;
    CoreProviderMetadata::discover_async(issuer, &move |request| send(http.clone(), request))
        .await
        .map(|_| ())
        .map_err(|failed| format!("the directory's discovery document could not be read: {failed}"))
}

async fn fetch(config: &OidcConfig, http: &reqwest::Client) -> Result<Provider, String> {
    let issuer =
        IssuerUrl::new(config.issuer.clone()).map_err(|failed| format!("the issuer: {failed}"))?;
    let client = http.clone();
    let metadata =
        CoreProviderMetadata::discover_async(issuer, &move |request| send(client.clone(), request))
            .await
            .map_err(|failed| {
                format!("the directory's discovery document could not be read: {failed}")
            })?;
    Ok(CoreClient::from_provider_metadata(
        metadata,
        ClientId::new(config.client_id.clone()),
        config.client_secret.clone().map(ClientSecret::new),
    )
    .set_redirect_uri(
        RedirectUrl::new(config.redirect_url.clone())
            .map_err(|failed| format!("the redirect URL: {failed}"))?,
    ))
}

/// Refused when the directory authenticated the person before this sign-in
/// began, beyond the skew: it answered from a session instead of asking.
pub fn fresh(authenticated_at_ns: i64, started_at_ns: i64) -> Result<(), String> {
    if authenticated_at_ns + SKEW_NS < started_at_ns {
        return Err(
            "the directory answered from an earlier sign-in instead of asking you again; \
             sign out of it and try again"
                .into(),
        );
    }
    Ok(())
}

/// Whether an audience other than the client id is one this dashboard was
/// told to accept. Exact match only: no prefix, no case folding.
pub fn trusts(trusted: &[String], audience: &str) -> bool {
    trusted.iter().any(|t| t == audience)
}

fn raw_payload(compact: &str) -> Result<serde_json::Value, String> {
    let part = compact
        .split('.')
        .nth(1)
        .ok_or("the ID token is not a JWT")?;
    let bytes = URL_SAFE_NO_PAD
        .decode(part.trim_end_matches('='))
        .map_err(|failed| failed.to_string())?;
    serde_json::from_slice(&bytes).map_err(|failed| failed.to_string())
}

pub fn display_name(payload: &serde_json::Value, subject: &str) -> String {
    ["name", "preferred_username", "email"]
        .iter()
        .find_map(|claim| {
            payload
                .get(claim)
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
        })
        .unwrap_or(subject)
        .to_string()
}

/// The directory groups a token presents. A claim that is absent, or not a
/// list of strings, presents none: a malformed claim grants nothing.
pub fn groups(payload: &serde_json::Value, claim: &str) -> Vec<String> {
    payload
        .get(claim)
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|g| g.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const T0: i64 = 1_790_380_800_000_000_000;

    #[test]
    fn an_authentication_after_the_sign_in_began_is_fresh() {
        assert!(fresh(T0 + SECOND_NS, T0).is_ok());
        assert!(fresh(T0 - SKEW_NS, T0).is_ok(), "within the skew");
    }

    #[test]
    fn an_answer_from_an_earlier_session_is_refused() {
        let refused = fresh(T0 - SKEW_NS - 1, T0).unwrap_err();
        assert!(refused.contains("earlier sign-in"));
        assert!(
            fresh(T0 - 3_600 * SECOND_NS, T0).is_err(),
            "an hour-old session"
        );
    }

    #[test]
    fn only_a_listed_audience_is_trusted() {
        let trusted = vec!["391790364140240901".to_string()];
        assert!(trusts(&trusted, "391790364140240901"));
        assert!(!trusts(&trusted, "391790364140240902"));
        assert!(!trusts(&trusted, "39179036414024090"));
        assert!(!trusts(&[], "391790364140240901"), "none by default");
    }

    #[test]
    fn groups_come_only_from_a_list_of_strings() {
        assert_eq!(
            groups(&json!({"groups": ["ops", "trading-desk"]}), "groups"),
            ["ops", "trading-desk"]
        );
        assert!(groups(&json!({"groups": "ops"}), "groups").is_empty());
        assert!(groups(&json!({}), "groups").is_empty());
        assert_eq!(groups(&json!({"groups": ["ops", 7]}), "groups"), ["ops"]);
    }

    #[test]
    fn a_name_falls_back_to_the_subject() {
        assert_eq!(
            display_name(&json!({"name": "Ada Park"}), "8812"),
            "Ada Park"
        );
        assert_eq!(
            display_name(&json!({"email": "ada@x.org"}), "8812"),
            "ada@x.org"
        );
        assert_eq!(display_name(&json!({"name": ""}), "8812"), "8812");
    }
}
