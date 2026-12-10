//! What the directory says of a person now, where the dashboard can ask
//! without them: LDAP's groups read again by the dashboard's own bind, or
//! an account this deployment holds looked for. One function, so a
//! delegation issuing a token (requirement 7 of
//! spec/clients-act-on-a-persons-delegation) and "Stay signed in"
//! (decisions/015, amended 2026-12-09) ask the same question the same way.
//!
//! On LDAP the re-read sees groups only: an account disabled but still
//! present is still found (a known gap, to v33's identity-provider item).

use std::sync::Arc;

use crate::sign_in::SignIn;

/// The directory's present answer about a person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Present {
    /// Found, with their groups now.
    Found(Vec<String>),
    /// No longer found, or not a person this directory knows: why, in a
    /// sentence.
    Gone(&'static str),
    /// The directory could not be asked: what it said, in a sentence.
    Unreachable(String),
    /// This deployment cannot ask without the person: it signs people in
    /// through a provider, or through nothing.
    NotAsked,
}

/// Which way in a deployment has, as an extension's record names it.
pub fn branch(sign_in: &SignIn) -> &'static str {
    if sign_in.directory.is_some() {
        "ldap"
    } else if sign_in.accounts.is_some() {
        "accounts"
    } else if sign_in.oidc.is_some() {
        "oidc"
    } else {
        "none"
    }
}

/// Ask the directory about `subject` (`<issuer>|<dn>` on LDAP, `local|<name>`
/// for an account), never as the person.
pub async fn of(sign_in: &SignIn, subject: &str) -> Present {
    if let Some(directory) = &sign_in.directory {
        let prefix = format!("{}|", directory.issuer());
        let Some(dn) = subject.strip_prefix(&prefix) else {
            return Present::Gone("the person is not one this directory knows");
        };
        return match directory.groups_of(dn).await {
            Ok(Some(groups)) => Present::Found(groups),
            Ok(None) => Present::Gone("the directory no longer finds this person"),
            Err(failed) => Present::Unreachable(format!(
                "the directory could not be asked about the person: {failed}"
            )),
        };
    }
    if let Some(accounts) = &sign_in.accounts {
        let Some(name) = subject.strip_prefix("local|").map(str::to_string) else {
            return Present::Gone("the person is not an account this deployment holds");
        };
        let store = Arc::clone(accounts);
        let found = tokio::task::spawn_blocking(move || store.by_name(&name))
            .await
            .map_err(|failed| failed.to_string())
            .and_then(|found| found);
        return match found {
            Ok(Some(account)) => Present::Found(account.groups),
            Ok(None) => Present::Gone("the account was removed"),
            Err(failed) => Present::Unreachable(failed),
        };
    }
    Present::NotAsked
}
