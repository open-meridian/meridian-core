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

use crate::delegation::{Delegation, Refusal};
use crate::sign_in::SignIn;
use crate::terminal::Unavailable;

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

/// Why a delegation's person was not read again.
#[derive(Debug)]
pub enum NotRead {
    /// The delegations' store did not answer.
    Store(Unavailable),
    /// The directory could not be asked: what it said.
    Directory(String),
}

/// A delegation as it stands once its person is read again (requirement 7
/// of spec/clients-act-on-a-persons-delegation): their groups now kept as
/// the delegation's, and a person the directory no longer finds, or an
/// account gone, has it revoked. Asked whenever a token is issued on it --
/// at `/oauth/token` and for a plugin's agent -- so at most ten minutes
/// apart while the client works. The delegation, or the refusal it meets
/// now, with the groups' bound `groups_bound`.
pub async fn delegation_now(
    sign_in: &SignIn,
    mut delegation: Delegation,
    groups_bound: Option<i64>,
    now: i64,
) -> Result<Result<Delegation, Refusal>, NotRead> {
    match of(sign_in, &delegation.subject).await {
        Present::Found(groups) => {
            if groups != delegation.directory_groups || sign_in.directory.is_some() {
                sign_in
                    .delegations
                    .groups_read(&delegation.id, groups.clone(), now)
                    .await
                    .map_err(NotRead::Store)?;
                if sign_in.directory.is_some() {
                    delegation.groups_read_at_ns = now;
                }
                delegation.directory_groups = groups;
            }
        }
        Present::Gone(why) => {
            sign_in
                .delegations
                .revoke(&delegation.id, "dashboard", why, now)
                .await
                .map_err(NotRead::Store)?;
            return Ok(Err(Refusal::Revoked));
        }
        Present::Unreachable(failed) => return Err(NotRead::Directory(failed)),
        Present::NotAsked => {}
    }
    Ok(match delegation.refusal(now, groups_bound) {
        Some(refusal) => Err(refusal),
        None => Ok(delegation),
    })
}
