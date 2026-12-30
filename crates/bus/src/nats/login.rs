//! A login the broker refuses: said once, and asked of every server on
//! purpose (M2 4.1.2; DL 2026-12-26, 1226y.1).
//!
//! The client library makes a lost connection again by itself and ends each
//! round at the first server that refuses its login, so what its events say
//! is one server's word, as text alone (crates/bus/tests/nats/
//! login_refused.rs pins both). That word is counted by `refused.rs` for as
//! long as no connection is made, and is no verdict: a server can refuse a
//! right login for a moment as it reads its configuration again. The
//! verdict is a round of our own ([`round`]), read by the error's type.
//!
//! Only a server's own answer is one. A server that is down, not found, not
//! trusted or not heard in time says nothing of the login.

use std::collections::HashSet;
use std::sync::{Mutex, PoisonError};

use async_nats::{ClientError, ConnectError, ConnectErrorKind};

use super::address::{credential_in, redacted};
use super::OTHER_SERVER_WITHIN;
use crate::backend::{BusError, LoginAnswer};

/// The logins refused as this process first connects with them, no
/// connection made since: the user and its servers, never the password.
static REFUSED_AT_FIRST: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// What the bus's log says, at error, of a login a server refused: once
/// until a connection is made, on a connection lost and at the first alike.
pub(super) fn say(user: &str) {
    tracing::error!(user, "the broker refused this member's login");
}

/// Whether the library's word for a try that failed is a server's refusal of
/// the login: its typed kind does not reach the callback, so the text is
/// held to that kind's own.
pub(super) fn refused(error: &ClientError) -> bool {
    matches!(error, ClientError::Other(said)
        if *said == ConnectErrorKind::AuthorizationViolation.to_string())
}

/// The user `url` signs in as; empty where it names none.
pub(super) fn user_in(url: &str) -> String {
    super::user_in(url).unwrap_or_default()
}

/// What a first connection to `url` came to. A login refused is said once
/// until one is made, however often a member's start tries again.
pub(super) fn first(
    url: &str,
    tried: Result<async_nats::Client, ConnectError>,
) -> Result<async_nats::Client, BusError> {
    let whose = format!("{}@{}", user_in(url), redacted(url));
    let mut held = REFUSED_AT_FIRST
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let held = held.get_or_insert_default();
    match &tried {
        Ok(_) => {
            held.remove(&whose);
        }
        Err(failed)
            if matches!(
                failed.kind(),
                ConnectErrorKind::AuthorizationViolation | ConnectErrorKind::Authentication
            ) =>
        {
            if held.insert(whose) {
                say(&user_in(url));
            }
        }
        Err(_) => {}
    }
    tried.map_err(|failed| BusError::HandlerFailed {
        topic: redacted(url),
        detail: failed.to_string(),
    })
}

/// The addresses a server advertises (`connect_urls` in its INFO), each
/// with the scheme `url` has.
pub(super) fn advertised(url: &str, info: &async_nats::ServerInfo) -> Vec<String> {
    let scheme = url.split_once("://").map_or("nats", |(scheme, _)| scheme);
    let addressed = |at: &String| match at.split_once("://") {
        Some(_) => at.clone(),
        None => format!("{scheme}://{at}"),
    };
    info.connect_urls.iter().map(addressed).collect()
}

/// Every server the client knows asked at once whether it takes `url`'s
/// login: those `url` names and `more`, each on a connection of its own,
/// dropped as it is made.
pub(super) async fn round(url: &str, more: Vec<String>) -> LoginAnswer {
    let (_, mut servers) = credential_in(url);
    servers.extend(more);
    servers.sort();
    servers.dedup();
    let asked = servers.iter().map(|server| asked_of(url, server));
    let answers = futures_util::future::join_all(asked).await;
    if answers.contains(&LoginAnswer::NotRefused) {
        LoginAnswer::NotRefused
    } else if answers.contains(&LoginAnswer::Refused) {
        LoginAnswer::Refused
    } else {
        LoginAnswer::NoAnswer
    }
}

/// What the server at `server` answers `url`'s login, within
/// [`OTHER_SERVER_WITHIN`]: the whole try, its name looked up and all, which
/// the library's own time does not hold.
// INTERIM(v33): a name that leads to several servers is asked at one address, the library ending its try at the first refusal, and an address advertised before the loss may be another broker's by then: either can make a writer step down that a server would take; until each address of a name is asked, and an advertised one only of the same cluster
async fn asked_of(url: &str, server: &str) -> LoginAnswer {
    let (options, _) = credential_in(url);
    let trying = options
        .ignore_discovered_servers()
        .connection_timeout(OTHER_SERVER_WITHIN)
        .connect(server);
    let failed = match meridian_clock::within(OTHER_SERVER_WITHIN, trying).await {
        Ok(Ok(_made)) => return LoginAnswer::NotRefused,
        Ok(Err(failed)) => failed,
        Err(_) => return LoginAnswer::NoAnswer,
    };
    let said = std::error::Error::source(&failed);
    if failed.kind() == ConnectErrorKind::AuthorizationViolation {
        LoginAnswer::Refused
    } else if said.is_some_and(|said| said.is::<async_nats::ServerError>()) {
        // It answered, and of something else than the login.
        LoginAnswer::NotRefused
    } else {
        LoginAnswer::NoAnswer
    }
}

#[cfg(test)]
#[path = "login_tests.rs"]
mod tests;
