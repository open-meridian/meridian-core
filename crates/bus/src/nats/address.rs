//! Where the bus's client connects and what it presents there, read from
//! its broker's URL.

use super::{UNANSWERED, UNWRITTEN};

/// The internal CA's certificate, a PEM file, where the deployment's
/// internal TLS is on (the chart's `tls.internal.enabled`; ruling 1084).
/// Every client in the runtime reads it: the broker's here, the database's
/// and a front door's through meridian-changes' `tls`.
pub const INTERNAL_TLS_CA: &str = "MERIDIAN_INTERNAL_TLS_CA";

/// Split `nats://user:password@host` into what to present and where.
///
/// Taken from the URL rather than from a second setting, because that is where
/// a broker's client expects it and a second way to pass a credential is a
/// second place for it to be wrong. The client library does not read it from
/// there itself, which is the kind of thing that fails as an authentication
/// error naming no user at all.
///
/// A cluster of servers (step 3b, `broker.replicas: 3`) is every server, by
/// its name, after the one credential: `nats://user:password@a:4222,b:4222`,
/// each tried in turn and reconnected to when one is lost.
///
/// Its inboxes are made under its user's prefix, the only inboxes the broker
/// grants that user (v31a, item 2; [`crate::inbox`]).
pub(super) fn credential_in(url: &str) -> (async_nats::ConnectOptions, Vec<String>) {
    let (scheme, rest) = url.split_once("://").unwrap_or(("nats", url));

    let (options, hosts): (async_nats::ConnectOptions, &str) = match rest.rsplit_once('@') {
        None => (async_nats::ConnectOptions::new(), rest),
        Some((credential, hosts)) => {
            let (user, password) = credential.split_once(':').unwrap_or((credential, ""));
            (
                async_nats::ConnectOptions::with_user_and_password(
                    user.to_string(),
                    password.to_string(),
                )
                .custom_inbox_prefix(crate::inbox::prefix(user)),
                hosts,
            )
        }
    };
    let servers = hosts
        .split(',')
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map(|host| match host.split_once("://") {
            Some(_) => host.to_string(),
            None => format!("{scheme}://{host}"),
        })
        .collect();
    // A server that does not answer is given as long as the heartbeat
    // gives one, before the next is tried.
    let options = options
        .connection_timeout(UNANSWERED)
        .ping_interval(UNWRITTEN);
    (
        with_internal_tls(options, std::env::var(INTERNAL_TLS_CA).ok()),
        servers,
    )
}

/// Over TLS, and only over TLS, where the deployment's internal TLS is on:
/// each server verified against the internal CA by the name it was given.
/// Only those names: a cluster's servers also tell a client each other's
/// addresses, by IP, which no certificate names, and every server is named
/// in the URL already.
fn with_internal_tls(
    options: async_nats::ConnectOptions,
    ca: Option<String>,
) -> async_nats::ConnectOptions {
    match ca.filter(|path| !path.trim().is_empty()) {
        None => options,
        Some(ca) => options
            .require_tls(true)
            .add_root_certificates(std::path::PathBuf::from(ca))
            .ignore_discovered_servers(),
    }
}

/// The address without its credential, for anything anybody will read.
pub(super) fn redacted(url: &str) -> String {
    let (_, servers) = credential_in(url);
    servers.join(",")
}

#[cfg(test)]
mod address_tests {
    use super::*;

    #[test]
    fn one_server_or_every_server_of_a_cluster_with_one_credential() {
        assert_eq!(
            credential_in("nats://lake:pw@broker.ns.svc:4222").1,
            vec!["nats://broker.ns.svc:4222".to_string()]
        );
        assert_eq!(
            credential_in("nats://lake:pw@b-0.m:4222,b-1.m:4222,b-2.m:4222").1,
            vec![
                "nats://b-0.m:4222".to_string(),
                "nats://b-1.m:4222".to_string(),
                "nats://b-2.m:4222".to_string()
            ]
        );
        assert_eq!(
            credential_in("nats://127.0.0.1:4222").1,
            vec!["nats://127.0.0.1:4222".to_string()]
        );
        // Never the credential, in anything said.
        assert_eq!(
            redacted("nats://lake:pw@b-0.m:4222,b-1.m:4222"),
            "nats://b-0.m:4222,nats://b-1.m:4222"
        );
    }
}
