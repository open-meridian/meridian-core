//! What the client library says of a login a real server refuses, and of a
//! server that is not there: the words a member's own rule may rest on
//! (DL 2026-12-26, 1226y.1, "only the server's own answer counts").
//!
//! Pinned of async-nats 0.47 at NATS 2.14.10. The library hands a try that
//! failed while it makes its connection again to the event callback as
//! `ClientError::Other`, text alone, the typed kind lost; the text is that
//! kind's own `Display`. A connection asked for by itself returns the kind.

use async_nats::{ClientError, ConnectErrorKind, ConnectOptions, Event};

use super::*;

/// Nothing listens there: a server that is stopped.
const STOPPED: &str = "nats://127.0.0.1:1";

/// What the callback hears, in the first `within`, of a client that makes
/// its connection at `servers` as `user`, and whether it made one.
async fn heard(
    (user, password): (&str, &str),
    servers: &[&str],
    in_order: bool,
    within: Duration,
) -> (Vec<String>, bool) {
    let (say, mut said) = tokio::sync::mpsc::unbounded_channel();
    let mut options = ConnectOptions::with_user_and_password(user.into(), password.into())
        .retry_on_initial_connect()
        .ignore_discovered_servers()
        .connection_timeout(Duration::from_secs(2))
        .event_callback(move |event| {
            let _ = say.send(event);
            async {}
        });
    if in_order {
        options = options.retain_servers_order();
    }
    let client = options.connect(servers).await.expect("tried behind");
    let (mut words, mut made) = (Vec::new(), false);
    let _ = tokio::time::timeout(within, async {
        while let Some(event) = said.recv().await {
            match event {
                Event::ClientError(ClientError::Other(word)) => words.push(word),
                Event::Connected => {
                    made = true;
                    break;
                }
                other => panic!("neither a try that failed nor a connection: {other:?}"),
            }
        }
    })
    .await;
    drop(client);
    words.sort();
    words.dedup();
    (words, made)
}

/// A login no server knows and a wrong password read alike, and a server
/// that is not there reads otherwise. Asked for by itself, a connection
/// refused says so by its kind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_login_and_a_stopped_server_are_told_apart_by_the_clients_words() {
    let (server, _) = cluster();
    let while_trying = Duration::from_secs(3);
    let refused = ConnectErrorKind::AuthorizationViolation.to_string();
    assert_eq!(refused, "authorization violation");
    for login in [("nobody-knows", "x"), ("moved", "not-its-password")] {
        assert_eq!(
            heard(login, &[&server], false, while_trying).await,
            (vec![refused.clone()], false),
            "{login:?}"
        );
        let alone = ConnectOptions::with_user_and_password(login.0.into(), login.1.into())
            .connect(&server)
            .await
            .expect_err("no server knows it");
        assert_eq!(alone.kind(), ConnectErrorKind::AuthorizationViolation);
    }
    assert_eq!(
        heard(("moved", "moved-dev-only"), &[STOPPED], false, while_trying).await,
        (vec![ConnectErrorKind::Io.to_string()], false),
        "a stopped server is no refusal"
    );
}

/// One refusal does not say every server refused: the client ends its
/// round at the first that refuses, so in the order it was given the next
/// server, which knows the login, is never tried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_login_ends_the_clients_round_at_that_server() {
    let (refuses, _) = cluster();
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_BOR")
        .expect("MERIDIAN_TEST_BROKER_URL_BOR is not set: run this with `make test-broker`");
    let (login, server) = url.rsplit_once('@').expect("the URL names its user");
    let login = login.trim_start_matches("nats://").split_once(':').unwrap();
    let knows = format!("nats://{server}");
    let refused = ConnectErrorKind::AuthorizationViolation.to_string();
    let within = Duration::from_secs(5);
    assert_eq!(
        heard(login, &[&refuses, &knows], true, within).await,
        (vec![refused], false),
        "the second server knows it and was tried"
    );
    let (_, made) = heard(login, &[&knows, &refuses], true, within).await;
    assert!(made, "the server that knows it, tried first, takes it");
}
