//! What the client library says of a login a real server refuses, and of a
//! server that is not there: the words a member's own rule may rest on
//! (DL 2026-12-26, 1226y.1, "only the server's own answer counts").
//!
//! Pinned of async-nats 0.47 at NATS 2.14.10. The library hands a try that
//! failed while it makes its connection again to the event callback as
//! `ClientError::Other`, text alone, the typed kind lost; the text is that
//! kind's own `Display`. A connection asked for by itself returns the kind.

use async_nats::{ClientError, ConnectErrorKind, ConnectOptions, Event};

use meridian_bus::LoginAnswer;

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

/// A relay to the server its sender names last, the connections it carries
/// closed as that changes: a broker started again on another configuration,
/// as a client sees it. It is the one address its client is told of
/// ([`told_of_no_other`]).
async fn relay(first: String) -> (String, tokio::sync::watch::Sender<String>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap().to_string();
    let (to, going) = tokio::sync::watch::channel(first);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let mut going = going.clone();
            tokio::spawn(async move {
                let server = going.borrow_and_update().clone();
                if let Ok(mut server) = tokio::net::TcpStream::connect(server).await {
                    tokio::select! {
                        _ = async {
                            if told_of_no_other(&mut server, &mut client).await.is_ok() {
                                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                            }
                        } => {}
                        _ = going.changed() => {}
                    }
                }
            });
        }
    });
    (at, to)
}

/// The server's first line, its INFO, handed to the client without the
/// addresses the server advertises (`connect_urls`). The client keeps every
/// address a server tells it, a server that refuses its login too, and
/// tries one of all it holds at random: told of the test cluster's three,
/// it goes round the relay to servers that never learn its login, three
/// tries in four.
async fn told_of_no_other(
    server: &mut tokio::net::TcpStream,
    client: &mut tokio::net::TcpStream,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut line = Vec::new();
    while line.last() != Some(&b'\n') {
        line.push(server.read_u8().await?);
    }
    let said = String::from_utf8_lossy(&line);
    let mut info: serde_json::Value = said
        .strip_prefix("INFO ")
        .and_then(|info| serde_json::from_str(info).ok())
        .ok_or(std::io::ErrorKind::InvalidData)?;
    if let Some(info) = info.as_object_mut() {
        info.remove("connect_urls");
    }
    client
        .write_all(format!("INFO {info}\r\n").as_bytes())
        .await
}

/// A connected member whose broker comes back without its user: the bus
/// says the login refused while it has no connection, and each server asked
/// on purpose says so too. Its broker gone, no server answers. Its user
/// known again, the connection is made and nothing is left of the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_login_refused_after_a_loss_is_counted_until_the_connection_is_made() {
    let (refuses, _) = cluster();
    let refuses = refuses.trim_start_matches("nats://").to_string();
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_BOR")
        .expect("MERIDIAN_TEST_BROKER_URL_BOR is not set: run this with `make test-broker`");
    let (login, knows) = url.rsplit_once('@').expect("the URL names its user");
    let (at, to) = relay(knows.to_string()).await;
    let bus = bus_at("login-refused", &format!("{login}@{at}")).await;
    let topic = "platform.book.internal.read-changes";
    let until = |login: bool, lost: bool| {
        let bus = &bus;
        async move {
            for _ in 0..200 {
                let now = bus.refused(topic);
                if (now.login, now.lost) == (login, lost) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("not (login {login}, lost {lost}): {:?}", bus.refused(topic));
        }
    };
    until(false, false).await;
    assert_eq!(bus.login_refused(topic).await, LoginAnswer::NotRefused);
    let first = bus.refused(topic).connection;

    to.send_replace(STOPPED.trim_start_matches("nats://").to_string());
    until(false, true).await;
    assert_eq!(bus.login_refused(topic).await, LoginAnswer::NoAnswer);
    assert!(!bus.refused(topic).login, "a broker gone is no refusal");

    to.send_replace(refuses);
    until(true, true).await;
    assert_eq!(bus.login_refused(topic).await, LoginAnswer::Refused);
    assert_eq!(bus.refused(topic).connection, first, "none made since");

    to.send_replace(knows.to_string());
    until(false, false).await;
    assert!(bus.refused(topic).connection > first);
}
