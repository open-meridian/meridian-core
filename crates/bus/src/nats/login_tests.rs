use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::Arc;

use super::super::NatsBackend;
use super::*;

const INFO: &str = "INFO {\"server_id\":\"fake\",\"server_name\":\"fake\",\"version\":\"2.14.10\",\
                    \"proto\":1,\"headers\":true,\"max_payload\":1048576}\r\n";
const REFUSES: &str = "-ERR 'Authorization Violation'\r\n";
const TAKES: &str = "PONG\r\n";
const FULL: &str = "-ERR 'maximum connections exceeded'\r\n";
/// It takes the connection and says nothing at all.
const SILENT: &str = "";

/// A server that answers each login with the next of `answers`, the last
/// for good: where it is.
fn a_server(answers: &'static [&'static str]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for (tried, client) in listener.incoming().enumerate() {
            let mut client = client.unwrap();
            let answer = answers[tried.min(answers.len() - 1)];
            if answer != SILENT {
                client.write_all(INFO.as_bytes()).unwrap();
                let mut said = BufReader::new(client.try_clone().unwrap()).lines();
                while said.next().is_some_and(|line| line.unwrap() != "PING") {}
                client.write_all(answer.as_bytes()).unwrap();
            }
            if answer == TAKES || answer == SILENT {
                held.push(client);
            }
        }
    });
    at
}

/// An address nothing listens at.
fn nobody() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

async fn asked(servers: &[String]) -> LoginAnswer {
    round(&format!("nats://bor:pw@{}", servers.join(",")), Vec::new()).await
}

#[tokio::test]
async fn every_server_refusing_is_a_refusal() {
    let servers = [
        a_server(&[REFUSES]),
        a_server(&[REFUSES]),
        a_server(&[REFUSES]),
    ];
    assert_eq!(asked(&servers).await, LoginAnswer::Refused);
}

#[tokio::test]
async fn one_server_of_three_that_takes_the_login_is_no_refusal() {
    let servers = [
        a_server(&[REFUSES]),
        a_server(&[TAKES]),
        a_server(&[REFUSES]),
    ];
    assert_eq!(asked(&servers).await, LoginAnswer::NotRefused);
    // Known by its advertisement alone, as the URL names one of three.
    let url = format!("nats://bor:pw@{}", servers[0]);
    let more = format!("nats://{}", servers[1]);
    assert_eq!(round(&url, vec![more]).await, LoginAnswer::NotRefused);
}

/// One refuses and two say nothing, one of them there: refused, and no
/// later than one server is given.
#[tokio::test]
async fn one_that_refuses_beside_two_that_are_silent_is_a_refusal() {
    let servers = [a_server(&[SILENT]), a_server(&[REFUSES]), nobody()];
    let within = OTHER_SERVER_WITHIN + std::time::Duration::from_secs(1);
    let answer = tokio::time::timeout(within, asked(&servers)).await;
    assert_eq!(answer, Ok(LoginAnswer::Refused), "asked at once");
}

#[tokio::test]
async fn no_server_answering_is_no_answer() {
    let servers = [a_server(&[SILENT]), nobody(), nobody()];
    assert_eq!(asked(&servers).await, LoginAnswer::NoAnswer);
}

/// A server that answers something else has not refused the login.
#[tokio::test]
async fn a_server_that_says_another_error_is_no_refusal() {
    let servers = [a_server(&[REFUSES]), a_server(&[FULL])];
    assert_eq!(asked(&servers).await, LoginAnswer::NotRefused);
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, said: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(said);
        Ok(said.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn heard() -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let writer = log.clone();
        let said = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(said))
    }
    /// How many lines say, at error, that the login was refused.
    fn lines(&self) -> usize {
        let said = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        assert!(!said.contains("not-said"), "the password: {said}");
        said.lines()
            .filter(|line| line.contains("ERROR"))
            .filter(|line| line.contains("the broker refused this member's login"))
            .count()
    }
}

/// A member's start tries again every few seconds: one line, not one a
/// try, and another once a connection was made between.
#[tokio::test]
async fn a_first_login_refused_is_said_once_until_a_connection_is_made() {
    let (log, _hears) = Log::heard();
    let server = a_server(&[REFUSES, REFUSES, REFUSES, TAKES, REFUSES]);
    let url = format!("nats://bor:not-said@{server}");
    for _ in 0..3 {
        assert!(NatsBackend::connect(&url).await.is_err());
        assert_eq!(log.lines(), 1);
    }
    drop(NatsBackend::connect(&url).await.expect("taken"));
    assert!(NatsBackend::connect(&url).await.is_err());
    assert_eq!(log.lines(), 2, "said again after a connection made");
}

/// A server that is not there is no refusal, and not said as one.
#[tokio::test]
async fn a_first_connection_that_reached_nobody_says_no_refusal() {
    let (log, _hears) = Log::heard();
    let url = format!("nats://bor:not-said@{}", nobody());
    assert!(NatsBackend::connect(&url).await.is_err());
    assert_eq!(log.lines(), 0);
}
