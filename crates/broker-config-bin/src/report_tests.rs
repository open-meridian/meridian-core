//! The broker's component report beside its supervisor (T12): `serve`'s loop
//! with a fake child, as `serve_tests` has it. The two at a real broker, as
//! the login it admits there, are run by `make test-broker`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Backend as _, NatsBackend};
use meridian_domain::v1::{ComponentHealth, ComponentReport};
use meridian_member::COMPONENT_REPORT_TOPIC;
use prost::Message as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::report::*;
use crate::serve::supervise;
use crate::serve_tests::{on_runtime, server, until, Said, Scratch, QUICK};

/// Quick, as an interval; a report is given as long to be sent.
const EVERY: Duration = Duration::from_millis(300);
const ONE_RESTART: &str =
    "supervised restarts since this container started: 1; the last stop exited 3 at ";

/// `supervise` over a child that exits 3 once and then stays, its report
/// said to `url`, until `done` ends: what it came to, and the words last.
async fn supervised(
    name: &str,
    url: String,
    every: Duration,
    done: impl std::future::Future<Output = ()>,
) -> (Result<(), String>, String) {
    let scratch = Scratch::new(name);
    let started = scratch.path("started");
    let nats = scratch.child(
        "",
        &format!("[ \"$(wc -l < {started})\" -lt 2 ] && exit 3\nexec sleep 60"),
    );
    let (out, log) = (scratch.path("nats.conf"), scratch.path("termination-log"));
    let (said, hears) = watch::channel(String::new());
    let server = server(&nats, &out, &log, QUICK, 50, &said);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminated = Box::pin(async move {
        let _ = stopped.await;
    });
    let mut configuration = Said(|| "port: 4222\n".to_string());
    let supervising = supervise(
        &server,
        "port: 4222\n".into(),
        &mut configuration,
        &mut terminated,
    );
    let (served, ()) = tokio::join!(beside(forever(url, every, hears), supervising), async {
        let twice = until(10, || scratch.lines("started").len() == 2).await;
        assert!(twice, "{:?}", scratch.lines("started"));
        done.await;
        let _ = stop.send(());
    });
    let words = said.borrow().clone();
    (served, words)
}

/// A server that takes the connection and never says a word holds up
/// neither a restart nor the stop: the report waiting on it is let go.
#[test]
fn a_report_that_cannot_be_sent_holds_up_neither_a_restart_nor_the_stop() {
    let (served, words) = on_runtime(async {
        let mute = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = mute.local_addr().unwrap();
        let (taken, mut asked) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((connection, _)) = mute.accept().await {
                held.push(connection);
                let _ = taken.send(());
            }
        });
        // The stop comes while a report is waiting on the mute server.
        let waiting = async move {
            asked.recv().await.expect("a report was tried");
        };
        let url = format!("nats://broker:x@{at}");
        tokio::time::timeout(
            Duration::from_secs(20),
            supervised("report-mute", url, Duration::from_secs(1), waiting),
        )
        .await
        .expect("the stop waited for a report")
    });
    assert_eq!(served, Ok(()));
    assert!(words.starts_with(ONE_RESTART), "{words}");
    let done = on_runtime(async {
        let never = std::future::pending();
        tokio::time::timeout(Duration::from_secs(5), beside(never, async { 7 })).await
    });
    assert_eq!(done, Ok(7));
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A server that is down: each report dropped, and the log says so once,
/// without the login's password.
#[test]
fn a_report_to_a_server_that_is_down_is_dropped_and_said_once() {
    let log = Log::default();
    let writes = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writes.clone())
        .finish();
    let _said_here = tracing::subscriber::set_default(subscriber);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            // Bound and let go: nothing listens there.
            let at = {
                let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
                free.local_addr().unwrap()
            };
            let (_said, hears) = watch::channel("words".to_string());
            let url = format!("nats://broker:its-password@{at}");
            let trying = forever(url, Duration::from_millis(50), hears);
            let ended = tokio::time::timeout(Duration::from_secs(1), trying).await;
            assert!(ended.is_err(), "the reporter ended");
        });
    let said = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert_eq!(said.matches("is dropped").count(), 1, "{said}");
    assert!(!said.contains("its-password"), "{said}");
}

/// What a client and its server said to each other.
#[derive(Clone, Default)]
struct Spoken(Arc<Mutex<(Vec<u8>, Vec<u8>)>>);

impl Spoken {
    /// The protocol's verbs the client sent, and the server's refusals.
    fn verbs_and_refusals(&self) -> (Vec<String>, Vec<String>) {
        let spoken = self.0.lock().unwrap();
        let lines = |bytes: &[u8]| -> Vec<String> {
            String::from_utf8_lossy(bytes)
                .split("\r\n")
                .map(String::from)
                .collect()
        };
        let verbs = ["CONNECT ", "PUB ", "HPUB ", "SUB ", "UNSUB "];
        (
            lines(&spoken.0)
                .iter()
                .filter_map(|line| verbs.iter().find(|verb| line.starts_with(**verb)))
                .map(|verb| verb.trim().to_string())
                .collect(),
            lines(&spoken.1)
                .into_iter()
                .filter(|line| line.starts_with("-ERR"))
                .collect(),
        )
    }
}

/// A relay to `server` that keeps what goes each way.
async fn overheard(server: String) -> (String, Spoken) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap().to_string();
    let spoken = Spoken::default();
    let kept = spoken.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let Ok(server) = TcpStream::connect(&server).await else {
                continue;
            };
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            let (up, down) = (kept.clone(), kept.clone());
            tokio::spawn(async move {
                let mut bytes = [0u8; 4096];
                while let Ok(read @ 1..) = from_client.read(&mut bytes).await {
                    up.0.lock().unwrap().0.extend_from_slice(&bytes[..read]);
                    if to_server.write_all(&bytes[..read]).await.is_err() {
                        break;
                    }
                }
            });
            tokio::spawn(async move {
                let mut bytes = [0u8; 4096];
                while let Ok(read @ 1..) = from_server.read(&mut bytes).await {
                    down.0.lock().unwrap().1.extend_from_slice(&bytes[..read]);
                    if to_client.write_all(&bytes[..read]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (at, spoken)
}

fn at_the_broker(variable: &str) -> String {
    std::env::var(variable).unwrap_or_else(|_| {
        panic!("{variable} is not set: this needs a real broker; run it with `make test-broker`")
    })
}

/// The reports the broker carries of the broker, as the conductor hears them,
/// while `supervised` runs: until two say one restart.
async fn carried(name: &str) -> (Vec<ComponentReport>, Spoken) {
    let listening = NatsBackend::connect(&at_the_broker("MERIDIAN_TEST_BROKER_URL"))
        .await
        .expect("could not reach the test broker");
    let mut heard = listening.subscribe(COMPONENT_REPORT_TOPIC);
    listening.subscribed().await.expect("subscribed");
    let own = at_the_broker("MERIDIAN_TEST_BROKER_URL_BROKER");
    let (login, server) = own.rsplit_once('@').expect("the URL names its user");
    let (at, spoken) = overheard(server.to_string()).await;
    let mut reports = Vec::new();
    let hearing = async {
        let _ = tokio::time::timeout(Duration::from_secs(10), async {
            let mut told = 0;
            while told < 2 {
                let delivery = heard.recv().await.expect("the subscription ended");
                let report = ComponentReport::decode(&delivery.envelope.payload[..]).unwrap();
                // The broker is shared with the other suites' members.
                if report.component == BROKER {
                    let meta = delivery.envelope.meta.unwrap();
                    assert_eq!(meta.publisher_instance_id, BROKER);
                    assert_eq!(meta.topic, COMPONENT_REPORT_TOPIC);
                    told += usize::from(report.detail.starts_with(ONE_RESTART));
                    reports.push(report);
                }
            }
        })
        .await;
    };
    let (served, _) = supervised(name, format!("{login}@{at}"), EVERY, hearing).await;
    assert_eq!(served, Ok(()));
    (reports, spoken)
}

/// T12: after a supervised restart the broker's report says the count, the
/// last stop and its time, over a real broker, as the login it admits; the
/// cluster's own count is its own field, and none here.
#[test]
#[ignore = "needs the test broker: make test-broker"]
fn a_report_carries_the_count_after_a_supervised_restart() {
    let (reports, _) = on_runtime(carried("report-count"));
    let last = reports.last().expect("no report of the broker's was heard");
    assert!(last.detail.starts_with(ONE_RESTART), "{}", last.detail);
    assert_eq!(last.health, ComponentHealth::Serving as i32);
    assert_eq!((last.restarts, last.mode.as_str()), (0, ""));
}

/// P-1, amendment 2: under the real permissions the reporter asks for no
/// subscription and is refused nothing.
#[test]
#[ignore = "needs the test broker: make test-broker"]
fn the_reporter_opens_no_subscription_and_is_refused_nothing() {
    let (reports, spoken) = on_runtime(carried("report-silent"));
    let (verbs, refusals) = spoken.verbs_and_refusals();
    assert!(!verbs.iter().any(|verb| verb == "SUB"), "{verbs:?}");
    assert!(refusals.is_empty(), "{refusals:?}");
    assert!(verbs.iter().any(|verb| verb.ends_with("PUB")), "{verbs:?}");
    assert!(reports.len() >= 2, "{reports:?}");
}
