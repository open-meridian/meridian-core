//! The instruments, `/metrics`, and OTLP's push, each held to the closed
//! set: no planted record reaches a series, a scrape or a pushed body.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener as StdListener};
use std::sync::{Arc, Mutex};

use meridian_clock::ManualClock;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::KeyValue as WireKeyValue;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use prost::Message as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing_subscriber::layer::SubscriberExt;

use super::*;

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn started(settings: Settings) -> Telemetry {
    Telemetry::start(settings, "meridian-lake", "1.2.3").expect("telemetry starts")
}

fn a_full_reading() -> Memory {
    Memory {
        usage: Some(300 << 20),
        limit: Some(1 << 30),
        peak: Some(400 << 20),
        budget_limit: Some(700 << 20),
        budget_usage: Some(5 << 20),
        budget_peak: Some(90 << 20),
        budget_reservations: Some(42),
    }
}

/// Each sample line's metric name and label names, `target_info`'s apart.
fn samples(text: &str) -> Vec<(String, BTreeSet<String>)> {
    text.lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| {
            let name_end = line.find(['{', ' ']).unwrap();
            let name = line[..name_end].to_string();
            let mut labels = BTreeSet::new();
            if line[name_end..].starts_with('{') {
                let body = &line[name_end + 1..line.rfind('}').unwrap()];
                let mut rest = body;
                while let Some(eq) = rest.find("=\"") {
                    labels.insert(rest[..eq].trim_start_matches(',').to_string());
                    let mut at = eq + 2;
                    let bytes = rest.as_bytes();
                    while bytes[at] != b'"' {
                        at += if bytes[at] == b'\\' { 2 } else { 1 };
                    }
                    rest = &rest[at + 1..];
                }
            }
            (name, labels)
        })
        .collect()
}

#[test]
fn every_adopted_instrument_renders_under_its_openmetrics_name() {
    let telemetry = started(Settings::default());
    telemetry.request_answered("platform.book.query.read-positions", Outcome::Ok, 0.02);
    telemetry.request_refused("REFUSAL_REASON_OVERLOADED");
    telemetry.request_shed();
    telemetry.observe_memory(a_full_reading);
    let text = telemetry.render().unwrap();
    let scope = format!("otel_scope_name=\"meridian-telemetry\",otel_scope_version=\"{VERSION}\"");
    for expected in [
        "# TYPE meridian_request_duration_seconds histogram",
        "# UNIT meridian_request_duration_seconds seconds",
        "# HELP meridian_request_duration_seconds How long a component took to answer a request, by topic and outcome.",
        "# TYPE meridian_request_refusals counter",
        &format!("meridian_request_refusals_total{{meridian_reason=\"REFUSAL_REASON_OVERLOADED\",{scope}}} 1"),
        &format!("meridian_request_sheds_total{{{scope}}} 1"),
        "# TYPE process_memory_usage_bytes gauge",
        &format!("process_memory_usage_bytes{{{scope}}} {}", 300u64 << 20),
        &format!("meridian_memory_limit_bytes{{{scope}}} {}", 1u64 << 30),
        "# TYPE meridian_memory_peak_bytes gauge",
        &format!("meridian_memory_peak_bytes{{{scope}}} {}", 400u64 << 20),
        &format!("meridian_memory_budget_limit_bytes{{{scope}}} {}", 700u64 << 20),
        &format!("meridian_memory_budget_usage_bytes{{{scope}}} {}", 5u64 << 20),
        &format!("meridian_memory_budget_peak_bytes{{{scope}}} {}", 90u64 << 20),
        "# TYPE meridian_memory_budget_reservations counter",
        &format!("meridian_memory_budget_reservations_total{{{scope}}} 42"),
    ] {
        assert!(text.lines().any(|line| line == expected), "no line {expected:?} in\n{text}");
    }
    let point = format!(
        "meridian_outcome=\"ok\",meridian_topic=\"platform.book.query.read-positions\",{scope}"
    );
    for le in [
        "0.005", "0.01", "0.025", "0.05", "0.075", "0.1", "0.25", "0.5", "0.75", "1.0", "2.5",
        "5.0", "7.5", "10.0", "+Inf",
    ] {
        assert!(
            text.contains(&format!(
                "meridian_request_duration_seconds_bucket{{{point},le=\"{le}\"}}"
            )),
            "le {le}"
        );
    }
    assert!(text.contains(&format!(
        "meridian_request_duration_seconds_count{{{point}}} 1"
    )));
    assert!(text.ends_with("# EOF\n"));
}

#[test]
fn a_scrape_carries_the_closed_set_and_nothing_else() {
    let telemetry = started(Settings::default());
    telemetry
        .record(
            Measure::RequestDuration { seconds: 0.3 },
            &[
                (
                    TOPIC,
                    "platform.custody.snaptrade-1.event.sync-status-reported",
                ),
                (OUTCOME, "ACC-7"),
            ],
        )
        .unwrap();
    telemetry.request_refused("REFUSAL_REASON_OVERLOADED");
    for planted in [
        ("account", "ACC-7"),
        ("price", "101.25"),
        ("rpc.method", "read"),
        (DATASET, "fx"),
    ] {
        assert!(
            telemetry.record(Measure::RequestShed, &[planted]).is_err(),
            "{planted:?}"
        );
        assert!(
            telemetry
                .record(
                    Measure::RequestDuration { seconds: 1.0 },
                    &[(TOPIC, "platform.book.query.read"), planted]
                )
                .is_err(),
            "{planted:?}"
        );
    }
    telemetry.observe_memory(a_full_reading);
    let text = telemetry.render().unwrap();
    let admitted: BTreeSet<String> = CLOSED_SET
        .iter()
        .map(|key| key.replace('.', "_"))
        .chain(["le", "otel_scope_name", "otel_scope_version"].map(String::from))
        .collect();
    let target: BTreeSet<String> = [
        "service_name",
        "service_version",
        "telemetry_sdk_language",
        "telemetry_sdk_name",
        "telemetry_sdk_version",
    ]
    .map(String::from)
    .into();
    for (name, labels) in samples(&text) {
        let allowed = if name == "target_info" {
            &target
        } else {
            &admitted
        };
        assert!(labels.is_subset(allowed), "{name} carries {labels:?}");
    }
    for planted in [
        "ACC-7",
        "101.25",
        "account",
        "price",
        "snaptrade-1",
        "rpc_method",
    ] {
        assert!(!text.contains(planted), "{planted} in\n{text}");
    }
    assert!(text.contains("meridian_topic=\"[masked]\""));
    assert!(text.contains("meridian_outcome=\"[masked]\""));
    assert!(
        !text.contains("meridian_request_sheds_total"),
        "a refused measurement is not recorded"
    );
}

#[test]
fn the_resource_names_the_service_and_the_admin_may_rename_it() {
    let text = started(Settings::default()).render().unwrap();
    let target = text
        .lines()
        .find(|line| line.starts_with("target_info"))
        .unwrap();
    assert!(
        target.contains("service_name=\"meridian-lake\""),
        "{target}"
    );
    assert!(target.contains("service_version=\"1.2.3\""), "{target}");
    let renamed = started(Settings {
        service_name: Some("lake-eu".into()),
        ..Settings::default()
    });
    assert!(renamed
        .render()
        .unwrap()
        .contains("service_name=\"lake-eu\""));
}

#[test]
fn a_reading_not_known_sends_no_value() {
    let telemetry = started(Settings::default());
    telemetry.observe_memory(|| Memory {
        usage: Some(1024),
        ..Memory::default()
    });
    let text = telemetry.render().unwrap();
    assert!(text.contains("process_memory_usage_bytes{"));
    for absent in [
        "meridian_memory_limit_bytes{",
        "meridian_memory_peak_bytes{",
        "meridian_memory_budget_limit_bytes{",
        "meridian_memory_budget_reservations_total{",
    ] {
        assert!(!text.contains(absent), "{absent} in\n{text}");
    }
}

#[test]
fn an_unset_or_empty_endpoint_builds_no_exporter() {
    for value in [None, Some(""), Some("  ")] {
        let settings = Settings::read(|name| match name {
            OTLP_ENDPOINT_ENV => value.map(String::from),
            _ => None,
        })
        .unwrap();
        assert_eq!(settings.otlp_endpoint, None, "{value:?}");
        let telemetry = started(settings);
        assert!(!telemetry.exports_otlp(), "{value:?} built an exporter");
        telemetry.request_shed();
        telemetry.flush().unwrap();
    }
    let set = started(Settings {
        otlp_endpoint: Some("http://127.0.0.1:9".into()),
        ..Settings::default()
    });
    assert!(set.exports_otlp());
}

#[tokio::test]
async fn no_port_opens_no_socket() {
    let telemetry = started(Settings::default());
    assert!(listen(&telemetry).await.unwrap().is_none());
}

#[tokio::test]
async fn a_port_set_serves_metrics_there() {
    let port = StdListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let telemetry = started(Settings {
        metrics_port: Some(port),
        ..Settings::default()
    });
    let listening = listen(&telemetry).await.unwrap().expect("a port was set");
    assert_eq!(listening.address.port(), port);
    let answer = ask(SocketAddr::from(([127, 0, 0, 1], port)), "GET", "/metrics").await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    listening.stop();
}

async fn ask(address: SocketAddr, method: &str, path: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = format!("{method} {path} HTTP/1.1\r\nhost: metrics\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

#[tokio::test]
async fn the_listener_answers_get_metrics_and_nothing_else() {
    let telemetry = started(Settings::default());
    telemetry.request_shed();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listening = serve(telemetry, listener).unwrap();
    let answer = ask(listening.address, "GET", "/metrics").await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(
        answer
            .to_ascii_lowercase()
            .contains(&format!("content-type: {CONTENT_TYPE}")),
        "{answer}"
    );
    assert!(answer.contains("meridian_request_sheds_total{"), "{answer}");
    assert!(answer.ends_with("# EOF\n"), "{answer}");
    for (method, path, status) in [
        ("POST", "/metrics", "405"),
        ("PUT", "/metrics", "405"),
        ("GET", "/", "404"),
        ("GET", "/healthz", "404"),
    ] {
        let answer = ask(listening.address, method, path).await;
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {status}")),
            "{method} {path}: {answer}"
        );
    }
    listening.stop();
}

/// Each request's path and body.
type Received = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// An OTLP receiver over HTTP: every request's path and body, answered 200.
struct Receiver {
    address: SocketAddr,
    got: Received,
}

impl Receiver {
    fn start() -> Self {
        let listener = StdListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let got = Arc::new(Mutex::new(Vec::new()));
        let kept = got.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let kept = kept.clone();
                std::thread::spawn(move || Receiver::answer(stream, kept));
            }
        });
        Receiver { address, got }
    }

    fn answer(stream: std::net::TcpStream, got: Received) {
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        loop {
            let mut first = String::new();
            if reader.read_line(&mut first).unwrap_or(0) == 0 {
                return;
            }
            let path = first
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .to_string();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            got.lock().unwrap().push((path, body));
            writer
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n")
                .unwrap();
        }
    }

    fn bodies(&self, path: &str) -> Vec<Vec<u8>> {
        self.got
            .lock()
            .unwrap()
            .iter()
            .filter(|(at, _)| at == path)
            .map(|(_, body)| body.clone())
            .collect()
    }
}

fn keys(attributes: &[WireKeyValue]) -> impl Iterator<Item = &str> {
    attributes.iter().map(|kv| kv.key.as_str())
}

#[test]
fn otlp_pushes_metrics_holding_the_closed_set() {
    let receiver = Receiver::start();
    let telemetry = started(Settings {
        otlp_endpoint: Some(format!("http://{}/", receiver.address)),
        ..Settings::default()
    });
    telemetry.request_answered(
        "platform.custody.snaptrade-1.event.sync-status-reported",
        Outcome::Ok,
        0.2,
    );
    telemetry.request_refused("REFUSAL_REASON_OVERLOADED");
    assert!(telemetry
        .record(Measure::RequestShed, &[("account", "ACC-7")])
        .is_err());
    telemetry.observe_memory(a_full_reading);
    telemetry.flush().unwrap();
    let bodies = receiver.bodies("/v1/metrics");
    assert!(!bodies.is_empty(), "nothing was pushed to /v1/metrics");
    let mut names = BTreeSet::new();
    for body in &bodies {
        for planted in ["ACC-7", "snaptrade-1", "account"] {
            assert!(
                !body.windows(planted.len()).any(|w| w == planted.as_bytes()),
                "{planted} pushed"
            );
        }
        let request = ExportMetricsServiceRequest::decode(body.as_slice()).unwrap();
        for resource in &request.resource_metrics {
            let resource_keys: BTreeSet<&str> =
                keys(&resource.resource.as_ref().unwrap().attributes).collect();
            assert!(
                resource_keys.contains("service.name") && resource_keys.contains("service.version")
            );
            for scope in &resource.scope_metrics {
                assert_eq!(scope.scope.as_ref().unwrap().name, "meridian-telemetry");
                for metric in &scope.metrics {
                    names.insert(metric.name.clone());
                    let points: Vec<&[WireKeyValue]> = match metric.data.as_ref().unwrap() {
                        Data::Gauge(g) => g
                            .data_points
                            .iter()
                            .map(|p| p.attributes.as_slice())
                            .collect(),
                        Data::Sum(s) => s
                            .data_points
                            .iter()
                            .map(|p| p.attributes.as_slice())
                            .collect(),
                        Data::Histogram(h) => h
                            .data_points
                            .iter()
                            .map(|p| p.attributes.as_slice())
                            .collect(),
                        other => panic!("{} is {other:?}", metric.name),
                    };
                    for attributes in points {
                        for key in keys(attributes) {
                            assert!(CLOSED_SET.contains(&key), "{} carries {key}", metric.name);
                        }
                    }
                }
            }
        }
    }
    let expected: BTreeSet<String> = [
        REQUEST_DURATION,
        REQUEST_REFUSALS,
        MEMORY_USAGE,
        MEMORY_LIMIT,
        MEMORY_PEAK,
        BUDGET_LIMIT,
        BUDGET_USAGE,
        BUDGET_PEAK,
        BUDGET_RESERVATIONS,
    ]
    .map(String::from)
    .into();
    assert!(expected.is_subset(&names), "pushed {names:?}");
    telemetry.shutdown().unwrap();
}

#[test]
fn otlp_pushes_log_lines_after_redaction() {
    let receiver = Receiver::start();
    let telemetry = started(Settings {
        otlp_endpoint: Some(format!("http://{}", receiver.address)),
        ..Settings::default()
    });
    let layer = telemetry.redacting(
        Arc::new(ManualClock::at(1_796_635_800_000_000_000)),
        None::<fn() -> std::io::Sink>,
    );
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        tracing::info!(
            meridian.component = "lake",
            account = "ACC-7",
            price = 101.25,
            "connected with token=abc123 as planned"
        );
    });
    telemetry.flush().unwrap();
    let bodies = receiver.bodies("/v1/logs");
    assert!(!bodies.is_empty(), "nothing was pushed to /v1/logs");
    let mut lines = 0;
    for body in &bodies {
        for planted in ["ACC-7", "101.25", "abc123", "account", "price"] {
            assert!(
                !body.windows(planted.len()).any(|w| w == planted.as_bytes()),
                "{planted} pushed"
            );
        }
        let request = ExportLogsServiceRequest::decode(body.as_slice()).unwrap();
        for resource in &request.resource_logs {
            for scope in &resource.scope_logs {
                for record in &scope.log_records {
                    lines += 1;
                    let attributes: Vec<&str> = keys(&record.attributes).collect();
                    assert_eq!(attributes, ["meridian.component"]);
                    assert_eq!(record.severity_text, "INFO");
                    assert_eq!(record.time_unix_nano, 1_796_635_800_000_000_000);
                    let body = format!("{:?}", record.body.as_ref().unwrap());
                    assert!(
                        body.contains("connected with token=[masked] as planned"),
                        "{body}"
                    );
                }
            }
        }
    }
    assert_eq!(lines, 1);
    telemetry.shutdown().unwrap();
}
