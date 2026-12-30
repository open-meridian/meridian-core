//! A component's telemetry by open standards
//! (spec/a-deployment-is-observable-by-open-standards; the product owner's
//! ruling of 2026-11-09): its metrics and its logs through OpenTelemetry,
//! pushed by OTLP where the deployment's admin sets an endpoint, its metrics
//! served as OpenMetrics on `/metrics` where the admin sets a port, and its
//! log lines as JSON where the admin asks for them. Everything is off until
//! it is set, and nothing in the product depends on it.
//!
//! Telemetry never carries a record (section 3). A measurement's attributes
//! are held to the closed set ([`CLOSED_SET`]) and to the keys its
//! instrument carries, anything else refused ([`Refused`]); a log line keeps
//! the closed set's fields alone, and masks anything shaped like a secret
//! ([`mask_secrets`]). No library is instrumented automatically: what is
//! measured is what a component records through [`Telemetry`].
//!
//! The instruments, under the names adopted for them:
//!
//! | Name | Instrument | Unit | Attributes |
//! |---|---|---|---|
//! | `meridian.request.duration` | Histogram | `s` | `meridian.topic`, `meridian.outcome` |
//! | `meridian.request.refusals` | Counter | `{request}` | `meridian.reason`, `meridian.plugin.instance` |
//! | `meridian.request.sheds` | Counter | `{request}` | none |
//! | `process.memory.usage` | asynchronous UpDownCounter | `By` | none |
//! | `meridian.memory.limit` | asynchronous UpDownCounter | `By` | none |
//! | `meridian.memory.peak` | asynchronous Gauge | `By` | none |
//! | `meridian.memory.budget.limit` | asynchronous UpDownCounter | `By` | none |
//! | `meridian.memory.budget.usage` | asynchronous UpDownCounter | `By` | none |
//! | `meridian.memory.budget.peak` | asynchronous Gauge | `By` | none |
//! | `meridian.memory.budget.reservations` | asynchronous Counter | `{reservation}` | none |

mod attributes;
mod listener;
mod logs;
mod openmetrics;
mod settings;
#[cfg(test)]
mod tests;

use std::sync::{Arc, OnceLock, RwLock, Weak};
use std::time::Duration;

use meridian_clock::Clock;
use opentelemetry::logs::LoggerProvider as _;
use opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider as _};
use opentelemetry::{InstrumentationScope, KeyValue};
use opentelemetry_otlp::{Protocol, WithExportConfig as _};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};
use opentelemetry_sdk::resource::{Resource, TelemetryResourceDetector};
use tracing::Subscriber;
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::LookupSpan;

pub use attributes::{
    mask_secrets, Outcome, Refused, CLOSED_SET, COMPONENT, DATASET, MASK, OUTCOME, PLUGIN_INSTANCE,
    REASON, SEVERITY, TOPIC,
};
pub use listener::{listen, serve, Listening};
pub use logs::Redacting;
pub use openmetrics::CONTENT_TYPE;
pub use settings::{
    LogFormat, Settings, LOG_FORMAT_ENV, METRICS_PORT_ENV, OTLP_ENDPOINT_ENV, SERVICE_NAME_ENV,
};

/// How long a component took to answer a request.
pub const REQUEST_DURATION: &str = "meridian.request.duration";
/// Requests a component refused.
pub const REQUEST_REFUSALS: &str = "meridian.request.refusals";
/// Requests a component cancelled above its shed line.
pub const REQUEST_SHEDS: &str = "meridian.request.sheds";
/// The process's resident memory (the semantic conventions' name).
pub const MEMORY_USAGE: &str = "process.memory.usage";
/// The container's memory limit.
pub const MEMORY_LIMIT: &str = "meridian.memory.limit";
/// The most resident memory since the process started.
pub const MEMORY_PEAK: &str = "meridian.memory.peak";
/// The working budget requests reserve against.
pub const BUDGET_LIMIT: &str = "meridian.memory.budget.limit";
/// What requests in flight have reserved.
pub const BUDGET_USAGE: &str = "meridian.memory.budget.usage";
/// The most reserved at once since the process started.
pub const BUDGET_PEAK: &str = "meridian.memory.budget.peak";
/// Reservations granted since the process started.
pub const BUDGET_RESERVATIONS: &str = "meridian.memory.budget.reservations";

/// The request duration's bucket boundaries, in seconds: the semantic
/// conventions' advisory boundaries for a duration.
pub const DURATION_BOUNDARIES: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// A component's memory as its budget accounts for it, in bytes; `None`
/// where it is not known (no container limit on a desktop, say), which
/// sends no value at all.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Memory {
    pub usage: Option<u64>,
    pub limit: Option<u64>,
    pub peak: Option<u64>,
    pub budget_limit: Option<u64>,
    pub budget_usage: Option<u64>,
    pub budget_peak: Option<u64>,
    pub budget_reservations: Option<u64>,
}

/// One measurement, given with its attributes to [`Telemetry::record`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Measure {
    /// A request answered, after `seconds`: carries `meridian.topic` and
    /// `meridian.outcome`.
    RequestDuration { seconds: f64 },
    /// A request refused: carries `meridian.reason`, and
    /// `meridian.plugin.instance` where it is a plugin's request the bus's
    /// sender check dropped (M5 3.4).
    RequestRefused,
    /// A request shed: carries nothing.
    RequestShed,
}

/// What could not be started or read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The OTLP exporter could not be built from the endpoint given.
    Otlp(String),
    /// The metrics could not be collected, flushed or shut down.
    Metrics(String),
    /// The logs could not be flushed or shut down.
    Logs(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Otlp(why) => write!(f, "telemetry's OTLP export could not start: {why}"),
            Error::Metrics(why) => write!(f, "telemetry's metrics: {why}"),
            Error::Logs(why) => write!(f, "telemetry's logs: {why}"),
        }
    }
}

impl std::error::Error for Error {}

type MemorySource = Arc<RwLock<Option<Box<dyn Fn() -> Memory + Send + Sync>>>>;

/// A component's telemetry: cheap to clone, every clone the same.
#[derive(Clone)]
pub struct Telemetry {
    inner: Arc<Inner>,
}

struct Inner {
    settings: Settings,
    meters: SdkMeterProvider,
    pull: Arc<ManualReader>,
    pushes_metrics: bool,
    logs: Option<SdkLoggerProvider>,
    duration: Histogram<f64>,
    refusals: Counter<u64>,
    sheds: Counter<u64>,
    memory: MemorySource,
    _observed: Vec<Box<dyn std::any::Any + Send + Sync>>,
}

impl Telemetry {
    /// Starts telemetry for the binary `service` (its `service.name`, unless
    /// `OTEL_SERVICE_NAME` overrides it) at `version` (its
    /// `service.version`). An OTLP exporter is built only where `settings`
    /// name an endpoint; no socket is opened here.
    pub fn start(settings: Settings, service: &str, version: &str) -> Result<Self, Error> {
        let resource = Resource::builder_empty()
            .with_service_name(
                settings
                    .service_name
                    .clone()
                    .unwrap_or_else(|| service.to_string()),
            )
            .with_attribute(KeyValue::new("service.version", version.to_string()))
            .with_detector(Box::new(TelemetryResourceDetector))
            .build();
        let pull = Arc::new(ManualReader::builder().build());
        let mut meters = SdkMeterProvider::builder()
            .with_resource(resource.clone())
            .with_reader(Pull(pull.clone()));
        let mut logs = None;
        if let Some(base) = &settings.otlp_endpoint {
            let exporter = opentelemetry_otlp::MetricExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(signal(base, "metrics"))
                .build()
                .map_err(|e| Error::Otlp(e.to_string()))?;
            meters = meters.with_periodic_exporter(exporter);
            let exporter = opentelemetry_otlp::LogExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(signal(base, "logs"))
                .build()
                .map_err(|e| Error::Otlp(e.to_string()))?;
            logs = Some(
                SdkLoggerProvider::builder()
                    .with_resource(resource)
                    .with_batch_exporter(exporter)
                    .build(),
            );
        }
        let meters = meters.build();
        let meter = meters.meter_with_scope(scope());
        let memory: MemorySource = Arc::new(RwLock::new(None));
        let inner = Inner {
            pushes_metrics: settings.otlp_endpoint.is_some(),
            settings,
            duration: meter
                .f64_histogram(REQUEST_DURATION)
                .with_unit("s")
                .with_description(
                    "How long a component took to answer a request, by topic and outcome.",
                )
                .with_boundaries(DURATION_BOUNDARIES.to_vec())
                .build(),
            refusals: meter
                .u64_counter(REQUEST_REFUSALS)
                .with_unit("{request}")
                .with_description("Requests a component refused, by reason.")
                .build(),
            sheds: meter
                .u64_counter(REQUEST_SHEDS)
                .with_unit("{request}")
                .with_description("Requests a component cancelled to stay within its memory.")
                .build(),
            _observed: observe(&meter, &memory),
            memory,
            meters,
            pull,
            logs,
        };
        Ok(Telemetry {
            inner: Arc::new(inner),
        })
    }

    /// The settings it was started with.
    pub fn settings(&self) -> &Settings {
        &self.inner.settings
    }

    /// Whether anything is pushed by OTLP: an exporter was built.
    pub fn exports_otlp(&self) -> bool {
        self.inner.pushes_metrics || self.inner.logs.is_some()
    }

    /// Records `measure` with `attributes`, each a closed-set key its
    /// instrument carries: any other key refuses it, and nothing is
    /// recorded. A value not its key's shape is recorded as [`MASK`].
    pub fn record(&self, measure: Measure, attributes: &[(&str, &str)]) -> Result<(), Refused> {
        let inner = &self.inner;
        match measure {
            Measure::RequestDuration { seconds } => {
                let held = attributes::guard(REQUEST_DURATION, &[TOPIC, OUTCOME], attributes)?;
                if seconds.is_finite() {
                    inner.duration.record(seconds.max(0.0), &held);
                }
            }
            Measure::RequestRefused => {
                let held =
                    attributes::guard(REQUEST_REFUSALS, &[REASON, PLUGIN_INSTANCE], attributes)?;
                inner.refusals.add(1, &held);
            }
            Measure::RequestShed => {
                let held = attributes::guard(REQUEST_SHEDS, &[], attributes)?;
                inner.sheds.add(1, &held);
            }
        }
        Ok(())
    }

    /// A request on the contract's `topic` answered with `outcome`, after
    /// `seconds`.
    pub fn request_answered(&self, topic: &str, outcome: Outcome, seconds: f64) {
        // The keys are the instrument's own, so it is never refused.
        let _ = self.record(
            Measure::RequestDuration { seconds },
            &[(TOPIC, topic), (OUTCOME, outcome.as_str())],
        );
    }

    /// A request refused for the contract's `reason`.
    pub fn request_refused(&self, reason: &str) {
        let _ = self.record(Measure::RequestRefused, &[(REASON, reason)]);
    }

    /// A request shed.
    pub fn request_shed(&self) {
        let _ = self.record(Measure::RequestShed, &[]);
    }

    /// Where the memory instruments read from, each time they are collected:
    /// the component's budget's accounting. Replaces any reader given before.
    pub fn observe_memory(&self, read: impl Fn() -> Memory + Send + Sync + 'static) {
        if let Ok(mut source) = self.inner.memory.write() {
            *source = Some(Box::new(read));
        }
    }

    /// The metrics now, as OpenMetrics text: what `/metrics` answers.
    pub fn render(&self) -> Result<String, Error> {
        let mut collected = ResourceMetrics::default();
        self.inner
            .pull
            .collect(&mut collected)
            .map_err(|e| Error::Metrics(e.to_string()))?;
        Ok(openmetrics::render(&collected))
    }

    /// The redaction step as a `tracing` layer: each event redacted, written
    /// as a JSON line to `json` where given, and pushed by OTLP where an
    /// endpoint is set. Its time is `clock`'s.
    pub fn redacting<W>(&self, clock: Arc<dyn Clock>, json: Option<W>) -> Redacting<W> {
        let otlp = self
            .inner
            .logs
            .as_ref()
            .map(|provider| provider.logger_with_scope(scope()));
        Redacting::new(clock, json, otlp)
    }

    /// The process's log layer, as `MERIDIAN_LOG_FORMAT` asks: JSON lines on
    /// standard output through the redaction step, or the human-readable
    /// text that is the desktop's default. Either way, what OTLP is sent
    /// passes the redaction step.
    pub fn log_layer<S>(&self, clock: Arc<dyn Clock>) -> Box<dyn Layer<S> + Send + Sync>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let stdout: fn() -> std::io::Stdout = std::io::stdout;
        match self.inner.settings.log_format {
            LogFormat::Json => self.redacting(clock, Some(stdout)).boxed(),
            LogFormat::Text => tracing_subscriber::fmt::layer()
                .and_then(self.redacting(clock, None::<fn() -> std::io::Stdout>))
                .boxed(),
        }
    }

    /// Sends what is pending now, where an endpoint is set.
    pub fn flush(&self) -> Result<(), Error> {
        self.inner
            .meters
            .force_flush()
            .map_err(|e| Error::Metrics(e.to_string()))?;
        if let Some(logs) = &self.inner.logs {
            logs.force_flush().map_err(|e| Error::Logs(e.to_string()))?;
        }
        Ok(())
    }

    /// Sends what is pending and stops: what a component calls as it exits.
    pub fn shutdown(&self) -> Result<(), Error> {
        self.inner
            .meters
            .shutdown()
            .map_err(|e| Error::Metrics(e.to_string()))?;
        if let Some(logs) = &self.inner.logs {
            logs.shutdown().map_err(|e| Error::Logs(e.to_string()))?;
        }
        Ok(())
    }
}

static INSTALLED: OnceLock<Telemetry> = OnceLock::new();

/// Make `telemetry` this process's own, once, first thing in its binary:
/// what the requests it answers are recorded through ([`installed`]).
/// Refused, handing it back, where one is installed already.
pub fn install(telemetry: Telemetry) -> Result<&'static Telemetry, Telemetry> {
    INSTALLED.set(telemetry)?;
    Ok(INSTALLED.get().expect("set above"))
}

/// This process's telemetry, where its binary installed one; none where
/// nothing was set, and then nothing is recorded at all.
pub fn installed() -> Option<&'static Telemetry> {
    INSTALLED.get()
}

/// The instrumentation scope: this crate, which records every measurement.
fn scope() -> InstrumentationScope {
    InstrumentationScope::builder(env!("CARGO_PKG_NAME"))
        .with_version(env!("CARGO_PKG_VERSION"))
        .build()
}

/// An OTLP signal's URL under the base the admin gave, as the standard
/// builds it from `OTEL_EXPORTER_OTLP_ENDPOINT`.
fn signal(base: &str, signal: &str) -> String {
    format!("{}/v1/{signal}", base.trim_end_matches('/'))
}

/// A memory instrument: its name, its description, and what it reads.
type Reading = (&'static str, &'static str, fn(&Memory) -> Option<u64>);

/// The memory instruments, each reading `source` when collected.
fn observe(meter: &Meter, source: &MemorySource) -> Vec<Box<dyn std::any::Any + Send + Sync>> {
    let reading = |source: &MemorySource, pick: fn(&Memory) -> Option<u64>| -> Option<u64> {
        let source = source.read().ok()?;
        source.as_ref().and_then(|read| pick(&read()))
    };
    let mut observed: Vec<Box<dyn std::any::Any + Send + Sync>> = Vec::new();
    let sums: [Reading; 4] = [
        (MEMORY_USAGE, "Physical memory the process is using.", |m| {
            m.usage
        }),
        (
            MEMORY_LIMIT,
            "The memory limit of the component's container.",
            |m| m.limit,
        ),
        (
            BUDGET_LIMIT,
            "The working memory budget requests reserve against.",
            |m| m.budget_limit,
        ),
        (
            BUDGET_USAGE,
            "Working memory reserved by the requests in flight.",
            |m| m.budget_usage,
        ),
    ];
    for (name, help, pick) in sums {
        let source = source.clone();
        observed.push(Box::new(
            meter
                .i64_observable_up_down_counter(name)
                .with_unit("By")
                .with_description(help)
                .with_callback(move |observer| {
                    if let Some(bytes) = reading(&source, pick) {
                        observer.observe(i64::try_from(bytes).unwrap_or(i64::MAX), &[]);
                    }
                })
                .build(),
        ));
    }
    let peaks: [Reading; 2] = [
        (
            MEMORY_PEAK,
            "The most physical memory the process has used since it started.",
            |m| m.peak,
        ),
        (
            BUDGET_PEAK,
            "The most working memory reserved at once since the process started.",
            |m| m.budget_peak,
        ),
    ];
    for (name, help, pick) in peaks {
        let source = source.clone();
        observed.push(Box::new(
            meter
                .u64_observable_gauge(name)
                .with_unit("By")
                .with_description(help)
                .with_callback(move |observer| {
                    if let Some(bytes) = reading(&source, pick) {
                        observer.observe(bytes, &[]);
                    }
                })
                .build(),
        ));
    }
    let source = source.clone();
    observed.push(Box::new(
        meter
            .u64_observable_counter(BUDGET_RESERVATIONS)
            .with_unit("{reservation}")
            .with_description("Working memory reservations granted since the process started.")
            .with_callback(move |observer| {
                if let Some(count) = reading(&source, |m| m.budget_reservations) {
                    observer.observe(count, &[]);
                }
            })
            .build(),
    ));
    observed
}

/// The reader `/metrics` and [`Telemetry::render`] collect through, shared
/// with the meter provider that owns it.
#[derive(Debug, Clone)]
struct Pull(Arc<ManualReader>);

impl MetricReader for Pull {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, metrics: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(metrics)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}
