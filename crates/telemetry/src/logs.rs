//! Log lines that carry no record (spec section 3): every event passes the
//! redaction step here before it is written or pushed.
//!
//! A line holds `timestamp` (RFC 3339, UTC, to the microsecond, from the
//! deployment's clock), `level`, `message` (with anything shaped like a
//! secret masked), `target` (the module that wrote it), and the closed set's
//! attributes as top-level keys spelled as section 3 spells them
//! (`"meridian.component"`), each value masked where it is not its key's
//! shape. Every other field an event carries is dropped. No span is written:
//! a span's fields are outside the set. `trace_id` and `span_id` are the
//! names a line will carry the trace it belongs to by; none is written yet.
//!
//! The same redacted line is what OTLP is sent, where an endpoint is set.

use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use meridian_clock::Clock;
use opentelemetry::logs::{AnyValue, LogRecord as _, Logger as _, Severity};
use opentelemetry_sdk::logs::SdkLogger;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::{Context, Layer};

use crate::attributes::{admitted_value, closed_key, mask_secrets};

/// The redaction step as a `tracing` layer: each event, redacted, written
/// as a JSON line where `json` is given, and sent to `otlp` where given.
pub struct Redacting<W> {
    clock: Arc<dyn Clock>,
    json: Option<W>,
    otlp: Option<SdkLogger>,
}

impl<W> Redacting<W> {
    pub(crate) fn new(clock: Arc<dyn Clock>, json: Option<W>, otlp: Option<SdkLogger>) -> Self {
        Redacting { clock, json, otlp }
    }
}

/// One event after redaction.
struct Line {
    message: String,
    attributes: Vec<(&'static str, String)>,
}

#[derive(Default)]
struct Fields {
    message: Option<String>,
    attributes: Vec<(&'static str, String)>,
}

impl Fields {
    fn keep(&mut self, field: &Field, value: String) {
        if field.name() == "message" {
            self.message = Some(value);
        } else if let Some(key) = closed_key(field.name()) {
            self.attributes.push((key, value));
        }
        // Anything else is outside the closed set: dropped.
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.keep(field, value.to_string());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.keep(field, value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.keep(field, value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.keep(field, value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.keep(field, format!("{value:?}"));
    }
}

fn redact(event: &Event<'_>) -> Line {
    let mut fields = Fields::default();
    event.record(&mut fields);
    let message = fields
        .message
        .map(|text| mask_secrets(&text).into_owned())
        .unwrap_or_default();
    let attributes = fields
        .attributes
        .into_iter()
        .map(|(key, value)| (key, admitted_value(key, &value).into_owned()))
        .collect();
    Line {
        message,
        attributes,
    }
}

impl<S, W> Layer<S> for Redacting<W>
where
    S: Subscriber,
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let metadata = event.metadata();
        let line = redact(event);
        let now_ns = self.clock.now_ns();
        if let Some(json) = &self.json {
            let mut text = json_line(now_ns, metadata.level(), metadata.target(), &line);
            text.push('\n');
            let _ = json.make_writer().write_all(text.as_bytes());
        }
        if let Some(logger) = &self.otlp {
            // The exporter's own lines, and anything said while it sends,
            // stay on the console: pushed, they would be sent again.
            if opentelemetry::Context::is_current_telemetry_suppressed()
                || metadata.target().starts_with("opentelemetry")
            {
                return;
            }
            let (severity, text) = severity(metadata.level());
            let mut record = logger.create_log_record();
            record.set_timestamp(UNIX_EPOCH + Duration::from_nanos(now_ns.max(0) as u64));
            record.set_severity_number(severity);
            record.set_severity_text(text);
            record.set_target(metadata.target().to_string());
            record.set_body(AnyValue::from(line.message));
            for (key, value) in line.attributes {
                record.add_attribute(key, value);
            }
            logger.emit(record);
        }
    }
}

fn severity(level: &Level) -> (Severity, &'static str) {
    match *level {
        Level::TRACE => (Severity::Trace, "TRACE"),
        Level::DEBUG => (Severity::Debug, "DEBUG"),
        Level::INFO => (Severity::Info, "INFO"),
        Level::WARN => (Severity::Warn, "WARN"),
        Level::ERROR => (Severity::Error, "ERROR"),
    }
}

/// The JSON line: its four fields first, then the attributes, in that order.
fn json_line(now_ns: i64, level: &Level, target: &str, line: &Line) -> String {
    let quote = |text: &str| serde_json::Value::from(text).to_string();
    let mut out = format!(
        "{{\"timestamp\":{},\"level\":{},\"message\":{},\"target\":{}",
        quote(&timestamp(now_ns)),
        quote(severity(level).1),
        quote(&line.message),
        quote(target),
    );
    for (key, value) in &line.attributes {
        out.push_str(&format!(",{}:{}", quote(key), quote(value)));
    }
    out.push('}');
    out
}

/// Nanoseconds since the Unix epoch as RFC 3339 in UTC, to the microsecond:
/// `2026-12-07T09:30:00.123456Z`.
pub(crate) fn timestamp(now_ns: i64) -> String {
    let micros = now_ns.div_euclid(1_000);
    let seconds = micros.div_euclid(1_000_000);
    let micro = micros.rem_euclid(1_000_000);
    let days = seconds.div_euclid(86_400);
    let second_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{micro:06}Z",
        second_of_day / 3_600,
        second_of_day % 3_600 / 60,
        second_of_day % 60
    )
}

/// The proleptic Gregorian date `days` after 1970-01-01 (Howard Hinnant's
/// `civil_from_days`).
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use meridian_clock::ManualClock;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    /// A writer the test reads back.
    #[derive(Clone, Default)]
    pub(crate) struct Captured(pub(crate) Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Captured {
        type Writer = Captured;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl Captured {
        pub(crate) fn lines(&self) -> Vec<serde_json::Map<String, serde_json::Value>> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .map(|line| match serde_json::from_str(line).unwrap() {
                    serde_json::Value::Object(object) => object,
                    other => panic!("not an object: {other}"),
                })
                .collect()
        }
    }

    /// 2026-12-07T09:30:00.123456789Z.
    const NOW_NS: i64 = 1_796_635_800_123_456_789;

    fn logged(emit: impl FnOnce()) -> Vec<serde_json::Map<String, serde_json::Value>> {
        let captured = Captured::default();
        let layer = Redacting::new(
            Arc::new(ManualClock::at(NOW_NS)),
            Some(captured.clone()),
            None,
        );
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), emit);
        captured.lines()
    }

    #[test]
    fn a_line_holds_its_four_fields_and_the_closed_set_alone() {
        let lines = logged(|| {
            tracing::info!(
                meridian.component = "bor",
                meridian.topic = "platform.book.command.book-trades",
                price = 101.25,
                quantity = 500,
                account = "ACC-7",
                person = "Jane Doe",
                token = "s3cret",
                "booked"
            );
        });
        assert_eq!(lines.len(), 1);
        let line = &lines[0];
        let keys: Vec<&str> = line.keys().map(String::as_str).collect();
        let mut expected = vec![
            "timestamp",
            "level",
            "message",
            "target",
            "meridian.component",
            "meridian.topic",
        ];
        expected.sort();
        assert_eq!(
            keys, expected,
            "the planted record fields are dropped: {line:?}"
        );
        assert_eq!(line["timestamp"], "2026-12-07T09:30:00.123456Z");
        assert_eq!(line["level"], "INFO");
        assert_eq!(line["message"], "booked");
        assert_eq!(line["target"], module_path!());
        assert_eq!(line["meridian.component"], "bor");
        assert_eq!(line["meridian.topic"], "platform.book.command.book-trades");
        let text = serde_json::Value::Object(line.clone()).to_string();
        for planted in [
            "101.25", "500", "ACC-7", "Jane Doe", "s3cret", "price", "account",
        ] {
            assert!(!text.contains(planted), "{planted} in {text}");
        }
    }

    #[test]
    fn secrets_in_a_message_and_out_of_shape_values_are_masked() {
        let lines = logged(|| {
            tracing::warn!(
                meridian.topic = "platform.custody.snaptrade-1.event.sync-status-reported",
                meridian.outcome = "ACC-7 at 101.25",
                "reconnecting with password={} to {}",
                "hunter2",
                "nats://meridian:s3cret@nats:4222"
            );
        });
        let line = &lines[0];
        assert_eq!(line["level"], "WARN");
        assert_eq!(
            line["message"],
            "reconnecting with password=[masked] to nats://[masked]@nats:4222"
        );
        assert_eq!(line["meridian.topic"], "[masked]");
        assert_eq!(line["meridian.outcome"], "[masked]");
    }

    #[test]
    fn no_span_and_no_trace_is_written() {
        let lines = logged(|| {
            let span = tracing::info_span!(
                "answer",
                account = "ACC-7",
                meridian.topic = "platform.book.query.read-positions"
            );
            let _inside = span.enter();
            tracing::error!("failed");
        });
        let line = &lines[0];
        for absent in ["span", "spans", "fields", "trace_id", "span_id", "account"] {
            assert!(!line.contains_key(absent), "{absent} in {line:?}");
        }
        assert_eq!(line.len(), 4);
    }

    #[test]
    fn timestamps_are_utc_to_the_microsecond() {
        assert_eq!(timestamp(0), "1970-01-01T00:00:00.000000Z");
        assert_eq!(
            timestamp(951_782_400_000_001_999),
            "2000-02-29T00:00:00.000001Z"
        );
        assert_eq!(timestamp(NOW_NS), "2026-12-07T09:30:00.123456Z");
        assert_eq!(timestamp(-1_000), "1969-12-31T23:59:59.999999Z");
    }
}
