//! A component's metrics as OpenMetrics text (the spec, section 1: "in
//! OpenMetrics format"), rendered here from what the OpenTelemetry SDK
//! collected, under the OpenTelemetry-to-Prometheus naming rules: dots as
//! underscores, the unit as a suffix (`_bytes`, `_seconds`; an annotation
//! such as `{request}` adds none), `_total` on a counter's samples, the
//! instrumentation scope as `otel_scope_name` and `otel_scope_version`, and
//! the resource as `target_info`.
//!
//! The labels are the measurements' attributes, which the instruments held
//! to the closed set, and the histogram's `le`; nothing else is added.

use std::fmt::Write as _;

use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics};

/// What a scrape is answered with.
pub const CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// `metrics` as OpenMetrics text, ending `# EOF`.
pub fn render(metrics: &ResourceMetrics) -> String {
    let mut out = String::new();
    let resource: Vec<(String, String)> = metrics
        .resource()
        .iter()
        .map(|(key, value)| (label_name(key.as_str()), value_text(value)))
        .collect();
    if !resource.is_empty() {
        let mut resource = resource;
        resource.sort();
        out.push_str("# TYPE target info\n# HELP target Target metadata\n");
        out.push_str("target_info");
        labels(
            &mut out,
            resource.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        );
        out.push_str(" 1\n");
    }
    for scope in metrics.scope_metrics() {
        let scope_labels = [
            ("otel_scope_name", scope.scope().name().to_string()),
            (
                "otel_scope_version",
                scope.scope().version().unwrap_or_default().to_string(),
            ),
        ];
        for metric in scope.metrics() {
            family(&mut out, metric, &scope_labels);
        }
    }
    out.push_str("# EOF\n");
    out
}

fn family(out: &mut String, metric: &Metric, scope: &[(&str, String); 2]) {
    let unit = unit_suffix(metric.unit());
    let mut name = label_name(metric.name());
    if let Some(unit) = unit {
        if !name.ends_with(&format!("_{unit}")) {
            name = format!("{name}_{unit}");
        }
    }
    match metric.data() {
        AggregatedMetrics::F64(data) => points(out, &name, unit, metric.description(), data, scope),
        AggregatedMetrics::U64(data) => points(out, &name, unit, metric.description(), data, scope),
        AggregatedMetrics::I64(data) => points(out, &name, unit, metric.description(), data, scope),
    }
}

/// A number as OpenMetrics writes one.
trait Number: Copy {
    fn text(self) -> String;
}

impl Number for f64 {
    fn text(self) -> String {
        float(self)
    }
}

impl Number for u64 {
    fn text(self) -> String {
        self.to_string()
    }
}

impl Number for i64 {
    fn text(self) -> String {
        self.to_string()
    }
}

fn points<T: Number>(
    out: &mut String,
    name: &str,
    unit: Option<&str>,
    help: &str,
    data: &MetricData<T>,
    scope: &[(&str, String); 2],
) {
    let kind = match data {
        MetricData::Gauge(_) => "gauge",
        MetricData::Sum(sum) if sum.is_monotonic() => "counter",
        MetricData::Sum(_) => "gauge",
        MetricData::Histogram(_) => "histogram",
        // Never made here: no instrument asks for one.
        MetricData::ExponentialHistogram(_) => return,
    };
    let _ = writeln!(out, "# TYPE {name} {kind}");
    if let Some(unit) = unit {
        let _ = writeln!(out, "# UNIT {name} {unit}");
    }
    if !help.is_empty() {
        let _ = writeln!(out, "# HELP {name} {}", escape(help, false));
    }
    match data {
        MetricData::Gauge(gauge) => {
            for point in gauge.data_points() {
                sample(
                    out,
                    name,
                    "",
                    point.attributes(),
                    scope,
                    None,
                    &point.value().text(),
                );
            }
        }
        MetricData::Sum(sum) => {
            let suffix = if sum.is_monotonic() { "_total" } else { "" };
            for point in sum.data_points() {
                sample(
                    out,
                    name,
                    suffix,
                    point.attributes(),
                    scope,
                    None,
                    &point.value().text(),
                );
            }
        }
        MetricData::Histogram(histogram) => {
            for point in histogram.data_points() {
                let mut cumulative = 0u64;
                let bounds: Vec<f64> = point.bounds().collect();
                for (at, count) in point.bucket_counts().enumerate() {
                    cumulative += count;
                    let le = bounds
                        .get(at)
                        .map_or_else(|| "+Inf".to_string(), |bound| float(*bound));
                    sample(
                        out,
                        name,
                        "_bucket",
                        point.attributes(),
                        scope,
                        Some(&le),
                        &cumulative.to_string(),
                    );
                }
                sample(
                    out,
                    name,
                    "_count",
                    point.attributes(),
                    scope,
                    None,
                    &point.count().to_string(),
                );
                sample(
                    out,
                    name,
                    "_sum",
                    point.attributes(),
                    scope,
                    None,
                    &point.sum().text(),
                );
            }
        }
        MetricData::ExponentialHistogram(_) => {}
    }
}

fn sample<'a>(
    out: &mut String,
    name: &str,
    suffix: &str,
    attributes: impl Iterator<Item = &'a KeyValue>,
    scope: &[(&str, String); 2],
    le: Option<&str>,
    value: &str,
) {
    let mut pairs: Vec<(String, String)> = attributes
        .map(|kv| (label_name(kv.key.as_str()), value_text(&kv.value)))
        .collect();
    pairs.sort();
    let all = pairs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .chain(scope.iter().map(|(k, v)| (*k, v.as_str())))
        .chain(le.map(|le| ("le", le)));
    out.push_str(name);
    out.push_str(suffix);
    labels(out, all);
    out.push(' ');
    out.push_str(value);
    out.push('\n');
}

fn labels<'a>(out: &mut String, pairs: impl Iterator<Item = (&'a str, &'a str)>) {
    let mut first = true;
    for (key, value) in pairs {
        out.push(if first { '{' } else { ',' });
        first = false;
        out.push_str(key);
        out.push_str("=\"");
        out.push_str(&escape(value, true));
        out.push('"');
    }
    if !first {
        out.push('}');
    }
}

/// A metric's or an attribute's name as a Prometheus name: what is not a
/// letter, a digit or `_` becomes `_`, and a leading digit is prefixed.
fn label_name(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

/// The suffix a UCUM unit gives a name; `None` for an annotation such as
/// `{request}`, or no unit.
fn unit_suffix(unit: &str) -> Option<&'static str> {
    match unit {
        "By" => Some("bytes"),
        "s" => Some("seconds"),
        "ms" => Some("milliseconds"),
        "1" => Some("ratio"),
        _ => None,
    }
}

fn value_text(value: &Value) -> String {
    value.as_str().into_owned()
}

fn float(value: f64) -> String {
    if value.is_nan() {
        "NaN".into()
    } else if value.is_infinite() {
        if value > 0.0 { "+Inf" } else { "-Inf" }.into()
    } else {
        format!("{value:?}")
    }
}

/// A label value (`quotes`) or a HELP text, escaped as OpenMetrics asks.
fn escape(text: &str, quotes: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '"' if quotes => out.push_str("\\\""),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_numbers_are_written_as_openmetrics_asks() {
        assert_eq!(
            label_name("meridian.request.duration"),
            "meridian_request_duration"
        );
        assert_eq!(
            label_name("meridian.plugin.instance"),
            "meridian_plugin_instance"
        );
        assert_eq!(label_name("9lives"), "_9lives");
        assert_eq!(unit_suffix("By"), Some("bytes"));
        assert_eq!(unit_suffix("{request}"), None);
        assert_eq!(float(0.005), "0.005");
        assert_eq!(float(10.0), "10.0");
        assert_eq!(float(f64::INFINITY), "+Inf");
        assert_eq!(escape("a \"b\"\n\\", true), "a \\\"b\\\"\\n\\\\");
    }
}
