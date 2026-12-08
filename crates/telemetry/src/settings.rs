//! What a component's telemetry does, from its environment, each off unless
//! the deployment's admin sets it (spec section 2: "empty sends nothing").

/// Where OTLP is pushed: the standard variable. Unset or empty builds no
/// exporter at all, rather than the standard's default of localhost.
pub const OTLP_ENDPOINT_ENV: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
/// The service name telemetry carries, where the admin overrides the
/// binary's own: the standard variable.
pub const SERVICE_NAME_ENV: &str = "OTEL_SERVICE_NAME";
/// The port `/metrics` is served on. Unset or empty opens no socket.
pub const METRICS_PORT_ENV: &str = "MERIDIAN_METRICS_PORT";
/// How log lines are written: `text` (the default) or `json`.
pub const LOG_FORMAT_ENV: &str = "MERIDIAN_LOG_FORMAT";

/// How a component writes its log lines.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable lines: the desktop's default.
    #[default]
    Text,
    /// One JSON object a line, holding the closed set's attributes alone.
    Json,
}

/// A component's telemetry settings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settings {
    /// The OTLP base URL (`http://collector:4318`); `None` pushes nothing.
    pub otlp_endpoint: Option<String>,
    /// The `/metrics` port; `None` opens no socket.
    pub metrics_port: Option<u16>,
    pub log_format: LogFormat,
    /// `service.name`, where it is not the binary's own.
    pub service_name: Option<String>,
}

impl Settings {
    /// The settings from the process's environment.
    pub fn from_env() -> Result<Self, String> {
        Self::read(|name| std::env::var(name).ok())
    }

    /// The settings from `lookup`, which answers an environment variable's
    /// value by its name.
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let set = |name: &str| {
            lookup(name)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let metrics_port = match set(METRICS_PORT_ENV) {
            None => None,
            Some(value) => match value.parse::<u16>() {
                Ok(port) if port > 0 => Some(port),
                _ => return Err(format!("{METRICS_PORT_ENV} is {value:?}: give a port from 1 to 65535, or leave it unset")),
            },
        };
        let log_format = match set(LOG_FORMAT_ENV).as_deref() {
            None | Some("text") => LogFormat::Text,
            Some("json") => LogFormat::Json,
            Some(other) => return Err(format!("{LOG_FORMAT_ENV} is {other:?}: give text or json")),
        };
        let otlp_endpoint = set(OTLP_ENDPOINT_ENV);
        if let Some(endpoint) = &otlp_endpoint {
            if !(endpoint.starts_with("http://") || endpoint.starts_with("https://")) {
                return Err(format!(
                    "{OTLP_ENDPOINT_ENV} is {endpoint:?}: give the collector's OTLP over HTTP address, \
                     http://host:4318 or https://..., or leave it unset"
                ));
            }
        }
        Ok(Settings {
            otlp_endpoint,
            metrics_port,
            log_format,
            service_name: set(SERVICE_NAME_ENV),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(pairs: &[(&str, &str)]) -> Result<Settings, String> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Settings::read(move |name| {
            pairs
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        })
    }

    #[test]
    fn nothing_set_is_everything_off() {
        assert_eq!(read(&[]), Ok(Settings::default()));
        let empty = read(&[
            (OTLP_ENDPOINT_ENV, ""),
            (METRICS_PORT_ENV, " "),
            (LOG_FORMAT_ENV, ""),
            (SERVICE_NAME_ENV, ""),
        ]);
        assert_eq!(empty, Ok(Settings::default()));
    }

    #[test]
    fn each_setting_is_read() {
        let settings = read(&[
            (OTLP_ENDPOINT_ENV, "http://collector:4318"),
            (METRICS_PORT_ENV, "9464"),
            (LOG_FORMAT_ENV, "json"),
            (SERVICE_NAME_ENV, "meridian-lake"),
        ]);
        assert_eq!(
            settings,
            Ok(Settings {
                otlp_endpoint: Some("http://collector:4318".into()),
                metrics_port: Some(9464),
                log_format: LogFormat::Json,
                service_name: Some("meridian-lake".into()),
            })
        );
        assert_eq!(
            read(&[(LOG_FORMAT_ENV, "text")]).map(|s| s.log_format),
            Ok(LogFormat::Text)
        );
    }

    #[test]
    fn a_value_out_of_range_is_refused() {
        for port in ["0", "65536", "http", "-1"] {
            assert!(read(&[(METRICS_PORT_ENV, port)]).is_err(), "{port}");
        }
        assert!(read(&[(LOG_FORMAT_ENV, "logfmt")]).is_err());
        for endpoint in ["collector:4318", "grpc://collector:4317", "localhost"] {
            assert!(
                read(&[(OTLP_ENDPOINT_ENV, endpoint)]).is_err(),
                "{endpoint}"
            );
        }
    }
}
