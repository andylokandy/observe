// Copyright 2026 andylokandy
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use reqwest::Url;
use reqwest::header::CONTENT_ENCODING as CONTENT_ENCODING_HEADER;
use reqwest::header::CONTENT_TYPE as CONTENT_TYPE_HEADER;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;

const DEFAULT_OTLP_LOGS_ENDPOINT: &str = "http://127.0.0.1:4318/v1/logs";
const DEFAULT_OTLP_LOGS_PATH: &str = "/v1/logs";
pub(crate) const CONTENT_TYPE_PROTOBUF: &str = "application/x-protobuf";
pub(crate) const CONTENT_ENCODING_GZIP: &str = "gzip";

const DEFAULT_QUEUE_CAPACITY: usize = 16_384;
const DEFAULT_QUEUE_MAX_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_MAX_SINGLE_EVENT_BYTES: usize = 256 * 1024;
const DEFAULT_BATCH_MAX_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_BATCH_MAX_EVENTS: usize = 2_048;
const DEFAULT_MAX_RETRIES: usize = 2;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CUSTOM_HEADERS: usize = 1_024;

pub(crate) type ErrorHandler = Arc<dyn Fn(&str) + Send + Sync>;

/// Error returned when validating [`OtlpSinkConfig`] or initializing [`crate::OtlpSink`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpError {
    message: String,
}

impl OtlpError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Returns a human-readable description of the configuration or initialization failure.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for OtlpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for OtlpError {}

/// Wire compression applied to OTLP/HTTP batches sent by [`crate::OtlpSink`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Compression {
    /// Send raw uncompressed payloads.
    None,
    /// Compress each batch with gzip (`Content-Encoding: gzip`, OTLP/HTTP standard default).
    #[default]
    Gzip,
}

/// Lock-free delivery and queue health snapshot returned by [`crate::OtlpSink::stats`].
///
/// `delivered` and `dropped` count log events across the entire pipeline (including queue
/// eviction, oversize log rejection, partial collector rejection, failed deliveries, and
/// shutdown/panic queue abandonment).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OtlpStats {
    /// Total log events accepted by the OTLP logs collector.
    pub delivered: u64,
    /// Total log events dropped due to queue overflow, oversize payloads, shutdown closure,
    /// partial collector rejection, or failed deliveries.
    pub dropped: u64,
    /// Number of events currently buffered in the in-memory queue.
    pub queued_events: usize,
    /// Total memory/wire byte footprint currently buffered in the in-memory queue.
    pub queued_bytes: usize,
}

/// Configuration for [`crate::OtlpSink`] exporting native OTLP/HTTP binary Protobuf
/// (`application/x-protobuf`) logs (`POST /v1/logs`).
#[derive(Clone)]
pub struct OtlpSinkConfig {
    pub(crate) endpoint: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) push_interval: Duration,
    pub(crate) max_queue_events: usize,
    pub(crate) max_queue_bytes: usize,
    pub(crate) max_single_event_bytes: usize,
    pub(crate) max_batch_bytes: usize,
    pub(crate) max_batch_events: usize,
    pub(crate) request_timeout: Duration,
    pub(crate) explicit_request_timeout: bool,
    pub(crate) shutdown_drain_timeout: Duration,
    pub(crate) compression: Compression,
    pub(crate) default_resource_attrs: Vec<(String, String)>,
    pub(crate) max_retries: usize,
    pub(crate) verbatim_endpoint: bool,
    pub(crate) client: Option<Client>,
    pub(crate) on_error: Option<ErrorHandler>,
}

impl OtlpSinkConfig {
    /// Creates an [`OtlpSinkConfig`] targeting `endpoint` with `application/x-protobuf`,
    /// `Compression::Gzip`, 1s periodic flushing, 16,384 events / 16 MiB bounded buffering, 256
    /// KiB per-event limit, 4 MiB / 2,048-event batch limit, 10s request timeout, 10s shutdown
    /// drain deadline, and up to 2 OTLP retries.
    ///
    /// When `endpoint` is a bare collector origin (empty or `"/"` path without query string),
    /// `"/v1/logs"` is appended automatically. When `endpoint` specifies a path or query string,
    /// it is preserved verbatim.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            headers: Vec::new(),
            push_interval: Duration::from_secs(1),
            max_queue_events: DEFAULT_QUEUE_CAPACITY,
            max_queue_bytes: DEFAULT_QUEUE_MAX_BYTES,
            max_single_event_bytes: DEFAULT_MAX_SINGLE_EVENT_BYTES,
            max_batch_bytes: DEFAULT_BATCH_MAX_BYTES,
            max_batch_events: DEFAULT_BATCH_MAX_EVENTS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            explicit_request_timeout: false,
            shutdown_drain_timeout: DEFAULT_SHUTDOWN_DRAIN_TIMEOUT,
            compression: Compression::Gzip,
            default_resource_attrs: Vec::new(),
            max_retries: DEFAULT_MAX_RETRIES,
            verbatim_endpoint: false,
            client: None,
            on_error: None,
        }
    }

    /// Loads configuration from standard OpenTelemetry logs and generic OTLP environment
    /// variables:
    /// - `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` (verbatim) or `OTEL_EXPORTER_OTLP_ENDPOINT` (appending
    ///   `/v1/logs`), defaulting to `http://127.0.0.1:4318/v1/logs`
    /// - `OTEL_EXPORTER_OTLP_LOGS_HEADERS`, falling back to `OTEL_EXPORTER_OTLP_HEADERS`
    ///   (`k1=v1,k2=v2`)
    /// - `OTEL_EXPORTER_OTLP_LOGS_COMPRESSION`, falling back to `OTEL_EXPORTER_OTLP_COMPRESSION`
    ///   (`gzip` / `none`)
    /// - `OTEL_EXPORTER_OTLP_LOGS_PROTOCOL`, falling back to `OTEL_EXPORTER_OTLP_PROTOCOL` (must be
    ///   `http/protobuf` when set)
    /// - `OTEL_EXPORTER_OTLP_LOGS_TIMEOUT`, falling back to `OTEL_EXPORTER_OTLP_TIMEOUT` (positive
    ///   integer milliseconds)
    /// - `OTEL_RESOURCE_ATTRIBUTES` (`k1=v1,k2=v2`) and `OTEL_SERVICE_NAME` (applied as
    ///   low-priority fallback resource attributes when not set on an event's `Resource`)
    ///
    /// # Errors
    ///
    /// Returns an error if an environment variable contains an unsupported protocol, compression,
    /// timeout, or malformed endpoint URL.
    pub fn from_env() -> Result<Self, OtlpError> {
        Self::from_env_with(|key| std::env::var(key).ok())
    }

    pub(crate) fn from_env_with(
        get_env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, OtlpError> {
        let logs_ep = get_env("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT");
        let base_ep = get_env("OTEL_EXPORTER_OTLP_ENDPOINT");
        let logs_endpoint =
            resolve_env_endpoint(logs_ep.as_deref(), base_ep.as_deref()).map_err(OtlpError::new)?;

        let logs_headers = get_env("OTEL_EXPORTER_OTLP_LOGS_HEADERS");
        let base_headers = get_env("OTEL_EXPORTER_OTLP_HEADERS");
        let logs_compression = get_env("OTEL_EXPORTER_OTLP_LOGS_COMPRESSION");
        let base_compression = get_env("OTEL_EXPORTER_OTLP_COMPRESSION");
        let logs_protocol = get_env("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL");
        let base_protocol = get_env("OTEL_EXPORTER_OTLP_PROTOCOL");
        let logs_timeout = get_env("OTEL_EXPORTER_OTLP_LOGS_TIMEOUT");
        let base_timeout = get_env("OTEL_EXPORTER_OTLP_TIMEOUT");
        let resource_attrs = get_env("OTEL_RESOURCE_ATTRIBUTES");
        let service_name = get_env("OTEL_SERVICE_NAME");

        let opts = resolve_env_options(&RawEnvOptions {
            logs_headers: logs_headers.as_deref(),
            base_headers: base_headers.as_deref(),
            logs_compression: logs_compression.as_deref(),
            base_compression: base_compression.as_deref(),
            logs_protocol: logs_protocol.as_deref(),
            base_protocol: base_protocol.as_deref(),
            logs_timeout: logs_timeout.as_deref(),
            base_timeout: base_timeout.as_deref(),
            resource_attrs: resource_attrs.as_deref(),
            service_name: service_name.as_deref(),
        })
        .map_err(OtlpError::new)?;

        let has_non_empty =
            |val: &Option<String>| val.as_deref().is_some_and(|s| !s.trim().is_empty());
        let mut cfg = Self::new(logs_endpoint);
        cfg.verbatim_endpoint = true;
        cfg.headers = opts.headers;
        cfg.compression = opts.compression;
        cfg.request_timeout = opts.timeout;
        cfg.explicit_request_timeout = has_non_empty(&logs_timeout) || has_non_empty(&base_timeout);
        cfg.default_resource_attrs = opts.default_resource_attrs;

        Ok(cfg)
    }

    /// Adds an HTTP header sent with every batch request (for example `"Authorization"` with
    /// `"Bearer <token>"`). `Content-Type` and `Content-Encoding` are reserved by the OTLP
    /// transport and rejected by [`crate::OtlpSink::spawn`] and [`crate::OtlpSink::spawn_on`].
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Sets the periodic background flush interval.
    pub fn push_interval(mut self, interval: Duration) -> Self {
        self.push_interval = interval;
        self
    }

    /// Sets the maximum number of buffered events retained before priority eviction.
    pub fn max_queue_events(mut self, max_events: usize) -> Self {
        self.max_queue_events = max_events.max(1);
        self
    }

    /// Sets the maximum memory/wire byte budget retained before priority eviction.
    pub fn max_queue_bytes(mut self, max_bytes: usize) -> Self {
        self.max_queue_bytes = max_bytes.max(1);
        self
    }

    /// Sets the maximum serialized byte size of a single OTLP `LogRecord` before it is rejected
    /// (defaults to 256 KiB).
    pub fn max_single_event_bytes(mut self, max_bytes: usize) -> Self {
        self.max_single_event_bytes = max_bytes.max(1);
        self
    }

    /// Sets the maximum uncompressed Protobuf payload size of a single OTLP HTTP request batch
    /// (defaults to 4 MiB). Lower this when exporting through reverse proxies or load balancers
    /// with stricter request body limits (such as 1 MiB ingress limits).
    pub fn max_batch_bytes(mut self, max_bytes: usize) -> Self {
        self.max_batch_bytes = max_bytes.max(1);
        self
    }

    /// Sets the maximum number of events assembled into one OTLP HTTP batch (defaults to 2,048).
    pub fn max_batch_events(mut self, max_events: usize) -> Self {
        self.max_batch_events = max_events.max(1);
        self
    }

    /// Sets the per-request HTTP timeout (defaults to 10s).
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout.max(Duration::from_millis(1));
        self.explicit_request_timeout = true;
        self
    }

    /// Sets the wall-clock deadline enforced when draining buffered events during shutdown
    /// (defaults to 10s).
    pub fn shutdown_drain_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_drain_timeout = timeout;
        self
    }

    /// Sets batch wire compression (`Compression::Gzip` by default, or `Compression::None`).
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Sets the maximum number of retries for OTLP retryable delivery failures (`408`, `429`,
    /// `502`, `503`, `504`, or transport errors).
    pub fn max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Supplies a custom [`reqwest::Client`] (for example custom CA certificates, mTLS identities,
    /// proxies, or custom timeouts).
    pub fn client(mut self, client: Client) -> Self {
        self.client = Some(client);
        self
    }

    /// Sets an error callback invoked on delivery, partial rejection, compression, or flush
    /// failures (executed synchronously with [`observe::Emitter::noop`] attached so direct
    /// emissions cannot re-enter this sink; callbacks should be lightweight and non-blocking, and
    /// if a callback spawns its own detached threads or blocking tasks, those tasks are
    /// responsible for propagating [`observe::Emitter::noop`]).
    pub fn on_error(mut self, handler: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.on_error = Some(Arc::new(handler));
        self
    }
}

impl fmt::Debug for OtlpSinkConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(k, _)| k.as_str()).collect();
        let resource_keys: Vec<&str> = self
            .default_resource_attrs
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        f.debug_struct("OtlpSinkConfig")
            .field("endpoint", &redact_url(&self.endpoint))
            .field("header_names", &header_names)
            .field("default_resource_keys", &resource_keys)
            .field("push_interval", &self.push_interval)
            .field("max_queue_events", &self.max_queue_events)
            .field("max_queue_bytes", &self.max_queue_bytes)
            .field("max_single_event_bytes", &self.max_single_event_bytes)
            .field("max_batch_bytes", &self.max_batch_bytes)
            .field("max_batch_events", &self.max_batch_events)
            .field("request_timeout", &self.request_timeout)
            .field("shutdown_drain_timeout", &self.shutdown_drain_timeout)
            .field("compression", &self.compression)
            .field("max_retries", &self.max_retries)
            .field("custom_client", &self.client.is_some())
            .field("custom_on_error", &self.on_error.is_some())
            .finish()
    }
}

/// Validates an HTTP/HTTPS OTLP endpoint URL, rejecting embedded credentials and fragments while
/// allowing query parameters (which are redacted in `Debug` output and error diagnostics).
pub(crate) fn validate_endpoint(endpoint: &str) -> Result<String, String> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return Err("OTLP endpoint must not be empty".to_owned());
    }
    let parsed = Url::parse(trimmed).map_err(|err| format!("invalid OTLP endpoint URL: {err}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "OTLP endpoint must use http or https scheme, got '{}'",
            parsed.scheme()
        ));
    }
    if parsed.host_str().is_none() {
        return Err("OTLP endpoint must include a host".to_owned());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("OTLP endpoint must not embed credentials".to_owned());
    }
    if parsed.fragment().is_some() {
        return Err("OTLP endpoint must not include a fragment".to_owned());
    }
    Ok(parsed.as_str().to_owned())
}

pub(crate) fn parse_otlp_logs_url(normalized_endpoint: &str) -> String {
    match Url::parse(normalized_endpoint) {
        Ok(mut parsed) => {
            if parsed.query().is_none() && (parsed.path().is_empty() || parsed.path() == "/") {
                parsed.set_path(DEFAULT_OTLP_LOGS_PATH);
            }
            parsed.to_string()
        }
        Err(_) => format!("{normalized_endpoint}{DEFAULT_OTLP_LOGS_PATH}"),
    }
}

fn append_logs_path(base_url: &str) -> Result<String, String> {
    let mut parsed =
        Url::parse(base_url).map_err(|err| format!("invalid OTLP endpoint URL: {err}"))?;
    let base_path = parsed.path().trim_end_matches('/');
    let full_path = if base_path.is_empty() {
        DEFAULT_OTLP_LOGS_PATH.to_owned()
    } else {
        format!("{base_path}{DEFAULT_OTLP_LOGS_PATH}")
    };
    parsed.set_path(&full_path);
    Ok(parsed.to_string())
}

fn resolve_env_endpoint(
    logs_endpoint: Option<&str>,
    base_endpoint: Option<&str>,
) -> Result<String, String> {
    let logs_raw = logs_endpoint.map(str::trim).filter(|s| !s.is_empty());
    let base_raw = base_endpoint.map(str::trim).filter(|s| !s.is_empty());

    // Per OTel OTLP/HTTP spec, signal-specific `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` is preserved
    // verbatim while generic `OTEL_EXPORTER_OTLP_ENDPOINT` appends `/v1/logs`. Only validate the
    // generic endpoint when logs actually falls back to it.
    if let Some(raw) = logs_raw {
        validate_endpoint(raw)
    } else if let Some(raw) = base_raw {
        let validated = validate_endpoint(raw)?;
        append_logs_path(&validated)
    } else {
        Ok(DEFAULT_OTLP_LOGS_ENDPOINT.to_owned())
    }
}

pub(crate) fn build_header_map(raw_headers: &[(String, String)]) -> Result<HeaderMap, String> {
    if raw_headers.len() > MAX_CUSTOM_HEADERS {
        return Err(format!(
            "too many custom HTTP headers ({}, max {MAX_CUSTOM_HEADERS})",
            raw_headers.len()
        ));
    }
    let mut headers = HeaderMap::new();
    for (raw_name, raw_value) in raw_headers {
        let name = HeaderName::from_bytes(raw_name.as_bytes())
            .map_err(|_| format!("invalid HTTP header name '{raw_name}'"))?;
        if name == CONTENT_TYPE_HEADER {
            return Err(
                "header 'Content-Type' is reserved by observe-otel OTLP transport".to_owned(),
            );
        }
        if name == CONTENT_ENCODING_HEADER {
            return Err(
                "header 'Content-Encoding' is reserved by observe-otel OTLP transport".to_owned(),
            );
        }
        let value = HeaderValue::from_str(raw_value)
            .map_err(|_| format!("invalid HTTP header value for '{raw_name}'"))?;
        headers
            .try_append(name, value)
            .map_err(|err| format!("failed to append HTTP header '{raw_name}': {err}"))?;
    }
    Ok(headers)
}

struct RawEnvOptions<'a> {
    logs_headers: Option<&'a str>,
    base_headers: Option<&'a str>,
    logs_compression: Option<&'a str>,
    base_compression: Option<&'a str>,
    logs_protocol: Option<&'a str>,
    base_protocol: Option<&'a str>,
    logs_timeout: Option<&'a str>,
    base_timeout: Option<&'a str>,
    resource_attrs: Option<&'a str>,
    service_name: Option<&'a str>,
}

#[derive(Debug, PartialEq, Eq)]
struct ResolvedEnvOptions {
    headers: Vec<(String, String)>,
    compression: Compression,
    timeout: Duration,
    default_resource_attrs: Vec<(String, String)>,
}

fn resolve_env_options(raw: &RawEnvOptions<'_>) -> Result<ResolvedEnvOptions, String> {
    fn pick<'a>(signal: Option<&'a str>, base: Option<&'a str>) -> Option<&'a str> {
        signal
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| base.map(str::trim).filter(|s| !s.is_empty()))
    }
    let headers = pick(raw.logs_headers, raw.base_headers)
        .map(parse_otel_kv_list)
        .unwrap_or_default();
    let compression = match pick(raw.logs_compression, raw.base_compression) {
        Some(v) => parse_otel_compression(v)?,
        None => Compression::Gzip,
    };
    if let Some(v) = pick(raw.logs_protocol, raw.base_protocol) {
        validate_otel_protocol(v)?;
    }
    let timeout = match pick(raw.logs_timeout, raw.base_timeout) {
        Some(v) => parse_otel_timeout_ms(v)?,
        None => DEFAULT_REQUEST_TIMEOUT,
    };
    let default_resource_attrs = parse_otel_resource_env(raw.resource_attrs, raw.service_name);

    Ok(ResolvedEnvOptions {
        headers,
        compression,
        timeout,
        default_resource_attrs,
    })
}

fn parse_otel_kv_list(raw: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = percent_decode(v.trim());
        if !key.is_empty() {
            pairs.push((key.to_owned(), val));
        }
    }
    pairs
}

fn parse_otel_resource_env(
    resource_attrs: Option<&str>,
    service_name: Option<&str>,
) -> Vec<(String, String)> {
    let mut attrs: Vec<(String, String)> = Vec::new();
    if let Some(raw) = resource_attrs {
        for (key, val) in parse_otel_kv_list(raw) {
            if let Some(existing) = attrs.iter_mut().find(|(k, _)| k == &key) {
                existing.1 = val;
            } else {
                attrs.push((key, val));
            }
        }
    }
    if let Some(svc) = service_name.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(existing) = attrs.iter_mut().find(|(k, _)| k == "service.name") {
            existing.1 = svc.to_owned();
        } else {
            attrs.push(("service.name".to_owned(), svc.to_owned()));
        }
    }
    attrs
}

fn parse_otel_compression(raw: &str) -> Result<Compression, String> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("gzip") {
        Ok(Compression::Gzip)
    } else if trimmed.eq_ignore_ascii_case("none") {
        Ok(Compression::None)
    } else {
        Err(format!(
            "unsupported OTEL_EXPORTER_OTLP compression '{trimmed}' (expected 'gzip' or 'none')"
        ))
    }
}

fn validate_otel_protocol(raw: &str) -> Result<(), String> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("http/protobuf") {
        Ok(())
    } else {
        Err(format!(
            "unsupported OTEL_EXPORTER_OTLP protocol '{trimmed}' (observe-otel supports 'http/protobuf' only)"
        ))
    }
}

fn parse_otel_timeout_ms(raw: &str) -> Result<Duration, String> {
    let trimmed = raw.trim();
    let ms: u64 = trimmed.parse().map_err(|_| {
        format!("invalid OTEL_EXPORTER_OTLP timeout '{trimmed}' (expected positive integer ms)")
    })?;
    if ms == 0 {
        return Err("OTEL_EXPORTER_OTLP timeout must be greater than 0 ms".to_owned());
    }
    Ok(Duration::from_millis(ms))
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn redact_url(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(mut url) => {
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.set_query(None);
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => "<invalid-url>".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_url_validation_normalization_and_debug_redaction() {
        assert_eq!(
            resolve_env_endpoint(None, None).unwrap(),
            "http://127.0.0.1:4318/v1/logs"
        );
        assert_eq!(
            resolve_env_endpoint(None, Some("http://127.0.0.1:4318")).unwrap(),
            "http://127.0.0.1:4318/v1/logs"
        );
        assert_eq!(
            resolve_env_endpoint(None, Some("https://otel.example.com/collector/")).unwrap(),
            "https://otel.example.com/collector/v1/logs"
        );
        assert_eq!(
            resolve_env_endpoint(
                Some("https://logs.example.com/custom/"),
                Some("ftp://unused-invalid-base"),
            )
            .unwrap(),
            "https://logs.example.com/custom/"
        );
        assert_eq!(
            resolve_env_endpoint(Some("http://127.0.0.1:4318/"), None).unwrap(),
            "http://127.0.0.1:4318/"
        );
        assert_eq!(
            parse_otlp_logs_url(&validate_endpoint("http://127.0.0.1:4318").unwrap()),
            "http://127.0.0.1:4318/v1/logs"
        );
        assert_eq!(
            parse_otlp_logs_url(&validate_endpoint("http://127.0.0.1:4318/").unwrap()),
            "http://127.0.0.1:4318/v1/logs"
        );
        assert_eq!(
            parse_otlp_logs_url(&validate_endpoint("http://127.0.0.1:4318/custom/").unwrap()),
            "http://127.0.0.1:4318/custom/"
        );
        assert_eq!(
            parse_otlp_logs_url(
                &validate_endpoint("http://127.0.0.1:4318/?api_key=secret-123").unwrap()
            ),
            "http://127.0.0.1:4318/?api_key=secret-123"
        );

        assert!(validate_endpoint("").is_err());
        assert!(validate_endpoint("   ").is_err());
        assert!(validate_endpoint("ftp://bad").is_err());
        assert!(validate_endpoint("grpc://127.0.0.1:4317").is_err());
        assert!(validate_endpoint("http://user:pass@127.0.0.1:4318").is_err());
        assert!(validate_endpoint("http://127.0.0.1:4318#frag").is_err());

        assert!(build_header_map(&[("Content-Type".to_owned(), "text/plain".to_owned())]).is_err());
        assert!(build_header_map(&[("Content-Encoding".to_owned(), "gzip".to_owned())]).is_err());

        let cfg = OtlpSinkConfig::from_env_with(|key| match key {
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT" => {
                Some("https://logs.example.com/v1/logs?token=top-secret".to_owned())
            }
            "OTEL_EXPORTER_OTLP_LOGS_HEADERS" => {
                Some("Authorization=Bearer%20secret-tok".to_owned())
            }
            "OTEL_RESOURCE_ATTRIBUTES" => Some("api.secret=res-secret".to_owned()),
            _ => None,
        })
        .unwrap();
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("https://logs.example.com/v1/logs"), "{dbg}");
        assert!(!dbg.contains("top-secret"), "{dbg}");
        assert!(!dbg.contains("secret-tok"), "{dbg}");
        assert!(!dbg.contains("res-secret"), "{dbg}");
    }

    #[test]
    fn test_env_logs_precedence_generic_fallback_and_metrics_vars_ignored() {
        assert_eq!(
            parse_otel_kv_list("Authorization=Bearer%20tok, X-Org = acme "),
            vec![
                ("Authorization".to_owned(), "Bearer tok".to_owned()),
                ("X-Org".to_owned(), "acme".to_owned()),
            ]
        );
        assert_eq!(parse_otel_compression("gzip").unwrap(), Compression::Gzip);
        assert_eq!(parse_otel_compression("NONE").unwrap(), Compression::None);
        assert!(parse_otel_compression("zstd").is_err());

        assert!(validate_otel_protocol("http/protobuf").is_ok());
        assert!(validate_otel_protocol("HTTP/PROTOBUF").is_ok());
        assert!(validate_otel_protocol("http/json").is_err());
        assert!(validate_otel_protocol("grpc").is_err());

        assert_eq!(
            parse_otel_timeout_ms("2500").unwrap(),
            Duration::from_millis(2500)
        );
        assert!(parse_otel_timeout_ms("0").is_err());
        assert!(parse_otel_timeout_ms("abc").is_err());

        // `OTEL_SERVICE_NAME` overrides `service.name` in `OTEL_RESOURCE_ATTRIBUTES`.
        assert_eq!(
            parse_otel_resource_env(
                Some("service.name=old,deployment.environment=prod,env=a,env=b"),
                Some("checkout")
            ),
            vec![
                ("service.name".to_owned(), "checkout".to_owned()),
                ("deployment.environment".to_owned(), "prod".to_owned()),
                ("env".to_owned(), "b".to_owned()),
            ]
        );

        // `OTEL_EXPORTER_OTLP_LOGS_*` overrides invalid generic `OTEL_EXPORTER_OTLP_*`, and any
        // `OTEL_EXPORTER_OTLP_METRICS_*` variables are completely ignored.
        let cfg = OtlpSinkConfig::from_env_with(|key| match key {
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT" => Some("http://127.0.0.1:4318/v1/logs".to_owned()),
            "OTEL_EXPORTER_OTLP_ENDPOINT" => Some("ftp://invalid-generic-base".to_owned()),
            "OTEL_EXPORTER_OTLP_LOGS_HEADERS" => Some("Authorization=Bearer%20logs".to_owned()),
            "OTEL_EXPORTER_OTLP_HEADERS" => Some("X-Generic=1".to_owned()),
            "OTEL_EXPORTER_OTLP_LOGS_COMPRESSION" => Some("none".to_owned()),
            "OTEL_EXPORTER_OTLP_COMPRESSION" => Some("zstd".to_owned()),
            "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL" => Some("http/protobuf".to_owned()),
            "OTEL_EXPORTER_OTLP_PROTOCOL" => Some("grpc".to_owned()),
            "OTEL_EXPORTER_OTLP_LOGS_TIMEOUT" => Some("1500".to_owned()),
            "OTEL_EXPORTER_OTLP_TIMEOUT" => Some("0".to_owned()),
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT" => Some("ftp://invalid-metrics".to_owned()),
            "OTEL_EXPORTER_OTLP_METRICS_HEADERS" => Some("X-Metrics=bad".to_owned()),
            "OTEL_EXPORTER_OTLP_METRICS_COMPRESSION" => Some("zstd".to_owned()),
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL" => Some("grpc".to_owned()),
            "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT" => Some("not-a-number".to_owned()),
            "OTEL_RESOURCE_ATTRIBUTES" => Some("deployment.environment=staging".to_owned()),
            "OTEL_SERVICE_NAME" => Some("billing".to_owned()),
            _ => None,
        })
        .unwrap();
        assert_eq!(cfg.endpoint, "http://127.0.0.1:4318/v1/logs");
        assert!(cfg.verbatim_endpoint);
        assert_eq!(
            cfg.headers,
            vec![("Authorization".to_owned(), "Bearer logs".to_owned())]
        );
        assert_eq!(cfg.compression, Compression::None);
        assert_eq!(cfg.request_timeout, Duration::from_millis(1500));
        assert!(cfg.explicit_request_timeout);
        assert_eq!(
            cfg.default_resource_attrs,
            vec![
                ("deployment.environment".to_owned(), "staging".to_owned()),
                ("service.name".to_owned(), "billing".to_owned()),
            ]
        );

        // Fallback to generic `OTEL_EXPORTER_OTLP_*` when `OTEL_EXPORTER_OTLP_LOGS_*` is unset.
        let fallback_cfg = OtlpSinkConfig::from_env_with(|key| match key {
            "OTEL_EXPORTER_OTLP_ENDPOINT" => Some("http://127.0.0.1:4318".to_owned()),
            "OTEL_EXPORTER_OTLP_HEADERS" => Some("X-Generic=1".to_owned()),
            "OTEL_EXPORTER_OTLP_COMPRESSION" => Some("gzip".to_owned()),
            "OTEL_EXPORTER_OTLP_PROTOCOL" => Some("http/protobuf".to_owned()),
            "OTEL_EXPORTER_OTLP_TIMEOUT" => Some("4000".to_owned()),
            _ => None,
        })
        .unwrap();
        assert_eq!(fallback_cfg.endpoint, "http://127.0.0.1:4318/v1/logs");
        assert_eq!(
            fallback_cfg.headers,
            vec![("X-Generic".to_owned(), "1".to_owned())]
        );
        assert_eq!(fallback_cfg.compression, Compression::Gzip);
        assert_eq!(fallback_cfg.request_timeout, Duration::from_millis(4000));
        assert!(fallback_cfg.explicit_request_timeout);

        // Excess headers exceeding `MAX_CUSTOM_HEADERS` return `Err` cleanly with ample headroom
        // for transport headers added by `reqwest` / `http::HeaderMap`.
        let mut max_ok_headers = Vec::with_capacity(MAX_CUSTOM_HEADERS);
        for idx in 0..MAX_CUSTOM_HEADERS {
            max_ok_headers.push((format!("x-hdr-{idx}"), "1".to_owned()));
        }
        assert!(build_header_map(&max_ok_headers).is_ok());
        max_ok_headers.push(("x-hdr-overflow".to_owned(), "1".to_owned()));
        assert!(build_header_map(&max_ok_headers).is_err());
    }
}
