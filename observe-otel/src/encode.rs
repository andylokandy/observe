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

//! Conversion from captured `observe` event frames into OTLP v1 Protobuf wire messages on the
//! background worker thread.

use observe::Baggage;
use observe::Level;
use observe::Resource;
use observe::Timestamp;
use prost::Message as _;

use crate::frame::DecodedFrame;
use crate::frame::FrameVal;
use crate::frame::decode_event_frame;
use crate::proto;
use crate::proto::AnyValue;
use crate::proto::ArrayValue;
use crate::proto::KeyValue;
use crate::proto::KeyValueList;
use crate::proto::LogRecord;
use crate::proto::any_value;

pub(crate) const SCOPE_NAME: &str = "observe";
pub(crate) const SCOPE_VERSION: &str = env!("CARGO_PKG_VERSION");

const TRACE_ID_KEY: &str = "trace_id";
const SPAN_ID_KEY: &str = "span_id";
const TRACE_FLAGS_KEY: &str = "trace_flags";
const CODE_FILE_KEY: &str = "code.file.path";
const CODE_LINE_KEY: &str = "code.line.number";
/// Caps structured `Array` / `Object` nesting inside OTLP `LogRecord.attributes` so total Protobuf
/// submessage recursion (`5 + 24 * 3 = 77`) stays strictly below standard Protobuf decoders'
/// default 100-level recursion limit (e.g. `prost` / Go / C++ Collectors).
const MAX_OTLP_VALUE_DEPTH: u8 = 24;

pub(crate) struct EncodedRecord {
    pub record: Vec<u8>,
    pub res_len: usize,
}

pub(crate) struct CapturedEvent<'a> {
    pub ts: Timestamp,
    pub level: Level,
    pub resource: &'a Resource,
    pub baggage: &'a Baggage,
    pub frame_bytes: &'a [u8],
}

pub(crate) struct EncodeLimits<'a> {
    pub default_resource_attrs: &'a [(String, String)],
    pub max_single_event_bytes: usize,
    pub max_batch_bytes: usize,
}

pub(crate) fn encode_captured(
    captured: &CapturedEvent<'_>,
    limits: &EncodeLimits<'_>,
) -> Result<EncodedRecord, String> {
    let decoded = decode_event_frame(captured.frame_bytes)
        .ok_or_else(|| "corrupted internal OTLP capture frame".to_owned())?;
    let log_record =
        build_log_record_from_frame(captured.ts, captured.level, captured.baggage, &decoded);
    let rec_len = log_record.encoded_len();
    if rec_len > limits.max_single_event_bytes {
        return Err(format!(
            "encoded OTLP log record '{}' ({rec_len} bytes) exceeded limit ({} bytes)",
            sanitize_diagnostic_snippet(decoded.name, 128),
            limits.max_single_event_bytes,
        ));
    }

    let res_len = resource_len(captured.resource, limits.default_resource_attrs);
    let standalone_len = proto::standalone_logs_batch_len(res_len, rec_len);
    if standalone_len > limits.max_batch_bytes {
        return Err(format!(
            "OTLP record plus resource envelope ({standalone_len} bytes) exceeded max_batch_bytes ({} bytes)",
            limits.max_batch_bytes,
        ));
    }

    let record = log_record.encode_to_vec();
    debug_assert_eq!(record.len(), rec_len);

    Ok(EncodedRecord { record, res_len })
}

#[cfg(test)]
pub(crate) fn encode_event(
    event: &observe::Event<'_>,
    default_resource_attrs: &[(String, String)],
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
) -> Result<EncodedRecord, String> {
    let mut buf = Vec::new();
    let res_len = resource_len(event.resource, default_resource_attrs);
    crate::frame::capture_event_frame(
        event,
        &mut buf,
        res_len,
        max_single_event_bytes,
        max_batch_bytes,
    )
    .map_err(|_| {
        format!(
            "captured OTLP log record '{}' exceeded limit ({max_single_event_bytes} bytes)",
            sanitize_diagnostic_snippet(event.name, 128),
        )
    })?;
    encode_captured(
        &CapturedEvent {
            ts: event.ts,
            level: event.level,
            resource: event.resource,
            baggage: event.baggage,
            frame_bytes: &buf,
        },
        &EncodeLimits {
            default_resource_attrs,
            max_single_event_bytes,
            max_batch_bytes,
        },
    )
}

fn resolve_frame_callsite<'a>(frame: &'a DecodedFrame<'a>) -> Option<(&'a str, u64)> {
    let cs = frame.field("callsite")?;
    if frame.field(CODE_FILE_KEY).is_some() || frame.field(CODE_LINE_KEY).is_some() {
        return None;
    }
    let entries = cs.as_object()?;
    if entries.len() != 2 {
        return None;
    }
    let file = cs.get("file")?.as_str()?;
    let line = cs.get("line")?.as_u64()?;
    Some((file, line))
}

fn build_log_record_from_frame(
    ts: Timestamp,
    level: Level,
    baggage: &Baggage,
    frame: &DecodedFrame<'_>,
) -> LogRecord {
    let (severity_num, severity_text) = otlp_severity(level);
    let (trace_id, span_id, trace_flags) = promoted_trace_context(baggage);
    let promoted_msg = frame.field("message").and_then(FrameVal::as_str);
    let promoted_cs = resolve_frame_callsite(frame);

    let mut attributes =
        Vec::with_capacity(baggage.len() + frame.body.len() + usize::from(promoted_cs.is_some()));
    for (key, value) in baggage.iter() {
        if skip_baggage_attr(
            frame,
            key,
            trace_id.is_some(),
            span_id.is_some(),
            trace_flags.is_some(),
            promoted_cs.is_some(),
        ) {
            continue;
        }
        attributes.push(KeyValue::string(key, value));
    }

    for &(key, ref value) in &frame.body {
        if key == "message" && promoted_msg.is_some() {
            continue;
        }
        if key == "callsite"
            && let Some((file, line)) = promoted_cs
        {
            attributes.push(KeyValue::string(CODE_FILE_KEY, file));
            attributes.push(KeyValue::new(
                CODE_LINE_KEY,
                frame_val_to_any_value(&FrameVal::Uint(line), 0),
            ));
            continue;
        }
        attributes.push(KeyValue::new(key, frame_val_to_any_value(value, 0)));
    }

    LogRecord {
        time_unix_nano: clamp_timestamp_nanos(ts),
        severity_number: i32::from(severity_num),
        severity_text: severity_text.to_owned(),
        body: promoted_msg.map(AnyValue::string),
        attributes,
        flags: trace_flags.map_or(0, u32::from),
        trace_id: trace_id.map_or_else(Vec::new, |tid| decode_hex_bytes::<16>(tid).to_vec()),
        span_id: span_id.map_or_else(Vec::new, |sid| decode_hex_bytes::<8>(sid).to_vec()),
        event_name: frame.name.to_owned(),
    }
}

fn frame_val_to_any_value(value: &FrameVal<'_>, depth: u8) -> AnyValue {
    let inner = match value {
        FrameVal::Null => None,
        FrameVal::Bool(b) => Some(any_value::Value::Bool(*b)),
        FrameVal::Int(i) => Some(any_value::Value::Int(*i)),
        FrameVal::Uint(u) => Some(match i64::try_from(*u) {
            Ok(i) => any_value::Value::Int(i),
            Err(_) => any_value::Value::String(u.to_string()),
        }),
        FrameVal::Float(f) => f.is_finite().then_some(any_value::Value::Double(*f)),
        FrameVal::Str(s) => Some(any_value::Value::String((*s).to_owned())),
        FrameVal::Array(items) if depth < MAX_OTLP_VALUE_DEPTH => {
            let values = items
                .iter()
                .map(|item| frame_val_to_any_value(item, depth + 1))
                .collect();
            Some(any_value::Value::Array(ArrayValue { values }))
        }
        FrameVal::Object(entries) if depth < MAX_OTLP_VALUE_DEPTH => {
            let values = entries
                .iter()
                .map(|&(k, ref v)| KeyValue::new(k, frame_val_to_any_value(v, depth + 1)))
                .collect();
            Some(any_value::Value::Kvlist(KeyValueList { values }))
        }
        FrameVal::Array(_) | FrameVal::Object(_) => None,
    };
    AnyValue { value: inner }
}

fn map_resource_key<'a>(resource: &Resource, key: &'a str) -> &'a str {
    match key {
        "service" if resource.get("service.name").is_none() => "service.name",
        "version" if resource.get("service.version").is_none() => "service.version",
        "instance_id" if resource.get("service.instance.id").is_none() => "service.instance.id",
        "env"
            if resource.get("deployment.environment.name").is_none()
                && resource.get("deployment.environment").is_none() =>
        {
            "deployment.environment.name"
        }
        "region" if resource.get("cloud.region").is_none() => "cloud.region",
        other => other,
    }
}

fn map_default_key<'a>(defaults: &'a [(String, String)], key: &'a str) -> &'a str {
    let has_exact = |target: &str| defaults.iter().any(|(k, _)| k == target);
    match key {
        "service" if !has_exact("service.name") => "service.name",
        "version" if !has_exact("service.version") => "service.version",
        "instance_id" if !has_exact("service.instance.id") => "service.instance.id",
        "env"
            if !has_exact("deployment.environment.name")
                && !has_exact("deployment.environment") =>
        {
            "deployment.environment.name"
        }
        "region" if !has_exact("cloud.region") => "cloud.region",
        other => other,
    }
}

/// Visits effective OTLP resource attributes without heap allocation, mapping `observe`'s
/// canonical resource keys (`service`, `version`, `instance_id`, `env`, `region`) and appending
/// any fallback `defaults` (`OTEL_RESOURCE_ATTRIBUTES` / `OTEL_SERVICE_NAME`) whose canonical key
/// is not already present on `resource`.
fn for_each_effective_resource_attr<'a>(
    resource: &'a Resource,
    defaults: &'a [(String, String)],
    mut f: impl FnMut(&'a str, &'a str),
) {
    for (k, v) in resource.iter() {
        f(map_resource_key(resource, k), v);
    }
    for (dk, dv) in defaults {
        let mapped_default = map_default_key(defaults, dk.as_str());
        if !resource
            .iter()
            .any(|(rk, _)| map_resource_key(resource, rk) == mapped_default)
        {
            f(mapped_default, dv.as_str());
        }
    }
}

/// Computes the exact serialized byte length of an OTLP `Resource` message body without heap
/// allocation.
pub(crate) fn resource_len(resource: &Resource, defaults: &[(String, String)]) -> usize {
    let mut len = 0usize;
    for_each_effective_resource_attr(resource, defaults, |k, v| {
        len = len.saturating_add(proto::string_kv_len(1, k, v));
    });
    len
}

/// Encodes an OTLP `Resource` message (`None` when effective attributes are empty).
pub(crate) fn encode_resource(
    resource: &Resource,
    defaults: &[(String, String)],
) -> Option<proto::Resource> {
    let mut attributes = Vec::with_capacity(resource.len() + defaults.len());
    for_each_effective_resource_attr(resource, defaults, |k, v| {
        attributes.push(KeyValue::string(k, v));
    });
    (!attributes.is_empty()).then_some(proto::Resource { attributes })
}

/// Computes an upper-bound heap byte footprint retained by `resource` inside `EventQueue`.
pub(crate) fn resource_queue_bytes(resource: &Resource) -> usize {
    const fn align_up_word(len: usize) -> usize {
        let word = std::mem::size_of::<usize>();
        (len + (word - 1)) & !(word - 1)
    }

    if resource.is_empty() {
        return 0;
    }
    let word = std::mem::size_of::<usize>();
    let arc_header = 2 * word;
    let per_entry = 6 * word + 2 * arc_header;
    resource.iter().fold(arc_header, |acc, (k, v)| {
        acc.saturating_add(per_entry)
            .saturating_add(align_up_word(k.len()))
            .saturating_add(align_up_word(v.len()))
    })
}

/// Computes an upper-bound heap byte footprint retained by `baggage` inside `EventQueue`.
pub(crate) fn baggage_queue_bytes(baggage: &Baggage) -> usize {
    const fn align_up_word(len: usize) -> usize {
        let word = std::mem::size_of::<usize>();
        (len + (word - 1)) & !(word - 1)
    }

    if baggage.is_empty() {
        return 0;
    }
    let word = std::mem::size_of::<usize>();
    let arc_header = 2 * word;
    let per_entry = 6 * word + 2 * arc_header;
    baggage.iter().fold(arc_header, |acc, (k, v)| {
        acc.saturating_add(per_entry)
            .saturating_add(align_up_word(k.len()))
            .saturating_add(align_up_word(v.len()))
    })
}

fn lookup_effective_resource_attr<'a>(
    resource: &'a Resource,
    defaults: &'a [(String, String)],
    mapped_key: &str,
) -> Option<&'a str> {
    for (rk, rv) in resource.iter() {
        if map_resource_key(resource, rk) == mapped_key {
            return Some(rv);
        }
    }
    defaults
        .iter()
        .find(|(dk, _)| map_default_key(defaults, dk.as_str()) == mapped_key)
        .map(|(_, dv)| dv.as_str())
}

/// Returns `true` when two [`Resource`]s resolve to the exact same effective OTLP resource
/// attribute set after key mapping (`service` -> `service.name`, `env` ->
/// `deployment.environment.name`, `region` -> `cloud.region`, etc.) and `defaults` merging.
pub(crate) fn same_otlp_resource(
    a: &Resource,
    b: &Resource,
    defaults: &[(String, String)],
) -> bool {
    if a == b {
        return true;
    }
    a.iter().all(|(ak, av)| {
        lookup_effective_resource_attr(b, defaults, map_resource_key(a, ak)) == Some(av)
    }) && b.iter().all(|(bk, bv)| {
        lookup_effective_resource_attr(a, defaults, map_resource_key(b, bk)) == Some(bv)
    })
}

fn promoted_trace_context(baggage: &Baggage) -> (Option<&str>, Option<&str>, Option<u8>) {
    let trace_id = baggage.get(TRACE_ID_KEY).filter(|id| is_valid_trace_id(id));
    // Per OTel Logs Data Model, promote `span_id` and W3C `flags` only when accompanied by a valid
    // `trace_id`.
    let span_id = trace_id.and_then(|_| baggage.get(SPAN_ID_KEY).filter(|id| is_valid_span_id(id)));
    let trace_flags =
        trace_id.and_then(|_| baggage.get(TRACE_FLAGS_KEY).and_then(parse_trace_flags));
    (trace_id, span_id, trace_flags)
}

fn skip_baggage_attr(
    frame: &DecodedFrame<'_>,
    key: &str,
    has_trace_id: bool,
    has_span_id: bool,
    has_trace_flags: bool,
    has_callsite: bool,
) -> bool {
    (has_trace_id && key == TRACE_ID_KEY)
        || (has_span_id && key == SPAN_ID_KEY)
        || (has_trace_flags && key == TRACE_FLAGS_KEY)
        || frame.field(key).is_some()
        || (has_callsite && (key == CODE_FILE_KEY || key == CODE_LINE_KEY))
}

fn clamp_timestamp_nanos(ts: Timestamp) -> u64 {
    let raw_nanos = ts.as_nanosecond();
    // OTLP `time_unix_nano` is `fixed64` (`0..=u64::MAX`); clamp out-of-range timestamps.
    u64::try_from(raw_nanos).unwrap_or(if raw_nanos < 0 { 0 } else { u64::MAX })
}

const fn otlp_severity(level: Level) -> (u8, &'static str) {
    match level {
        Level::Error => (17, "ERROR"),
        Level::Warn => (13, "WARN"),
        Level::Info => (9, "INFO"),
        Level::Debug => (5, "DEBUG"),
    }
}

fn is_valid_trace_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    bytes.len() == 32 && bytes.iter().all(u8::is_ascii_hexdigit) && bytes.iter().any(|&b| b != b'0')
}

fn is_valid_span_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    bytes.len() == 16 && bytes.iter().all(u8::is_ascii_hexdigit) && bytes.iter().any(|&b| b != b'0')
}

fn parse_trace_flags(raw: &str) -> Option<u8> {
    if raw.len() != 2 || !raw.as_bytes().iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    u8::from_str_radix(raw, 16).ok()
}

fn decode_hex_bytes<const N: usize>(hex: &str) -> [u8; N] {
    let mut out = [0u8; N];
    let bytes = hex.as_bytes();
    debug_assert_eq!(bytes.len(), N * 2);
    for (dst, pair) in out.iter_mut().zip(bytes.chunks_exact(2)) {
        *dst = (hex_nibble(pair[0]) << 4) | hex_nibble(pair[1]);
    }
    out
}

const fn hex_nibble(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'a'..=b'f' => b - b'a' + 10,
        b'A'..=b'F' => b - b'A' + 10,
        _ => 0,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BatchAck {
    pub accepted: u64,
    pub rejected: u64,
    pub partial_error: Option<String>,
}

/// Parses an OTLP/HTTP binary Protobuf `ExportLogsServiceResponse`.
pub(crate) fn parse_otlp_response(
    status: u16,
    body: &[u8],
    expected_records: usize,
    redact_response_body: bool,
) -> Result<BatchAck, String> {
    if status != 200 {
        if redact_response_body {
            return Err(format!("unexpected status {status}"));
        }
        let snippet = sanitize_diagnostic_snippet(&String::from_utf8_lossy(body), 256);
        return Err(format!("unexpected status {status}: {snippet}"));
    }
    proto::parse_otlp_protobuf_response(body, expected_records, redact_response_body)
}

pub(crate) fn build_partial_ack(
    expected_records: usize,
    rejected_raw: u64,
    error_msg: Option<String>,
) -> BatchAck {
    let expected = expected_records as u64;
    let rejected = rejected_raw.min(expected);
    let accepted = expected - rejected;
    let partial_error = if rejected > 0 || error_msg.is_some() {
        Some(match error_msg {
            Some(msg) => {
                format!("OTLP partial success: rejected {rejected}/{expected} log record(s): {msg}")
            }
            None => format!("OTLP partial success: rejected {rejected}/{expected} log record(s)"),
        })
    } else {
        None
    };
    BatchAck {
        accepted,
        rejected,
        partial_error,
    }
}

pub(crate) fn sanitize_diagnostic_snippet(raw: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_bytes + 3));
    for ch in raw.chars() {
        let mapped = if ch.is_control() { ' ' } else { ch };
        if out.len() + mapped.len_utf8() > max_bytes {
            out.push_str("...");
            break;
        }
        out.push(mapped);
    }
    out
}

#[cfg(test)]
mod tests {
    use observe::Event;
    use observe::Value;

    use super::*;

    fn build_record_for_test(event: &Event<'_>) -> LogRecord {
        let mut buf = Vec::new();
        crate::frame::capture_event_frame(event, &mut buf, 0, 64 * 1024, 1024 * 1024).unwrap();
        let decoded = decode_event_frame(&buf).unwrap();
        build_log_record_from_frame(event.ts, event.level, event.baggage, &decoded)
    }

    #[test]
    fn test_canonical_resource_equivalence() {
        let defaults = vec![
            ("service.name".to_owned(), "example".to_owned()),
            ("deployment.environment".to_owned(), "prod".to_owned()),
        ];
        let r_short = Resource::new()
            .with("service", "example")
            .with("version", "1.2.3")
            .with("instance_id", "node-1")
            .with("env", "staging")
            .with("region", "us-east-1");
        let r_canon = Resource::new()
            .with("service.name", "example")
            .with("service.version", "1.2.3")
            .with("service.instance.id", "node-1")
            .with("deployment.environment.name", "staging")
            .with("cloud.region", "us-east-1");
        let r_only_svc = Resource::new().with("service", "example");
        let r_empty = Resource::new();
        let r_reordered_a = Resource::new().with("a", "1").with("b", "2");
        let r_reordered_b = Resource::new().with("b", "2").with("a", "1");
        let r_both = Resource::new()
            .with("service", "alias")
            .with("service.name", "example");
        assert!(same_otlp_resource(&r_short, &r_canon, &defaults));
        assert!(same_otlp_resource(&r_only_svc, &r_empty, &defaults));
        assert!(same_otlp_resource(&r_reordered_a, &r_reordered_b, &[]));
        assert!(!same_otlp_resource(&r_both, &r_canon, &defaults));

        let mut collected = Vec::new();
        for_each_effective_resource_attr(&r_short, &defaults, |k, v| collected.push((k, v)));
        assert_eq!(
            collected,
            vec![
                ("service.name", "example"),
                ("service.version", "1.2.3"),
                ("service.instance.id", "node-1"),
                ("deployment.environment.name", "staging"),
                ("cloud.region", "us-east-1"),
                ("deployment.environment", "prod"),
            ]
        );
        assert_eq!(resource_queue_bytes(&Resource::new()), 0);
        let one_res = Resource::new().with("k", "v");
        assert_eq!(
            resource_queue_bytes(&one_res),
            14 * std::mem::size_of::<usize>()
        );

        let alias_defaults = vec![("service".to_owned(), "env_svc".to_owned())];
        let app_res = Resource::new().with("service", "app_svc");
        let mut alias_out = Vec::new();
        for_each_effective_resource_attr(&app_res, &alias_defaults, |k, v| alias_out.push((k, v)));
        assert_eq!(alias_out, vec![("service.name", "app_svc")]);
        assert!(same_otlp_resource(
            &Resource::new(),
            &Resource::new().with("service.name", "env_svc"),
            &alias_defaults
        ));
    }

    #[test]
    fn test_trace_context_promotion_callsite_dedup_and_timestamp_clamping() {
        assert_eq!(
            clamp_timestamp_nanos(Timestamp::new(-5, 0).unwrap()),
            0,
            "pre-epoch timestamps clamp to 0"
        );
        assert_eq!(otlp_severity(Level::Error), (17, "ERROR"));
        assert_eq!(otlp_severity(Level::Warn), (13, "WARN"));
        assert_eq!(otlp_severity(Level::Info), (9, "INFO"));
        assert_eq!(otlp_severity(Level::Debug), (5, "DEBUG"));

        let empty_res = Resource::new();
        let orphan_bag = Baggage::new()
            .with("trace_id", "00000000000000000000000000000000")
            .with("span_id", "00f067aa0bc902b7")
            .with("trace_flags", "01");
        assert_eq!(promoted_trace_context(&orphan_bag), (None, None, None));

        let callsite = [("file", Value::Str("lib.rs")), ("line", Value::Uint(10))];
        let body = [
            ("callsite", Value::Object(&callsite)),
            (CODE_FILE_KEY, Value::Str("manual.rs")),
            ("tenant_id", Value::Str("body-tenant")),
        ];
        let conflict_bag = Baggage::new().with("tenant_id", "baggage-tenant");
        let conflict_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Warn,
            name: "callsite.conflict",
            resource: &empty_res,
            baggage: &conflict_bag,
            body: &body,
        };
        let conflict_rec = build_record_for_test(&conflict_ev);
        assert!(
            conflict_rec
                .attributes
                .iter()
                .any(|kv| kv.key == "callsite")
        );
        assert!(
            conflict_rec
                .attributes
                .iter()
                .filter(|kv| kv.key == "tenant_id")
                .count()
                == 1
        );

        // Callsite promotion works identically across `Value::Serde` and `Value::Object` with
        // formatted (`Value::Fmt`) fields.
        struct SerdeCallsite {
            file: &'static str,
            line: u64,
        }
        impl serde::Serialize for SerdeCallsite {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeMap as _;
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("file", self.file)?;
                map.serialize_entry("line", &self.line)?;
                map.end()
            }
        }

        let serde_cs = SerdeCallsite {
            file: "serde.rs",
            line: 77,
        };
        let serde_body = [("callsite", Value::serde(&serde_cs))];
        let serde_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Warn,
            name: "cs.serde",
            resource: &empty_res,
            baggage: &Baggage::new(),
            body: &serde_body,
        };
        let serde_rec = build_record_for_test(&serde_ev);
        assert!(serde_rec.attributes.iter().all(|kv| kv.key != "callsite"));
        assert!(serde_rec.attributes.iter().any(|kv| {
            kv.key == CODE_FILE_KEY
                && kv.value.as_ref().and_then(|v| v.value.as_ref())
                    == Some(&any_value::Value::String("serde.rs".to_owned()))
        }));
        assert!(serde_rec.attributes.iter().any(|kv| {
            kv.key == CODE_LINE_KEY
                && kv.value.as_ref().and_then(|v| v.value.as_ref())
                    == Some(&any_value::Value::Int(77))
        }));

        let dir = "src";
        let fmt_cs = [
            ("file", Value::Fmt(format_args!("{dir}/dyn.rs"))),
            ("line", Value::Uint(88)),
        ];
        let fmt_body = [("callsite", Value::Object(&fmt_cs))];
        let fmt_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Warn,
            name: "cs.fmt",
            resource: &empty_res,
            baggage: &Baggage::new(),
            body: &fmt_body,
        };
        let fmt_rec = build_record_for_test(&fmt_ev);
        assert!(fmt_rec.attributes.iter().all(|kv| kv.key != "callsite"));
        assert!(fmt_rec.attributes.iter().any(|kv| {
            kv.key == CODE_FILE_KEY
                && kv.value.as_ref().and_then(|v| v.value.as_ref())
                    == Some(&any_value::Value::String("src/dyn.rs".to_owned()))
        }));

        // Non-string `Value::Serde` under `message` serializes exactly once.
        let serialize_calls = std::sync::atomic::AtomicUsize::new(0);
        struct CountingObj<'a>(&'a std::sync::atomic::AtomicUsize);
        impl serde::Serialize for CountingObj<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeMap as _;
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("k", "v")?;
                map.end()
            }
        }
        let counting = CountingObj(&serialize_calls);
        let msg_body = [("message", Value::serde(&counting))];
        let msg_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Info,
            name: "msg.non_string_serde",
            resource: &empty_res,
            baggage: &Baggage::new(),
            body: &msg_body,
        };
        let msg_rec = build_record_for_test(&msg_ev);
        assert_eq!(
            serialize_calls.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert!(msg_rec.body.is_none());
        assert!(msg_rec.attributes.iter().any(|kv| kv.key == "message"));
    }
}
