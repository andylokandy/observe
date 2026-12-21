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

use observe::Attributes;
use observe::Level;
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
pub(crate) const CODE_FILE_KEY: &str = "code.file.path";
pub(crate) const CODE_LINE_KEY: &str = "code.line.number";
pub(crate) const MAX_OTLP_VALUE_DEPTH: u8 = 24;

pub(crate) struct EncodedRecord {
    pub record: Vec<u8>,
    pub res_len: usize,
}

pub(crate) struct CapturedEvent<'a> {
    pub ts: Timestamp,
    pub level: Option<Level>,
    pub resource: &'a Attributes,
    pub context: &'a Attributes,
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
        build_log_record_from_frame(captured.ts, captured.level, captured.context, &decoded);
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
    let predicted = crate::frame::capture_event_frame(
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
    let encoded = encode_captured(
        &CapturedEvent {
            ts: event.ts,
            level: event.level,
            resource: event.resource,
            context: event.context,
            frame_bytes: &buf,
        },
        &EncodeLimits {
            default_resource_attrs,
            max_single_event_bytes,
            max_batch_bytes,
        },
    )?;
    assert_eq!(predicted, encoded.record.len());
    Ok(encoded)
}

pub(crate) fn callsite<'a>(cs: &FrameVal<'a>) -> Option<(&'a str, u64)> {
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
    level: Option<Level>,
    context: &Attributes,
    frame: &DecodedFrame<'_>,
) -> LogRecord {
    let (severity_num, severity_text) = otlp_severity(level);
    let (trace_id, span_id, trace_flags) = promoted_trace_context(context);
    let promoted_msg = frame.field("message").and_then(FrameVal::as_str);
    let promoted_cs =
        if frame.field(CODE_FILE_KEY).is_none() && frame.field(CODE_LINE_KEY).is_none() {
            frame.field("callsite").and_then(callsite)
        } else {
            None
        };

    let mut attributes =
        Vec::with_capacity(context.len() + frame.body.len() + usize::from(promoted_cs.is_some()));
    for (key, value) in context.iter() {
        if skip_context_attr(
            frame.field(key).is_some(),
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

fn map_resource_key<'a>(resource: &Attributes, key: &'a str) -> &'a str {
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

fn for_each_effective_resource_attr<'a>(
    resource: &'a Attributes,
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

pub(crate) fn resource_len(resource: &Attributes, defaults: &[(String, String)]) -> usize {
    let mut len = 0usize;
    for_each_effective_resource_attr(resource, defaults, |k, v| {
        len = len.saturating_add(proto::string_kv_len(1, k, v));
    });
    len
}

pub(crate) fn encode_resource(
    resource: &Attributes,
    defaults: &[(String, String)],
) -> Option<proto::Resource> {
    let mut attributes = Vec::with_capacity(resource.len() + defaults.len());
    for_each_effective_resource_attr(resource, defaults, |k, v| {
        attributes.push(KeyValue::string(k, v));
    });
    (!attributes.is_empty()).then_some(proto::Resource { attributes })
}

pub(crate) fn attributes_queue_bytes(attributes: &Attributes) -> usize {
    const fn align_up_word(len: usize) -> usize {
        let word = std::mem::size_of::<usize>();
        (len + (word - 1)) & !(word - 1)
    }

    if attributes.is_empty() {
        return 0;
    }
    let word = std::mem::size_of::<usize>();
    let arc_header = 2 * word;
    let per_entry = 6 * word + 2 * arc_header;
    attributes.iter().fold(arc_header, |acc, (k, v)| {
        acc.saturating_add(per_entry)
            .saturating_add(align_up_word(k.len()))
            .saturating_add(align_up_word(v.len()))
    })
}

fn lookup_effective_resource_attr<'a>(
    resource: &'a Attributes,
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

pub(crate) fn same_otlp_resource(
    a: &Attributes,
    b: &Attributes,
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

pub(crate) fn promoted_trace_context(
    context: &Attributes,
) -> (Option<&str>, Option<&str>, Option<u8>) {
    let trace_id = context.get(TRACE_ID_KEY).filter(|id| is_valid_trace_id(id));
    // Per OTel Logs Data Model, promote `span_id` and W3C `flags` only when accompanied by a valid
    // `trace_id`.
    let span_id = trace_id.and_then(|_| context.get(SPAN_ID_KEY).filter(|id| is_valid_span_id(id)));
    let trace_flags =
        trace_id.and_then(|_| context.get(TRACE_FLAGS_KEY).and_then(parse_trace_flags));
    (trace_id, span_id, trace_flags)
}

pub(crate) fn skip_context_attr(
    shadowed: bool,
    key: &str,
    has_trace_id: bool,
    has_span_id: bool,
    has_trace_flags: bool,
    has_callsite: bool,
) -> bool {
    (has_trace_id && key == TRACE_ID_KEY)
        || (has_span_id && key == SPAN_ID_KEY)
        || (has_trace_flags && key == TRACE_FLAGS_KEY)
        || shadowed
        || (has_callsite && (key == CODE_FILE_KEY || key == CODE_LINE_KEY))
}

pub(crate) fn clamp_timestamp_nanos(ts: Timestamp) -> u64 {
    let raw_nanos = ts.as_nanosecond();
    // OTLP `time_unix_nano` is `fixed64` (`0..=u64::MAX`); clamp out-of-range timestamps.
    u64::try_from(raw_nanos).unwrap_or(if raw_nanos < 0 { 0 } else { u64::MAX })
}

pub(crate) const fn otlp_severity(level: Option<Level>) -> (u8, &'static str) {
    match level {
        None => (0, ""),
        Some(Level::Error) => (17, "ERROR"),
        Some(Level::Warn) => (13, "WARN"),
        Some(Level::Info) => (9, "INFO"),
        Some(Level::Debug) => (5, "DEBUG"),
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
    use std::cell::Cell;
    use std::fmt;

    use observe::Event;
    use observe::Fields;
    use serde::Serialize;
    use serde::ser::SerializeMap as _;
    use serde_json::json;

    use super::*;
    use crate::frame::CaptureError;
    use crate::frame::capture_event_frame;

    #[test]
    fn canonical_resources_and_trace_promotion() {
        let defaults = vec![("service.name".into(), "api".into())];
        let alias =
            serde_json::from_value(json!({"service":"api","instance_id":"worker"})).unwrap();
        let canonical = serde_json::from_value(json!({"service.instance.id":"worker"})).unwrap();
        assert!(same_otlp_resource(&alias, &canonical, &defaults));
        assert!(!same_otlp_resource(&alias, &canonical, &[]));

        let context = serde_json::from_value(json!({
            "trace_id":"00000000000000000000000000000000",
            "span_id":"00f067aa0bc902b7",
            "trace_flags":"01",
            "code.file.path":"x".repeat(300),
        }))
        .unwrap();
        let event = Event {
            ts: Timestamp::new(-1, 0).unwrap(),
            level: None,
            name: "rpc.retry",
            resource: &alias,
            context: &context,
            body: Fields(&[("callsite", &json!({"file":"a.rs", "line":123}))]),
        };
        let encoded = encode_event(&event, &defaults, 256, 1024).unwrap();
        let record = LogRecord::decode(encoded.record.as_slice()).unwrap();
        assert_eq!(record.time_unix_nano, 0);
        assert_eq!(record.severity_number, 0);
        assert!(record.severity_text.is_empty());
        assert!(record.trace_id.is_empty() && record.span_id.is_empty());
        assert_eq!(record.flags, 0);
        assert_eq!(
            record
                .attributes
                .iter()
                .find(|a| a.key == CODE_FILE_KEY)
                .unwrap()
                .value,
            Some(AnyValue::string("a.rs"))
        );
        assert_eq!(
            record
                .attributes
                .iter()
                .filter(|a| a.key == CODE_FILE_KEY)
                .count(),
            1
        );
        assert_eq!(record.attributes.len(), 5);
    }

    #[test]
    fn oversized_display_stops_on_the_first_chunk() {
        struct Huge(Cell<u32>);

        impl fmt::Display for Huge {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let chunk = "x".repeat(1024);
                for _ in 0..1000 {
                    self.0.set(self.0.get() + 1);
                    f.write_str(&chunk)?;
                }
                Ok(())
            }
        }

        let value = Huge(Cell::new(0));
        let empty = Attributes::default();
        let event = Event {
            ts: Timestamp::now(),
            level: None,
            name: "oversize",
            resource: &empty,
            context: &empty,
            body: Fields(&[("message", &format_args!("{value}"))]),
        };
        assert_eq!(
            capture_event_frame(&event, &mut Vec::new(), 0, 256, 4096),
            Err(CaptureError::Oversize)
        );
        assert_eq!(value.0.get(), 1);
    }

    #[test]
    fn invalid_field_preserves_the_record() {
        struct Invalid;

        impl Serialize for Invalid {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(None)?;
                map.serialize_entry("partial", &[1, 2])?;
                Err(serde::ser::Error::custom("interrupted"))
            }
        }

        let empty = Attributes::default();
        let event = Event {
            ts: Timestamp::now(),
            level: None,
            name: "query.finished",
            resource: &empty,
            context: &empty,
            body: Fields(&[("rows", &42), ("stats", &Invalid), ("outcome", &"ok")]),
        };
        let encoded = encode_event(&event, &[], 256, 1024).unwrap();
        let record = LogRecord::decode(encoded.record.as_slice()).unwrap();
        assert_eq!(
            record.attributes,
            [
                KeyValue::new(
                    "rows",
                    AnyValue {
                        value: Some(any_value::Value::Int(42))
                    }
                ),
                KeyValue::new("stats", AnyValue { value: None }),
                KeyValue::string("outcome", "ok"),
            ]
        );
    }

    #[test]
    fn exact_record_and_envelope_limits() {
        #[derive(Serialize)]
        enum Input {
            Plain,
            Scalar(u64),
            Pair(i64, bool),
            Structured { x: Option<&'static str> },
        }
        let variants = [
            Input::Plain,
            Input::Scalar(u64::MAX),
            Input::Pair(-1, true),
            Input::Structured { x: Some("x") },
        ];
        let empty = Attributes::default();
        let error = json!({"message":"x".repeat(125),"code":500});
        let callsite = json!({"file":"src/main.rs","line":126});
        let event = Event {
            ts: Timestamp::now(),
            level: Some(Level::Error),
            name: "rpc.failed",
            resource: &empty,
            context: &empty,
            body: Fields(&[("error", &error), ("callsite", &callsite)]),
        };
        let encoded = encode_event(&event, &[], 257, 1024).unwrap();
        assert_eq!(encoded.record.len(), 257);
        assert!(capture_event_frame(&event, &mut Vec::new(), 0, 256, 1024).is_err());
        for n in [0, 1, 125, 127, 128, 129, 16_383, 16_384] {
            let text = "x".repeat(n);
            let stats = json!({"abcdefghij": [null, true, {}, -3, 128], "": 0});
            let event = Event {
                body: Fields(&[
                    ("message", &format_args!("{text}")),
                    ("stats", &stats),
                    ("variants", &variants),
                ]),
                ..event
            };
            let encoded = encode_event(&event, &[], 65536, 65536).unwrap();
            let limit = encoded.record.len();
            let batch = proto::standalone_logs_batch_len(encoded.res_len, limit);
            let mut buf = Vec::new();
            assert_eq!(
                capture_event_frame(&event, &mut buf, 0, limit, batch),
                Ok(limit)
            );
            assert!(capture_event_frame(&event, &mut buf, 0, limit - 1, batch).is_err());
            assert!(capture_event_frame(&event, &mut buf, 0, limit, batch - 1).is_err());
        }
    }
}
