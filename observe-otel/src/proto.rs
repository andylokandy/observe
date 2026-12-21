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

//! OpenTelemetry OTLP v1 Protobuf (`application/x-protobuf`) logs wire types powered by `prost`
//! derive structs (no `protoc` or `prost-build` required).

use prost::Message;
use prost::encoding::encoded_len_varint;
use prost::encoding::key_len;

use crate::encode::BatchAck;
use crate::encode::SCOPE_NAME;
use crate::encode::SCOPE_VERSION;
use crate::encode::build_partial_ack;
use crate::encode::sanitize_diagnostic_snippet;

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ExportLogsServiceRequest {
    #[prost(message, repeated, tag = "1")]
    pub resource_logs: Vec<ResourceLogs>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ResourceLogs {
    #[prost(message, optional, tag = "1")]
    pub resource: Option<Resource>,
    #[prost(message, repeated, tag = "2")]
    pub scope_logs: Vec<ScopeLogs>,
}

/// Wire-compatible `opentelemetry.proto.logs.v1.ScopeLogs` storing pre-encoded `LogRecord` bytes
/// in repeated field `2` so queued records are assembled into batches without re-serialization.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct ScopeLogs {
    #[prost(message, optional, tag = "1")]
    pub scope: Option<InstrumentationScope>,
    #[prost(bytes = "vec", repeated, tag = "2")]
    pub log_records: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct InstrumentationScope {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub version: String,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Resource {
    #[prost(message, repeated, tag = "1")]
    pub attributes: Vec<KeyValue>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct LogRecord {
    #[prost(fixed64, tag = "1")]
    pub time_unix_nano: u64,
    #[prost(int32, tag = "2")]
    pub severity_number: i32,
    #[prost(string, tag = "3")]
    pub severity_text: String,
    #[prost(message, optional, tag = "5")]
    pub body: Option<AnyValue>,
    #[prost(message, repeated, tag = "6")]
    pub attributes: Vec<KeyValue>,
    #[prost(fixed32, tag = "8")]
    pub flags: u32,
    #[prost(bytes = "vec", tag = "9")]
    pub trace_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "10")]
    pub span_id: Vec<u8>,
    #[prost(string, tag = "12")]
    pub event_name: String,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct KeyValue {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(message, optional, tag = "2")]
    pub value: Option<AnyValue>,
}

impl KeyValue {
    pub(crate) fn new(key: impl Into<String>, value: AnyValue) -> Self {
        Self {
            key: key.into(),
            value: Some(value),
        }
    }

    pub(crate) fn string(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self::new(key, AnyValue::string(value))
    }
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct AnyValue {
    #[prost(oneof = "any_value::Value", tags = "1, 2, 3, 4, 5, 6")]
    pub value: Option<any_value::Value>,
}

impl AnyValue {
    pub(crate) fn string(value: impl Into<String>) -> Self {
        Self {
            value: Some(any_value::Value::String(value.into())),
        }
    }
}

pub(crate) mod any_value {
    use prost::Oneof;

    use super::ArrayValue;
    use super::KeyValueList;

    #[derive(Clone, PartialEq, Oneof)]
    pub(crate) enum Value {
        #[prost(string, tag = "1")]
        String(String),
        #[prost(bool, tag = "2")]
        Bool(bool),
        #[prost(int64, tag = "3")]
        Int(i64),
        #[prost(double, tag = "4")]
        Double(f64),
        #[prost(message, tag = "5")]
        Array(ArrayValue),
        #[prost(message, tag = "6")]
        Kvlist(KeyValueList),
    }
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ArrayValue {
    #[prost(message, repeated, tag = "1")]
    pub values: Vec<AnyValue>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct KeyValueList {
    #[prost(message, repeated, tag = "1")]
    pub values: Vec<KeyValue>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ExportLogsServiceResponse {
    #[prost(message, optional, tag = "1")]
    pub partial_success: Option<ExportLogsPartialSuccess>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ExportLogsPartialSuccess {
    #[prost(int64, tag = "1")]
    pub rejected_log_records: i64,
    #[prost(string, tag = "2")]
    pub error_message: String,
}

pub(crate) fn instrumentation_scope() -> InstrumentationScope {
    InstrumentationScope {
        name: SCOPE_NAME.to_owned(),
        version: SCOPE_VERSION.to_owned(),
    }
}

/// Exact serialized byte length of a length-delimited Protobuf field with field number `tag`.
pub(crate) fn ld_field_len(tag: u32, payload_len: usize) -> usize {
    key_len(tag)
        .saturating_add(encoded_len_varint(payload_len as u64))
        .saturating_add(payload_len)
}

/// Exact serialized byte length of a string `KeyValue` message field (zero allocation).
pub(crate) fn string_kv_len(tag: u32, key: &str, value: &str) -> usize {
    let key_part = if key.is_empty() {
        0
    } else {
        ld_field_len(1, key.len())
    };
    let av_len = ld_field_len(1, value.len());
    ld_field_len(tag, key_part.saturating_add(ld_field_len(2, av_len)))
}

fn scope_field_len() -> usize {
    let name_len = if SCOPE_NAME.is_empty() {
        0
    } else {
        ld_field_len(1, SCOPE_NAME.len())
    };
    let ver_len = if SCOPE_VERSION.is_empty() {
        0
    } else {
        ld_field_len(2, SCOPE_VERSION.len())
    };
    ld_field_len(1, name_len.saturating_add(ver_len))
}

fn resource_logs_field_len(res_msg_len: usize, records_inner_len: usize) -> usize {
    let scope_logs_len = scope_field_len().saturating_add(records_inner_len);
    let res_field = if res_msg_len == 0 {
        0
    } else {
        ld_field_len(1, res_msg_len)
    };
    ld_field_len(1, res_field.saturating_add(ld_field_len(2, scope_logs_len)))
}

/// Exact serialized byte length of a standalone single-record `ExportLogsServiceRequest`.
pub(crate) fn standalone_logs_batch_len(res_msg_len: usize, rec_len: usize) -> usize {
    resource_logs_field_len(res_msg_len, ld_field_len(2, rec_len))
}

/// Exact byte delta of appending a `rec_len`-byte `LogRecord` to an `ExportLogsServiceRequest`.
pub(crate) fn logs_batch_add_delta(
    existing_records_inner_len: Option<usize>,
    res_msg_len: usize,
    rec_len: usize,
) -> usize {
    let added = ld_field_len(2, rec_len);
    match existing_records_inner_len {
        Some(inner) => {
            resource_logs_field_len(res_msg_len, inner + added)
                - resource_logs_field_len(res_msg_len, inner)
        }
        None => resource_logs_field_len(res_msg_len, added),
    }
}

/// Decodes a Protobuf `ExportLogsServiceResponse`.
pub(crate) fn parse_otlp_protobuf_response(
    body: &[u8],
    expected_records: usize,
    redact_response_body: bool,
) -> Result<BatchAck, String> {
    if body.is_empty() {
        return Ok(BatchAck {
            accepted: expected_records as u64,
            rejected: 0,
            partial_error: None,
        });
    }
    let resp = ExportLogsServiceResponse::decode(body)
        .map_err(|err| format!("invalid OTLP protobuf response: {err}"))?;
    let Some(ps) = resp.partial_success else {
        return Ok(BatchAck {
            accepted: expected_records as u64,
            rejected: 0,
            partial_error: None,
        });
    };
    let rejected_raw = u64::try_from(ps.rejected_log_records).map_err(|_| {
        "invalid OTLP protobuf response: rejected count must be non-negative".to_owned()
    })?;
    let error_msg = (!ps.error_message.is_empty()).then(|| {
        if redact_response_body {
            "collector reported partial rejection".to_owned()
        } else {
            sanitize_diagnostic_snippet(&ps.error_message, 256)
        }
    });
    Ok(build_partial_ack(expected_records, rejected_raw, error_msg))
}

#[cfg(test)]
mod tests {
    use observe::Baggage;
    use observe::Event;
    use observe::JsonMap;
    use observe::JsonValue;
    use observe::Level;
    use observe::Resource as ObserveResource;
    use observe::Timestamp;
    use observe::Value;

    use super::*;
    use crate::encode;

    #[derive(Clone, PartialEq, Message)]
    struct DecodedRequest {
        #[prost(message, repeated, tag = "1")]
        resource_logs: Vec<DecodedResourceLogs>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct DecodedResourceLogs {
        #[prost(message, optional, tag = "1")]
        resource: Option<Resource>,
        #[prost(message, repeated, tag = "2")]
        scope_logs: Vec<DecodedScopeLogs>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct DecodedScopeLogs {
        #[prost(message, optional, tag = "1")]
        scope: Option<InstrumentationScope>,
        #[prost(message, repeated, tag = "2")]
        log_records: Vec<LogRecord>,
    }

    #[test]
    fn test_otlp_wire_layout_sizing_recursion_and_multi_resource() {
        let res = ObserveResource::new().with("service", "checkout");
        let defaults = vec![("deployment.environment".to_owned(), "prod".to_owned())];
        let callsite = [
            ("file", Value::Str("checkout.rs")),
            ("line", Value::Uint(42)),
        ];
        let err_obj = [("type", Value::Str("TimeoutError"))];
        let tags = [Value::Str("vip"), Value::Null];
        let body = [
            ("message", Value::Str("order failed")),
            ("callsite", Value::Object(&callsite)),
            ("u64_hi", Value::Uint((i64::MAX as u64) + 1)),
            ("huge_u64", Value::Uint(u64::MAX)),
            ("neg_int", Value::Int(-42)),
            ("ratio", Value::Float(0.5)),
            ("nan_val", Value::Float(f64::NAN)),
            ("empty_str", Value::Str("")),
            ("zero_int", Value::Int(0)),
            ("flag_false", Value::Bool(false)),
            ("tags", Value::Array(&tags)),
            ("error", Value::Object(&err_obj)),
        ];
        let bag = Baggage::new()
            .with("tenant_id", "acme")
            .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736")
            .with("trace_flags", "01")
            .with("span_id", "00f067aa0bc902b7");

        let ev = Event {
            ts: Timestamp::new(1_797_750_800, 123_456_789).unwrap(),
            level: Level::Error,
            name: "checkout.failed",
            resource: &res,
            baggage: &bag,
            body: &body,
        };

        let proto_res = encode::encode_resource(&res, &defaults);
        assert_eq!(
            encode::resource_len(&res, &defaults),
            proto_res.as_ref().map_or(0, Message::encoded_len)
        );
        let enc = encode::encode_event(&ev, &defaults, 64 * 1024, 64 * 1024).unwrap();
        let exact = standalone_logs_batch_len(enc.res_len, enc.record.len());
        let payload = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: proto_res,
                scope_logs: vec![ScopeLogs {
                    scope: Some(instrumentation_scope()),
                    log_records: vec![enc.record],
                }],
            }],
        }
        .encode_to_vec();
        assert_eq!(payload.len(), exact);

        let decoded = DecodedRequest::decode(payload.as_slice()).unwrap();
        let rl = &decoded.resource_logs[0];
        assert_eq!(
            rl.resource.as_ref().unwrap().attributes,
            vec![
                KeyValue::string("service.name", "checkout"),
                KeyValue::string("deployment.environment", "prod"),
            ]
        );
        let sl = &rl.scope_logs[0];
        assert_eq!(sl.scope.as_ref().unwrap().name, SCOPE_NAME);
        let lr = &sl.log_records[0];
        assert_eq!(lr.time_unix_nano, 1_797_750_800_123_456_789);
        assert_eq!(
            (lr.severity_number, lr.severity_text.as_str()),
            (17, "ERROR")
        );
        assert_eq!(lr.body, Some(AnyValue::string("order failed")));
        assert_eq!((lr.flags, lr.trace_id.len(), lr.span_id.len()), (1, 16, 8));
        assert_eq!(lr.event_name, "checkout.failed");

        let attr = |k: &str| {
            lr.attributes
                .iter()
                .find(|kv| kv.key == k)
                .and_then(|kv| kv.value.as_ref())
                .unwrap()
        };
        assert_eq!(attr("tenant_id"), &AnyValue::string("acme"));
        assert_eq!(attr("empty_str"), &AnyValue::string(""));
        assert_eq!(attr("zero_int").value, Some(any_value::Value::Int(0)));
        assert_eq!(
            attr("flag_false").value,
            Some(any_value::Value::Bool(false))
        );
        assert_eq!(
            attr("u64_hi"),
            &AnyValue::string(((i64::MAX as u64) + 1).to_string())
        );
        assert_eq!(attr("huge_u64"), &AnyValue::string(u64::MAX.to_string()));
        assert_eq!(attr("ratio").value, Some(any_value::Value::Double(0.5)));
        assert_eq!(attr("nan_val"), &AnyValue::default());
        assert_eq!(attr("code.file.path"), &AnyValue::string("checkout.rs"));
        assert_eq!(
            attr("code.line.number").value,
            Some(any_value::Value::Int(42))
        );
        assert!(matches!(
            attr("tags").value,
            Some(any_value::Value::Array(_))
        ));
        assert!(matches!(
            attr("error").value,
            Some(any_value::Value::Kvlist(_))
        ));
        assert!(
            !lr.attributes
                .iter()
                .any(|kv| matches!(kv.key.as_str(), "trace_id" | "span_id" | "trace_flags"))
        );

        // Deep nesting caps at 24 container levels (under prost's 100 recursion limit) while exact
        // depth 24 preserves its leaf value.
        let mut deep_obj = JsonValue::String("leaf".to_owned());
        for _ in 0..64 {
            let mut m = JsonMap::new();
            m.insert("n".to_owned(), deep_obj);
            deep_obj = JsonValue::Object(m);
        }
        let mut leaf_24 = JsonValue::String("LEAF_24".to_owned());
        for _ in 0..24 {
            leaf_24 = JsonValue::Array(vec![leaf_24]);
        }
        let empty_bag = Baggage::new();
        let deep_body = [
            ("deep_obj", Value::serde(&deep_obj)),
            ("exact24", Value::serde(&leaf_24)),
        ];
        let deep_enc = encode::encode_event(
            &Event {
                ts: Timestamp::UNIX_EPOCH,
                level: Level::Info,
                name: "deep.nested",
                resource: &res,
                baggage: &empty_bag,
                body: &deep_body,
            },
            &[],
            64 * 1024,
            64 * 1024,
        )
        .unwrap();
        let deep_payload = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: encode::encode_resource(&res, &[]),
                scope_logs: vec![ScopeLogs {
                    scope: Some(instrumentation_scope()),
                    log_records: vec![deep_enc.record],
                }],
            }],
        }
        .encode_to_vec();
        assert!(deep_payload.windows(7).any(|w| w == b"LEAF_24"));
        DecodedRequest::decode(deep_payload.as_slice()).unwrap();

        // Multi-resource `logs_batch_add_delta` matches `encode_to_vec().len()` exactly.
        let res_b = ObserveResource::new().with("service", "billing");
        let e1 = encode::encode_event(&ev, &[], 64 * 1024, 64 * 1024).unwrap();
        let ev2 = Event {
            resource: &res_b,
            ..ev
        };
        let e2 = encode::encode_event(&ev2, &[], 64 * 1024, 64 * 1024).unwrap();
        let e3 = encode::encode_event(&ev, &[], 64 * 1024, 64 * 1024).unwrap();
        let mut expected_len = logs_batch_add_delta(None, e1.res_len, e1.record.len());
        expected_len += logs_batch_add_delta(None, e2.res_len, e2.record.len());
        expected_len += logs_batch_add_delta(
            Some(ld_field_len(2, e1.record.len())),
            e3.res_len,
            e3.record.len(),
        );
        let multi = ExportLogsServiceRequest {
            resource_logs: vec![
                ResourceLogs {
                    resource: encode::encode_resource(&res, &[]),
                    scope_logs: vec![ScopeLogs {
                        scope: Some(instrumentation_scope()),
                        log_records: vec![e1.record, e3.record],
                    }],
                },
                ResourceLogs {
                    resource: encode::encode_resource(&res_b, &[]),
                    scope_logs: vec![ScopeLogs {
                        scope: Some(instrumentation_scope()),
                        log_records: vec![e2.record],
                    }],
                },
            ],
        }
        .encode_to_vec();
        assert_eq!(multi.len(), expected_len);
    }

    #[test]
    fn test_protobuf_response_decoder() {
        assert_eq!(
            parse_otlp_protobuf_response(b"", 4, false).unwrap(),
            BatchAck {
                accepted: 4,
                rejected: 0,
                partial_error: None,
            }
        );
        let resp = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 2,
                error_message: "bad".to_owned(),
            }),
        }
        .encode_to_vec();
        let ack = parse_otlp_protobuf_response(&resp, 5, false).unwrap();
        assert_eq!((ack.accepted, ack.rejected), (3, 2));
        assert!(ack.partial_error.unwrap().contains("bad"));
        assert!(
            !parse_otlp_protobuf_response(&resp, 5, true)
                .unwrap()
                .partial_error
                .unwrap()
                .contains("bad")
        );
        assert_eq!(
            parse_otlp_protobuf_response(&resp, 1, false)
                .unwrap()
                .rejected,
            1
        );

        let neg = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: -1,
                error_message: String::new(),
            }),
        }
        .encode_to_vec();
        assert!(parse_otlp_protobuf_response(&neg, 5, false).is_err());
        for bad in [
            &[0x0a, 0x10, 0x01][..],
            &[0x08, 0x00],
            &[0x0a, 0x02, 0x0a, 0x00],
        ] {
            assert!(parse_otlp_protobuf_response(bad, 5, false).is_err());
        }
    }
}
