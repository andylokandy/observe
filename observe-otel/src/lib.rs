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

//! OpenTelemetry OTLP/HTTP (`http/protobuf`) logs exporter sink ([`OtlpSink`]) for `observe`,
//! targeting modern OpenTelemetry Collectors and Vector.
//!
//! Exports batches of [`observe::Event`] records to `POST /v1/logs` (`ExportLogsServiceRequest` /
//! `ExportLogsServiceResponse`) as native OTLP/HTTP binary Protobuf payloads
//! (`Content-Type: application/x-protobuf`, optional `Content-Encoding: gzip`) encoded with
//! `prost` derive structs (no `protoc` or build-time codegen):
//! - Captures borrowed events on the emitting thread into a pooled single-buffer compact binary
//!   frame (fast-rejecting saturated queues and oversized payloads without invoking error callbacks
//!   or stderr locks on the calling thread), deferring OTLP projection, Protobuf encoding, and
//!   `spawn_blocking` `gzip` compression to a lightweight Tokio background task.
//! - Groups events by canonical [`observe::Resource`], mapping `observe`'s resource keys
//!   (`service`, `version`, `instance_id`, `env`, `region`) to OpenTelemetry semantic conventions
//!   (`service.name`, `service.version`, `service.instance.id`, `deployment.environment.name`,
//!   `cloud.region`) and merging `OTEL_SERVICE_NAME` / `OTEL_RESOURCE_ATTRIBUTES` defaults when
//!   unset on the event.
//! - Maps `ts` -> `time_unix_nano`, `level` -> `severity_number`/`severity_text`, `name` ->
//!   `event_name`, W3C `baggage["trace_id"]` / `baggage["span_id"]` / `baggage["trace_flags"]` ->
//!   `trace_id` / `span_id` / `flags`, macro-generated `body["message"]` -> `body.string_value`,
//!   macro-generated `body["callsite"]` -> `code.file.path`/`code.line.number`, and all remaining
//!   `baggage` + `body` fields as deduplicated `log_records[].attributes` (preserving nested
//!   objects and arrays up to 24 container levels so OTLP Protobuf recursion stays within standard
//!   Collector limits, degrading deeper containers to empty `AnyValue` messages).
//! - Handles OTLP `partial_success` acknowledgments (`rejected_log_records`), lock-free delivery
//!   and queue counters ([`OtlpStats`]), standard `OTEL_EXPORTER_OTLP_LOGS_*` /
//!   `OTEL_EXPORTER_OTLP_*` environment configuration, retryable HTTP statuses (`408`, `429`,
//!   `502`, `503`, `504`, honoring `Retry-After`), strict HTTP `200` `Content-Type:
//!   application/x-protobuf` verification, bounded 4-lane severity-priority queueing (`Error > Warn
//!   > Info > Debug`) with pre-encode saturation fast-reject, async [`OtlpSink::flush`] /
//!   [`OtlpSink::flush_timeout`] / [`OtlpSink::shutdown`] (plus non-blocking `Drop`), and
//!   [`observe::Emitter::noop`] self-suppression across the exporter task and error callbacks.

mod config;
mod encode;
mod frame;
mod proto;
mod queue;
mod sink;
mod transport;

pub use self::config::Compression;
pub use self::config::OtlpError;
pub use self::config::OtlpSinkConfig;
pub use self::config::OtlpStats;
pub use self::sink::OtlpSink;
