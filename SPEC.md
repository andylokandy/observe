# Observe Specification v0.1

**Status:** Draft Specification (`v0.1`) — Cross-language wire envelope, W3C propagation subset, periodic snapshot conventions, OTLP Logs mapping, and SDK conformance contract for `andylokandy/observe`.

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHALL NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, **MAY**, and **OPTIONAL** in this document are to be interpreted as described in RFC 2119 and RFC 8179.

---

## 1. Model, Positioning, and Scope

### 1.1 Event-Centric Structured Observability

Observe defines a **minimal structured observability model built around immutable 6-field discrete events**. All application telemetry flows through one canonical event envelope `(ts, level, name, resource, baggage, body)` carrying causal correlation identifiers, paired with ordinary periodic component snapshot events for high-frequency hot paths. The wire format is backend-agnostic and works uniformly with local terminals, newline-delimited JSON streams, OTLP log collectors, and structured analytical stores.

### 1.2 Ecosystem Adapters & Lossy Interoperability

Observe keeps its core data model small while providing explicit, best-effort adapters for existing observability ecosystems:

- **OTLP Logs export (`POST /v1/logs`):** Exporters (such as `observe-otel`) translate events to OTLP/HTTP binary Protobuf Logs, intentionally leaving OTLP Traces, OTLP Metrics, and log-to-metric derivation (`signaltometrics`, `log_to_metric`, or downstream materialized views) out of process.
- **`tracing` event bridging:** Adapters (such as `observe-tracing`) forward third-party `tracing` events and enclosing span fields as discrete Observe events, intentionally dropping stateful span trees and span lifecycle timings.
- **`log` record bridging:** Adapters (such as `observe-log`) forward third-party `log` records and structured `log::kv` fields as discrete Observe events.
- **Streamlined W3C `baggage` & decoupled `traceparent`:** Context propagation implements a streamlined W3C `baggage` subset for controlled trust boundaries (64-entry cap, 8192-byte budget, `;properties` stripped) paired with decoupled stateless `traceparent` parsing and formatting.

### 1.3 Explicit Non-Goals

Observe deliberately keeps stateful telemetry machinery out of application hot paths:

- **No stateful cross-`.await` spans:** Asynchronous tasks, goroutines, promises, and threads do not open or maintain mutable span lifecycles across suspension points. Code emits discrete milestone events (such as `checkout.started` and `checkout.finished`) with measured durations in plain `*_s` body fields so already-delivered milestones survive cancellation, timeouts, and process crashes independently.
- **No mutable per-request wide-event accumulators:** SDKs MUST NOT require applications to thread a mutable per-request attribute bag that flushes only at request completion. Backends correlate timelines at query time using `baggage` keys (`request_id`, `trace_id`, `tenant_id`).
- **No in-process metric registries, histogram frameworks, or built-in probabilistic sampling:** SDKs do not embed global metric registries, dedicated metric pipelines, or built-in probabilistic log dropping (`sample_weight`). Meaningful operations emit discrete events with `body.duration_s`; high-frequency hot paths emit periodic component snapshot events (optionally carrying a component-owned bucket or sketch array in `body`). Note that user sinks may still filter events, bounded exporter queues may drop events under saturation, and network retries may produce duplicate deliveries.

### 1.4 Trust Boundaries at Gateways and RPC Edges

Trust and propagation policy belong at network edges (API gateways, ingress middleware, and outbound RPC clients), NOT inside core observability libraries:

- **Untrusted ingress:** Edge servers facing external clients MUST strip or discard untrusted incoming `baggage` (and `traceparent` when external trace continuity is not trusted) and establish a fresh causal context before invoking internal handlers.
- **Trusted internal hops:** Outbound RPC clients explicitly decide whether a downstream peer lies inside the trust boundary before attaching encoded `baggage` (and optional `traceparent`) headers.
- **No hidden library policy engines:** Core `Baggage` implementations MUST NOT invent implicit key-prefix scoping (such as hiding `_`-prefixed keys from the wire) or embed allowlist/denylist/secret-scanning engines. Keep secrets out of `Baggage`, and place process-local identity in `resource`.

---

## 2. Core Concepts

Every conforming SDK exposes four universal concepts with unified wire semantics and language-idiomatic APIs:

| Concept       | Role                                                                                                                                                       |
| :------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`Event`**   | Immutable 6-field structured telemetry envelope `(ts, level, name, resource, baggage, body)` (borrowed stack capture in systems languages where possible). |
| **`Baggage`** | Pure immutable `Map<Str, Str>` implementing the streamlined W3C `baggage` subset for causal correlation, paired orthogonally with `TraceParent`.           |
| **`Emitter`** | Lightweight handle pairing authoritative `resource` identity with a destination `Sink` (global default, DI, or `noop`).                                    |
| **`Sink`**    | Minimal destination (`emit(event)`) for zero-clone fan-out and user-composed wrappers (filtering, redaction, routing, exporters).                          |

### 2.1 `Event`

An `Event` is an immutable record consisting of exactly six canonical fields: `ts`, `level`, `name`, `resource`, `baggage`, and `body`. In systems languages such as Rust, `Event` SHOULD support zero-allocation borrowed stack capture (`Event<'a>` with `Copy` `Value<'a>`) on normal emit paths, allocating owned copies only when a sink explicitly retains events beyond the `emit` call (such as an in-memory test collector or an asynchronous capture buffer).

### 2.2 `Baggage`

`Baggage` is a pure, immutable string-to-string key-value map (`Map<Str, Str>`) representing portable causal correlation state (for example `tenant_id`, `request_id`, `trace_id`). Deriving a child context (`with(key, value)` or `without(key)`) returns a new immutable `Baggage` without mutating the parent, making sharing across concurrent tasks race-free. `Baggage` implements the streamlined W3C `baggage` wire subset (Section 4) without coupling to `traceparent`; stateless `traceparent` boundary parsing/formatting lives orthogonally on `TraceParent` (Section 4.4).

### 2.3 `Emitter`

An `Emitter` is a lightweight, shareable handle pairing `(resource, sink)`:

- **Authoritative `resource`:** Every `Event` created by an `Emitter` carries the `Emitter`'s own `resource` map. Incoming `Baggage` MUST NEVER overwrite or merge into `resource`.
- **Global default, explicit DI, and `noop`:** SDKs SHOULD support a replaceable process-wide default `Emitter`, MUST support passing `Emitter` explicitly for isolated runtimes and parallel tests, and MUST provide a `noop` `Emitter` scope so exporter tasks and diagnostic callbacks never feed back into telemetry (Section 6.1).
- **Filtering outside the core:** Core `Emitter` types do not impose a built-in level or target filter policy; filtering lives in user-composed or companion `Sink` implementations according to each language's idioms.

### 2.4 `Sink` and Exporters

A `Sink` receives events via `emit(event)` (borrowed by reference in systems languages such as `fn emit(&self, event: &Event<'_>)` in Rust) without blocking the caller on network I/O. Network exporters MUST capture borrowed fields cheaply and enqueue or fast-reject synchronously on a bounded asynchronous buffer rather than performing network I/O, compression, or error callbacks on the emitting thread or task.

- **Zero-clone composition:** Fan-out combinators such as `(A, B)` forward the same borrowed `&Event<'_>` to multiple destinations without cloning. Severity gating, causal baggage checks (`event.baggage.get("debug") == Some("1")`), redaction, routing, and audit taps are plain wrappers implementing `emit`.
- **Exporter-owned lifecycle:** Buffered network exporters (such as Tokio-native `observe-otel::OtlpSink`) live in standalone crates implementing `Sink` and expose runtime-idiomatic `flush` / `shutdown` methods directly on the exporter handle (for example `otlp.flush().await` and `otlp.shutdown().await`).

---

## 3. Canonical 6-Field Wire Envelope and Transport

Every serialized `Event` MUST be an RFC 8259 JSON object containing the following six top-level fields:

```json
{
  "ts": "2026-12-20T07:13:20.123456789Z",
  "level": "info",
  "name": "checkout.finished",
  "resource": { "service": "checkout", "version": "1.2.0", "instance_id": "api-0" },
  "baggage": { "tenant_id": "acme", "request_id": "req-42", "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736" },
  "body": { "status": 200, "duration_s": 0.018, "message": "order confirmed" }
}
```

| Field      | Wire Type            | Required | Semantics                                                                                      |
| :--------- | :------------------- | :------- | :--------------------------------------------------------------------------------------------- |
| `ts`       | JSON string          | YES      | UTC RFC 3339 timestamp with `Z` suffix and up to nanosecond fractional precision.              |
| `level`    | JSON string          | YES      | Canonical severity enum: `"error"`, `"warn"`, `"info"`, or `"debug"`.                          |
| `name`     | JSON string          | YES      | Dot-separated logical `<domain>.<action>` low-cardinality event identifier.                    |
| `resource` | JSON object (`S->S`) | YES      | Authoritative process/deployment identity (`{}` when empty); never crosses W3C `baggage` wire. |
| `baggage`  | JSON object (`S->S`) | YES      | Portable causal correlation map (`{}` when empty); no implicit key-prefix scoping.             |
| `body`     | JSON object (`S->V`) | YES      | Structured RFC 8259 JSON object of domain facts (`{}` when empty).                             |

Producers MUST serialize `resource`, `baggage`, and `body` as JSON objects (`{}` when empty) rather than `null` or omitted fields so downstream consumers observe a uniform envelope shape. Consumers deserializing events MAY default missing `resource`, `baggage`, or `body` fields to `{}`.

### 3.1 `ts` (Timestamp)

- **Canonical wire format:** UTC RFC 3339 string over 4-digit years `0000..=9999` with uppercase `T` separator, uppercase `Z` UTC designator, and up to nanosecond fractional precision matching `YYYY-MM-DDTHH:MM:SS(.nnnnnnnnn)?Z`.
- **Canonical fractional formatting:** Producers MUST omit the decimal point and fractional digits when sub-second nanoseconds equal `0` (for example `1970-01-01T00:00:00Z`). When nanoseconds are non-zero, producers MUST format the 9-digit fractional nanosecond value and trim trailing ASCII `'0'` characters (for example `2026-12-20T07:13:20.123Z` and `2026-12-20T07:13:20.123456789Z`).
- **No numeric epochs in JSON:** Producers MUST NOT serialize `ts` as a JSON number because nanosecond epochs exceed IEEE-754 safe integer precision (`2^53 - 1`) and introduce unit ambiguity.
- **Lenient deserialization:** Consumers MUST accept any valid RFC 3339 timestamp over 4-digit years `0000..=9999` with `T`/`t` (or space `' '`) date-time separator, `Z`/`z` or explicit numeric UTC offset (`+HH:MM` / `-HH:MM`, including `-00:00`, normalized to UTC within `0000-01-01T00:00:00Z..=9999-12-31T23:59:59.999999999Z`), and 0 to 9 fractional digits; RFC 3339 leap seconds (`:60`) are accepted only at `23:59:60` UTC (after offset normalization) and clamped onto second `59`.

### 3.2 `level` (Severity)

`level` MUST be one of four lowercase ASCII strings, ordered from most severe to most verbose:

| Canonical Wire Value | Severity Order | Meaning                                                                                           |
| :------------------- | :------------- | :------------------------------------------------------------------------------------------------ |
| `"error"`            | 1 (highest)    | Actionable operation failure or unrecoverable fault requiring operator attention.                 |
| `"warn"`             | 2              | Degraded condition, retried anomaly, or approaching limit that did not fail the request outright. |
| `"info"`             | 3              | Routine lifecycle milestones, request completions, and periodic component snapshots.              |
| `"debug"`            | 4 (lowest)     | High-volume diagnostic detail typically filtered or gated by user sinks.                          |

A severity filter with ceiling `max_level` accepts an event when `event.level <= max_level` under the order above (`error < warn < info < debug`).

When bridging third-party logging frameworks into Observe, SDKs MUST map foreign severities as follows:

| Foreign Severity / Ecosystem                                                    | Canonical `level` |
| :------------------------------------------------------------------------------ | :---------------- |
| `FATAL`, `CRITICAL`, `EMERG`, `ALERT`, `SEVERE`, `PANIC` (Python, Java, Pino)   | `"error"`         |
| `ERROR`, `ERR` (Rust `log`/`tracing`, Go `slog`, Python, SLF4J, JS `console`)   | `"error"`         |
| `WARNING`, `WARN` (Python `logging`, JUL, Rust, Go `slog`, SLF4J, JS `console`) | `"warn"`          |
| `INFO`, `CONFIG`, `NOTICE`, `LOG` (Rust, Go, Python, JUL, SLF4J, JS `console`)  | `"info"`          |
| `DEBUG`, `TRACE`, `FINE`, `FINER`, `FINEST`, `SILLY` (Rust, Go, Python, JUL)    | `"debug"`         |

Level parsers SHOULD accept case-insensitive `"fatal"`/`"critical"` as `"error"`, `"warning"` as `"warn"`, and `"trace"` as `"debug"`.

### 3.3 `name`

`name` MUST be a non-empty UTF-8 string identifying the logical event class in dot-separated `<domain>.<action>` form (lowercase ASCII `[a-z0-9_]` segments RECOMMENDED, such as `"checkout.finished"`, `"http.request_failed"`, `"cache.snapshot"`). Event names MUST remain low-cardinality identifiers; dynamic values (user IDs, URLs, error messages) belong in `baggage` or `body`.

### 3.4 `resource`

`resource` is a flat `Map<Str, Str>` describing authoritative process and deployment identity configured on the local `Emitter` (recommended keys: `service`, `version`, `instance_id`, `region`, `env`). Implementations MUST ignore empty keys and enforce the 64-entry defensive cap (`MAX_RESOURCE_ENTRIES = 64`, Section 4.1) on distinct keys during builder insertion and JSON deserialization while allowing last-write-wins updates to existing keys. `resource` MUST remain strictly process-local and MUST NOT be serialized onto W3C `baggage` headers or merged into `event.baggage`.

### 3.5 `baggage`

`baggage` is a flat `Map<Str, Str>` capturing the active causal correlation context at emission time (`tenant_id`, `request_id`, `trace_id`). Keys carry NO implicit scope prefixes; every entry present in `Baggage` is treated uniformly by event capture and W3C wire propagation.

### 3.6 `body`

`body` is an RFC 8259 JSON object carrying structured domain facts:

- **Nested object convention (not flat dotted keys):** Related fields MUST be grouped into nested JSON objects rather than flattened into dot-delimited keys—for example `{"error": {"type": "TimeoutError", "message": "upstream timed out", "stack": "..."}}` and `{"callsite": {"file": "checkout.rs", "line": 142}}` instead of `{"error.type": "...", "code.file": "..."}`. Automatic source-location metadata uses `body.callsite` (never `body.code`) so domain error/status `code` fields never suffer JSON type drift.
- **Human-readable text (`body.message`):** Free-form commentary SHOULD be stored in the optional string field `body.message`. Local terminal sinks SHOULD render `body.message` inline next to `name` and omit `message` from the trailing key-value listing.
- **SI unit naming:** Durations and elapsed intervals MUST use the `*_s` suffix as JSON floating-point seconds (`duration_s`, `elapsed_s`, `timeout_s`). Byte sizes MUST use the `*_bytes` suffix as JSON integers (`payload_bytes`, `response_bytes`, `resident_bytes`).
- **Numeric interoperability:** Non-finite IEEE-754 floats (`NaN`, `+Infinity`, `-Infinity`) MUST serialize as JSON `null`. Integers outside the IEEE-754 safe range `[-(2^53 - 1), +(2^53 - 1)]` SHOULD be encoded as base-10 decimal strings when JavaScript/TypeScript or float64-backed consumers are expected (64-bit identifiers such as snowflakes SHOULD always be strings).
- **Defensive capture limits:** Structured value capture SHOULD bound container nesting depth (for example `128` levels) and per-field node count (for example `4,096` nodes) fail-open so accidental serialization of pathological structures cannot exhaust stack or heap memory.

### 3.7 NDJSON Stream & Archival Format

When writing raw 6-field `Event` records to stdout, files, object storage, or custom collectors without OpenTelemetry translation, producers emit newline-delimited JSON (`NDJSON`, `Content-Type: application/x-ndjson`): every `\n`-delimited line MUST be a complete standalone 6-field `Event` JSON object with no unescaped newlines and no outer batch wrapper.

### 3.8 OTLP/HTTP Protobuf Logs Mapping (Best-Effort Interop)

For OpenTelemetry Collectors and Vector, standalone exporters (such as `observe-otel::OtlpSink`) provide explicit, best-effort, intentionally lossy interoperability over OTLP/HTTP binary Protobuf Logs (`POST /v1/logs`, `ExportLogsServiceRequest` / `ExportLogsServiceResponse`, `Content-Type: application/x-protobuf`, optional `Content-Encoding: gzip`), leaving OTLP Traces, OTLP Metrics, and log-to-metric derivation (`signaltometrics` / `log_to_metric` / downstream materialized views) out of process:

| Observe `Event` Field                                                    | OTLP/HTTP Protobuf `ExportLogsServiceRequest` Mapping                                                                                                                                                                                                                                                                                                  |
| :----------------------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `resource` (+ `OTEL_SERVICE_NAME` / `OTEL_RESOURCE_ATTRIBUTES` defaults) | Group batch events by canonical effective `resource` attributes into `resource_logs[].resource.attributes`, mapping canonical keys (`service` -> `service.name`, `version` -> `service.version`, `instance_id` -> `service.instance.id`, `env` -> `deployment.environment.name`, `region` -> `cloud.region`) unless already set, then merging defaults. |
| `ts`                                                                     | `log_records[].time_unix_nano` (`fixed64`, clamped to `0..=u64::MAX`).                                                                                                                                                                                                                                                                                 |
| `level`                                                                  | `severity_number` (`error` -> `17`, `warn` -> `13`, `info` -> `9`, `debug` -> `5`) and `severity_text` (`"ERROR"`, `"WARN"`, `"INFO"`, `"DEBUG"`).                                                                                                                                                                                                     |
| `name`                                                                   | `log_records[].event_name` (OpenTelemetry Log Data Model `EventName`).                                                                                                                                                                                                                                                                                 |
| `baggage["trace_id"]` / `baggage["span_id"]` / `baggage["trace_flags"]`  | While W3C `traceparent` wire validation (Section 4.4) strictly requires lowercase ASCII hex, OTLP Logs promotion decodes valid non-zero 32-hex `trace_id` into `trace_id` (16 raw bytes), plus accompanying valid non-zero 16-hex `span_id` (8 raw bytes) and valid 2-hex `trace_flags` (`flags` `fixed32`), omitting promoted keys from `attributes`. |
| `body["message"]` (string)                                               | `log_records[].body` as `string_value`; omitted when no string `message` is present.                                                                                                                                                                                                                                                                   |
| `body["callsite"]` (`{ file, line }`)                                    | Flattened into `code.file.path` and `code.line.number` attributes unless already set on `body`.                                                                                                                                                                                                                                                        |
| Remaining `baggage` + `body`                                             | Flat deduplicated `log_records[].attributes` (`body` takes precedence over `baggage` on key collision, preserving nested objects, arrays, numbers, booleans, nulls, and strings up to 24 container levels without heuristic key rewriting; deeper containers degrade to empty `AnyValue`).                                                             |

- **Configuration, priority queueing, and accounting:** `OTEL_EXPORTER_OTLP_LOGS_{ENDPOINT,HEADERS,COMPRESSION,PROTOCOL,TIMEOUT}` override generic `OTEL_EXPORTER_OTLP_*` (`PROTOCOL`, when set, MUST equal `http/protobuf`), alongside `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES`. Exporters SHOULD use 4-lane severity-priority queueing (`Error > Warn > Info > Debug`) with pre-capture fast-reject on saturated queues, retry `408`/`429`/`502`/`503`/`504` (honoring `Retry-After`), parse `ExportLogsServiceResponse` (including `partial_success.rejected_log_records`), and expose lock-free delivery counters (`delivered`, `dropped`, `queued_events`, `queued_bytes` in `OtlpStats`).

---

## 4. Streamlined W3C `baggage` and `traceparent` Wire Contract

Cross-service correlation implements a streamlined W3C Baggage (`baggage`) subset tailored to controlled trust boundaries (64-entry cap, 8192-byte budget, `;properties` stripped) paired with decoupled stateless W3C Trace Context (`traceparent`) boundary helpers.

### 4.1 Defensive Limits

All conforming implementations MUST enforce the following hard defensive limits:

| Limit                  | Value  | Rationale                                                                                                      |
| :--------------------- | :----- | :------------------------------------------------------------------------------------------------------------- |
| `MAX_RESOURCE_ENTRIES` | `64`   | Caps distinct authoritative `resource` keys per `Emitter` / `Event` to bound metadata size and fan-out (§3.4). |
| `MAX_BAGGAGE_ENTRIES`  | `64`   | Caps distinct correlation keys per request to bound per-event memory, wire size, and index fan-out.            |
| `MAX_BAGGAGE_BYTES`    | `8192` | Aligns with W3C Baggage maximum total byte budget and bounds HTTP header size and decode CPU work.             |

### 4.2 `baggage` Encoding Rules

Given a `Baggage` map, `encode()` produces an optional HTTP `baggage` header value (`Option<String>`):

1. **Key validation:** Include only entries whose key is a valid RFC 9110 HTTP `token` (`1*tchar`): non-empty ASCII consisting solely of printable graphic bytes `0x21..=0x7E` excluding the 17 HTTP delimiter bytes `()<>@,;:\"/[]?={}`. Invalid keys are skipped. Do NOT filter keys by leading `_` or any other prefix convention.
2. **Deterministic ordering:** Sort valid entries lexicographically by key in ascending UTF-8 / ASCII byte order.
3. **Value percent-encoding:** Emit unescaped UTF-8 bytes directly only when the byte is in `0x21..=0x7E` AND is NOT one of `"` (`0x22`), `%` (`0x25`), `,` (`0x2C`), `;` (`0x3B`), or `\` (`0x5C`). Encode every other byte (including space `0x20`, control characters, DEL `0x7F`, non-ASCII bytes `0x80..=0xFF`, and the five reserved bytes above) as `%XX` using uppercase ASCII hex digits (`0-9`, `A-F`). Empty values (`""`) serialize as `key=`.
4. **No `;property` metadata:** Encoders MUST NOT append `;key=value` W3C baggage properties.
5. **Budget enforcement with skip (`continue`):** Maintain `out` (initially empty) and `emitted = 0`. Iterate through the sorted valid entries: stop once `emitted == 64`; format `segment = ("," if out is non-empty else "") + key + "=" + percent_encode(value)`; if `out.len() + segment.len() > 8192`, skip this entry (`continue`) so subsequent smaller keys can still fit; otherwise append `segment` and increment `emitted`.
6. **Empty result:** If `out` is empty, return absent (`None`) and omit the `baggage` header.

### 4.3 `baggage` Decoding Rules

Given an ordered sequence of zero or more HTTP `baggage` header values `H_0, H_1, ..., H_{k-1}`, `decode(headers)` produces a `Baggage` map:

1. **Multi-header semantics and 8192-byte budget:** Treat multiple `baggage` headers as logically separated by `,` (RFC 9110 Section 5.3) without requiring a concatenated string allocation. Track `consumed_bytes` (initially `0`); add `1` for each header after the first for the virtual comma separator, stopping if `consumed_bytes >= 8192`.
2. **Partial decode of oversized headers (bounded work):** Iterate `,`-delimited members in order. Let `member_cost = member.len() + (1 if not first member in header else 0)`. If `consumed_bytes + member_cost > 8192`, stop decoding immediately without parsing the oversized or truncated member—all valid complete members decoded earlier remain preserved. To prevent DoS on comma-free multi-megabyte headers, decoders SHOULD scan at most `8192 - consumed_bytes + 1` bytes ahead when finding the next `,`, bounding work to `O(8192)`.
3. **Strip `;property` metadata:** For each member within budget, discard `;` and everything after it, then trim leading and trailing HTTP optional whitespace (OWS: `0x20` space and `0x09` horizontal tab).
4. **Fail-open member parsing:** Split on the first `=`; skip if absent. Trim leading and trailing OWS from both `raw_key` and `raw_value`. Skip if `key` is empty or not a valid RFC 9110 `token` (`1*tchar`).
5. **Lenient percent-decoding:** Decode valid `%HH` escapes (uppercase or lowercase ASCII hex) into raw bytes; leave incomplete or non-hex `%` sequences verbatim. Decode resulting bytes as UTF-8, replacing invalid UTF-8 sequences with `U+FFFD`.
6. **Last-entry-wins and 64-entry cap:** If `key` already exists, overwrite its value without consuming a new entry slot. Otherwise insert `(key, value)` only if fewer than `64` distinct entries exist; once `64` distinct keys exist, ignore new keys while continuing to allow updates to existing keys.

### 4.4 Decoupled W3C `traceparent` Boundary Interop

SDKs SHOULD provide stateless `traceparent` boundary helpers decoupled from `Baggage`:

- **Wire format:** `version-trace_id-parent_id-trace_flags` (`00-<32 lowercase hex trace_id>-<16 lowercase hex parent_id>-<2 lowercase hex flags>`, 55 ASCII bytes for version `00`) after trimming leading/trailing HTTP OWS.
- **Validation rules:** All hex fields MUST use lowercase ASCII hex (`0-9`, `a-f`); uppercase hex MUST be rejected. `version` MUST NOT be `ff`. Version `00` MUST be exactly 55 characters; future versions `01`..`fe` SHOULD accept length 55 or a `-` at index 55 followed by extension bytes. Delimiters MUST be `-` at byte indices `2`, `35`, and `52`. Neither `trace_id` nor `parent_id` may be all zeros.
- **Clean ingress and egress:** When an inbound trusted request carries both `baggage` and a valid `traceparent`, strip incoming `trace_id`, `span_id`, and `trace_flags` via `without(...)` and overlay the sanitized map onto `Baggage::new().with("trace_id", tp.trace_id())` via `merge_from` so stale peer span metadata never pairs with the new trace and `trace_id` is admitted even on a 64-key map. On egress, format an explicit `TraceParent` rather than storing synthetic span state inside `Baggage`.

---

## 5. Periodic Component Snapshot Events & Query-Time Aggregation

Observe separates **causal operation facts** from **high-frequency component snapshots** without introducing metric types or a core metric registry.

### 5.1 Causal Events for Discrete Operations

Meaningful discrete operations (HTTP requests, RPC handlers, SQL queries, storage flushes, jobs) are emitted as ordinary `Event` records carrying `body.duration_s`, outcome fields (`status`, `error`), and active `baggage` (`tenant_id`, `request_id`, `trace_id`). Downstream backends compute `COUNT`, error ratios, `AVG(body.duration_s)`, and `QUANTILE(body.duration_s, 0.99)` over delivered events across arbitrary `resource`, `baggage`, and `body` dimensions without pre-declared label sets.

### 5.2 Periodic Component Snapshot Events

Sub-microsecond hot paths (in-memory cache lookups, network byte counters, connection pools, queue depths) update plain component-owned atomics and emit ordinary periodic snapshot `Event`s (for example `"cache.snapshot"` every `1s`–`10s`) inside a clean `Emitter::scope()` (empty `Baggage` so stray request keys never leak onto process snapshots, and unique `resource["instance_id"]` so queries disambiguate replicas):

- **Cumulative monotonic counters (recommended default):** Reading monotonic counters via `load()` (such as `observe_snapshot::Counter::get()`) is **drop-resilient** across queue saturation, transient network failures, or occasional dropped snapshots. Downstream queries derive per-interval deltas and rates using `LAG(...)` / reset-aware monotonic differencing partitioned by `resource["instance_id"]` (paired with monotonic `sequence` and `elapsed_s`).
- **Non-destructive window deltas (`Delta`):** When simpler `SUM` aggregation is preferred, compute per-observer deltas from a cumulative counter (such as `observe_snapshot::Delta::sample(&counter)`) paired with measured `body.elapsed_s` rather than destructive `swap(0)`, with the caveat that a dropped snapshot still loses that window's delta.
- **Point-in-time live gauges (`load()` + `resource["instance_id"]`):** Instantaneous state (`inflight_requests`, `queue_depth`, `resident_bytes`) is read via `load()`. Aggregate in two stages: select the latest value per `resource["instance_id"]` (`LAST_VALUE(...)` ordered by `ts`), then `SUM` or `AVG` across active instances.
- **Sub-microsecond latency percentiles (P99):** When a sub-microsecond inner loop needs latency percentiles without emitting per-operation events, maintain a lightweight fixed-bucket array or sketch in component state and emit that structured array/object directly inside its periodic snapshot `body` (for example `{ bounds_s, counts_total }`) instead of adding a metric registry to the core SDK.
- **Out-of-process metric derivation:** When legacy alerting pipelines require Prometheus or OTLP Metrics series, derive them out of process from exported log/snapshot events via OpenTelemetry Collector `signaltometrics`, Vector `log_to_metric`, or downstream materialized views.

Example periodic component snapshot event (cumulative counters, live gauge, and optional latency bucket array):

```json
{
  "ts": "2026-12-20T07:13:30Z",
  "level": "info",
  "name": "cache.snapshot",
  "resource": { "service": "checkout", "version": "1.2.0", "instance_id": "api-0" },
  "baggage": {},
  "body": {
    "sequence": 12,
    "elapsed_s": 10.001,
    "hits_total": 482100,
    "misses_total": 3190,
    "resident_bytes": 67108864,
    "lookup_ns_buckets": [41200, 6400, 580, 30]
  }
}
```

---

## 6. Mandatory Cross-Language SDK Invariants

### 6.1 Exporter Self-Suppression and Reentrancy

Background exporter tasks, HTTP transport execution (TLS, pooling, retries), serialization error paths, and `on_error` diagnostic callbacks MUST execute inside a `noop` `Emitter` scope so bridged logging from HTTP or runtime dependencies can never recurse into telemetry (if a user-supplied `on_error` callback spawns detached threads or blocking tasks of its own, it is responsible for propagating `noop` onto those spawned contexts). `Sink::emit` MUST be reentrancy-safe and MUST NOT hold global or thread-local locks across user callbacks or sink destructors.

### 6.2 Explicit Exporter `flush()` and `shutdown()` Lifecycle

Buffered network exporters MUST expose explicit `flush()` and `shutdown()` operations (async or deadline-bounded according to the host runtime):

- **`flush()`:** Drains currently queued events up to a bounded deadline without closing the exporter. Required before serverless execution freeze boundaries (AWS Lambda freeze, Cloudflare Workers `ctx.waitUntil(...)`, Cloud Run request completion). Note that `flush()` signals attempted drain completion rather than zero backend rejections or network failures.
- **`shutdown()`:** Drains remaining queued events up to a bounded shutdown deadline and stops background tasks cleanly. Required before graceful process termination (`SIGTERM`/`SIGINT`) and before async runtimes (such as Tokio) exit. Destructor/`Drop` hooks SHOULD emit a non-blocking shutdown signal to prevent background task leaks on hot-swap or tests without blocking async worker threads.

### 6.3 Fail-Open Hot Paths and Operational Visibility

Event emission and baggage decoding MUST NEVER panic or throw unhandled exceptions into application business logic when a backend is unreachable, a queue saturates, or a header is malformed. Network exporters SHOULD capture borrowed fields cheaply on the emitting thread, fast-reject before expensive capture when queues are saturated, move compression and error callbacks off the emitting thread, surface transport failures through rate-limited stderr diagnostics or an `on_error` hook (executed under `noop` scope), and expose lock-free delivery counters (`delivered`, `dropped`, `queued_events`, `queued_bytes`). Core SDK packages SHOULD stay zero-network, isolating OTLP exporters, periodic snapshot schedulers, and legacy logging bridges in standalone packages.

### 6.4 Per-Language Idiomatic Mapping

| Language / Runtime         | `Baggage` Propagation                                      | `Emitter` & `noop`                                  | Event Emission Idiom                                                    | Exporter Lifecycle & Periodic Snapshots                                                         |
| :------------------------- | :--------------------------------------------------------- | :-------------------------------------------------- | :---------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------- |
| **Rust**                   | Thread-local stack + `ScopeGuard` + `FutureExt::in_scope`  | Global default + DI + `Emitter::noop()` guard       | Borrowed KV macros: `observe::info!("a.b", k = v)` (`error.k = v`)      | Tokio `otlp.flush().await` / `shutdown().await`; `observe-snapshot::every` + `Counter`/`Gauge`  |
| **Go**                     | Explicit `context.Context` (`WithBaggage` / `BaggageFrom`) | Explicit DI or `WithEmitter` / `WithNoop`           | Context-first typed attrs: `observe.Info(ctx, "a.b", observe.Int(...))` | Exporter `Flush(ctx)` / `Shutdown(ctx)`; `sync/atomic` + clean `context.Background()`           |
| **TypeScript (Node/Edge)** | `AsyncLocalStorage` (`baggage.run(b, fn)`) + explicit arg  | Module default + `withNoop(fn)`                     | Plain object literal: `observe.info("a.b", { status: 200 })`            | `await exporter.flush()` (`ctx.waitUntil` on Workers) / `shutdown()`; `setInterval(...).unref()` |
| **TypeScript (Browser)**   | Explicit `Baggage` parameter or request-scoped handle      | Explicit `Emitter` or singleton + `noop` fetch wrap | Plain object literal: `emitter.info("ui.click", { step: "pay" })`       | `flush()` + `visibilitychange`/`pagehide` via `sendBeacon` or `fetch(..., { keepalive: true })` |
| **Python**                 | `contextvars.ContextVar` (`with observe.baggage(...):`)    | Module default + `with observe.noop():`             | Keyword arguments: `observe.info("a.b", status=200, duration_s=0.1)`    | Exporter `flush`/`shutdown` (`aflush`/`ashutdown`); counters + isolated `Context()` timer       |
| **Java / Kotlin**          | `ThreadLocal` / `ScopedValue` (Kotlin `CoroutineContext`)  | DI bean + `Observe.setDefault(e)` + `try (noop())`  | Fluent/varargs KV (`kv("k", v)`); Kotlin DSL `info("a.b") { ... }`      | `AutoCloseable` exporter `shutdown(Duration)` + `flush(Duration)`; `AtomicLong`                 |

---

## 7. Conformance Test Vectors

All conforming SDKs MUST pass the following deterministic test vectors. JSON object key order is insignificant for semantic equality unless explicitly stated; string values, numeric values, and array element order MUST match exactly.

### 7.1 Event Envelope JSON Serialization

**Vector E1 — Complete 6-field event:**

- Input: `ts = (unix_s = 1797750800, nanos = 123456789)`, `level = Info`, `name = "checkout.finished"`, `resource = {"service": "checkout", "version": "1.2.0", "instance_id": "api-0"}`, `baggage = {"tenant_id": "acme", "request_id": "req-42", "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}`, `body = {"status": 200, "duration_s": 0.018, "message": "order confirmed"}`.
- Expected JSON line:

```json
{"ts":"2026-12-20T07:13:20.123456789Z","level":"info","name":"checkout.finished","resource":{"service":"checkout","version":"1.2.0","instance_id":"api-0"},"baggage":{"tenant_id":"acme","request_id":"req-42","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736"},"body":{"status":200,"duration_s":0.018,"message":"order confirmed"}}
```

**Vector E2 — Minimal event with empty maps:**

- Input: `ts = (unix_s = 0, nanos = 0)`, `level = Debug`, `name = "health.ping"`, `resource = {}`, `baggage = {}`, `body = {}`.
- Expected JSON line (`resource`, `baggage`, and `body` MUST serialize as `{}`):

```json
{"ts":"1970-01-01T00:00:00Z","level":"debug","name":"health.ping","resource":{},"baggage":{},"body":{}}
```

**Vector E3 — Nested objects and non-finite float coercion:**

- Input: `ts = (unix_s = 1797750800, nanos = 0)`, `level = Error`, `name = "checkout.failed"`, `resource = {"service": "checkout"}`, `baggage = {}`, `body = {"error": {"type": "OverflowError", "message": "ratio undefined"}, "callsite": {"file": "pricing.rs", "line": 88}, "ratio": NaN, "upper": +Infinity, "lower": -Infinity}`.
- Expected JSON line (non-finite floats coerced to `null`):

```json
{"ts":"2026-12-20T07:13:20Z","level":"error","name":"checkout.failed","resource":{"service":"checkout"},"baggage":{},"body":{"error":{"type":"OverflowError","message":"ratio undefined"},"callsite":{"file":"pricing.rs","line":88},"ratio":null,"upper":null,"lower":null}}
```

### 7.2 RFC 3339 UTC Timestamp Formatting

Canonical serializer rule: omit fractional part when `nanos == 0`; otherwise trim trailing fractional zeros.

| Vector | Input (`unix_seconds`, `nanos`) | Expected Canonical `ts` String     |
| :----- | :------------------------------ | :--------------------------------- |
| `T1`   | `(0, 0)`                        | `"1970-01-01T00:00:00Z"`           |
| `T2`   | `(0, 123000000)`                | `"1970-01-01T00:00:00.123Z"`       |
| `T3`   | `(1797750800, 0)`               | `"2026-12-20T07:13:20Z"`           |
| `T4`   | `(1797750800, 100000000)`       | `"2026-12-20T07:13:20.1Z"`         |
| `T5`   | `(1797750800, 123000000)`       | `"2026-12-20T07:13:20.123Z"`       |
| `T6`   | `(1797750800, 1)`               | `"2026-12-20T07:13:20.000000001Z"` |
| `T7`   | `(1797750800, 123456789)`       | `"2026-12-20T07:13:20.123456789Z"` |

### 7.3 W3C `baggage` Encode and Decode Vectors

**Vector B1 — Deterministic key sorting and RFC percent-encoding:**

- Input map: `{"tenant_id": "acme", "request_id": "req-1", "note": "a,b;c %20 中文", "quote": "\"\\=test"}`.
- Expected `encode()` output (sorted byte order: `note`, `quote`, `request_id`, `tenant_id`):

```text
note=a%2Cb%3Bc%20%2520%20%E4%B8%AD%E6%96%87,quote=%22%5C=test,request_id=req-1,tenant_id=acme
```

- Expected `decode([output])` result: identical map `{"note": "a,b;c %20 中文", "quote": "\"\\=test", "request_id": "req-1", "tenant_id": "acme"}`.

**Vector B2 — Symmetric preservation of `_`-prefixed keys (no `_` magic):**

- Input map: `{"_internal": "keep", "tenant_id": "acme"}`.
- Expected `encode()` output (`_` is `0x5F` < `t` `0x74`):

```text
_internal=keep,tenant_id=acme
```

- Expected `decode(["_internal=keep,tenant_id=acme"])` result: `{"_internal": "keep", "tenant_id": "acme"}`.

**Vector B3 — Duplicate key last-entry-wins, `;property` stripping, and fail-open malformed skipping:**

- Input headers: `["tenant_id=old;ttl=60, bad_member, =empty_key, bad key=1, extra=val%3D1 ; prop=ignored", "tenant_id=override;env=prod, empty_val="]`.
- Expected `decode(headers)` result: `{"tenant_id": "override", "extra": "val=1", "empty_val": ""}`.

**Vector B4 — Oversized single entry skipped on encode (`continue`, not `break`):**

- Input map: `{"a_huge": "<8200 repetitions of 'x'>", "b_small": "ok"}`.
- Expected `encode()` output: `"b_small=ok"` (`a_huge` exceeds 8192 bytes and is skipped without aborting `b_small`).

**Vector B5 — Oversized header partial decode retains valid earlier entries:**

- Input headers: `["tenant_id=acme,request_id=req-42,oversized=" + ("a" * 9000)]`.
- Expected `decode(headers)` result: `{"tenant_id": "acme", "request_id": "req-42"}` (`tenant_id` and `request_id` end at byte 32 `<= 8192` and are preserved; `oversized` extends past byte 8192 and terminates decoding without producing a truncated entry).

**Vector B6 — Invalid HTTP token keys skipped on encode:**

- Input map: `{"bad key": "1", "k:v": "2", "": "3", "good_key": "ok"}`.
- Expected `encode()` output: `"good_key=ok"`.

### 7.4 W3C `traceparent` Valid and Invalid Vectors

| Vector | Input Header Value                                                | Valid | Extracted `trace_id` / Reason                          |
| :----- | :---------------------------------------------------------------- | :---- | :----------------------------------------------------- |
| `TP1`  | `"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"`       | YES   | `"4bf92f3577b34da6a3ce929d0e0e4736"` (v00, sampled)    |
| `TP2`  | `"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"`       | YES   | `"4bf92f3577b34da6a3ce929d0e0e4736"` (v00, unsampled)  |
| `TP3`  | `"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"` | YES   | `"4bf92f3577b34da6a3ce929d0e0e4736"` (future v01 ext)  |
| `TP4`  | `"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"`       | NO    | Reject forbidden version `ff`.                         |
| `TP5`  | `"00-00000000000000000000000000000000-00f067aa0ba902b7-01"`       | NO    | Reject all-zero `trace_id`.                            |
| `TP6`  | `"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"`       | NO    | Reject all-zero `parent_id`.                           |
| `TP7`  | `"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"`       | NO    | Reject uppercase hexadecimal characters.               |
| `TP8`  | `"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"` | NO    | Reject trailing suffix on version `00`.                |
| `TP9`  | `"00-4bf92f3577b34da6-00f067aa0ba902b7-01"`                       | NO    | Reject wrong `trace_id` length (16 instead of 32 hex). |

### 7.5 OTLP/HTTP Protobuf Mapping Conformance Vector

**Vector O1 — OTLP `LogRecord` projection (resource, trace context, callsite, and verbatim user attributes):**

- Input event: `ts = 2026-12-20T07:13:20.123456789Z`, `level = error`, `name = "checkout.failed"`, `resource = { "service": "checkout" }`, `baggage = { "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0bc902b7", "trace_flags": "01", "request_id": "req-1" }`, `body = { "message": "upstream timed out", "callsite": { "file": "checkout.rs", "line": 42 }, "error": { "type": "TimeoutError", "code": 504 } }`.
- Expected `LogRecord` fields: `time_unix_nano = 1797750800123456789`, `severity_number = 17`, `severity_text = "ERROR"`, `event_name = "checkout.failed"`, `flags = 1`, `trace_id = 0x4bf92f3577b34da6a3ce929d0e0e4736`, `span_id = 0x00f067aa0bc902b7`, `body.string_value = "upstream timed out"`, resource attribute `service.name = "checkout"`, and attributes `request_id`, `code.file.path`, `code.line.number`, and verbatim `error` (`kvlist_value`) (with `trace_id`, `span_id`, `trace_flags`, `message`, and `callsite` omitted from `attributes`).
