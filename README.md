# observe

Structured observability for Rust, built around **immutable 6-field discrete events**, **W3C `baggage` causal correlation**, **periodic component snapshots**, and a **single-method composable `Sink` trait**.

See [`SPEC.md`](SPEC.md) for the cross-language 6-field wire schema, W3C propagation subset, periodic snapshot conventions, OTLP Logs mapping, and conformance test vectors.

## Design Philosophy

Instead of maintaining stateful cross-`.await` span trees, mutable per-request accumulators, or global in-process metric registries, `observe` centers application telemetry on one simple data model:

> **Emit immutable 6-field discrete events `(ts, level, name, resource, baggage, body)` with zero-allocation stack borrowing, carry causal context across tasks and trusted RPCs via W3C `baggage`, capture high-frequency component state through periodic snapshot events, and route everything through a 1-method `Sink` trait.**

Companion crates keep the core zero-network and zero-async-runtime while integrating with existing tooling:

- **`observe-otel`:** Tokio-native OTLP/HTTP binary Protobuf Logs exporter (`POST /v1/logs`), intentionally leaving OTLP Traces, OTLP Metrics, and log-to-metric derivation out of process.
- **`observe-snapshot`:** Ergonomic Tokio periodic snapshot scheduler (`every`, `SnapshotScheduler`, `Counter`, `Gauge`, `Delta`) with automatic scope isolation and graceful final capture on `shutdown()`.
- **`observe-tracing`:** Per-layer-filtered `tracing_subscriber` layer bridging third-party `tracing` events and enclosing span fields into `observe` (dropping stateful span trees and lifecycle timings).
- **`observe-log`:** Standard `log` crate bridge forwarding third-party `log` records and structured `log::kv` fields into `observe`.
- **`baggage` & `TraceParent`:** Zero-dependency streamlined W3C `baggage` subset (64-entry cap, 8192-byte budget, `;properties` stripped) paired with decoupled stateless `traceparent` parsing and formatting.

## Key Highlights

- **Zero-allocation stack capture on normal paths:** Borrowed `Copy` `Value<'a>` and `Event<'a>` capture scalars, `&str`, `format_args!`, `callsite`, arrays, and nested objects directly on the stack, falling back to `serde::Serialize` for arbitrary structs and `serde_json::Value` only where an owned snapshot is needed (`MemorySink` or JSON deserialization).
- **Pure 1-method `Sink` with zero built-in filtering policy:** `Sink` exposes only `fn emit(&self, event: &Event<'_>)`—no `max_level`, no `LevelFilter`, no `EventMeta`, and no synchronous `flush`/`shutdown` in the core kernel. Only `Emitter::noop()` (or an unset default emitter) short-circuits before evaluating macro arguments; severity, module, and baggage-driven filtering belong entirely in user-composed or companion `Sink` wrappers.
- **Built-in `TerminalSink`, `JsonSink`, and `MemorySink`:** Write colored local output to `stderr` (`TerminalSink`), canonical 6-field NDJSON to `stdout`/`stderr`/files (`JsonSink`), or isolated `serde_json::Value`-backed snapshots in parallel tests (`Emitter::in_memory()`), and combine sinks with zero-clone tuple fanout `(A, B)`.
- **Low-latency foreground capture in `observe-otel::OtlpSink`:** Captures borrowed events on the emitting thread into a pooled single-buffer compact binary frame (bounded fail-fast on oversize payloads, never running error callbacks or stderr locks on the calling thread), deferring OTLP attribute projection, resource grouping, `prost` Protobuf encoding, and `spawn_blocking` `gzip` compression to a lightweight Tokio background task.

## Workspace Crates

| Crate              | Purpose                                                                                                                                             |
| :----------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------- |
| `baggage`          | Zero-dependency streamlined W3C `baggage` map (`Map<Str, Str>`) and HTTP wire codec (`Baggage`) for controlled trust boundaries.                    |
| `observe`          | Zero-network core: borrowed `Copy` `Value<'a>` & `Event<'a>`, `ValueVisitor`, UTC `Timestamp`, `Resource`, `TraceParent`, `Scope`, `Emitter`, `Sink`. |
| `observe-otel`     | Tokio-native OTLP/HTTP Protobuf Logs (`POST /v1/logs`, compact foreground capture, `prost`, async `gzip`, optional `tls`, `OTEL_*` env) exporter.   |
| `observe-snapshot` | Tokio-native periodic component snapshot scheduler (`every`, `SnapshotScheduler`, `Tick`, `Counter`, `Gauge`, `Delta`) with clean scope isolation.  |
| `observe-log`      | Standard `log` crate bridge (`LogBridge`) forwarding third-party `log` records and `log::kv` fields into `observe`.                                 |
| `observe-tracing`  | Per-layer-filtered `tracing_subscriber` layer (`TracingBridge`) forwarding third-party `tracing` events and span fields (dropping span trees/times). |

## Quick Start

```rust
use observe::Baggage;
use observe::Emitter;
use observe::Event;
use observe::FutureExt as _;
use observe::Level;
use observe::Sink;
use observe::TerminalSink;

/// Filtering policy belongs in user-composed 1-method `Sink` wrappers.
struct InfoOnly<S>(S);

impl<S: Sink> Sink for InfoOnly<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.level <= Level::Info {
            self.0.emit(event);
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let emitter = Emitter::new(InfoOnly(TerminalSink::new()))
        .with_resource("service", "checkout")
        .with_resource("instance_id", "api-0")
        .with_resource("version", env!("CARGO_PKG_VERSION"));

    let id = "ord-42";
    let tenant = "acme";
    let scope = emitter.scope().with_baggage(
        Baggage::new()
            .with("tenant_id", tenant)
            .with("request_id", "req-42"),
    );

    async {
        observe::info!(
            "checkout.started",
            route = r"/checkout/{id}",
            order_id = id,
            cart_items = 3,
        );
        observe::debug!("checkout.inventory_reserved", warehouse = "us-east-1");
        observe::info!(
            "checkout.finished",
            status = 200,
            duration_s = 0.018,
            message = "order confirmed for {tenant}",
        );
    }
    .in_scope(scope)
    .await;
}
```

## Core Concepts

| Concept       | Role                                                                                                                                                   |
| :------------ | :----------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`Event`**   | Immutable borrowed 6-field record `(ts, level, name, resource, baggage, body)` emitted via `error!`, `warn!`, `info!`, `debug!` (`Copy` `Value<'a>`).  |
| **`Baggage`** | Pure immutable W3C `baggage` subset (`Map<Str, Str>`, 64-entry cap, `;properties` stripped) propagated across scopes and `.await`, plus `TraceParent`. |
| **`Emitter`** | Lightweight handle pairing authoritative static `Resource` identity with a destination `Sink` (default, scoped, or `noop`).                            |
| **`Sink`**    | Single-method destination (`fn emit(&self, event: &Event<'_>)`): `TerminalSink`, `JsonSink`, `MemorySink`, zero-clone `(A, B)`, `OtlpSink`, wrappers.  |

## Event Macro Syntax & String-Literal Interpolation Contract

Event macros (`error!`, `warn!`, `info!`, `debug!`) stay `rustfmt`-native and follow an explicit syntactic contract:

- **Direct string-literal interpolation (field values only):** When a direct field value (or an element of a macro-parsed nested object or array literal) is a regular UTF-8 `"..."` string literal whose decoded text contains ASCII `{` or `}`, it expands via `core::format_args!` capturing identifiers from the caller's Rust lexical scope (never from earlier event fields, `Baggage`, or `Resource`).
- **What is never interpolated:** Event names, string field keys, runtime variables/`const`s, parenthesized expressions (`("{id}")`), `concat!(...)`, `Some("{id}")`, `[x; N]` repeat arrays, and raw strings (`r"..."`, `r#"..."#`) remain verbatim data. Always use raw strings (`route = r"/users/{id}"`, `payload = r#"{"a":1}"#`) or doubled braces (`"{{id}}"`) for literal braces so a same-named local variable (`let id = 42;`) cannot silently interpolate into low-cardinality fields.
- **Diagnostics & laziness:** Format syntax errors and unknown variables fail at compile time; runtime `Display` errors degrade fail-open to `"<serialize error: ...>"`. Because `observe` core has no built-in level filtering (only `Emitter::noop()` short-circuits before argument evaluation), keep field expressions lightweight and avoid placing expensive computations or `.await` directly inside `debug!` unless gated by the caller.
- **Compile-time nested JSON objects:** Group structured fields with either adjacent `rustfmt`-native dotted keys (folded at compile time into nested objects) or brace blocks; `warn!` and `error!` automatically record source locations under `body.callsite = { file, line }` unless `callsite` is supplied explicitly:

```rust
let err = "upstream deadline exceeded";
let id = "ord-42";
let tenant = "acme";

// Keep related dotted keys adjacent for zero-allocation inline capture
observe::error!(
    "checkout.failed",
    route = r"/users/{id}",
    payload = r#"{"retry":true}"#,
    order_id = id,
    error.r#type = "TimeoutError",
    error.message = "{err}",
    message = "checkout failed for {tenant}",
);

// Equivalent brace-block nested object syntax
observe::error!(
    "checkout.failed",
    error = { r#type = "TimeoutError", message = "{err}" },
);
```

## Common Patterns

### 1. Cross-Service Correlation (W3C `baggage` & `TraceParent`)

`Baggage` encodes portable causal keys onto the streamlined W3C `baggage` subset (64-entry cap, 8192-byte budget, `;properties` stripped) while static `Emitter` `Resource` tags stay strictly off the wire. At HTTP ingress, parse W3C `traceparent` via `TraceParent::parse` and bind `trace_id` explicitly:

```rust
use observe::Baggage;
use observe::TraceParent;

let mut peer_baggage = Baggage::decode_baggage(["tenant_id=acme,request_id=req-42"]);
if let Some(tp) = TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01") {
    let clean = peer_baggage
        .without("trace_id")
        .without("span_id")
        .without("trace_flags");
    peer_baggage = Baggage::new()
        .with("trace_id", tp.trace_id())
        .merge_from(&clean);
}
let _guard = observe::attach_baggage(peer_baggage);

if let Some(header) = observe::current_baggage().encode_baggage() {
    // request.header(Baggage::BAGGAGE_HEADER, header);
    let _ = header;
}
```

### 2. Composable 1-Method `Sink` Wrappers

Severity gating, causal baggage-driven debugging, redaction, routing, and audit tapping implement one method (`fn emit(&self, event: &Event<'_>)`) with zero cloning across `(A, B)` tuple fanout:

```rust
use observe::Event;
use observe::Level;
use observe::Sink;

struct DebugGateSink<S>(S);

impl<S: Sink> Sink for DebugGateSink<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.level <= Level::Info || event.baggage.get("debug") == Some("1") {
            self.0.emit(event);
        }
    }
}
```

### 3. Periodic Component Snapshots (`observe-snapshot`)

High-frequency components update plain atomics (or `observe_snapshot::{Counter, Gauge}`) on the hot path and share one lightweight Tokio timer task via `observe_snapshot::every` (or `SnapshotScheduler` with `Weak` dynamic registration). Every tick executes automatically inside a clean `emitter.scope()` (empty `Baggage`, authoritative `Resource`), measures actual monotonic `elapsed`, skips missed ticks, and runs one final capture (`is_final = true`) on `shutdown().await`:

```rust
use std::sync::Arc;
use std::time::Duration;

use observe::Emitter;
use observe_snapshot::Counter;
use observe_snapshot::Delta;
use observe_snapshot::Gauge;
use observe_snapshot::Tick;

#[derive(Default)]
struct CacheState {
    hits: Counter,
    misses: Counter,
    resident_bytes: Gauge,
}

impl CacheState {
    fn snapshot(&self, tick: &Tick, hits_delta: &mut Delta) {
        observe::info!(
            "cache.snapshot",
            sequence = tick.sequence,
            elapsed_s = tick.elapsed.as_secs_f64(),
            is_final = tick.is_final,
            hits_total = self.hits.get(),
            hits_delta = hits_delta.sample(&self.hits),
            misses_total = self.misses.get(),
            resident_bytes = self.resident_bytes.get(),
        );
    }
}

let emitter = Emitter::current().with_resource("instance_id", "api-0");
let cache = Arc::new(CacheState::default());
cache.hits.inc();

let mut hits_delta = Delta::new();
let snapshots = observe_snapshot::every(emitter, Duration::from_secs(10), {
    let cache = Arc::clone(&cache);
    move |tick| cache.snapshot(&tick, &mut hits_delta)
})?;

// On graceful shutdown: stop ingress, run final snapshot, then drain exporters:
snapshots.shutdown().await?;
```

### 4. Tokio-Native OTLP/HTTP Logs Export & Legacy Bridges (`observe-otel`, `observe-log`, `observe-tracing`)

`observe-otel::OtlpSink` (`OtlpSink::spawn(config)` / `OtlpSink::spawn_on(handle, config)`) captures borrowed events on the emitting thread into a pooled single-buffer compact binary frame (deferring OTLP attribute projection, resource grouping, `prost` Protobuf encoding, and `spawn_blocking` `gzip` compression to a lightweight Tokio task) with 4-lane severity-priority queueing (`Error > Warn > Info > Debug`), pre-capture saturation fast-reject, `OTEL_*` env config, `partialSuccess` accounting, and lock-free `OtlpStats`:

```rust
use std::time::Duration;

use observe::Emitter;
use observe::Event;
use observe::Level;
use observe::Sink;
use observe::TerminalSink;
use observe_log::LogBridge;
use observe_otel::OtlpSink;
use observe_otel::OtlpSinkConfig;
use observe_tracing::TracingBridge;

struct MinLevel<S>(Level, S);

impl<S: Sink> Sink for MinLevel<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.level <= self.0 {
            self.1.emit(event);
        }
    }
}

let otlp = OtlpSink::spawn(
    OtlpSinkConfig::new("http://127.0.0.1:4318")
        .header("Authorization", "Bearer <token>")
        .push_interval(Duration::from_secs(1)),
)?;

let emitter = Emitter::new((
    MinLevel(Level::Info, otlp.clone()),
    MinLevel(Level::Warn, TerminalSink::new()),
))
.with_resource("service", "checkout");

Emitter::set_default(Some(emitter));
let _ = LogBridge::new().install();
let _ = TracingBridge::new().install();

// Explicitly drain before serverless freeze boundaries or Tokio runtime exit:
otlp.flush().await;
otlp.shutdown().await;
```

## Runnable Examples

```shell
cargo run --example basic_terminal
cargo run --example async_context_and_baggage
cargo run --example sanitize_and_retain
cargo run --example periodic_snapshot
cargo run --example otlp_collector
cargo run --example log_bridge
cargo run --example tracing_bridge
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
