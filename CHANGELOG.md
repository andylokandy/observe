# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### New features

- Introduce `observe` core with immutable borrowed 6-field `Event<'a>` (`ts`, `level`, `name`, `resource`, `baggage`, `body`), `Copy` `Value<'a>`, unified bounded `ValueVisitor` traversal, `serde_json::Value`-backed `OwnedEvent`, built-in UTC RFC 3339 `Timestamp` (`0000..=9999`), authoritative `Resource`, decoupled W3C `TraceParent`, `Scope`/`FutureExt::in_scope`, `Emitter`, and a pure 1-method `Sink` trait (`TerminalSink`, `JsonSink`, `MemorySink`, zero-clone `(A, B)` fanout).
- Add zero-dependency `baggage` crate implementing a streamlined W3C `baggage` subset (`MAX_ENTRIES = 64`, `MAX_BYTES = 8192`, `;properties` stripped) with inline short-string storage.
- Add zero-dependency `observe-macros` proc-macro expanding syntactic `{}` string-literal `format_args!` interpolation (field values only), compile-time nested JSON objects (dotted keys and brace blocks), stack array literals, and minimal-prefix hoisting for `.await` and reordered dotted keys.
- Add `observe-otel` Tokio-native OTLP/HTTP binary Protobuf Logs (`POST /v1/logs`) exporter (`OtlpSink`) featuring pooled single-buffer foreground capture, background OTLP projection and `prost` encoding, `spawn_blocking` `gzip` compression, 4-lane severity-priority queueing, pre-capture saturation fast-reject, `OTEL_*` environment config, `partialSuccess` accounting, `OtlpStats`, and async `flush()` / `shutdown()`.
- Add `observe-snapshot` Tokio-native periodic component snapshot scheduler (`every`, `every_on`, `SnapshotScheduler`, `SnapshotHandle`, `Tick`, `Counter`, `Gauge`, `Delta`) with automatic `emitter.scope()` baggage isolation, `MissedTickBehavior::Skip`, `Weak`-backed dynamic cleanup, and graceful final capture on `shutdown()`.
- Add `observe-log` (`LogBridge`) and `observe-tracing` (`TracingBridge`) bridges forwarding third-party `log` and `tracing` events (plus enclosing span fields) into `observe`.
- Add cross-language observability specification and conformance test vectors in `SPEC.md`, runnable examples, and hot-path benchmarks for `observe` and `observe-otel`.
