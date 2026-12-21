# Examples

Runnable end-to-end examples covering `observe`, `baggage`, `observe-otel`, `observe-snapshot`, `observe-log`, and `observe-tracing`.

| Example                     | Command                                         | Demonstrates                                                                                            |
| :-------------------------- | :---------------------------------------------- | :------------------------------------------------------------------------------------------------------ |
| `basic_terminal`            | `cargo run --example basic_terminal`            | User-defined severity filter + `TerminalSink`, `Emitter` resource identity, raw vs interpolated syntax. |
| `async_context_and_baggage` | `cargo run --example async_context_and_baggage` | `.in_scope(scope)` across concurrent tasks, W3C `baggage` + decoupled `TraceParent`, `MemorySink`.      |
| `sanitize_and_retain`       | `cargo run --example sanitize_and_retain`       | User-composed 1-method `Sink` wrappers for causal baggage filtering, stack redaction, and audit tap.    |
| `periodic_snapshot`         | `cargo run --example periodic_snapshot`         | Causal request events + `observe-snapshot` (`Counter`, `Gauge`, `Delta`, `every`, graceful `shutdown`). |
| `otlp_collector`            | `cargo run --example otlp_collector`            | OTLP/HTTP binary Protobuf (`POST /v1/logs`) batch export with `Compression::Gzip` via `observe-otel`.   |
| `log_bridge`                | `cargo run --example log_bridge`                | Forwarding dependency `log` records and `log::kv` fields into `Emitter` via `observe-log`.              |
| `tracing_bridge`            | `cargo run --example tracing_bridge`            | Forwarding dependency `tracing` events and span fields into `Emitter` via `observe-tracing`.            |
