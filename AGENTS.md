# Observe Repository Guide

This document defines workspace structure, architectural boundaries, development commands, Rust style, documentation rules, testing expectations, and pull request conventions for this repository. Keep documented workflows synchronized with structural changes, and run `cargo x check`, `cargo x test`, and `cargo x lint` before submitting or handing work back.

## Workspace Layout

| Crate              | Purpose                                                                                                                                             |
| :----------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------- |
| `baggage`          | Zero-dependency streamlined W3C `baggage` map (`Map<Str, Str>`) and HTTP wire codec (`Baggage`) for controlled trust boundaries.                    |
| `observe`          | Zero-network core: borrowed `Copy` `Value<'a>` & `Event<'a>`, `ValueVisitor`, UTC `Timestamp`, `Resource`, `TraceParent`, `Scope`, `Emitter`, `Sink`. |
| `observe-macros`   | Zero-dependency proc-macro helper expanding string-literal `format_args!` interpolation and compile-time nested objects (dotted keys/brace blocks). |
| `observe-otel`     | Tokio-native OTLP/HTTP Protobuf Logs (`POST /v1/logs`, compact foreground capture, `prost`, async `gzip`, optional `tls`, `OTEL_*` env) exporter.   |
| `observe-snapshot` | Tokio-native periodic component snapshot scheduler (`every`, `SnapshotScheduler`, `Tick`, `Counter`, `Gauge`, `Delta`) with clean scope isolation.  |
| `observe-log`      | Standalone `log` crate bridge (`LogBridge`) forwarding third-party `log` records and `log::kv` fields into `observe`.                               |
| `observe-tracing`  | Per-layer-filtered `tracing_subscriber` layer (`TracingBridge`) forwarding third-party `tracing` events and span fields (dropping span trees/times). |
| `examples`         | Runnable end-to-end usage examples exercising `observe`, `baggage`, `observe-otel`, `observe-snapshot`, `observe-log`, and `observe-tracing`.       |
| `xtask`            | Workspace automation entrypoint (`x`) exposed through the `cargo x` alias defined in `.cargo/config.toml`.                                          |

Cross-language wire contracts, semantic conventions, and conformance test vectors live in [`SPEC.md`](SPEC.md).

## Architectural Boundaries

- Frame and maintain `observe` as a backend-agnostic structured observability library built around immutable 6-field discrete events, streamlined W3C `baggage` correlation (64-entry cap, 8192-byte budget, `;properties` stripped) with decoupled `TraceParent`, periodic component snapshots, and composable sinks—never tying the core narrative to specific database brands.
- Keep `baggage` zero-dependency by default (`default = []`; optional `serde`, zero TLS/async/network/`unsafe`), and keep `observe` completely zero-network, zero-async-runtime, and zero-tzdb (`arc-swap`, `baggage`, `erased-serde`, `observe-macros`, `pin-project-lite`, `serde`, `serde_json`, with a zero-dependency built-in UTC RFC 3339 `Timestamp` over 4-digit years `0000..=9999`), isolating OTLP export in `observe-otel`, periodic scheduling in `observe-snapshot`, `log` bridging in `observe-log`, and `tracing-subscriber` bridging in `observe-tracing`.
- Keep `observe` lean and allocation-conscious on the foreground path: use borrowed `Copy` `Value<'a>` & `Event<'a>` on the stack with a unified bounded `ValueVisitor` traversal (`serde::Serialize` fallback for arbitrary structs; `serde_json::Value` for `OwnedEvent` / `MemorySink`), keep `Sink` a strict 1-method trait (`fn emit(&self, event: &Event<'_>)`) with zero built-in level filtering in `Emitter` or `observe` core (only `Emitter::noop()` short-circuits before macro argument evaluation; filtering policy belongs in user or companion `Sink` wrappers), and provide `TerminalSink`, `JsonSink`, `MemorySink`, and zero-clone `(A, B)` fanout.
- Keep macro syntax contracts explicit and well-documented in `observe-macros` and `observe`: regular `"..."` string-literal field values containing `{` or `}` automatically expand via `core::format_args!` from Rust lexical scope (never on event names, keys, runtime variables, parens, or raw strings `r"..."`/`r#"..."#`), nested JSON objects support adjacent dotted keys (`error.r#type = ...`) and brace blocks (`error = { ... }`), and hoisting for `.await` or reordered dotted keys hoists only the minimal out-of-order prefix.
- Keep the wire data model strictly single-track and discrete per [`SPEC.md`](SPEC.md): 6 immutable fields (`ts`, `level`, `name`, `resource`, `baggage`, `body`) where `resource` is shared by `Arc` without merging into `baggage` (both enforcing a 64-entry defensive cap), `baggage` carries no implicit scope prefixes, and `body` follows RFC 8259 JSON with nested structured objects (`callsite: { file, line }`, `error: { type, message, stack }`). Do not introduce mutable in-flight spans, mutable per-request wide-event accumulators, global in-process metric/histogram registries, or built-in probabilistic `sample_weight` drop logic.
- Keep high-frequency component telemetry simple and isolated via `observe-snapshot`: components own plain atomics (`Counter`, `Gauge`, or fixed-bucket arrays) and emit ordinary periodic snapshot `Event`s through `observe_snapshot::every` or `SnapshotScheduler` (with `Weak` dynamic cleanup), always executing inside a clean `emitter.scope()`, using monotonic `Instant` `elapsed` with `MissedTickBehavior::Skip`, recommending cumulative counters (plus non-destructive `Delta`) over destructive `swap(0)`, and running one final capture on `shutdown().await`.
- Keep exporter Tokio tasks, blocking compression tasks, and error callbacks inside an `Emitter::noop()` self-suppression scope so bridged `log`/`tracing` output from HTTP/TLS libraries can never recurse into telemetry.
- Keep foreground `OtlpSink::emit` minimal and non-blocking inside `observe-otel`: fast-reject on closed/saturated queues, capture borrowed fields into a pooled single-buffer compact binary frame with fail-fast oversize bounds, never invoke `on_error`/stderr synchronously on the emitting thread, defer OTLP attribute projection, resource mapping (`service`/`version`/`instance_id`/`env`/`region`), `prost` Protobuf encoding, and large-batch `spawn_blocking` `gzip` compression to the Tokio background worker, and preserve 4-lane severity-priority queueing, retryable status handling (`408`/`429`/`502`/`503`/`504`), `partialSuccess` accounting, `OtlpStats`, non-blocking `Drop`, and async `flush().await` / `shutdown().await`.

## Workflows

Use `cargo x` as the single entrypoint for workspace checks and automation:

```shell
cargo x build        # Compile workspace crates and targets with all features
cargo x check        # Check all feature combinations with RUSTFLAGS=-Dwarnings
cargo x test         # Run unit tests (--no-default-features & --all-features) and all examples
cargo x lint         # Run nightly clippy, rustfmt, taplo, typos, hawkeye, and rustdoc
cargo x lint --fix   # Automatically apply clippy, rustfmt, taplo, and hawkeye fixes
```

`cargo x lint` and `cargo x check` require a `nightly` toolchain with `rustfmt` and `clippy`. CI verifies `check` on Linux nightly and `cargo x test` across `stable` and the workspace MSRV (`rust-version` in `Cargo.toml`) on Linux, macOS, and Windows.

Declare dependencies in root `Cargo.toml` with three-component caret requirements (`"X.Y.Z"`). Raise minimum versions only when a new upstream API, bug fix, or MSRV alignment requires it.

## Code and Tests

- Keep Apache-2.0 license headers on all `.rs`, `.toml`, `.yml`, and `.yaml` files; `cargo x lint --fix` applies missing or stale headers via `hawkeye`.
- Keep `#![forbid]` / workspace lints clean: `unsafe_code = "deny"`, `allow_attributes = "deny"` (prefer `#[expect(..., reason = "...")]`), `dbg_macro = "deny"`, `unused_must_use = "deny"`.
- Format Rust with nightly `rustfmt` (`group_imports = "StdExternalCrate"`, `imports_granularity = "Item"`, `comment_width = 120`) and start intra-crate imports at `crate::...` (reserving `use super::*;` for inline test modules).
- Keep hot paths allocation-lean and reentrancy-safe: never hold thread-local `RefCell` borrows or global locks across user `Sink::emit` callbacks or sink destructors, and never hold `arc_swap::Guard` across macro argument evaluations, `.await`, or `Sink::emit`.
- Add focused, deterministic tests at observable boundaries (scope propagation, W3C baggage/traceparent round-trip, `SPEC.md` conformance vectors, borrowed `Value<'a>`/`Event<'a>` capture and `ValueVisitor`, macro interpolation and compile-fail diagnostics, dotted-key minimal hoisting, 1-method `Sink` filtering/redaction/zero-clone fanout/`JsonSink`/`MemorySink::take`, `observe-snapshot` scope isolation/monotonic ticks/dynamic `Weak` cleanup/final shutdown, reentrancy, Tokio `OtlpSink` compact capture/compression/4-lane priority/fast-reject/retry/partialSuccess/async flush & shutdown behavior, `log`/`tracing` bridge filtering and span capture). Avoid tests that merely mirror literals or internal layout.

## Documentation

- Keep `README.md` concise and user-facing. Leave internal review history, naming rationale, and implementation notes out of it.
- Keep `///` doc comments on public APIs focused on caller-observable contracts, adding `# Errors` or `# Panics` sections only when non-obvious.
- Keep each Markdown prose paragraph and list item on one source line. Format Markdown tables with aligned columns and consistent delimiter rows.

## Changelog

- Update `CHANGELOG.md` in the same PR as significant user-visible changes, comparing final behavior against the latest release tag.
- Keep `## Unreleased` at the top and group entries under `### Breaking changes`, `### New features`, `### Bug fixes`, and `### Improvements`, in that order, omitting empty categories.
- Write one concise bullet per coherent user-visible change; omit commit history, PR or issue numbers, and internal refactors unless they affect compatibility or user-observable behavior.

## Pull Requests

- Use the semantic title format defined in `.github/semantic.yml`, write the entire title in lowercase, and keep the description concise.
- Use a `Summary` section for simple pull requests. Add `Design Notes` only when needed, and do not list test commands in the pull request description.
