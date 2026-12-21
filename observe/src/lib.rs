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

#![cfg_attr(docsrs, feature(doc_cfg))]

//! Minimal structured observability library for Rust built on immutable discrete events and W3C
//! Baggage, with a zero-network, zero-async-runtime core.
//!
//! Companion ecosystem crates live alongside `observe` in the workspace:
//! - `observe-otel`: OpenTelemetry OTLP/HTTP (`http/protobuf`, `POST /v1/logs`) exporter sink
//!   (`OtlpSink`).
//! - `observe-snapshot`: Tokio-native periodic component snapshot scheduler (`every`,
//!   `SnapshotScheduler`, `Counter`, `Gauge`, `Delta`).
//! - `observe-log`: `log` crate bridge (`LogBridge`) forwarding dependency logs into `observe`.
//! - `observe-tracing`: `tracing_subscriber` layer (`TracingBridge`) forwarding dependency events
//!   and span fields into `observe`.
//!
//! Built around four core concepts:
//! 1. [`Event`] — stack-borrowed, immutable 6-field discrete record `(ts, level, name, resource,
//!    baggage, body)` emitted via [`error!`], [`warn!`], [`info!`], and [`debug!`] using
//!    `rustfmt`-native `key = value` and dotted-key (`error.r#type = ...`) or brace-block (`error =
//!    { r#type = ... }`) nested object syntax with zero heap allocation on scalar, string,
//!    formatted, array, and object hot paths.
//! 2. [`Baggage`] — pure immutable W3C Baggage (`Map<Str, Str>`) causal correlation propagated
//!    across scopes and `.await` via [`Scope`] and [`FutureExt`], paired with decoupled
//!    [`TraceParent`] parsing/formatting for W3C Trace Context boundaries.
//! 3. [`Emitter`] — lightweight handle pairing authoritative static [`Resource`] identity with a
//!    destination [`Sink`] (global default, scoped override, or [`Emitter::noop`] suppression).
//! 4. [`Sink`] — single-method data-plane destinations (`TerminalSink`, `JsonSink`, `MemorySink`,
//!    zero-clone tuple fanout `(A, B)`, `observe_otel::OtlpSink`, or user-defined wrappers for
//!    filtering, redaction, routing, and export).

pub use baggage::Baggage;
pub use serde_json::Map as JsonMap;
pub use serde_json::Value as JsonValue;

mod emitter;
pub use self::emitter::Emitter;

mod event;
pub use self::event::Event;
pub use self::event::Level;

mod owned;
pub use self::owned::OwnedEvent;

mod resource;
pub use self::resource::Resource;

mod scope;
pub use self::scope::FutureExt;
pub use self::scope::InScope;
pub use self::scope::Scope;
pub use self::scope::ScopeGuard;
pub use self::scope::attach_baggage;
pub use self::scope::current_baggage;

mod sink;
pub use self::sink::JsonSink;
pub use self::sink::MemorySink;
pub use self::sink::Sink;
pub use self::sink::TerminalSink;

mod timestamp;
pub use self::timestamp::Timestamp;
pub use self::timestamp::TimestampError;

mod traceparent;
pub use self::traceparent::TraceParent;
pub use self::traceparent::TraceParentError;

mod value;
pub use self::value::Value;
pub use self::value::ValueVisitor;

#[doc(hidden)]
pub mod __private {
    pub use observe_macros::__emit_event;

    pub use crate::emitter::__active_emitter;
    pub use crate::value::__DirectValue;
    pub use crate::value::__ToObserveValue;
    pub use crate::value::__Wrap;
    pub use crate::value::__format_fail_open;
    pub use crate::value::__hoisted_value;
    pub use crate::value::__owned_str;
}

#[doc(hidden)]
#[macro_export]
macro_rules! __emit_event {
    ($level:expr, $($tt:tt)*) => {{
        $crate::__private::__emit_event!(
            ($crate)
            ($level)
            ()
            $($tt)*
        )
    }};
    (@callsite $level:expr, $($tt:tt)*) => {{
        $crate::__private::__emit_event!(
            ($crate)
            ($level)
            (::core::file!(), ::core::line!())
            $($tt)*
        )
    }};
}

/// Emits an `Error` [`Event`] with zero-allocation stack `body.callsite = { file, line }` (omitted
/// automatically if the caller supplies `callsite`).
///
/// # Field Syntax & String-Literal Interpolation Contract
///
/// - **Syntactic string-literal interpolation (field values only):** When a direct field value (or
///   element of a macro-parsed nested object or array literal) is a regular UTF-8 `"..."` string
///   literal whose decoded text contains ASCII `{` or `}`, it expands via [`core::format_args!`]
///   capturing identifiers from the caller's Rust lexical scope (never from earlier event fields,
///   [`Baggage`], or [`Resource`]).
///   - Event names, string field keys, runtime variables/`const`s, parenthesized expressions
///     (`("{id}")`), `concat!(...)`, `Some("{id}")`, `[x; N]` repeat arrays, and raw strings
///     (`r"..."`, `r#"..."#`) are **never** interpolated.
///   - Use raw string literals (`route = r"/users/{id}"`, `payload = r#"{"a":1}"#`) or doubled
///     braces (`"{{id}}"`) whenever literal braces are intended so a same-named local variable
///     cannot silently interpolate into low-cardinality fields.
///   - Single string literals forwarded through `macro_rules!` `$v:expr` / `$v:literal` matchers
///     (`Delimiter::None`) participate in the same literal rule.
///   - Do not depend on the exact [`Value`] enum variant produced for an interpolated literal:
///     normal paths capture lazily as [`Value::Fmt`], while hoisted `.await` / reordered paths
///     materialize a [`Value::Str`]. Format syntax errors and unknown variables fail at compile
///     time; runtime `Display` errors degrade fail-open to `"<serialize error: ...>"`.
/// - **Nested structured objects:** Group related fields using either `rustfmt`-native dotted keys
///   (`error.r#type = "TimeoutError", error.message = "{err}"`) or brace blocks (`error = { r#type
///   = "TimeoutError", message = "{err}" }`). Prefer keeping related dotted keys adjacent so the
///   macro stays on the zero-allocation inline path. Conflicting prefix keys or duplicate fields
///   fail at compile time.
/// - **Arrays & values:** Bracket array literals (`tags = ["vip", "fast"]`) expand on the stack to
///   [`Value::Array`]. Scalars, strings, `Option<...>`, and [`core::fmt::Arguments`] construct
///   [`Value`] directly with zero heap allocation; arbitrary [`serde::Serialize`] values fall back
///   to [`Value::Serde`].
/// - **No built-in level filtering:** Only [`Emitter::noop`] (or no active emitter) short-circuits
///   before evaluating event names and field expressions; all severity/module/baggage filtering
///   belongs in user [`Sink`] implementations. Avoid expensive computations or `.await` inside
///   event macros unless gated by the caller.
///
/// Conflicting keys, duplicate fields, and invalid format templates fail at compile time:
///
/// ```compile_fail
/// observe::error!("rpc.failed", error = "boom", error.code = 504u16);
/// ```
///
/// ```compile_fail
/// observe::error!("rpc.failed", error.code = 504u16, error = "boom");
/// ```
///
/// ```compile_fail
/// observe::info!("dup.field", status = 200u16, status = 201u16);
/// ```
///
/// ```compile_fail
/// observe::info!("fmt.unknown", message = "{unknown_ident}");
/// ```
///
/// ```compile_fail
/// observe::info!("fmt.positional", message = "{}");
/// ```
///
/// ```compile_fail
/// observe::info!("fmt.unmatched", message = "bad }");
/// ```
#[macro_export]
macro_rules! error {
    ($($tt:tt)*) => {{
        $crate::__emit_event!(
            @callsite
            $crate::Level::Error,
            $($tt)*
        )
    }};
}

/// Emits a `Warn` [`Event`] with zero-allocation stack `body.callsite = { file, line }` (omitted
/// automatically if the caller supplies `callsite`).
///
/// Supports the same syntactic `{}` string-literal interpolation contract (use raw strings
/// `r"..."`/`r#"..."#` or `{{`/`}}` for literal braces), `rustfmt`-native dotted keys
/// (`retry.attempt = 2`), brace-block nested objects (`retry = { attempt = 2 }`), and stack array
/// literals as [`error!`].
#[macro_export]
macro_rules! warn {
    ($($tt:tt)*) => {{
        $crate::__emit_event!(
            @callsite
            $crate::Level::Warn,
            $($tt)*
        )
    }};
}

/// Emits an `Info` [`Event`].
///
/// Supports the same syntactic `{}` string-literal interpolation contract (use raw strings
/// `r"..."`/`r#"..."#` or `{{`/`}}` for literal braces), `rustfmt`-native dotted keys
/// (`http.method = "POST", http.status = 200`), brace-block nested objects (`http = { method =
/// "POST", status = 200 }`), and stack array literals as [`error!`].
#[macro_export]
macro_rules! info {
    ($($tt:tt)*) => {{
        $crate::__emit_event!(
            $crate::Level::Info,
            $($tt)*
        )
    }};
}

/// Emits a `Debug` [`Event`].
///
/// Supports the same syntactic `{}` string-literal interpolation contract, dotted keys, brace-block
/// nested objects, and stack array literals as [`error!`]. Because `observe` core has no built-in
/// level filter (only [`Emitter::noop`] short-circuits before argument evaluation), avoid placing
/// expensive computations or `.await` directly inside `debug!` unless gated explicitly by the
/// caller.
#[macro_export]
macro_rules! debug {
    ($($tt:tt)*) => {{
        $crate::__emit_event!(
            $crate::Level::Debug,
            $($tt)*
        )
    }};
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Poll;
    use std::task::Waker;
    use std::time::Duration;
    use std::time::SystemTime;

    use crate::Baggage;
    use crate::Emitter;
    use crate::Event;
    use crate::FutureExt as _;
    use crate::JsonSink;
    use crate::JsonValue;
    use crate::Level;
    use crate::MemorySink;
    use crate::OwnedEvent;
    use crate::Resource;
    use crate::Scope;
    use crate::Sink;
    use crate::TerminalSink;
    use crate::Timestamp;
    use crate::TimestampError;
    use crate::TraceParent;
    use crate::TraceParentError;
    use crate::Value;
    use crate::ValueVisitor;
    use crate::attach_baggage;
    use crate::current_baggage;

    static DEFAULT_EMITTER_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_discrete_events_full_kv_macros_and_scope_correlation() {
        #[derive(Debug)]
        struct DomainError(&'static str);
        impl fmt::Display for DomainError {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.0)
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (root_emitter, mem) = Emitter::in_memory();
        let emitter = root_emitter
            .with_resource("instance_id", "api-0")
            .with_resource("service", "checkout");
        drop(root_emitter);

        let err = DomainError("disk full");
        rt.block_on(
            async {
                let order_bag = Scope::current_baggage().with_many([
                    ("tenant_id", "acme"),
                    ("request_id", "req-1"),
                    ("order_id", "ord-1"),
                ]);
                async {
                    info!(
                        "order.started",
                        source = "http",
                        r#type = "checkout",
                        location = "us-east-1",
                        payload_bytes = 24u64,
                    );
                    let worker_bag = Scope::current_baggage().with("task_id", "task-1");
                    async {
                        let items = 3u64;
                        info!(
                            "worker.task",
                            items = items,
                            duration_s = 0.015f64,
                            message = format_args!("worker processed {items} items"),
                        );
                    }
                    .in_baggage(worker_bag)
                    .await;
                    warn!(
                        "order.retry_warning",
                        location = "us-east-1",
                        error = format_args!("{err}"),
                        error_debug = format_args!("{err:?}"),
                    );
                }
                .in_baggage(order_bag)
                .await;
            }
            .in_emitter(emitter.clone()),
        );

        let events = mem.snapshot();
        assert_eq!(events.len(), 3);
        for ev in &events {
            assert_eq!(ev.resource.get("instance_id"), Some("api-0"));
            assert_eq!(ev.resource.get("service"), Some("checkout"));
            assert_eq!(ev.baggage.get("tenant_id"), Some("acme"));
            assert_eq!(ev.baggage.get("order_id"), Some("ord-1"));
            assert_eq!(ev.baggage.get("service"), None);

            let wire = serde_json::to_string(ev).unwrap();
            let decoded: OwnedEvent = serde_json::from_str(&wire).unwrap();
            assert_eq!(decoded, *ev);
        }

        assert_eq!(
            events[0].field("type").and_then(JsonValue::as_str),
            Some("checkout")
        );
        assert_eq!(
            events[0].field("location").and_then(JsonValue::as_str),
            Some("us-east-1")
        );

        let worker_ev = events.iter().find(|e| e.name == "worker.task").unwrap();
        assert_eq!(worker_ev.baggage.get("task_id"), Some("task-1"));
        assert_eq!(
            worker_ev.field("items").and_then(JsonValue::as_u64),
            Some(3)
        );
        assert_eq!(
            worker_ev.field("message").and_then(JsonValue::as_str),
            Some("worker processed 3 items")
        );

        let warn_ev = events
            .iter()
            .find(|e| e.name == "order.retry_warning")
            .unwrap();
        assert_eq!(
            warn_ev.field("location").and_then(JsonValue::as_str),
            Some("us-east-1")
        );
        assert_eq!(
            warn_ev.field("error").and_then(JsonValue::as_str),
            Some("disk full")
        );
        let callsite = warn_ev.field("callsite").unwrap();
        assert!(
            callsite
                .get("file")
                .and_then(JsonValue::as_str)
                .unwrap()
                .ends_with("lib.rs")
        );
        assert!(callsite.get("line").and_then(JsonValue::as_u64).unwrap() > 0);

        // Dropping the Emitter must leave no Arc reference cycle via stored Event
        // baggage/resources.
        drop(emitter);
        assert_eq!(Arc::strong_count(&mem), 1);
    }

    #[test]
    fn test_in_scope_inheritance_cancellation_drop_and_explicit_override() {
        struct DropEmitGuard;
        impl Drop for DropEmitGuard {
            fn drop(&mut self) {
                warn!("task.cancelled", reason = "dropped");
            }
        }

        let (emitter, mem) = Emitter::in_memory();
        let emitter = emitter.with_resource("service", "worker");
        let scope = emitter
            .scope()
            .with_baggage(Baggage::new().with("request_id", "req-cancel"));

        let fut = async {
            let _guard = DropEmitGuard;
            std::future::pending::<()>().await;
        }
        .in_scope(scope);

        let mut pinned = Box::pin(fut);
        let waker = Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(matches!(pinned.as_mut().poll(&mut cx), Poll::Pending));
        assert!(mem.snapshot().is_empty());

        // Dropping the pending future runs `PinnedDrop` with active scope restored.
        drop(pinned);

        let events = mem.snapshot();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name, "task.cancelled");
        assert_eq!(events[0].resource.get("service"), Some("worker"));
        assert_eq!(events[0].baggage.get("request_id"), Some("req-cancel"));

        // `Scope::new().with_baggage(b)` inherits an outer scoped emitter consistently across
        // both `.attach()` and `.in_scope(...)` (no silent reset trap!), while
        // `Scope::new().with_emitter(Emitter::noop())` explicitly suppresses telemetry.
        let (outer_em, outer_mem) = Emitter::in_memory();
        let outer_em = outer_em.with_resource("service", "outer");
        let _outer_guard = outer_em.attach();
        let inherited_scope = Scope::new().with_baggage(Baggage::new().with("req", "inherited"));
        {
            let _g = inherited_scope.clone().attach();
            assert!(!Emitter::current().is_noop());
            info!("inherited.sync");
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(
            async {
                info!("inherited.async");
            }
            .in_scope(inherited_scope),
        );
        {
            let _suppressed = Scope::new().with_emitter(Emitter::noop()).attach();
            assert!(Emitter::current().is_noop());
            info!("explicitly.suppressed");
        }
        let outer_events = outer_mem.snapshot();
        assert_eq!(outer_events.len(), 2);
        assert_eq!(outer_events[0].name, "inherited.sync");
        assert_eq!(outer_events[0].baggage.get("req"), Some("inherited"));
        assert_eq!(outer_events[0].resource.get("service"), Some("outer"));
        assert_eq!(outer_events[1].name, "inherited.async");
        assert_eq!(outer_events[1].baggage.get("req"), Some("inherited"));
        assert_eq!(outer_events[1].resource.get("service"), Some("outer"));

        // Out-of-order drops across independent baggage and emitter stacks restore each slot
        // cleanly without clobbering the other.
        drop(_outer_guard);
        let _base_noop = Emitter::noop().attach();
        let (em_a, mem_a) = Emitter::in_memory();
        let g_em = em_a.attach();
        let g_bag = attach_baggage(Baggage::new().with("k", "v1"));
        drop(g_em);
        assert!(Emitter::current().is_noop());
        assert_eq!(Scope::current_baggage().get("k"), Some("v1"));
        info!("after.emitter_dropped");
        drop(g_bag);
        assert!(Scope::current_baggage().is_empty());
        assert!(mem_a.snapshot().is_empty());
    }

    #[test]
    fn test_user_sink_filtering_noop_short_circuit_and_fallible_serialization() {
        /// Custom 1-method `Sink` wrapper demonstrating pure `Event` inspection: enforces `Info`
        /// by default, dynamically unlocks `Debug` when causal `baggage["debug"] == "1"`, and
        /// suppresses `"worker."` events for `service == "global-api"`.
        struct PolicySink<S>(S);
        impl<S: Sink> Sink for PolicySink<S> {
            fn emit(&self, event: &Event<'_>) {
                if event.resource.get("service") == Some("global-api")
                    && event.name.starts_with("worker.")
                {
                    return;
                }
                let allowed = event.level <= Level::Info || event.baggage.get("debug") == Some("1");
                if allowed {
                    self.0.emit(event);
                }
            }
        }

        struct InfoOnlySink<S>(S);
        impl<S: Sink> Sink for InfoOnlySink<S> {
            fn emit(&self, event: &Event<'_>) {
                if event.level <= Level::Info {
                    self.0.emit(event);
                }
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mem = Arc::new(MemorySink::new());
        let emitter = Emitter::new(InfoOnlySink(mem.clone()));

        struct FailingSerialize;
        impl serde::Serialize for FailingSerialize {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("cannot serialize"))
            }
        }

        rt.block_on(
            async {
                debug!("order.pricing_rule", rule = "vip");
                info!("order.finished", bad = FailingSerialize);
            }
            .in_scope(
                emitter
                    .scope()
                    .with_baggage(Baggage::new().with("order_id", "ord-normal")),
            ),
        );

        let events = mem.take();
        assert!(mem.snapshot().is_empty());
        assert_eq!(events.len(), 1);
        assert!(
            events[0]
                .field("bad")
                .and_then(JsonValue::as_str)
                .unwrap()
                .contains("cannot serialize")
        );

        // Dynamic sink filtering via global `Emitter::set_default` and cross-thread fan-out.
        struct ResetDefaultGuard;
        impl Drop for ResetDefaultGuard {
            fn drop(&mut self) {
                Emitter::set_default(None);
            }
        }
        let _default_lock = DEFAULT_EMITTER_TEST_LOCK.lock().unwrap();
        let _reset_default = ResetDefaultGuard;
        let (global_mem, scoped_mem) = (Arc::new(MemorySink::new()), Arc::new(MemorySink::new()));
        Emitter::set_default(Some(
            Emitter::new(PolicySink(global_mem.clone())).with_resource("service", "global-api"),
        ));

        debug!("checkout.skipped_debug", step = 0);
        {
            let _dbg_bag = attach_baggage(Baggage::new().with("debug", "1"));
            assert_eq!(current_baggage().get("debug"), Some("1"));
            debug!("checkout.enabled_by_baggage", step = 1);
        }
        info!("checkout.ok", step = 2);
        error!("worker.skip", step = 3);

        // Scoped emitter overrides global default cleanly, even when outer and inner guards drop
        // out of order.
        Emitter::set_default(Some(Emitter::new(InfoOnlySink(global_mem.clone()))));
        {
            let outer = Emitter::new(scoped_mem.clone()).attach();
            debug!("test.scoped_debug", ok = true);
            let inner = Emitter::new(InfoOnlySink(scoped_mem.clone())).attach();
            drop(outer);
            info!("test.inner_after_outer_drop", ok = true);
            drop(inner);
        }
        Emitter::set_default(None);
        let global_snap = global_mem.snapshot();
        assert_eq!(global_snap.len(), 2);
        assert_eq!(global_snap[0].name, "checkout.enabled_by_baggage");
        assert_eq!(global_snap[0].baggage.get("debug"), Some("1"));
        assert_eq!(global_snap[0].resource.get("service"), Some("global-api"));
        assert_eq!(global_snap[1].name, "checkout.ok");
        assert_eq!(global_snap[1].resource.get("service"), Some("global-api"));
        let scoped_snap = scoped_mem.snapshot();
        assert_eq!(scoped_snap.len(), 2);
        assert_eq!(scoped_snap[0].name, "test.scoped_debug");
        assert_eq!(scoped_snap[1].name, "test.inner_after_outer_drop");

        // Cross-thread `(A, B)::emit` routes purely from `&Event<'_>` even when worker thread
        // baggage is empty, with ZERO cloning.
        let debug_tap = Arc::new(MemorySink::new());
        let info_main = Arc::new(MemorySink::new());
        let fanout = (
            PolicySink(debug_tap.clone()),
            InfoOnlySink(info_main.clone()),
        );
        std::thread::spawn(move || {
            assert!(current_baggage().is_empty());
            let res = Resource::new().with("service", "orders");
            let bag = Baggage::new().with("debug", "1");
            let ev = Event {
                ts: Timestamp::UNIX_EPOCH,
                level: Level::Debug,
                name: "async.routed",
                resource: &res,
                baggage: &bag,
                body: &[],
            };
            fanout.emit(&ev);
        })
        .join()
        .unwrap();
        assert_eq!(debug_tap.snapshot().len(), 1);
        assert!(info_main.snapshot().is_empty());

        // Replacing or clearing the default emitter during field evaluation still delivers to the
        // emitter captured when entering the macro.
        let (mem_a, mem_b) = (Arc::new(MemorySink::new()), Arc::new(MemorySink::new()));
        Emitter::set_default(Some(
            Emitter::new(mem_a.clone()).with_resource("service", "svc-a"),
        ));
        info!(
            "default.replaced_mid_macro",
            swapped = {
                Emitter::set_default(Some(
                    Emitter::new(mem_b.clone()).with_resource("service", "svc-b"),
                ));
                true
            }
        );
        Emitter::set_default(Some(
            Emitter::new(mem_a.clone()).with_resource("service", "svc-a"),
        ));
        info!(
            "default.cleared_mid_macro",
            cleared = {
                Emitter::set_default(None);
                true
            }
        );
        let snap_a = mem_a.snapshot();
        assert_eq!(snap_a.len(), 2);
        assert_eq!(snap_a[0].name, "default.replaced_mid_macro");
        assert_eq!(snap_a[0].resource.get("service"), Some("svc-a"));
        assert_eq!(snap_a[1].name, "default.cleared_mid_macro");
        assert_eq!(snap_a[1].resource.get("service"), Some("svc-a"));
        assert!(mem_b.snapshot().is_empty());

        // Macro expansion remains `Send` when field expressions contain `.await`, even alongside
        // `Value::Fmt` interpolation and `Value::Serde` fields!
        fn assert_send<F: std::future::Future + Send>(_: F) {}
        assert_send(async {
            let err_msg = "timeout";
            let payload = vec![1u8, 2, 3];
            info!(
                "async.await_field",
                msg = "err={err_msg}",
                payload = payload,
                answer = async { 42u32 }.await,
                nested.step = async { 7u64 }.await,
            );
        });

        // `Emitter::noop()` (and unset default emitter) skips both `$name` and field argument
        // evaluation completely.
        let name_evals = AtomicUsize::new(0);
        let arg_evals = AtomicUsize::new(0);
        Emitter::set_default(None);
        debug!(
            {
                name_evals.fetch_add(1, Ordering::Relaxed);
                "skipped.unset"
            },
            arg = arg_evals.fetch_add(1, Ordering::Relaxed)
        );
        {
            let _noop = Emitter::noop().attach();
            error!(
                {
                    name_evals.fetch_add(1, Ordering::Relaxed);
                    "skipped.noop"
                },
                arg = arg_evals.fetch_add(1, Ordering::Relaxed)
            );
        }
        assert_eq!(name_evals.load(Ordering::Relaxed), 0);
        assert_eq!(arg_evals.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_resource_tuple_fanout_and_terminal_formatting() {
        struct RedactTokenSink<S>(S);
        impl<S: Sink> Sink for RedactTokenSink<S> {
            fn emit(&self, event: &Event<'_>) {
                if event.field("token").is_none() {
                    self.0.emit(event);
                    return;
                }
                let mut buf = [("", Value::Null); 16];
                let mut heap = Vec::new();
                let body: &[(&str, Value<'_>)] = if event.body.len() <= buf.len() {
                    for (dst, &(k, v)) in buf.iter_mut().zip(event.body.iter()) {
                        *dst = if k == "token" {
                            (k, Value::Str("[REDACTED]"))
                        } else {
                            (k, v)
                        };
                    }
                    &buf[..event.body.len()]
                } else {
                    heap.extend(event.body.iter().map(|&(k, v)| {
                        if k == "token" {
                            (k, Value::Str("[REDACTED]"))
                        } else {
                            (k, v)
                        }
                    }));
                    &heap
                };
                let redacted = Event { body, ..*event };
                self.0.emit(&redacted);
            }
        }

        let mem_a = Arc::new(MemorySink::new());
        let mem_b = Arc::new(MemorySink::new());
        let emitter = Emitter::new((RedactTokenSink(mem_a.clone()), mem_b.clone()))
            .with_resource("instance_id", "node-a")
            .with_resource("service", "checkout")
            .with_resource("version", "0.1.0-test")
            .with_resource("region", "us-east-1");

        let _em_guard = emitter.attach();
        let _bag = attach_baggage(
            Baggage::new()
                .with("tenant_id", "t1")
                .with("region", "caller-region"),
        );

        info!(
            "lifecycle.process_started",
            build = "abc123",
            token = "secret-1"
        );
        info!("auth.role_granted", role = "admin");
        {
            let _noop = Emitter::noop().attach();
            error!("noop.error");
            let _nested = attach_baggage(Baggage::new().with("request_id", "nested-noop"));
            error!("nested_noop.error");
        }

        assert_eq!(
            mem_a.snapshot()[0]
                .field("token")
                .and_then(JsonValue::as_str),
            Some("[REDACTED]")
        );
        assert_eq!(
            mem_b.snapshot()[0]
                .field("token")
                .and_then(JsonValue::as_str),
            Some("secret-1")
        );
        for mem in [&mem_a, &mem_b] {
            let events = mem.snapshot();
            assert_eq!(events.len(), 2);
            for ev in &events {
                // Static resource and caller baggage remain cleanly separated.
                assert_eq!(ev.resource.get("instance_id"), Some("node-a"));
                assert_eq!(ev.resource.get("region"), Some("us-east-1"));
                assert_eq!(ev.baggage.get("tenant_id"), Some("t1"));
                assert_eq!(ev.baggage.get("region"), Some("caller-region"));
            }
        }

        // TerminalSink formatting (inline `Value::Str` AND `Value::Fmt` message + optional
        // resource).
        let res = Resource::new().with("service", "storage");
        let bag = Baggage::new().with("tenant_id", "acme");
        let pct = 92u32;
        let body = [
            ("source", Value::Str("disk")),
            (
                "message",
                Value::Fmt(format_args!("disk usage reached {pct}%")),
            ),
        ];
        let warn_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Warn,
            name: "storage.disk_pressure",
            resource: &res,
            baggage: &bag,
            body: &body,
        };
        let plain = TerminalSink::new().color(false).format_line(&warn_ev);
        assert!(
            plain.contains(
                "1970-01-01T00:00:00Z WARN  storage.disk_pressure disk usage reached 92%"
            ),
            "{plain}"
        );
        assert!(plain.contains("tenant_id=acme"), "{plain}");
        assert!(!plain.contains("service=storage"), "{plain}");
        assert!(!plain.contains("message="), "{plain}");

        let with_res = TerminalSink::new()
            .color(false)
            .show_resource(true)
            .format_line(&warn_ev);
        assert!(with_res.contains("service=storage"), "{with_res}");

        // TerminalSink deduplicates body fields last-write-wins, matching `Event::field` and JSON.
        let dup_body = [("k", Value::Str("old")), ("k", Value::Str("new"))];
        let dup_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Info,
            name: "dup.terminal",
            resource: &res,
            baggage: &bag,
            body: &dup_body,
        };
        let dup_line = TerminalSink::new().color(false).format_line(&dup_ev);
        assert!(!dup_line.contains("k=\"old\""), "{dup_line}");
        assert!(dup_line.contains("k=\"new\""), "{dup_line}");

        // JsonSink writes canonical 6-field NDJSON lines.
        let shared_buf = Arc::new(Mutex::new(Vec::<u8>::new()));
        struct SharedVec(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for SharedVec {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let json_sink = JsonSink::new(SharedVec(shared_buf.clone()));
        json_sink.emit(&warn_ev);
        let ndjson = String::from_utf8(shared_buf.lock().unwrap().clone()).unwrap();
        assert!(ndjson.ends_with('\n'));
        let parsed: OwnedEvent = serde_json::from_str(ndjson.trim_end()).unwrap();
        assert_eq!(parsed.name, "storage.disk_pressure");
        assert_eq!(parsed.body["message"], "disk usage reached 92%");
    }

    #[test]
    fn test_nested_objects_arrays_autoref_dispatch_and_source_order() {
        #[derive(Debug)]
        struct ErrText(&'static str);
        impl fmt::Display for ErrText {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.0)
            }
        }

        struct CustomSerde {
            label: &'static str,
            count: u32,
        }
        impl serde::Serialize for CustomSerde {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStruct as _;
                let mut s = serializer.serialize_struct("CustomSerde", 2)?;
                s.serialize_field("label", self.label)?;
                s.serialize_field("count", &self.count)?;
                s.end()
            }
        }

        let (em, mem) = Emitter::in_memory();
        let _g = em.attach();
        let err = ErrText("upstream timed out");
        let some_num: Option<u32> = Some(42);
        let none_str: Option<&str> = None;
        let owned_str = String::from("owned-val");
        let custom = CustomSerde {
            label: "serde-fallback",
            count: 9,
        };

        // 1. Dotted-key syntax folds at compile time into nested `Value::Object`.
        error!(
            "rpc.failed",
            error.r#type = "TimeoutError",
            error.message = "{err}",
            error.retryable = true,
            http.request.method = "POST",
            http.request.status = 504u16,
            opt_some = some_num,
            opt_none = none_str,
            owned = owned_str,
            custom = custom,
        );

        // 2. Brace-block nested syntax + stack array literals + empty object/array.
        info!(
            "checkout.summary",
            error = {
                r#type = "TimeoutError",
                message = "{err}",
                detail.attempt = 3u32,
            },
            tags = ["vip", "tier-{some_num:?}", 7u64, { nested = true }],
            empty_obj = {},
            empty_arr = [],
            repeat_arr = [1u8; 3],
        );

        // 3. Interleaved dotted keys preserve exact left-to-right evaluation order.
        let order = std::cell::RefCell::new(Vec::new());
        let record_step = |n: u32| {
            order.borrow_mut().push(n);
            n
        };
        info!(
            "order.check",
            a.first = record_step(1),
            middle = record_step(2),
            a.second = record_step(3),
        );
        assert_eq!(*order.borrow(), vec![1, 2, 3]);

        // 4. Dotted callsite suppresses auto-callsite on warn!/error!.
        warn!(
            "manual.callsite_dotted",
            callsite.file = "custom.rs",
            callsite.line = 99u64
        );

        let events = mem.snapshot();
        assert_eq!(events.len(), 4);

        // Verify event 0 (dotted keys + autoref + auto callsite).
        let e0 = &events[0];
        let e0_err = e0.field("error").unwrap();
        assert_eq!(
            e0_err.get("type").and_then(JsonValue::as_str),
            Some("TimeoutError")
        );
        assert_eq!(
            e0_err.get("message").and_then(JsonValue::as_str),
            Some("upstream timed out")
        );
        assert_eq!(
            e0_err.get("retryable").and_then(JsonValue::as_bool),
            Some(true)
        );
        let e0_req = e0.field("http").unwrap().get("request").unwrap();
        assert_eq!(
            e0_req.get("method").and_then(JsonValue::as_str),
            Some("POST")
        );
        assert_eq!(e0_req.get("status").and_then(JsonValue::as_u64), Some(504));
        assert_eq!(e0.field("opt_some").and_then(JsonValue::as_u64), Some(42));
        assert_eq!(e0.field("opt_none"), Some(&JsonValue::Null));
        assert_eq!(
            e0.field("owned").and_then(JsonValue::as_str),
            Some("owned-val")
        );
        let e0_custom = e0.field("custom").unwrap();
        assert_eq!(
            e0_custom.get("label").and_then(JsonValue::as_str),
            Some("serde-fallback")
        );
        assert_eq!(e0_custom.get("count").and_then(JsonValue::as_u64), Some(9));
        assert!(e0.field("callsite").unwrap().get("file").is_some());

        // Verify event 1 (brace-block + arrays).
        let e1 = &events[1];
        let e1_err = e1.field("error").unwrap();
        assert_eq!(
            e1_err.get("type").and_then(JsonValue::as_str),
            Some("TimeoutError")
        );
        assert_eq!(
            e1_err.get("message").and_then(JsonValue::as_str),
            Some("upstream timed out")
        );
        assert_eq!(
            e1_err
                .get("detail")
                .unwrap()
                .get("attempt")
                .and_then(JsonValue::as_u64),
            Some(3)
        );
        let tags = e1.field("tags").and_then(JsonValue::as_array).unwrap();
        assert_eq!(tags.len(), 4);
        assert_eq!(tags[0].as_str(), Some("vip"));
        assert_eq!(tags[1].as_str(), Some("tier-Some(42)"));
        assert_eq!(tags[2].as_u64(), Some(7));
        assert_eq!(
            tags[3].get("nested").and_then(JsonValue::as_bool),
            Some(true)
        );
        assert_eq!(
            e1.field("empty_obj")
                .and_then(JsonValue::as_object)
                .map(serde_json::Map::len),
            Some(0)
        );
        assert_eq!(
            e1.field("empty_arr")
                .and_then(JsonValue::as_array)
                .map(Vec::len),
            Some(0)
        );
        assert_eq!(
            e1.field("repeat_arr")
                .and_then(JsonValue::as_array)
                .map(Vec::len),
            Some(3)
        );

        // Verify event 2 (interleaved dotted keys).
        let e2 = &events[2];
        assert_eq!(
            e2.field("a")
                .unwrap()
                .get("first")
                .and_then(JsonValue::as_u64),
            Some(1)
        );
        assert_eq!(
            e2.field("a")
                .unwrap()
                .get("second")
                .and_then(JsonValue::as_u64),
            Some(3)
        );
        assert_eq!(e2.field("middle").and_then(JsonValue::as_u64), Some(2));

        // Verify event 3 (custom dotted callsite).
        let e3 = &events[3];
        let cs = e3.field("callsite").unwrap();
        assert_eq!(
            cs.get("file").and_then(JsonValue::as_str),
            Some("custom.rs")
        );
        assert_eq!(cs.get("line").and_then(JsonValue::as_u64), Some(99));
    }

    #[test]
    fn test_direct_borrowed_event_json_streaming_and_zero_alloc_capture() {
        struct DirectJsonSink(Mutex<Vec<String>>);
        impl Sink for DirectJsonSink {
            fn emit(&self, event: &Event<'_>) {
                let json = serde_json::to_string(event).unwrap();
                self.0.lock().unwrap().push(json);
            }
        }

        struct RawBytes<'a>(&'a [u8]);
        impl serde::Serialize for RawBytes<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bytes(self.0)
            }
        }

        struct FailingSerialize;
        impl serde::Serialize for FailingSerialize {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("boom"))
            }
        }

        let json_sink = Arc::new(DirectJsonSink(Mutex::new(Vec::new())));
        let em = Emitter::new(json_sink.clone()).with_resource("service", "stream-test");
        let _g = em.attach();

        let huge_vec = vec![7u8; 4_096];
        let huge_bytes = vec![0u8; 8_192];
        let ok_vec = vec![1u8; 4_095];
        let n = 42u32;
        info!(
            "stream.check",
            msg = "count={n}",
            ratio = f64::NAN,
            inf = f64::INFINITY,
            nested.ok = true,
            small_bytes = RawBytes(&[1, 2, 3]),
            ok_vec = ok_vec,
            over_vec = huge_vec,
            over_bytes = RawBytes(&huge_bytes),
            bad = FailingSerialize,
        );

        let lines = json_sink.0.lock().unwrap();
        assert_eq!(lines.len(), 1);
        let parsed: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        assert_eq!(parsed["name"], "stream.check");
        assert_eq!(parsed["resource"]["service"], "stream-test");
        assert_eq!(parsed["body"]["msg"], "count=42");
        assert!(parsed["body"]["ratio"].is_null());
        assert!(parsed["body"]["inf"].is_null());
        assert_eq!(parsed["body"]["nested"]["ok"], true);
        assert_eq!(parsed["body"]["small_bytes"], serde_json::json!([1, 2, 3]));
        assert_eq!(parsed["body"]["ok_vec"].as_array().unwrap().len(), 4_095);
        assert!(
            parsed["body"]["over_vec"]
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );
        assert!(
            parsed["body"]["over_bytes"]
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );
        assert!(parsed["body"]["bad"].as_str().unwrap().contains("boom"));
        drop(lines);

        // Enum variants, 128-bit integers, non-string map keys, `Option<CustomSerde>`, and
        // `Newtype(FailingSerialize)` work identically across direct JSON streaming and
        // `MemorySink`.
        #[derive(Clone)]
        enum Kind {
            Unit,
            Newtype(u32),
            Tuple(u8, &'static str),
            Struct { ok: bool },
        }
        impl serde::Serialize for Kind {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStructVariant as _;
                use serde::ser::SerializeTupleVariant as _;
                match self {
                    Self::Unit => serializer.serialize_unit_variant("Kind", 0, "Unit"),
                    Self::Newtype(v) => {
                        serializer.serialize_newtype_variant("Kind", 1, "Newtype", v)
                    }
                    Self::Tuple(a, b) => {
                        let mut tv = serializer.serialize_tuple_variant("Kind", 2, "Tuple", 2)?;
                        tv.serialize_field(a)?;
                        tv.serialize_field(b)?;
                        tv.end()
                    }
                    Self::Struct { ok } => {
                        let mut sv = serializer.serialize_struct_variant("Kind", 3, "Struct", 1)?;
                        sv.serialize_field("ok", ok)?;
                        sv.end()
                    }
                }
            }
        }
        struct WrapFail(FailingSerialize);
        impl serde::Serialize for WrapFail {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_newtype_struct("WrapFail", &self.0)
            }
        }

        let (mem_em, mem_sink) = Emitter::in_memory();
        let fanout_em = Emitter::new((json_sink.clone(), mem_sink.clone()));
        let _fg = fanout_em.attach();
        drop(mem_em);

        let mut int_map = std::collections::BTreeMap::new();
        int_map.insert(7u64, "seven");
        let big_u128 = u128::from(u64::MAX) + 1;
        let big_i128 = i128::from(i64::MIN) - 1;
        let opt_kind: Option<Kind> = Some(Kind::Newtype(5));
        let none_kind: Option<Kind> = None;

        info!(
            "serde.variants",
            unit_v = Kind::Unit,
            newtype_v = opt_kind,
            none_v = none_kind,
            tuple_v = Kind::Tuple(1, "two"),
            struct_v = Kind::Struct { ok: true },
            map_v = int_map,
            u128_v = big_u128,
            i128_v = big_i128,
            wrap_fail = WrapFail(FailingSerialize),
        );

        let streamed_line = json_sink.0.lock().unwrap().last().unwrap().clone();
        let streamed_val: serde_json::Value = serde_json::from_str(&streamed_line).unwrap();
        let captured_ev = mem_sink.snapshot().pop().unwrap();
        let captured_val: serde_json::Value = serde_json::to_value(&captured_ev).unwrap();
        assert_eq!(streamed_val, captured_val);
        assert_eq!(streamed_val["body"]["unit_v"], "Unit");
        assert_eq!(
            streamed_val["body"]["newtype_v"],
            serde_json::json!({"Newtype": 5})
        );
        assert!(streamed_val["body"]["none_v"].is_null());
        assert_eq!(
            streamed_val["body"]["tuple_v"],
            serde_json::json!({"Tuple": [1, "two"]})
        );
        assert_eq!(
            streamed_val["body"]["struct_v"],
            serde_json::json!({"Struct": {"ok": true}})
        );
        assert_eq!(streamed_val["body"]["map_v"]["7"], "seven");
        assert_eq!(streamed_val["body"]["u128_v"], big_u128.to_string());
        assert_eq!(streamed_val["body"]["i128_v"], big_i128.to_string());
        assert!(
            streamed_val["body"]["wrap_fail"]
                .as_str()
                .unwrap()
                .contains("boom")
        );

        // Interleaved dotted keys + async `$name` remain `Send` and preserve source order.
        fn assert_send<F: std::future::Future + Send>(_: F) {}
        assert_send(async {
            info!(
                async { String::from("async.name") }.await,
                a.first = async { 1u32 }.await,
                mid = 2u32,
                a.second = async { 3u32 }.await,
            );
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let async_mem = Arc::new(MemorySink::new());
        rt.block_on(
            async {
                info!(
                    async { String::from("async.name") }.await,
                    a.first = async { 1u32 }.await,
                    mid = 2u32,
                    a.second = async { 3u32 }.await,
                );
            }
            .in_emitter(Emitter::new(async_mem.clone())),
        );
        let async_ev = &async_mem.snapshot()[0];
        assert_eq!(async_ev.name, "async.name");
        assert_eq!(
            async_ev
                .field("a")
                .unwrap()
                .get("first")
                .and_then(JsonValue::as_u64),
            Some(1)
        );
        assert_eq!(async_ev.field("mid").and_then(JsonValue::as_u64), Some(2));
        assert_eq!(
            async_ev
                .field("a")
                .unwrap()
                .get("second")
                .and_then(JsonValue::as_u64),
            Some(3)
        );
    }

    #[test]
    fn test_timestamp_rfc3339_formatting_parsing_and_bounds() {
        fn assert_error_traits<E: std::error::Error + Clone + PartialEq + Eq>() {}
        assert_error_traits::<TimestampError>();

        assert_eq!(Timestamp::default(), Timestamp::UNIX_EPOCH);
        assert_eq!(Timestamp::UNIX_EPOCH.as_second(), 0);
        assert_eq!(Timestamp::UNIX_EPOCH.subsec_nanosecond(), 0);
        assert_eq!(Timestamp::UNIX_EPOCH.as_nanosecond(), 0);
        assert_eq!(
            format!("{:?}", Timestamp::UNIX_EPOCH),
            "1970-01-01T00:00:00Z"
        );

        assert_eq!(Timestamp::MIN.as_second(), -62_167_219_200);
        assert_eq!(Timestamp::MIN.subsec_nanosecond(), 0);
        assert_eq!(Timestamp::MIN.to_string(), "0000-01-01T00:00:00Z");
        assert_eq!(
            "0000-01-01T00:00:00Z".parse::<Timestamp>().unwrap(),
            Timestamp::MIN
        );

        assert_eq!(Timestamp::MAX.as_second(), 253_402_300_799);
        assert_eq!(Timestamp::MAX.subsec_nanosecond(), 999_999_999);
        assert_eq!(Timestamp::MAX.to_string(), "9999-12-31T23:59:59.999999999Z");
        assert_eq!(
            "9999-12-31T23:59:59.999999999Z"
                .parse::<Timestamp>()
                .unwrap(),
            Timestamp::MAX
        );

        let now = Timestamp::now();
        assert!(now >= Timestamp::UNIX_EPOCH && now <= Timestamp::MAX);
        assert_eq!(now.to_string().parse::<Timestamp>().unwrap(), now);
        assert_eq!(
            Timestamp::from_system_time(SystemTime::UNIX_EPOCH),
            Timestamp::UNIX_EPOCH
        );
        if let Some(pre_epoch_sys) = SystemTime::UNIX_EPOCH.checked_sub(Duration::from_millis(500))
        {
            let pre_ts = Timestamp::from_system_time(pre_epoch_sys);
            assert_eq!(pre_ts.to_string(), "1969-12-31T23:59:59.5Z");
        }
        if let Some(far_future_sys) =
            SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(300_000_000_000))
        {
            assert_eq!(Timestamp::from_system_time(far_future_sys), Timestamp::MAX);
        }

        let t_vectors = [
            ((0, 0), "1970-01-01T00:00:00Z"),
            ((0, 123_000_000), "1970-01-01T00:00:00.123Z"),
            ((1_797_750_800, 0), "2026-12-20T07:13:20Z"),
            ((1_797_750_800, 100_000_000), "2026-12-20T07:13:20.1Z"),
            ((1_797_750_800, 123_000_000), "2026-12-20T07:13:20.123Z"),
            ((1_797_750_800, 1), "2026-12-20T07:13:20.000000001Z"),
            (
                (1_797_750_800, 123_456_789),
                "2026-12-20T07:13:20.123456789Z",
            ),
        ];
        for ((sec, subsec), expected) in t_vectors {
            let ts = Timestamp::new(sec, subsec).unwrap();
            assert_eq!(ts.as_second(), sec);
            assert_eq!(ts.subsec_nanosecond(), subsec);
            assert_eq!(ts.to_string(), expected);
            assert_eq!(expected.parse::<Timestamp>().unwrap(), ts);
            let json = serde_json::to_string(&ts).unwrap();
            assert_eq!(json, format!("\"{expected}\""));
            assert_eq!(serde_json::from_str::<Timestamp>(&json).unwrap(), ts);
        }

        assert_eq!(
            "2026-12-20T07:13:20.123000000Z"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2026-12-20T07:13:20.123Z"
        );
        assert_eq!(
            "1970-01-01T00:00:00.000000000Z"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "1970-01-01T00:00:00Z"
        );

        let pre_half: Timestamp = "1969-12-31T23:59:59.5Z".parse().unwrap();
        assert_eq!(pre_half.as_second(), -1);
        assert_eq!(pre_half.subsec_nanosecond(), 500_000_000);
        assert_eq!(pre_half.as_nanosecond(), -500_000_000);
        assert_eq!(pre_half.to_string(), "1969-12-31T23:59:59.5Z");
        assert_eq!(Timestamp::new(0, -500_000_000).unwrap(), pre_half);
        assert_eq!(Timestamp::new(-1, 500_000_000).unwrap(), pre_half);
        assert_eq!(Timestamp::from_nanosecond(-500_000_000).unwrap(), pre_half);

        let pre_sec: Timestamp = "1969-12-31T23:59:59Z".parse().unwrap();
        let pre_two = Timestamp::new(-1, -1).unwrap();
        assert_eq!(pre_two.to_string(), "1969-12-31T23:59:58.999999999Z");
        assert_eq!(
            Timestamp::new(1, -999_999_999).unwrap().to_string(),
            "1970-01-01T00:00:00.000000001Z"
        );
        assert_eq!(Timestamp::new(253_402_300_800, -1).unwrap(), Timestamp::MAX);

        let ordered = [
            Timestamp::MIN,
            pre_two,
            pre_sec,
            pre_half,
            Timestamp::UNIX_EPOCH,
            Timestamp::new(0, 1).unwrap(),
            Timestamp::MAX,
        ];
        for pair in ordered.windows(2) {
            assert!(pair[0] < pair[1], "{:?} < {:?}", pair[0], pair[1]);
        }
        let set: HashSet<Timestamp> = ordered.into_iter().collect();
        assert_eq!(set.len(), ordered.len());

        for bad_nanos in [1_000_000_000, -1_000_000_000, i32::MAX, i32::MIN] {
            let err = Timestamp::new(0, bad_nanos).unwrap_err();
            assert!(!err.to_string().is_empty());
        }
        assert!(Timestamp::new(-62_167_219_200, -1).is_err());
        assert!(Timestamp::new(-62_167_219_201, 999_999_999).is_err());
        assert!(Timestamp::new(253_402_300_800, 0).is_err());
        assert!(Timestamp::new(i64::MIN, 0).is_err());
        assert!(Timestamp::new(i64::MAX, 0).is_err());
        assert!(Timestamp::from_nanosecond(Timestamp::MIN.as_nanosecond() - 1).is_err());
        assert!(Timestamp::from_nanosecond(Timestamp::MAX.as_nanosecond() + 1).is_err());
        assert!(Timestamp::from_nanosecond(i128::MIN).is_err());
        assert!(Timestamp::from_nanosecond(i128::MAX).is_err());

        for valid_leap in [
            "0000-02-29T00:00:00Z",
            "2000-02-29T12:34:56Z",
            "2024-02-29T23:59:59.999Z",
        ] {
            let parsed: Timestamp = valid_leap.parse().unwrap();
            assert_eq!(parsed.to_string(), valid_leap);
        }
        for invalid_leap in [
            "1900-02-29T00:00:00Z",
            "2100-02-29T00:00:00Z",
            "2026-02-29T00:00:00Z",
        ] {
            assert!(invalid_leap.parse::<Timestamp>().is_err(), "{invalid_leap}");
        }

        assert_eq!(
            "2026-12-20t07:13:20z"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2026-12-20T07:13:20Z"
        );
        assert_eq!(
            "2026-12-20 07:13:20Z"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2026-12-20T07:13:20Z"
        );
        assert_eq!(
            "2016-12-31T23:59:60.25Z"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2016-12-31T23:59:59.25Z"
        );
        assert_eq!(
            "2016-12-31T18:59:60.25-05:00"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2016-12-31T23:59:59.25Z"
        );
        assert_eq!(
            "2017-01-01T07:59:60.25+08:00"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2016-12-31T23:59:59.25Z"
        );
        assert_eq!(
            "2026-12-20T15:13:20.5+08:00"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2026-12-20T07:13:20.5Z"
        );
        assert_eq!(
            "2026-12-20T01:43:20.25-05:30"
                .parse::<Timestamp>()
                .unwrap()
                .to_string(),
            "2026-12-20T07:13:20.25Z"
        );
        assert_eq!(
            "1970-01-01T00:00:00-00:00".parse::<Timestamp>().unwrap(),
            Timestamp::UNIX_EPOCH
        );
        assert_eq!(
            "0000-01-01T05:30:00+05:30".parse::<Timestamp>().unwrap(),
            Timestamp::MIN
        );
        assert_eq!(
            "9999-12-31T18:59:59.999999999-05:00"
                .parse::<Timestamp>()
                .unwrap(),
            Timestamp::MAX
        );

        let invalid_inputs = [
            "",
            "2026-12-20",
            "2026-12-20_07:13:20Z",
            "2026/12/20T07:13:20Z",
            "-0001-12-31T23:59:59Z",
            "+2026-12-20T07:13:20Z",
            "2026-00-01T00:00:00Z",
            "2026-13-01T00:00:00Z",
            "2026-01-00T00:00:00Z",
            "2026-01-32T00:00:00Z",
            "2026-04-31T00:00:00Z",
            "2026-01-01T24:00:00Z",
            "2026-01-01T00:60:00Z",
            "2026-01-01T00:00:61Z",
            "2024-02-03T12:34:60.321Z",
            "2016-12-31T23:59:60+01:00",
            "2016-12-31T23:58:60Z",
            "2016-12-31T22:59:60Z",
            "2026-12-20T07:13:20.",
            "2026-12-20T07:13:20.Z",
            "2026-12-20T07:13:20,123Z",
            "2026-12-20T07:13:20.1234567890Z",
            "2026-12-20T07:13:20",
            "2026-12-20T07:13:20+0800",
            "2026-12-20T07:13:20+8:00",
            "2026-12-20T07:13:20+24:00",
            "2026-12-20T07:13:20+00:60",
            "2026-12-20T07:13:20+08:00Z",
            "2026-12-20T07:13:20Z ",
            "2026-12-20T07:13:20Zextra",
            "2026-12-20T07:13:20Z🎉",
            "0000-01-01T00:00:00+00:01",
            "0000-01-01T00:00:00+01:00",
            "9999-12-31T23:59:59-00:01",
            "9999-12-31T23:59:59-01:00",
        ];
        for bad in invalid_inputs {
            assert!(
                bad.parse::<Timestamp>().is_err(),
                "expected error for {bad:?}"
            );
        }
        assert!(serde_json::from_str::<Timestamp>("1797750800").is_err());
    }

    #[test]
    fn test_resource_max_entries_cap_on_with_and_deserialize() {
        let mut res = Resource::new();
        for idx in 0..64 {
            res = res.with(format!("k{idx:02}"), format!("v{idx}"));
        }
        assert_eq!(res.len(), 64);
        assert_eq!(res.get("k00"), Some("v0"));
        assert_eq!(res.get("k63"), Some("v63"));

        let capped = res.with("k64", "overflow");
        assert_eq!(capped.len(), 64);
        assert_eq!(capped.get("k64"), None);
        assert_eq!(capped, res);

        let owned_k00 = String::from("k00");
        let updated = capped.with(owned_k00, "updated0").with("k63", "updated63");
        assert_eq!(updated.len(), Resource::MAX_ENTRIES);
        assert_eq!(updated.get("k00"), Some("updated0"));
        assert_eq!(updated.get("k63"), Some("updated63"));

        let small = Resource::new().with_many([("service", "orders"), ("region", "ap-east-1")]);
        let merged_res = small.merge_from(&Resource::new().with("region", "us-west-2"));
        assert_eq!(merged_res.get("service"), Some("orders"));
        assert_eq!(merged_res.get("region"), Some("us-west-2"));
        assert_eq!(merged_res.without("region").get("region"), None);

        let mut fields = Vec::new();
        fields.push(r#""":"skip""#.to_owned());
        for idx in 0..80 {
            fields.push(format!("\"k{idx:02}\":\"v{idx}\""));
        }
        fields.push("\"k00\":\"json_updated0\"".to_owned());
        fields.push("\"k63\":\"json_updated63\"".to_owned());
        fields.push("\"k70\":\"json_ignored70\"".to_owned());
        let event_json = format!(
            r#"{{"ts":"1970-01-01T00:00:00Z","level":"info","name":"res.cap","resource":{{{}}},"baggage":{{}},"body":{{"ok":true}}}}"#,
            fields.join(",")
        );
        let decoded_ev: OwnedEvent = serde_json::from_str(&event_json).unwrap();
        assert_eq!(decoded_ev.resource.len(), 64);
        assert_eq!(decoded_ev.resource.get("k00"), Some("json_updated0"));
        assert_eq!(decoded_ev.resource.get("k63"), Some("json_updated63"));
        assert_eq!(decoded_ev.resource.get("k64"), None);
        assert_eq!(decoded_ev.resource.get("k70"), None);
        assert_eq!(
            decoded_ev.field("ok").and_then(JsonValue::as_bool),
            Some(true)
        );
    }

    #[test]
    fn test_spec_conformance_vectors() {
        // E1: Canonical 6-field wire envelope serialized directly from borrowed `Event<'_>`.
        let inbound_tp =
            TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap();
        let res = Resource::new()
            .with("service", "checkout")
            .with("version", "1.2.0")
            .with("instance_id", "api-0");
        let bag = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-42")
            .with("trace_id", inbound_tp.trace_id());
        let body = [
            ("status", Value::Uint(200)),
            ("duration_s", Value::Float(0.018)),
            ("message", Value::Str("order confirmed")),
        ];
        let ev = Event {
            ts: "2026-12-20T07:13:20.123456789Z".parse().unwrap(),
            level: Level::Info,
            name: "checkout.finished",
            resource: &res,
            baggage: &bag,
            body: &body,
        };
        let wire: serde_json::Value = serde_json::to_value(ev).unwrap();
        assert_eq!(wire["ts"], "2026-12-20T07:13:20.123456789Z");
        assert_eq!(wire["level"], "info");
        assert_eq!(wire["name"], "checkout.finished");
        assert_eq!(wire["resource"]["service"], "checkout");
        assert_eq!(wire["resource"]["instance_id"], "api-0");
        assert_eq!(wire["baggage"]["tenant_id"], "acme");
        assert_eq!(
            wire["baggage"]["trace_id"],
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert!(wire["baggage"].get("trace_flags").is_none());
        assert_eq!(wire["body"]["status"], 200);
        assert_eq!(wire["body"]["duration_s"], 0.018);
        assert_eq!(wire["body"]["message"], "order confirmed");
        assert_eq!(wire.as_object().unwrap().len(), 6);

        // E2: Minimal empty envelope.
        let empty_res = Resource::new();
        let empty_bag = Baggage::new();
        let e2 = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Debug,
            name: "health.ping",
            resource: &empty_res,
            baggage: &empty_bag,
            body: &[],
        };
        assert_eq!(
            serde_json::to_string(&e2).unwrap(),
            r#"{"ts":"1970-01-01T00:00:00Z","level":"debug","name":"health.ping","resource":{},"baggage":{},"body":{}}"#
        );

        // E3: Nested objects + non-finite floats -> null.
        let e3_res = Resource::new().with("service", "checkout");
        let e3_err = [
            ("type", Value::Str("OverflowError")),
            ("message", Value::Str("ratio undefined")),
        ];
        let e3_loc = [
            ("file", Value::Str("pricing.rs")),
            ("line", Value::Uint(88)),
        ];
        let e3_body = [
            ("error", Value::Object(&e3_err)),
            ("callsite", Value::Object(&e3_loc)),
            ("ratio", Value::Float(f64::NAN)),
            ("upper", Value::Float(f64::INFINITY)),
            ("lower", Value::Float(f64::NEG_INFINITY)),
        ];
        let e3 = Event {
            ts: Timestamp::new(1_797_750_800, 0).unwrap(),
            level: Level::Error,
            name: "checkout.failed",
            resource: &e3_res,
            baggage: &empty_bag,
            body: &e3_body,
        };
        assert_eq!(
            serde_json::to_string(&e3).unwrap(),
            r#"{"ts":"2026-12-20T07:13:20Z","level":"error","name":"checkout.failed","resource":{"service":"checkout"},"baggage":{},"body":{"error":{"type":"OverflowError","message":"ratio undefined"},"callsite":{"file":"pricing.rs","line":88},"ratio":null,"upper":null,"lower":null}}"#
        );

        // B1-B4: Symmetric W3C baggage.
        let bag = Baggage::new()
            .with("_internal", "keep")
            .with("tenant_id", "acme")
            .with("note", "a,b;c %20");
        let encoded = bag.encode_baggage().unwrap();
        assert!(encoded.contains("_internal=keep"), "{encoded}");
        let decoded = Baggage::decode_baggage([encoded.as_str(), "tenant_id=override;ttl=60"]);
        assert_eq!(decoded.get("_internal"), Some("keep"));
        assert_eq!(decoded.get("tenant_id"), Some("override"));
        assert_eq!(decoded.get("note"), Some("a,b;c %20"));

        // TP1-TP9: W3C TraceParent parsing/formatting vectors.
        assert_eq!(TraceParent::HEADER, "traceparent");
        let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
        let parent_id = "00f067aa0ba902b7";
        assert_eq!(inbound_tp.trace_id(), trace_id);
        assert_eq!(inbound_tp.parent_id(), parent_id);
        assert_eq!(inbound_tp.flags(), 0x01);
        assert_eq!(inbound_tp.flags_hex(), "01");
        assert!(inbound_tp.is_sampled());
        assert_eq!(
            inbound_tp.to_string(),
            format!("00-{trace_id}-{parent_id}-01")
        );
        assert_eq!(
            inbound_tp.to_string().parse::<TraceParent>().unwrap(),
            inbound_tp
        );
        assert_eq!(
            TraceParent::new(trace_id, parent_id, 0x00)
                .unwrap()
                .to_string(),
            format!("00-{trace_id}-{parent_id}-00")
        );
        assert!(
            !TraceParent::new(trace_id, parent_id, 0x00)
                .unwrap()
                .is_sampled()
        );
        assert_eq!(
            TraceParent::parse(&format!(" \t00-{trace_id}-{parent_id}-00\t "))
                .unwrap()
                .trace_id(),
            trace_id
        );
        assert_eq!(
            TraceParent::parse(&format!("01-{trace_id}-{parent_id}-01-extra-part"))
                .unwrap()
                .trace_id(),
            trace_id
        );
        let invalid_tp = [
            format!("00-{trace_id}-{parent_id}-00\r\n"),
            format!("\n00-{trace_id}-{parent_id}-00"),
            format!("00-{trace_id}-{parent_id}-01-extra"),
            format!("ff-{trace_id}-{parent_id}-01"),
            format!("0A-{trace_id}-{parent_id}-01"),
            format!("0-{trace_id}-{parent_id}-01"),
            format!("000-{trace_id}-{parent_id}-01"),
            format!("00-00000000000000000000000000000000-{parent_id}-01"),
            format!("00-{}-{parent_id}-01", trace_id.to_ascii_uppercase()),
            format!("00-4bf92f3577b34da6-{parent_id}-01"),
            format!("00-4bf92f3577b34da6a3ce929d0e0e47360-{parent_id}-01"),
            format!("00-4bf92f3577b34da6a3ce929d0e0e473g-{parent_id}-01"),
            format!("00-{trace_id}-0000000000000000-01"),
            format!("00-{trace_id}-{}-01", parent_id.to_ascii_uppercase()),
            format!("00-{trace_id}-00f067aa012902b-01"),
            format!("00-{trace_id}-00f067aa0ba902b70-01"),
            format!("00-{trace_id}-00f067aa012902bz-01"),
            format!("00-{trace_id}-{parent_id}-0A"),
            format!("00-{trace_id}-{parent_id}-1"),
            format!("00-{trace_id}-{parent_id}-001"),
            format!("00-{trace_id}-{parent_id}-0g"),
            format!("00-{trace_id}-{parent_id}"),
            String::new(),
        ];
        for bad in &invalid_tp {
            assert_eq!(TraceParent::parse(bad), None, "header={bad:?}");
        }
        assert_eq!("malformed".parse::<TraceParent>(), Err(TraceParentError));
        assert!(!TraceParentError.to_string().is_empty());
        assert_eq!(
            TraceParent::new("00000000000000000000000000000000", parent_id, 1),
            None
        );
        assert_eq!(TraceParent::new(trace_id, "0000000000000000", 1), None);
    }

    #[test]
    fn test_macro_string_literal_format_args_and_escape_hatches() {
        #[derive(Debug)]
        struct NonCopyErr(&'static str);
        impl fmt::Display for NonCopyErr {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.0)
            }
        }

        struct CountingDisplay<'a>(&'a AtomicUsize);
        impl fmt::Display for CountingDisplay<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fetch_add(1, Ordering::Relaxed);
                f.write_str("evaluated")
            }
        }

        macro_rules! forward_expr {
            ($val:expr) => {
                info!("macro.forwarded_expr", out = $val);
            };
        }
        macro_rules! forward_lit {
            ($val:literal) => {
                info!("macro.forwarded_lit", out = $val);
            };
        }

        let mem = Arc::new(MemorySink::new());
        let emitter = Emitter::new(mem.clone());

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        let eval_calls = AtomicUsize::new(0);
        let probe = CountingDisplay(&eval_calls);
        let err = NonCopyErr("upstream timeout");
        let items = 7u32;
        let mode = "shadow_var_should_not_touch_raw";

        rt.block_on(
            async {
                {
                    let _noop = Emitter::noop().attach();
                    debug!("macro.disabled", detail = "{probe}");
                }

                info!(
                    "macro.interpolated",
                    plain = "us-east-1",
                    unicode_escape = "ok \u{1F600}",
                    display = "{err}",
                    debug_fmt = "{err:?}",
                    padded = "count={items:03}",
                    escaped_braces = "literal {{items}} and {{{items}}}",
                    hex_braces = "\x7bitems\x7d",
                    uni_braces = "\u{00_7b}items\u{7D}",
                    raw_str = r"{mode}",
                    raw_json = r#"{"mode":"fast","arr":[1,2]}"#,
                    paren_raw = ("{mode}"),
                    explicit_fmt = format_args!("{} + {} = {}", 1, 2, 3),
                    sum_expr = 10 + 32,
                    awaited = async { 99u32 }.await,
                    "dotted.key" = "items={items}",
                );

                forward_expr!("forwarded={items}");
                forward_lit!("lit={items}");
            }
            .in_emitter(emitter),
        );

        let _ = mode;
        let moved_err = err;
        assert_eq!(moved_err.0, "upstream timeout");
        assert_eq!(eval_calls.load(Ordering::Relaxed), 0);

        let events = mem.snapshot();
        assert_eq!(events.len(), 3);

        let e0 = &events[0];
        assert_eq!(
            e0.field("plain").and_then(JsonValue::as_str),
            Some("us-east-1")
        );
        assert_eq!(
            e0.field("unicode_escape").and_then(JsonValue::as_str),
            Some("ok 😀")
        );
        assert_eq!(
            e0.field("display").and_then(JsonValue::as_str),
            Some("upstream timeout")
        );
        assert_eq!(
            e0.field("debug_fmt").and_then(JsonValue::as_str),
            Some("NonCopyErr(\"upstream timeout\")")
        );
        assert_eq!(
            e0.field("padded").and_then(JsonValue::as_str),
            Some("count=007")
        );
        assert_eq!(
            e0.field("escaped_braces").and_then(JsonValue::as_str),
            Some("literal {items} and {7}")
        );
        assert_eq!(
            e0.field("hex_braces").and_then(JsonValue::as_str),
            Some("7")
        );
        assert_eq!(
            e0.field("uni_braces").and_then(JsonValue::as_str),
            Some("7")
        );
        assert_eq!(
            e0.field("raw_str").and_then(JsonValue::as_str),
            Some("{mode}")
        );
        assert_eq!(
            e0.field("raw_json").and_then(JsonValue::as_str),
            Some(r#"{"mode":"fast","arr":[1,2]}"#)
        );
        assert_eq!(
            e0.field("paren_raw").and_then(JsonValue::as_str),
            Some("{mode}")
        );
        assert_eq!(
            e0.field("explicit_fmt").and_then(JsonValue::as_str),
            Some("1 + 2 = 3")
        );
        assert_eq!(e0.field("sum_expr").and_then(JsonValue::as_i64), Some(42));
        assert_eq!(e0.field("awaited").and_then(JsonValue::as_u64), Some(99));
        assert_eq!(
            e0.field("dotted.key").and_then(JsonValue::as_str),
            Some("items=7")
        );

        assert_eq!(
            events[1].field("out").and_then(JsonValue::as_str),
            Some("forwarded=7")
        );
        assert_eq!(
            events[2].field("out").and_then(JsonValue::as_str),
            Some("lit=7")
        );
    }

    #[test]
    fn test_terminal_sanitization_unwind_scope_and_value_edge_cases() {
        let (scoped_em, scoped_mem) = Emitter::in_memory();
        let scoped_em = scoped_em.with_resource("service", "scoped");

        let bag_s = Baggage::new().with("tenant_id", "acme");
        let built_scope = scoped_em.scope().with_baggage(bag_s.clone());
        assert_eq!(built_scope.baggage(), &bag_s);
        assert!(built_scope.emitter().is_some());
        let cleared_scope = built_scope.without_emitter();
        assert_eq!(cleared_scope.baggage(), &bag_s);
        assert!(cleared_scope.emitter().is_none());

        // TerminalSink escapes embedded newlines, carriage returns, tabs, and C0/C1 ANSI control
        // bytes across inline messages, names, resources, baggage, and structured body values.
        let dirty_res = Resource::new().with("service", "gw\x1b[31m");
        let dirty_bag = Baggage::new().with("user", "alice\n2026-12-20 ERROR fake\x1b]0;pwn\x07");
        let dirty_body = [
            ("message", Value::Str("hello\nforged INFO\x1b[2J\r\tend")),
            (
                "bad\nkey\x1b",
                Value::Str("val\u{007f}del\u{0085}nel\u{009b}31m"),
            ),
        ];
        let dirty_ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Warn,
            name: "auth.fail\ninjected",
            resource: &dirty_res,
            baggage: &dirty_bag,
            body: &dirty_body,
        };
        let rendered = TerminalSink::new()
            .color(false)
            .show_resource(true)
            .format_line(&dirty_ev);
        assert!(!rendered.contains('\n'), "{rendered:?}");
        assert!(!rendered.contains('\r'), "{rendered:?}");
        assert!(!rendered.contains('\x1b'), "{rendered:?}");
        assert!(!rendered.contains('\x07'), "{rendered:?}");
        assert!(!rendered.contains('\u{007f}'), "{rendered:?}");
        assert!(!rendered.contains('\u{0085}'), "{rendered:?}");
        assert!(!rendered.contains('\u{009b}'), "{rendered:?}");
        assert!(rendered.contains("auth.fail\\ninjected"), "{rendered}");
        assert!(
            rendered.contains("hello\\nforged INFO\\u{001b}[2J\\r\\tend"),
            "{rendered}"
        );
        assert!(rendered.contains("service=gw\\u{001b}[31m"), "{rendered}");
        assert!(
            rendered.contains("user=alice\\n2026-12-20 ERROR fake\\u{001b}]0;pwn\\u{0007}"),
            "{rendered}"
        );
        assert!(
            rendered.contains("bad\\nkey\\u{001b}=\"val\\u{007f}del\\u{0085}nel\\u{009b}31m\""),
            "{rendered}"
        );

        // Non-finite `Value::Float` variants report `is_null() == true` and serialize as JSON
        // `null`, and `Display` preserves `.0` on whole-number floats.
        assert!(Value::Null.is_null());
        assert!(Value::Float(f64::NAN).is_null());
        assert!(Value::Float(f64::INFINITY).is_null());
        assert_eq!(Value::Float(1.0).to_string(), "1.0");
        assert_eq!(Value::Float(0.0).to_string(), "0.0");
        assert_eq!(Value::Float(-0.0).to_string(), "-0.0");
        assert_eq!(Value::Float(0.25).to_string(), "0.25");
        assert_eq!(Value::Float(f64::NAN).to_string(), "null");

        // Large `Resource` JSON map (> 16 keys) deduplicates last-write-wins.
        let mut pairs = Vec::new();
        for idx in 0..40 {
            pairs.push(format!("\"k{idx}\":\"v{idx}\""));
        }
        pairs.push("\"k5\":\"override5\"".to_owned());
        pairs.push("\"k35\":\"override35\"".to_owned());
        let raw_res = format!("{{{}}}", pairs.join(","));
        let parsed_res: Resource = serde_json::from_str(&raw_res).unwrap();
        assert_eq!(parsed_res.len(), 40);
        assert_eq!(parsed_res.get("k5"), Some("override5"));
        assert_eq!(parsed_res.get("k35"), Some("override35"));

        // `InScope` multi-poll + panic unwind preserves scope across drops.
        struct PanicAfterPending(bool);
        impl std::future::Future for PanicAfterPending {
            type Output = ();
            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<()> {
                info!("poll.step");
                if !self.0 {
                    self.0 = true;
                    std::task::Poll::Pending
                } else {
                    panic!("poll boom");
                }
            }
        }
        struct DropLogger;
        impl Drop for DropLogger {
            fn drop(&mut self) {
                info!("drop.during_unwind");
            }
        }

        let inner_bag = Baggage::new().with("req", "unwind-42");
        let fut = async {
            let _d = DropLogger;
            PanicAfterPending(false).await;
        }
        .in_scope(scoped_em.scope().with_baggage(inner_bag));
        let mut pinned = Box::pin(fut);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(std::future::Future::poll(pinned.as_mut(), &mut cx).is_pending());
        let unwind_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = std::future::Future::poll(pinned.as_mut(), &mut cx);
        }));
        assert!(unwind_res.is_err());
        drop(pinned);

        let captured = scoped_mem.snapshot();
        assert_eq!(captured.len(), 3);
        assert_eq!(captured[0].name, "poll.step");
        assert_eq!(captured[1].name, "poll.step");
        assert_eq!(captured[2].name, "drop.during_unwind");
        for ev in &captured {
            assert_eq!(ev.baggage.get("req"), Some("unwind-42"));
            assert_eq!(ev.resource.get("service"), Some("scoped"));
        }
    }

    #[test]
    fn test_deeply_nested_value_stack_safety_and_consistent_node_limits() {
        struct DeepArray(usize, i64);
        impl serde::Serialize for DeepArray {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq as _;
                if self.0 == 0 {
                    serializer.serialize_i64(self.1)
                } else {
                    let mut seq = serializer.serialize_seq(Some(1))?;
                    seq.serialize_element(&DeepArray(self.0 - 1, self.1))?;
                    seq.end()
                }
            }
        }

        // Exact 128-level container nesting preserves leaf, while 129th container degrades
        // fail-open to JSON `null`.
        let arr_128 = DeepArray(128, 7);
        let expected_128 = format!("{}7{}", "[".repeat(128), "]".repeat(128));
        assert_eq!(Value::serde(&arr_128).to_string(), expected_128);
        assert_eq!(
            serde_json::to_string(&Value::serde(&arr_128)).unwrap(),
            expected_128
        );
        assert_eq!(
            serde_json::to_string(&Value::serde(&arr_128).to_json()).unwrap(),
            expected_128
        );

        let expected_capped_arr = format!("{}null{}", "[".repeat(128), "]".repeat(128));
        let arr_129 = DeepArray(129, 7);
        assert_eq!(Value::serde(&arr_129).to_string(), expected_capped_arr);
        assert_eq!(
            serde_json::to_string(&Value::serde(&arr_129)).unwrap(),
            expected_capped_arr
        );

        // Even a 5,000-deep `Serialize` structure streams safely through `Value::Serde`, capping
        // at depth 128 without stack overflow.
        let deep = DeepArray(5_000, 42);
        let streamed = serde_json::to_string(&Value::serde(&deep)).unwrap();
        assert_eq!(streamed, expected_capped_arr);
        let captured = Value::serde(&deep).to_json();
        assert_eq!(
            serde_json::to_string(&captured).unwrap(),
            expected_capped_arr
        );

        // `SerializeMap` and `SerializeStruct` share identical node accounting: a 3,000-entry
        // string-keyed map succeeds (3,001 <= 4,096 nodes) just like a struct of 3,000 fields.
        let big_map: std::collections::BTreeMap<String, u32> =
            (0..3_000u32).map(|i| (format!("k{i}"), i)).collect();
        let captured_map = Value::serde(&big_map).to_json();
        assert_eq!(
            captured_map.as_object().map(serde_json::Map::len),
            Some(3_000)
        );

        // `Value::with_str` works on both `Value::Str` and dynamic `Value::Fmt`.
        let n = 7u32;
        assert_eq!(
            Value::Fmt(format_args!("n={n}")).with_str(str::to_owned),
            Some("n=7".to_owned())
        );
        assert_eq!(Value::Int(1).with_str(str::to_owned), None);

        // `Value::visit` counts nodes consistently.
        struct LeafCount(usize);
        impl ValueVisitor for LeafCount {
            type Error = std::convert::Infallible;
            fn visit_null(&mut self) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
            fn visit_bool(&mut self, _: bool) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
            fn visit_i64(&mut self, _: i64) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
            fn visit_u64(&mut self, _: u64) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
            fn visit_f64(&mut self, _: f64) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
            fn visit_str(&mut self, _: &str) -> Result<(), Self::Error> {
                self.0 += 1;
                Ok(())
            }
            fn visit_seq_start(&mut self, _: Option<usize>) -> Result<(), Self::Error> {
                Ok(())
            }
            fn visit_seq_end(&mut self) -> Result<(), Self::Error> {
                Ok(())
            }
            fn visit_map_start(&mut self, _: Option<usize>) -> Result<(), Self::Error> {
                Ok(())
            }
            fn visit_map_key(&mut self, _: &str) -> Result<(), Self::Error> {
                Ok(())
            }
            fn visit_map_end(&mut self) -> Result<(), Self::Error> {
                Ok(())
            }
        }
        let arr = [Value::Int(1), Value::Str("a"), Value::Bool(true)];
        let mut counter = LeafCount(0);
        let Ok(()) = Value::Array(&arr).visit(&mut counter);
        assert_eq!(counter.0, 3);

        // Interleaved dotted keys hoist only the minimal out-of-order prefix: trailing
        // interpolated strings remain lazy `Value::Fmt` (not formatted when sink discards).
        struct LazyCheckSink {
            saw_fmt: std::sync::atomic::AtomicBool,
        }
        impl Sink for LazyCheckSink {
            fn emit(&self, event: &Event<'_>) {
                if let Some(Value::Fmt(_)) = event.field("error").and_then(|e| e.get("message")) {
                    self.saw_fmt.store(true, Ordering::Relaxed);
                }
            }
        }
        let lazy_sink = Arc::new(LazyCheckSink {
            saw_fmt: std::sync::atomic::AtomicBool::new(false),
        });
        let _lazy_g = Emitter::new(lazy_sink.clone()).attach();
        let err_msg = "timeout";
        let status = 504u16;
        error!(
            "rpc.interleaved_lazy",
            error.r#type = "TimeoutError",
            status = status,
            error.message = "{err_msg}",
        );
        assert!(lazy_sink.saw_fmt.load(Ordering::Relaxed));
    }

    #[test]
    fn test_manual_event_serde_and_streamlined_macro_edges() {
        let minimal: OwnedEvent = serde_json::from_str(
            r#"{"ts":"1970-01-01T00:00:00Z","level":"info","name":"app.ok","extra":{"nested":[1,2]}}"#,
        )
        .unwrap();
        assert_eq!(minimal.ts, Timestamp::UNIX_EPOCH);
        assert_eq!(minimal.level, Level::Info);
        assert_eq!(minimal.name, "app.ok");
        assert!(minimal.resource.is_empty());
        assert!(minimal.baggage.is_empty());
        assert!(minimal.body.is_empty());

        assert!(serde_json::from_str::<OwnedEvent>(r#"{"level":"info","name":"a"}"#).is_err());
        assert!(
            serde_json::from_str::<OwnedEvent>(r#"{"ts":"1970-01-01T00:00:00Z","name":"a"}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<OwnedEvent>(r#"{"ts":"1970-01-01T00:00:00Z","level":"info"}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<OwnedEvent>(
                r#"{"ts":"1970-01-01T00:00:00Z","level":"info","name":"a","name":"b"}"#
            )
            .is_err()
        );

        let short_seq_err = serde_json::from_str::<OwnedEvent>(r#"["1970-01-01T00:00:00Z"]"#)
            .unwrap_err()
            .to_string();
        assert!(
            short_seq_err.contains("struct Event with 6 elements"),
            "{short_seq_err}"
        );

        struct BadDisplay;
        impl fmt::Display for BadDisplay {
            fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> fmt::Result {
                Err(fmt::Error)
            }
        }

        macro_rules! forward_kv {
            ($k:ident, $v:expr) => {
                info!("forwarded.ev", $k = $v)
            };
        }

        let (em, mem) = Emitter::in_memory();
        let _guard = em.attach();
        #[deny(unused_mut)]
        {
            info!("zero.fields");
        }
        let dyn_name = String::from("dynamic.name");
        let bad = BadDisplay;
        let get_temp_str = || String::from("temp-slice");
        info!(
            dyn_name,
            r#type = "raw_ident",
            "r#literal" = r#"{"raw":true}"#,
            bad_fmt = "v={bad}",
            bad_fmt_explicit = format_args!("v={bad}"),
            casted = 7u32 as u64,
            sum = 1u64 + 2,
            temp_ref = get_temp_str().as_str(),
            turbofish = Vec::<(u8, u8)>::new(),
        );
        forward_kv!(r#match, "from_macro");
        warn!("custom.callsite", callsite = "manual");

        let events = mem.snapshot();
        assert_eq!(events.len(), 4);
        assert_eq!(events[0].name, "zero.fields");
        assert!(events[0].body.is_empty());
        assert_eq!(events[1].name, "dynamic.name");
        assert_eq!(
            events[1].field("type").and_then(JsonValue::as_str),
            Some("raw_ident")
        );
        assert_eq!(
            events[1].field("r#literal").and_then(JsonValue::as_str),
            Some(r#"{"raw":true}"#)
        );
        assert!(
            events[1]
                .field("bad_fmt")
                .and_then(JsonValue::as_str)
                .unwrap()
                .contains("serialize error")
        );
        assert!(
            events[1]
                .field("bad_fmt_explicit")
                .and_then(JsonValue::as_str)
                .unwrap()
                .contains("serialize error")
        );
        assert_eq!(
            events[1].field("casted").and_then(JsonValue::as_u64),
            Some(7)
        );
        assert_eq!(events[1].field("sum").and_then(JsonValue::as_u64), Some(3));
        assert_eq!(
            events[1].field("temp_ref").and_then(JsonValue::as_str),
            Some("temp-slice")
        );
        assert_eq!(
            events[1]
                .field("turbofish")
                .and_then(JsonValue::as_array)
                .map(Vec::len),
            Some(0)
        );
        assert_eq!(
            events[2].field("match").and_then(JsonValue::as_str),
            Some("from_macro")
        );
        assert_eq!(
            events[3].field("callsite").and_then(JsonValue::as_str),
            Some("manual")
        );
    }

    #[test]
    fn test_reentrant_memory_sink_macro_hoisting_and_nested_streaming_limits() {
        // 1. `MemorySink` must not deadlock when `Display` reentrantly emits a nested event.
        struct ReentrantDisplay;
        impl fmt::Display for ReentrantDisplay {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                warn!("reentrant.inner");
                f.write_str("outer-text")
            }
        }
        let (em, mem) = Emitter::in_memory();
        {
            let _g = em.attach();
            let d = ReentrantDisplay;
            info!("reentrant.outer", msg = "{d}");
        }
        let re_events = mem.snapshot();
        mem.clear();
        assert_eq!(re_events.len(), 2);
        assert_eq!(re_events[0].name, "reentrant.inner");
        assert_eq!(re_events[1].name, "reentrant.outer");
        assert_eq!(
            re_events[1].field("msg").and_then(JsonValue::as_str),
            Some("outer-text")
        );

        // 2. Interleaved dotted keys preserve borrowing (do not move `String`) and evaluate
        // dynamic name, fields, interpolated strings, and explicit `format_args!` in source order.
        let order = std::cell::RefCell::new(Vec::new());
        let step = |n: u32| {
            order.borrow_mut().push(n);
            n
        };
        let keep_str = String::from("still-owned");
        let make_temp = || String::from("temp-hoisted");
        {
            let _g = em.attach();
            info!(
                {
                    step(0);
                    "hoist.order"
                },
                a.first = step(1),
                borrowed = keep_str,
                temp = make_temp().as_str(),
                fmt_explicit = format_args!("step={}", step(2)),
                a.second = step(3),
            );
        }
        assert_eq!(keep_str, "still-owned");
        assert_eq!(*order.borrow(), vec![0, 1, 2, 3]);
        let hoisted_events = mem.snapshot();
        mem.clear();
        assert_eq!(hoisted_events.len(), 1);
        assert_eq!(
            hoisted_events[0]
                .field("borrowed")
                .and_then(JsonValue::as_str),
            Some("still-owned")
        );
        assert_eq!(
            hoisted_events[0].field("temp").and_then(JsonValue::as_str),
            Some("temp-hoisted")
        );
        assert_eq!(
            hoisted_events[0]
                .field("fmt_explicit")
                .and_then(JsonValue::as_str),
            Some("step=2")
        );

        // 3. Awaited fields (including temporary `.await.as_str()` and indexed non-`Copy`
        // elements `names[idx.await]`) + awaited `format_args!` followed by another `.await` keep
        // the future `Send` and preserve borrowing without moving.
        fn assert_send<T: Send>(_: &T) {}
        let async_owned = String::from("async-owned");
        let names = vec![String::from("indexed-val")];
        let async_fut = async {
            let make_tmp = || String::from("async-tmp");
            let async_str = || async { String::from("async.dyn_name") };
            let v1 = async { 10u32 };
            let v2 = async { 20u32 };
            info!(
                async_str().await.as_str(),
                borrowed = async_owned,
                tmp = make_tmp().as_str(),
                awaited_slice = async_str().await.as_str(),
                indexed = names[async { 0usize }.await],
                msg = format_args!("v1={}", v1.await),
                next = v2.await,
            );
            (async_owned, names)
        }
        .in_scope(em.scope());
        assert_send(&async_fut);
        let (returned_owned, returned_names) = {
            let mut fut = Box::pin(async_fut);
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            match std::future::Future::poll(fut.as_mut(), &mut cx) {
                std::task::Poll::Ready(val) => val,
                std::task::Poll::Pending => panic!("ready async block should resolve immediately"),
            }
        };
        assert_eq!(returned_owned, "async-owned");
        assert_eq!(returned_names, vec!["indexed-val"]);
        let async_events = mem.snapshot();
        mem.clear();
        assert_eq!(async_events.len(), 1);
        assert_eq!(async_events[0].name, "async.dyn_name");
        assert_eq!(
            async_events[0]
                .field("awaited_slice")
                .and_then(JsonValue::as_str),
            Some("async.dyn_name")
        );
        assert_eq!(
            async_events[0].field("indexed").and_then(JsonValue::as_str),
            Some("indexed-val")
        );
        assert_eq!(
            async_events[0].field("msg").and_then(JsonValue::as_str),
            Some("v1=10")
        );
        assert_eq!(
            async_events[0].field("next").and_then(JsonValue::as_u64),
            Some(20)
        );

        // 3b. Hoisted fields drop temporary guards (such as `MutexGuard`) before subsequent fields
        // or `.await`s, and hoisted interpolated strings / `format_args!` fail open on `Display`
        // errors rather than panicking.
        let lock = Mutex::new(7u32);
        {
            let _g = em.attach();
            info!(
                "hoist.mutex_sync",
                a.first = *lock.lock().unwrap(),
                mid = *lock.lock().unwrap(),
                a.second = 9u32,
            );
        }
        let mutex_fut = async {
            let v = async { *lock.lock().unwrap() };
            info!(
                "hoist.mutex_async",
                first = *lock.lock().unwrap(),
                second = v.await,
            );
        }
        .in_scope(em.scope());
        assert_send(&mutex_fut);
        {
            let mut fut = Box::pin(mutex_fut);
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(std::future::Future::poll(fut.as_mut(), &mut cx).is_ready());
        }
        let mutex_events = mem.snapshot();
        mem.clear();
        assert_eq!(mutex_events.len(), 2);
        assert_eq!(
            mutex_events[0].field("mid").and_then(JsonValue::as_u64),
            Some(7)
        );
        assert_eq!(
            mutex_events[1].field("second").and_then(JsonValue::as_u64),
            Some(7)
        );

        struct FailingDisplay;
        impl fmt::Display for FailingDisplay {
            fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> fmt::Result {
                Err(fmt::Error)
            }
        }
        {
            let _g = em.attach();
            let bad = FailingDisplay;
            info!("hoist.bad_display", a.x = 1u32, bad = "v={bad}", a.y = 2u32);
        }
        let bad_fut = async {
            let bad = FailingDisplay;
            let v = async { 1u32 };
            info!(
                "hoist.bad_display_async",
                bad = (format_args!("v={bad}")),
                after = v.await
            );
        }
        .in_scope(em.scope());
        assert_send(&bad_fut);
        {
            let mut fut = Box::pin(bad_fut);
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(std::future::Future::poll(fut.as_mut(), &mut cx).is_ready());
        }
        let bad_events = mem.snapshot();
        mem.clear();
        assert_eq!(bad_events.len(), 2);
        for ev in &bad_events {
            assert!(
                ev.field("bad")
                    .and_then(JsonValue::as_str)
                    .unwrap()
                    .contains("serialize error")
            );
        }

        // 4. Nested `Value::Serde` failures preserve valid sibling fields, composite Serde map
        // keys obey capture bounds, and direct borrowed `Value::Array` enforces
        // `MAX_CAPTURE_NODES` identically across streaming JSON and owned capture.
        struct LeafFail;
        impl serde::Serialize for LeafFail {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("leaf boom"))
            }
        }
        struct HugeKeyMap;
        impl serde::Serialize for HugeKeyMap {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeMap as _;
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry(&vec![0u8; 4_096], &1u8)?;
                map.end()
            }
        }
        let nested_overflow = vec![vec![0u8; 4_096]];
        let huge_borrowed = vec![Value::Int(1); 4_097];
        let err_obj = [
            ("detail", Value::serde(&LeafFail)),
            ("overflow", Value::serde(&nested_overflow)),
            ("code", Value::Uint(500)),
        ];
        let shadowed_obj = [("x", Value::Array(&huge_borrowed)), ("x", Value::Uint(42))];
        let body = [
            ("nested_serde", Value::serde(&nested_overflow)),
            ("huge_array", Value::Array(&huge_borrowed)),
            ("error", Value::Object(&err_obj)),
            ("shadowed", Value::Object(&shadowed_obj)),
            ("huge_key_map", Value::serde(&HugeKeyMap)),
        ];
        let res = Resource::new();
        let bag = Baggage::new();
        let ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Info,
            name: "limits.check",
            resource: &res,
            baggage: &bag,
            body: &body,
        };
        let streamed: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&ev).unwrap()).unwrap();
        let owned_json: serde_json::Value = serde_json::to_value(ev.to_owned()).unwrap();
        assert_eq!(streamed, owned_json);
        assert!(
            streamed["body"]["nested_serde"]
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );
        assert!(
            streamed["body"]["huge_array"]
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );
        assert_eq!(streamed["body"]["error"]["code"], 500);
        assert!(
            streamed["body"]["error"]["detail"]
                .as_str()
                .unwrap()
                .contains("leaf boom")
        );
        assert!(
            streamed["body"]["error"]["overflow"]
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );
        assert_eq!(streamed["body"]["shadowed"]["x"], 42);
        assert!(
            streamed["body"]["huge_key_map"]
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );
    }

    #[test]
    fn test_json_sink_reentrant_writer_and_bounded_serde_edge_cases() {
        use std::cell::Cell;
        use std::io;
        use std::sync::mpsc;

        // 1. Reentrant `observe::warn!` inside a custom `io::Write` must never deadlock `JsonSink`.
        struct ReentrantWriter;
        impl io::Write for ReentrantWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                warn!("writer.reentrant");
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _em = Emitter::new(JsonSink::new(ReentrantWriter)).attach();
            info!("outer.event");
            tx.send(()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(2))
            .expect("reentrant writer must not deadlock JsonSink");
        handle.join().unwrap();

        // 2. Recursive non-string map keys must fail open before exponential string growth.
        struct RecursiveKey(u8);
        impl serde::Serialize for RecursiveKey {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeMap as _;
                if self.0 == 0 {
                    return serializer.serialize_str("abc");
                }
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry(&RecursiveKey(self.0 - 1), &0u8)?;
                map.end()
            }
        }
        let rec_out = Value::serde(&RecursiveKey(16)).to_json();
        assert!(
            rec_out
                .as_str()
                .unwrap()
                .contains("map key exceeded maximum length"),
            "unexpected recursive key output: {rec_out}"
        );

        // 3. Sibling `Value::Serde` items inside `Value::Array` share a single 4,096-node budget.
        struct CountedOverflow(Cell<usize>);
        impl serde::Serialize for CountedOverflow {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq as _;
                let mut seq = serializer.serialize_seq(None)?;
                for i in 0..4_096usize {
                    self.0.set(self.0.get() + 1);
                    seq.serialize_element(&i)?;
                }
                seq.end()
            }
        }
        let ov = CountedOverflow(Cell::new(0));
        let arr = [Value::serde(&ov); 32];
        let arr_out = Value::Array(&arr).to_json();
        assert!(
            ov.0.get() <= 4_096,
            "sibling Value::Serde must share budget, got {} visits",
            ov.0.get()
        );
        assert!(
            arr_out
                .as_str()
                .unwrap()
                .contains("maximum node count of 4096")
        );

        // 4. Recursive `Value::serde` wrapping respects both container depth and call depth.
        struct DeepWrapped<'a>(usize, &'a Cell<usize>);
        impl serde::Serialize for DeepWrapped<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq as _;
                self.1.set(self.1.get() + 1);
                if self.0 == 0 {
                    return serializer.serialize_bool(true);
                }
                let mut seq = serializer.serialize_seq(Some(1))?;
                seq.serialize_element(&Value::serde(&DeepWrapped(self.0 - 1, self.1)))?;
                seq.end()
            }
        }
        let visits = Cell::new(0);
        let deep = DeepWrapped(180, &visits);
        let deep_json = Value::serde(&deep).to_json().to_string();
        assert_eq!(deep_json.matches('[').count(), 128);
        assert!(
            visits.get() <= 130,
            "nested Value::serde must stop at MAX_CAPTURE_DEPTH, visited {}",
            visits.get()
        );

        // 5. Byte-bounded `ValueVisitor` aborts oversized `Value::Serde` on the first chunk.
        struct HugeSerde<'a>(&'a Cell<usize>);
        impl serde::Serialize for HugeSerde<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq as _;
                let mut seq = serializer.serialize_seq(None)?;
                for _ in 0..1_000 {
                    self.0.set(self.0.get() + 1);
                    seq.serialize_element(&"x".repeat(1_024))?;
                }
                seq.end()
            }
        }
        struct ByteCapVisitor(usize);
        impl ValueVisitor for ByteCapVisitor {
            type Error = ();
            fn visit_null(&mut self) -> Result<(), ()> {
                Ok(())
            }
            fn visit_bool(&mut self, _: bool) -> Result<(), ()> {
                Ok(())
            }
            fn visit_i64(&mut self, _: i64) -> Result<(), ()> {
                Ok(())
            }
            fn visit_u64(&mut self, _: u64) -> Result<(), ()> {
                Ok(())
            }
            fn visit_f64(&mut self, _: f64) -> Result<(), ()> {
                Ok(())
            }
            fn visit_str(&mut self, _: &str) -> Result<(), ()> {
                Ok(())
            }
            fn visit_seq_start(&mut self, _: Option<usize>) -> Result<(), ()> {
                Ok(())
            }
            fn visit_seq_end(&mut self) -> Result<(), ()> {
                Ok(())
            }
            fn visit_map_start(&mut self, _: Option<usize>) -> Result<(), ()> {
                Ok(())
            }
            fn visit_map_key(&mut self, _: &str) -> Result<(), ()> {
                Ok(())
            }
            fn visit_map_end(&mut self) -> Result<(), ()> {
                Ok(())
            }
            fn remaining_bytes(&self) -> Option<usize> {
                Some(self.0)
            }
            fn visit_byte_limit_exceeded(&mut self) -> Result<(), ()> {
                Err(())
            }
        }
        let serde_writes = Cell::new(0);
        let huge_serde = HugeSerde(&serde_writes);
        let mut cap_visitor = ByteCapVisitor(320);
        assert_eq!(Value::serde(&huge_serde).visit(&mut cap_visitor), Err(()));
        assert_eq!(
            serde_writes.get(),
            1,
            "byte-bounded ValueVisitor must abort Value::Serde on the first oversized element"
        );

        // 6. Explicit emitter reentry inside `JsonSink`'s `io::Write` must not deadlock.
        let (tx2, rx2) = mpsc::channel();
        let h2 = std::thread::spawn(move || {
            let slot = Arc::new(std::sync::OnceLock::new());
            let slot_c = Arc::clone(&slot);
            struct SharedWriter(Arc<std::sync::OnceLock<Emitter>>);
            impl io::Write for SharedWriter {
                fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                    if let Some(em) = self.0.get() {
                        let res = Resource::new();
                        let bag = Baggage::new();
                        em.emit(&Event {
                            ts: Timestamp::UNIX_EPOCH,
                            level: Level::Warn,
                            name: "explicit.reenter",
                            resource: &res,
                            baggage: &bag,
                            body: &[],
                        });
                    }
                    Ok(buf.len())
                }
                fn flush(&mut self) -> io::Result<()> {
                    Ok(())
                }
            }
            let em = Emitter::new(JsonSink::new(SharedWriter(slot_c)));
            let _ = slot.set(em.clone());
            let _g = em.attach();
            info!("explicit.outer");
            tx2.send(()).unwrap();
        });
        rx2.recv_timeout(Duration::from_secs(2))
            .expect("explicit emitter reentry must not deadlock JsonSink");
        h2.join().unwrap();

        // 7. Recursive `Value::Array(&[Value::serde(&next)]).serialize` stays bounded.
        struct DeepArrayWrap<'a>(usize, &'a Cell<usize>);
        impl serde::Serialize for DeepArrayWrap<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                self.1.set(self.1.get() + 1);
                if self.0 == 0 {
                    return serializer.serialize_bool(true);
                }
                let next = DeepArrayWrap(self.0 - 1, self.1);
                let items = [Value::serde(&next)];
                Value::Array(&items).serialize(serializer)
            }
        }
        let arr_visits = Cell::new(0);
        let deep_arr = DeepArrayWrap(180, &arr_visits);
        let deep_arr_json = Value::serde(&deep_arr).to_json().to_string();
        assert_eq!(deep_arr_json.matches('[').count(), 128);
        assert!(
            arr_visits.get() <= 130,
            "nested Value::Array(&[Value::serde]) must stop at MAX_CAPTURE_DEPTH, got {}",
            arr_visits.get()
        );

        // 8. `collect_str` and nested `Value::Fmt` inside custom `Serialize` honor byte budgets.
        struct HugeDisplay<'a>(&'a Cell<usize>);
        impl std::fmt::Display for HugeDisplay<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                for _ in 0..1_000 {
                    self.0.set(self.0.get() + 1);
                    f.write_str(&"y".repeat(1_024))?;
                }
                Ok(())
            }
        }
        struct CollectStrSer<'a>(&'a Cell<usize>);
        impl serde::Serialize for CollectStrSer<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(&HugeDisplay(self.0))
            }
        }
        struct NestedFmtSer<'a>(&'a Cell<usize>);
        impl serde::Serialize for NestedFmtSer<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let d = HugeDisplay(self.0);
                Value::Fmt(format_args!("{d}")).serialize(serializer)
            }
        }
        let c_writes = Cell::new(0);
        let mut cap1 = ByteCapVisitor(320);
        assert_eq!(
            Value::serde(&CollectStrSer(&c_writes)).visit(&mut cap1),
            Err(())
        );
        assert_eq!(c_writes.get(), 1);

        let f_writes = Cell::new(0);
        let mut cap2 = ByteCapVisitor(320);
        assert_eq!(
            Value::serde(&NestedFmtSer(&f_writes)).visit(&mut cap2),
            Err(())
        );
        assert_eq!(f_writes.get(), 1);

        // 9. Reentrant event emitted inside custom `Serialize` preserves fail-open capture on
        // `JsonSink` (does not consume outer `DIRECT_BOUNDED_SER` flag).
        struct FailingInner;
        impl serde::Serialize for FailingInner {
            fn serialize<S: serde::Serializer>(&self, _s: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("inner fail"))
            }
        }
        struct ReentrantSer(Emitter);
        impl serde::Serialize for ReentrantSer {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let _g = self.0.attach();
                info!("inner.event", bad = Value::serde(&FailingInner));
                serializer.serialize_str("outer_ok")
            }
        }
        #[derive(Clone, Default)]
        struct SharedBuf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl io::Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let inner_buf = SharedBuf::default();
        let inner_em = Emitter::new(JsonSink::new(inner_buf.clone()));
        let outer_json = Value::serde(&ReentrantSer(inner_em)).to_json();
        assert_eq!(outer_json, JsonValue::String("outer_ok".to_owned()));
        let inner_line = String::from_utf8(inner_buf.0.lock().unwrap().clone()).unwrap();
        let inner_parsed: JsonValue = serde_json::from_str(inner_line.trim()).unwrap();
        assert_eq!(inner_parsed["name"], "inner.event");
        assert!(
            inner_parsed["body"]["bad"]
                .as_str()
                .unwrap()
                .contains("inner fail")
        );

        // 10. Huge string map keys fail open under `MAX_MAP_KEY_BYTES`.
        struct HugeStrKeyMap;
        impl serde::Serialize for HugeStrKeyMap {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeMap as _;
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry(&"k".repeat(10_000), &1u8)?;
                map.end()
            }
        }
        assert!(
            Value::serde(&HugeStrKeyMap)
                .to_json()
                .as_str()
                .unwrap()
                .contains("map key exceeded maximum length")
        );

        // 11. `serde_json/arbitrary_precision` private number struct preserves JSON number type.
        struct ArbitraryPrecisionNum;
        impl serde::Serialize for ArbitraryPrecisionNum {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStruct as _;
                let mut st = serializer.serialize_struct("$serde_json::private::Number", 1)?;
                st.serialize_field("$serde_json::private::Number", "42")?;
                st.end()
            }
        }
        assert_eq!(
            Value::serde(&ArbitraryPrecisionNum).to_json(),
            JsonValue::from(42)
        );
    }
}
