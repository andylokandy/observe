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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use observe::Context;
use observe::Fields;
use observe::Level;
use observe::Value;
use serde_json::Value as JsonValue;
use tracing_core::Dispatch;
use tracing_core::Interest;
use tracing_core::Metadata;
use tracing_core::Subscriber;
use tracing_core::dispatcher::SetGlobalDefaultError;
use tracing_core::field::Field;
use tracing_core::field::Visit;
use tracing_core::span;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer;
use tracing_subscriber::layer::Filter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;

#[derive(Debug, Clone, Copy)]
pub struct TracingBridge {
    max_level: Level,
    capture_span_fields: bool,
}

impl Default for TracingBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl TracingBridge {
    pub const fn new() -> Self {
        Self {
            max_level: Level::Info,
            capture_span_fields: true,
        }
    }

    pub const fn with_max_level(mut self, level: Level) -> Self {
        self.max_level = level;
        self
    }

    pub const fn with_span_fields(mut self, capture: bool) -> Self {
        self.capture_span_fields = capture;
        self
    }

    pub fn layer<S>(self) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + 'static,
    {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        BridgeLayer {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            config: self,
        }
        .with_filter(self)
    }

    pub fn install(self) -> Result<(), SetGlobalDefaultError> {
        let subscriber = tracing_subscriber::registry().with(self.layer());
        tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
    }

    fn accepts(&self, meta: &Metadata<'_>) -> bool {
        map_level(*meta.level()) <= self.max_level && (self.capture_span_fields || !meta.is_span())
    }
}

impl<S> Filter<S> for TracingBridge {
    fn enabled(&self, meta: &Metadata<'_>, _ctx: &layer::Context<'_, S>) -> bool {
        self.accepts(meta) && Context::current_if_enabled(Some(map_level(*meta.level()))).is_some()
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        if self.accepts(meta) {
            Interest::sometimes()
        } else {
            Interest::never()
        }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(match self.max_level {
            Level::Error => LevelFilter::ERROR,
            Level::Warn => LevelFilter::WARN,
            Level::Info => LevelFilter::INFO,
            Level::Debug => LevelFilter::TRACE,
        })
    }
}

#[derive(Default)]
struct Recorded(BTreeMap<&'static str, JsonValue>);

impl Visit for Recorded {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        let value = serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into());
        self.0.insert(field.name(), value);
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        let value = serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into());
        self.0.insert(field.name(), value);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name(), value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.0.insert(field.name(), value.to_string().into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}").into());
    }
}

struct Keys(Vec<&'static str>);

impl Visit for Keys {
    fn record_debug(&mut self, field: &Field, _: &dyn fmt::Debug) {
        self.0.push(field.name());
    }
}

struct SpanFields {
    owner: u64,
    values: Recorded,
}

struct BridgeLayer {
    id: u64,
    config: TracingBridge,
}

impl<S> Layer<S> for BridgeLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if !self.config.accepts(attrs.metadata())
            || Context::current_if_enabled(Some(map_level(*attrs.metadata().level()))).is_none()
            || span.extensions().get::<SpanFields>().is_some()
        {
            return;
        }
        let mut values = Recorded::default();
        attrs.record(&mut values);
        let mut extensions = span.extensions_mut();
        if extensions.get_mut::<SpanFields>().is_none() {
            extensions.insert(SpanFields {
                owner: self.id,
                values,
            });
        }
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if !self.config.accepts(span.metadata())
            || span
                .extensions()
                .get::<SpanFields>()
                .is_some_and(|fields| fields.owner != self.id)
        {
            return;
        }
        if Context::current_if_enabled(Some(map_level(*span.metadata().level()))).is_none() {
            let mut keys = Keys(Vec::new());
            values.record(&mut keys);
            if let Some(fields) = span.extensions_mut().get_mut::<SpanFields>()
                && fields.owner == self.id
            {
                for key in keys.0 {
                    fields.values.0.remove(key);
                }
            }
            return;
        }
        let mut delta = Recorded::default();
        values.record(&mut delta);
        let mut extensions = span.extensions_mut();
        if let Some(fields) = extensions.get_mut::<SpanFields>() {
            if fields.owner == self.id {
                fields.values.0.append(&mut delta.0);
            }
        } else {
            extensions.insert(SpanFields {
                owner: self.id,
                values: delta,
            });
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, ctx: layer::Context<'_, S>) {
        let meta = event.metadata();
        let level = map_level(*meta.level());
        if level > self.config.max_level {
            return;
        }
        let Some(context) = Context::current_if_enabled(Some(level)) else {
            return;
        };

        let mut values = Recorded::default();
        if self.config.capture_span_fields
            && let Some(scope) = ctx.event_scope(event)
        {
            for span in scope.from_root() {
                if !self.config.accepts(span.metadata()) {
                    continue;
                }
                let extensions = span.extensions();
                if let Some(fields) = extensions.get::<SpanFields>() {
                    for (&key, value) in &fields.values.0 {
                        if key != "message" {
                            values.0.insert(key, value.clone());
                        }
                    }
                }
            }
        }
        event.record(&mut values);
        if level <= Level::Warn
            && let Some((file, line)) = meta.file().zip(meta.line())
        {
            values
                .0
                .entry("callsite")
                .or_insert_with(|| serde_json::json!({ "file": file, "line": line }));
        }
        let body = values
            .0
            .iter()
            .map(|(&k, v)| (k, v as Value<'_>))
            .collect::<Vec<_>>();
        let name = match raw_event_name(meta) {
            "" => Cow::Borrowed("tracing.event"),
            name if name.contains("::") => Cow::Owned(name.replace("::", ".")),
            name => Cow::Borrowed(name),
        };
        context.emit(&name, Some(level), Fields(&body));
    }
}

const fn map_level(level: tracing_core::Level) -> Level {
    match level {
        tracing_core::Level::ERROR => Level::Error,
        tracing_core::Level::WARN => Level::Warn,
        tracing_core::Level::INFO => Level::Info,
        tracing_core::Level::DEBUG | tracing_core::Level::TRACE => Level::Debug,
    }
}

fn is_generated_event_name(name: &str, meta: &Metadata<'_>) -> bool {
    let Some(rest) = name.strip_prefix("event ") else {
        return false;
    };
    let (Some(file), Some(line)) = (meta.file(), meta.line()) else {
        return false;
    };
    let Some(line_str) = rest.strip_prefix(file).and_then(|s| s.strip_prefix(':')) else {
        return false;
    };
    !line_str.is_empty() && line_str.parse::<u32>().ok() == Some(line)
}

fn raw_event_name<'a>(meta: &'a Metadata<'a>) -> &'a str {
    let name = meta.name();
    if !name.is_empty() && !is_generated_event_name(name, meta) {
        name
    } else {
        meta.target()
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::PoisonError;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use observe::Emitter;
    use observe::Event;
    use observe::Level;
    use observe::MemorySink;
    use observe::Sink;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    static TRACING_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_tracing_bridge_forwards_events_span_fields_and_short_circuits_debug() {
        let _tracing_lock = TRACING_TEST_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mem = MemorySink::new();
        let emitter = Emitter::builder()
            .resource("service", "api")
            .logs(Level::Debug, mem.clone())
            .build();
        emitter.context().with("request_id", "req-tr-1").run(|| {
            let debug_evals = AtomicUsize::new(0);
            let sub = tracing_subscriber::registry().with(TracingBridge::new().layer());
            tracing::subscriber::with_default(sub, || {
                let outer = tracing::info_span!(
                    "http_request",
                    method = "POST",
                    path = "/v1/orders",
                    status = tracing::field::Empty,
                );
                let _enter = outer.enter();
                outer.record("status", 200u64);
                tracing::info!(target: "hyper::client", upstream = "inventory", "upstream ok");
                tracing::warn!(target: "sqlx::pool", waited_ms = 12u64, "slow acquire");
                tracing::debug!(
                    target: "hyper::client",
                    evals = debug_evals.fetch_add(1, Ordering::Relaxed),
                    "short-circuited at callsite"
                );
            });

            assert_eq!(debug_evals.load(Ordering::Relaxed), 0);

            let events = mem.snapshot();
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].name, "hyper.client");
            assert_eq!(events[0].level, Some(Level::Info));
            assert_eq!(events[0].resource.get("service"), Some("api"));
            assert_eq!(events[0].context.get("request_id"), Some("req-tr-1"));
            assert_eq!(
                events[0].body.get("method").and_then(JsonValue::as_str),
                Some("POST")
            );
            assert_eq!(
                events[0].body.get("path").and_then(JsonValue::as_str),
                Some("/v1/orders")
            );
            assert_eq!(
                events[0].body.get("status").and_then(JsonValue::as_u64),
                Some(200)
            );
            assert_eq!(
                events[0].body.get("upstream").and_then(JsonValue::as_str),
                Some("inventory")
            );
            assert_eq!(
                events[0].body.get("message").and_then(JsonValue::as_str),
                Some("upstream ok")
            );

            assert_eq!(events[1].name, "sqlx.pool");
            assert_eq!(events[1].level, Some(Level::Warn));
            assert_eq!(
                events[1].body.get("method").and_then(JsonValue::as_str),
                Some("POST")
            );
            let callsite = events[1].body.get("callsite").unwrap();
            assert!(callsite.get("file").and_then(JsonValue::as_str).is_some());
            assert!(callsite.get("line").and_then(JsonValue::as_u64).is_some());

            mem.clear();
            let debug_sub = tracing_subscriber::registry().with(
                TracingBridge::new()
                    .with_max_level(Level::Debug)
                    .with_span_fields(false)
                    .layer(),
            );
            tracing::subscriber::with_default(debug_sub, || {
                let _span = tracing::info_span!("ignored_span", secret_span_field = "no").entered();
                tracing::debug!(target: "hyper::client", detail = "verbose");
                Context::default().run(|| tracing::error!(target: "hyper::client", "suppressed"));
            });
            let after = mem.snapshot();
            assert_eq!(after.len(), 1);
            assert_eq!(after[0].level, Some(Level::Debug));
            assert_eq!(after[0].body.get("secret_span_field"), None);
            assert_eq!(
                after[0].body.get("detail").and_then(JsonValue::as_str),
                Some("verbose")
            );
        });
    }

    #[test]
    fn test_noop_first_call_and_sibling_layers_in_both_orders() {
        let _tracing_lock = TRACING_TEST_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        #[derive(Debug)]
        struct TestErr(&'static str);
        impl fmt::Display for TestErr {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.0)
            }
        }
        impl std::error::Error for TestErr {}

        struct SiblingCounter {
            spans: Arc<AtomicUsize>,
            events: Arc<AtomicUsize>,
        }
        impl<S: Subscriber> Layer<S> for SiblingCounter {
            fn on_new_span(
                &self,
                _attrs: &tracing_core::span::Attributes<'_>,
                _id: &tracing_core::span::Id,
                _ctx: layer::Context<'_, S>,
            ) {
                self.spans.fetch_add(1, Ordering::Relaxed);
            }

            fn on_event(&self, _event: &tracing_core::Event<'_>, _ctx: layer::Context<'_, S>) {
                self.events.fetch_add(1, Ordering::Relaxed);
            }
        }

        struct ExactNameSink {
            expected: &'static str,
            mem: Arc<MemorySink>,
        }
        impl Sink for ExactNameSink {
            fn emit(&self, event: &Event<'_>) {
                if event.name == self.expected {
                    self.mem.emit(event);
                }
            }
        }

        fn run_scenario(
            sub: impl Subscriber + Send + Sync + 'static,
            spans: &AtomicUsize,
            sibling_events: &AtomicUsize,
        ) {
            let mem = Arc::new(MemorySink::new());
            let exact_emitter = Emitter::builder()
                .logs(
                    Level::Info,
                    ExactNameSink {
                        expected: "db.pool",
                        mem: mem.clone(),
                    },
                )
                .build();
            let err = TestErr("timeout");

            fn emit_reusable_callsite(err: &TestErr) {
                tracing::info!(target: "db::pool", error = %err, "reusable");
            }

            tracing::subscriber::with_default(sub, || {
                Context::default().run(|| {
                    emit_reusable_callsite(&err);
                });
                exact_emitter.context().run(|| {
                    emit_reusable_callsite(&err);
                    tracing::error!(
                        target: "db::pool",
                        error = &err as &(dyn std::error::Error + 'static),
                        "dyn error"
                    );
                    let _span = tracing::debug_span!("sibling_debug_span").entered();
                    tracing::debug!(target: "db::pool", "debug for sibling only");
                });
            });

            assert_eq!(spans.load(Ordering::Relaxed), 1);
            assert_eq!(sibling_events.load(Ordering::Relaxed), 4);

            let recorded = mem.snapshot();
            assert_eq!(recorded.len(), 2);
            for ev in &recorded {
                assert_eq!(ev.name, "db.pool");
                assert_eq!(
                    ev.body.get("error").and_then(JsonValue::as_str),
                    Some("timeout")
                );
            }
        }

        let spans_a = Arc::new(AtomicUsize::new(0));
        let events_a = Arc::new(AtomicUsize::new(0));
        let sub_a = tracing_subscriber::registry()
            .with(TracingBridge::new().with_span_fields(false).layer())
            .with(SiblingCounter {
                spans: spans_a.clone(),
                events: events_a.clone(),
            });
        run_scenario(sub_a, &spans_a, &events_a);

        let spans_b = Arc::new(AtomicUsize::new(0));
        let events_b = Arc::new(AtomicUsize::new(0));
        let sub_b = tracing_subscriber::registry()
            .with(SiblingCounter {
                spans: spans_b.clone(),
                events: events_b.clone(),
            })
            .with(TracingBridge::new().with_span_fields(false).layer());
        run_scenario(sub_b, &spans_b, &events_b);
    }

    #[test]
    fn test_reentrant_record_nested_event_ceiling_and_stacked_bridges() {
        let _tracing_lock = TRACING_TEST_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        struct LoggingDebug;
        impl fmt::Debug for LoggingDebug {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                tracing::info!(target: "inner::fmt", "event emitted during span.record");
                f.write_str("logged-val")
            }
        }

        struct NoopSibling;
        impl<S: Subscriber> Layer<S> for NoopSibling {}

        let mem = MemorySink::new();
        let emitter = Emitter::builder().logs(Level::Debug, mem.clone()).build();
        emitter.context().run(|| {
            let sub = tracing_subscriber::registry()
                .with(TracingBridge::new().layer())
                .with(NoopSibling);
            tracing::subscriber::with_default(sub, || {
                let span = tracing::info_span!("req", x = tracing::field::Empty);
                let _enter = span.enter();
                span.record("x", tracing::field::debug(&LoggingDebug));
                tracing::info!(target: "outer::after", "after record");

                tracing::debug!(
                    target: "outer::debug",
                    v = {
                        tracing::info!(target: "inner::nested", "nested info");
                        5u64
                    },
                    "outer debug must remain filtered"
                );
            });

            let events = mem.snapshot();
            let names: Vec<&str> = events.iter().map(|e| e.name.as_str()).collect();
            assert_eq!(names, vec!["inner.fmt", "outer.after", "inner.nested"]);
            assert_eq!(
                events[1].body.get("x").and_then(JsonValue::as_str),
                Some("logged-val")
            );

            mem.clear();
            let stacked = tracing_subscriber::registry()
                .with(TracingBridge::new().layer())
                .with(TracingBridge::new().with_max_level(Level::Debug).layer());
            tracing::subscriber::with_default(stacked, || {
                let _span = tracing::info_span!("top", x = 1u64).entered();
                let _dbg = tracing::debug_span!("dbg", y = 2u64).entered();
                tracing::info!(target: "stacked::ev", "ok");
            });
            let stacked_events = mem.snapshot();
            assert_eq!(stacked_events.len(), 2);
            assert!(stacked_events.iter().any(|e| {
                e.body.get("x").and_then(JsonValue::as_u64) == Some(1) && e.body.get("y").is_none()
            }));
            assert!(stacked_events.iter().any(|e| {
                e.body.get("x").and_then(JsonValue::as_u64) == Some(1)
                    && e.body.get("y").and_then(JsonValue::as_u64) == Some(2)
            }));

            struct CountingField<'a>(&'a AtomicUsize);
            impl fmt::Debug for CountingField<'_> {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    self.0.fetch_add(1, Ordering::Relaxed);
                    f.write_str("counted")
                }
            }

            mem.clear();
            let fmt_count = AtomicUsize::new(0);
            let emit_probe_span_and_named_events = || {
                let s = tracing::info_span!(
                    "probe_span",
                    tracked = ?CountingField(&fmt_count),
                    late = tracing::field::Empty,
                    active_late = tracing::field::Empty
                );
                let _e = s.enter();
                Context::default().run(|| {
                    s.record("late", tracing::field::debug(&CountingField(&fmt_count)));
                });
                s.record(
                    "active_late",
                    tracing::field::debug(&CountingField(&fmt_count)),
                );
                tracing::info!(name: "order.created", target: "shop::orders", id = 1u64);
                tracing::info!(name: "event received", target: "shop::orders", id = 2u64);
            };

            let stacked_probe = tracing_subscriber::registry()
                .with(TracingBridge::new().layer())
                .with(TracingBridge::new().with_max_level(Level::Debug).layer());
            tracing::subscriber::with_default(stacked_probe, || {
                Context::default().run(|| {
                    emit_probe_span_and_named_events();
                });
                assert_eq!(
                    fmt_count.load(Ordering::Relaxed),
                    0,
                    "noop emitter must suppress span field formatting"
                );
                emit_probe_span_and_named_events();
            });
            assert_eq!(
                fmt_count.load(Ordering::Relaxed),
                2,
                "stacked bridges must format both on_new_span and active on_record fields only once"
            );
            let named = mem.snapshot();
            assert!(named.iter().any(|e| e.name == "order.created"
                && e.body.get("tracked").and_then(JsonValue::as_str) == Some("counted")
                && e.body.get("active_late").and_then(JsonValue::as_str) == Some("counted")
                && e.body.get("late").is_none()));
            assert!(named.iter().any(|e| e.name == "event received"
                && e.body.get("tracked").and_then(JsonValue::as_str) == Some("counted")
                && e.body.get("active_late").and_then(JsonValue::as_str) == Some("counted")
                && e.body.get("late").is_none()));
        });
    }

    #[test]
    fn test_noop_record_invalidates_cached_span_field_without_formatting() {
        let _tracing_lock = TRACING_TEST_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        struct CountingDebug<'a> {
            value: &'static str,
            calls: &'a AtomicUsize,
        }

        impl fmt::Debug for CountingDebug<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.calls.fetch_add(1, Ordering::Relaxed);
                f.write_str(self.value)
            }
        }

        let mem = MemorySink::new();
        let emitter = Emitter::builder().logs(Level::Debug, mem.clone()).build();
        emitter.context().run(|| {
            let fmt_calls = AtomicUsize::new(0);

            let sub = tracing_subscriber::registry().with(TracingBridge::new().layer());
            tracing::subscriber::with_default(sub, || {
                let span = tracing::info_span!("checkout", order = "A", keep = "yes");
                let _enter = span.enter();

                Context::default().run(|| {
                    span.record(
                        "order",
                        tracing::field::debug(&CountingDebug {
                            value: "B",
                            calls: &fmt_calls,
                        }),
                    );
                });
                assert_eq!(
                    fmt_calls.load(Ordering::Relaxed),
                    0,
                    "suppressed noop record must not invoke Debug::fmt"
                );

                tracing::info!(target: "shop::orders", "after noop record");
            });

            let events = mem.snapshot();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].name, "shop.orders");
            assert_eq!(
                events[0].body.get("keep").and_then(JsonValue::as_str),
                Some("yes")
            );
            assert_eq!(events[0].body.get("order"), None);
        });
    }
}
