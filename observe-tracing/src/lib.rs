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

//! Input adapter bridging `tracing` events (and optional enclosing span fields) from third-party
//! Rust async crates (`hyper`, `reqwest`, `tonic`, `tower`, `sqlx`, etc.) into the active
//! [`observe::Emitter`] with automatic [`observe::Baggage`] correlation.
//!
//! Uses `tracing_subscriber` per-layer filtering ([`TracingBridge::layer`] /
//! [`TracingBridge::install`]) so verbose third-party `debug!`/`trace!` streams short-circuit at
//! the callsite via `max_level_hint()` and `Interest::never()` while keeping sibling layers on the
//! same subscriber stack completely undisturbed.

use std::cell::Cell;
use std::fmt;
use std::fmt::Write as _;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use observe::Emitter;
use observe::Event;
use observe::Level;
use observe::Resource;
use observe::Scope;
use observe::Timestamp;
use observe::Value;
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
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::Filter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;

const STACK_FIELDS: usize = 16;

thread_local! {
    static IN_TRACING_BRIDGE: Cell<bool> = const { Cell::new(false) };
}

struct ReentrancyGuard;

impl ReentrancyGuard {
    fn try_enter() -> Option<Self> {
        let entered = IN_TRACING_BRIDGE
            .try_with(|flag| {
                if flag.get() {
                    false
                } else {
                    flag.set(true);
                    true
                }
            })
            .unwrap_or(false);
        if entered { Some(Self) } else { None }
    }
}

impl Drop for ReentrancyGuard {
    fn drop(&mut self) {
        let _ = IN_TRACING_BRIDGE.try_with(|flag| flag.set(false));
    }
}

/// Configuration builder for forwarding third-party `tracing` events into the active
/// [`observe::Emitter`].
///
/// - Defaults its severity ceiling to [`Level::Info`] so verbose third-party `debug!`/`trace!`
///   callsites (such as `hyper`/`h2`/`rustls`) short-circuit statically at the callsite.
/// - Captures enclosing `tracing` span fields by default (`with_span_fields(true)`) so context
///   attached to spans by `axum`, `tower-http`, `tonic`, or `sqlx` is preserved on forwarded events
///   without creating stateful Observe spans.
/// - Uses per-layer filtering (`Layer::with_filter`) so sibling layers on the same
///   `tracing_subscriber::Registry` continue receiving all spans and events undisturbed, and
///   dynamic [`observe::Emitter::noop`] suppression never poisons callsites.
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
    /// Creates a [`TracingBridge`] with default ceiling [`Level::Info`] and span field capture
    /// enabled.
    pub const fn new() -> Self {
        Self {
            max_level: Level::Info,
            capture_span_fields: true,
        }
    }

    /// Configures the maximum [`Level`] accepted by this bridge (defaults to [`Level::Info`]).
    pub const fn with_max_level(mut self, level: Level) -> Self {
        self.max_level = level;
        self
    }

    /// Controls whether fields recorded on enclosing `tracing` spans are copied into forwarded
    /// [`observe::Event`] bodies (defaults to `true`).
    ///
    /// Setting `false` disables span tracking with `Interest::never()`, avoiding span storage
    /// overhead when only standalone `tracing` events are needed.
    pub const fn with_span_fields(mut self, capture: bool) -> Self {
        self.capture_span_fields = capture;
        self
    }

    /// Builds a per-layer-filtered [`tracing_subscriber::Layer`] for composing onto a
    /// [`tracing_subscriber::Registry`] alongside other layers.
    pub fn layer<S>(self) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + 'static,
    {
        static NEXT_LAYER_ID: AtomicU64 = AtomicU64::new(1);

        let filter = BridgeFilter {
            max_level: self.max_level,
            capture_span_fields: self.capture_span_fields,
        };
        BridgeLayer {
            layer_id: NEXT_LAYER_ID.fetch_add(1, Ordering::Relaxed),
            max_level: self.max_level,
            capture_span_fields: self.capture_span_fields,
        }
        .with_filter(filter)
    }

    /// Installs this bridge as the process-wide `tracing` subscriber without touching the global
    /// `log` logger (allowing side-by-side use with `observe-log::LogBridge` even if Cargo feature
    /// unification enables `tracing-subscriber/tracing-log`).
    ///
    /// # Errors
    ///
    /// Returns [`SetGlobalDefaultError`] if a global `tracing` subscriber has already been
    /// installed.
    pub fn install(self) -> Result<(), SetGlobalDefaultError> {
        let subscriber = tracing_subscriber::registry().with(self.layer());
        tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
    }
}

enum SpanVal {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    String(String),
}

struct SpanFields {
    owner_layer_id: u64,
    fields: Vec<(&'static str, SpanVal)>,
}

impl SpanFields {
    fn with_capacity(owner_layer_id: u64, cap: usize) -> Self {
        Self {
            owner_layer_id,
            fields: Vec::with_capacity(cap),
        }
    }

    fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    fn upsert(&mut self, key: &'static str, value: SpanVal) {
        if let Some(existing) = self.fields.iter_mut().find(|(k, _)| *k == key) {
            existing.1 = value;
        } else {
            self.fields.push((key, value));
        }
    }
}

struct SpanVisitor<'a> {
    target: &'a mut SpanFields,
}

impl Visit for SpanVisitor<'_> {
    fn record_f64(&mut self, field: &Field, value: f64) {
        let v = if value.is_finite() {
            SpanVal::Float(value)
        } else {
            SpanVal::Null
        };
        self.target.upsert(field.name(), v);
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.target.upsert(field.name(), SpanVal::Int(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.target.upsert(field.name(), SpanVal::Uint(value));
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        let v = if let Ok(i) = i64::try_from(value) {
            SpanVal::Int(i)
        } else if let Ok(u) = u64::try_from(value) {
            SpanVal::Uint(u)
        } else {
            SpanVal::String(value.to_string())
        };
        self.target.upsert(field.name(), v);
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        let v = match u64::try_from(value) {
            Ok(u) => SpanVal::Uint(u),
            Err(_) => SpanVal::String(value.to_string()),
        };
        self.target.upsert(field.name(), v);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.target.upsert(field.name(), SpanVal::Bool(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.target
            .upsert(field.name(), SpanVal::String(value.to_owned()));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.target
            .upsert(field.name(), SpanVal::String(value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.target
            .upsert(field.name(), SpanVal::String(format!("{value:?}")));
    }
}

/// Contiguous stack-first text arena storing copied tracing field strings as `(start, end)` byte
/// ranges so typical events incur zero heap allocations.
struct TextArena {
    buf: [u8; 256],
    len: usize,
    heap: String,
}

impl TextArena {
    const fn new() -> Self {
        Self {
            buf: [0u8; 256],
            len: 0,
            heap: String::new(),
        }
    }

    fn len(&self) -> usize {
        if self.heap.is_empty() {
            self.len
        } else {
            self.heap.len()
        }
    }

    fn as_str(&self) -> &str {
        if self.heap.is_empty() {
            std::str::from_utf8(&self.buf[..self.len]).expect("TextArena only stores valid UTF-8")
        } else {
            self.heap.as_str()
        }
    }

    fn push_str(&mut self, s: &str) -> (usize, usize) {
        let start = self.len();
        let _ = self.write_str(s);
        (start, self.len())
    }

    fn push_fmt(&mut self, args: fmt::Arguments<'_>) -> (usize, usize) {
        let start = self.len();
        let _ = fmt::write(self, args);
        (start, self.len())
    }
}

impl fmt::Write for TextArena {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if self.heap.is_empty() {
            let bytes = s.as_bytes();
            if self.len + bytes.len() <= self.buf.len() {
                self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
                self.len += bytes.len();
                return Ok(());
            }
            self.heap.reserve(self.len + bytes.len());
            let prefix = std::str::from_utf8(&self.buf[..self.len])
                .expect("TextArena only stores valid UTF-8");
            self.heap.push_str(prefix);
        }
        self.heap.push_str(s);
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum FieldVal {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Text(usize, usize),
}

impl FieldVal {
    fn resolve(self, arena: &TextArena) -> Value<'_> {
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Bool(b),
            Self::Int(i) => Value::Int(i),
            Self::Uint(u) => Value::Uint(u),
            Self::Float(f) => Value::Float(f),
            Self::Text(start, end) => Value::Str(&arena.as_str()[start..end]),
        }
    }
}

struct EventCollector {
    stack: [(&'static str, FieldVal); STACK_FIELDS],
    stack_len: usize,
    heap: Vec<(&'static str, FieldVal)>,
    arena: TextArena,
}

impl EventCollector {
    const fn new() -> Self {
        Self {
            stack: [("", FieldVal::Null); STACK_FIELDS],
            stack_len: 0,
            heap: Vec::new(),
            arena: TextArena::new(),
        }
    }

    fn entries(&self) -> &[(&'static str, FieldVal)] {
        if self.heap.is_empty() {
            &self.stack[..self.stack_len]
        } else {
            &self.heap
        }
    }

    fn contains_key(&self, key: &str) -> bool {
        self.entries().iter().any(|&(k, _)| k == key)
    }

    fn upsert(&mut self, key: &'static str, val: FieldVal) {
        if self.heap.is_empty() {
            if let Some(pos) = self.stack[..self.stack_len]
                .iter()
                .position(|&(k, _)| k == key)
            {
                self.stack[pos].1 = val;
                return;
            }
            if self.stack_len < STACK_FIELDS {
                self.stack[self.stack_len] = (key, val);
                self.stack_len += 1;
                return;
            }
            self.heap.reserve(STACK_FIELDS * 2);
            self.heap.extend_from_slice(&self.stack[..self.stack_len]);
        } else if let Some(pos) = self.heap.iter().position(|&(k, _)| k == key) {
            self.heap[pos].1 = val;
            return;
        }
        self.heap.push((key, val));
    }

    fn upsert_span_val(&mut self, key: &'static str, val: &SpanVal) {
        let mapped = match val {
            SpanVal::Null => FieldVal::Null,
            SpanVal::Bool(b) => FieldVal::Bool(*b),
            SpanVal::Int(i) => FieldVal::Int(*i),
            SpanVal::Uint(u) => FieldVal::Uint(*u),
            SpanVal::Float(f) => FieldVal::Float(*f),
            SpanVal::String(s) => {
                let (a, b) = self.arena.push_str(s.as_str());
                FieldVal::Text(a, b)
            }
        };
        self.upsert(key, mapped);
    }
}

impl Visit for EventCollector {
    fn record_f64(&mut self, field: &Field, value: f64) {
        let v = if value.is_finite() {
            FieldVal::Float(value)
        } else {
            FieldVal::Null
        };
        self.upsert(field.name(), v);
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.upsert(field.name(), FieldVal::Int(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.upsert(field.name(), FieldVal::Uint(value));
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        let v = if let Ok(i) = i64::try_from(value) {
            FieldVal::Int(i)
        } else if let Ok(u) = u64::try_from(value) {
            FieldVal::Uint(u)
        } else {
            let (a, b) = self.arena.push_fmt(format_args!("{value}"));
            FieldVal::Text(a, b)
        };
        self.upsert(field.name(), v);
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        let v = match u64::try_from(value) {
            Ok(u) => FieldVal::Uint(u),
            Err(_) => {
                let (a, b) = self.arena.push_fmt(format_args!("{value}"));
                FieldVal::Text(a, b)
            }
        };
        self.upsert(field.name(), v);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.upsert(field.name(), FieldVal::Bool(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let (a, b) = self.arena.push_str(value);
        self.upsert(field.name(), FieldVal::Text(a, b));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        let (a, b) = self.arena.push_fmt(format_args!("{value}"));
        self.upsert(field.name(), FieldVal::Text(a, b));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let (a, b) = self.arena.push_fmt(format_args!("{value:?}"));
        self.upsert(field.name(), FieldVal::Text(a, b));
    }
}

#[derive(Default)]
struct KeyCollectVisitor {
    keys: Vec<&'static str>,
}

impl Visit for KeyCollectVisitor {
    fn record_f64(&mut self, field: &Field, _value: f64) {
        self.keys.push(field.name());
    }

    fn record_i64(&mut self, field: &Field, _value: i64) {
        self.keys.push(field.name());
    }

    fn record_u64(&mut self, field: &Field, _value: u64) {
        self.keys.push(field.name());
    }

    fn record_i128(&mut self, field: &Field, _value: i128) {
        self.keys.push(field.name());
    }

    fn record_u128(&mut self, field: &Field, _value: u128) {
        self.keys.push(field.name());
    }

    fn record_bool(&mut self, field: &Field, _value: bool) {
        self.keys.push(field.name());
    }

    fn record_str(&mut self, field: &Field, _value: &str) {
        self.keys.push(field.name());
    }

    fn record_error(&mut self, field: &Field, _value: &(dyn std::error::Error + 'static)) {
        self.keys.push(field.name());
    }

    fn record_debug(&mut self, field: &Field, _value: &dyn fmt::Debug) {
        self.keys.push(field.name());
    }
}

#[derive(Debug, Clone, Copy)]
struct BridgeFilter {
    max_level: Level,
    capture_span_fields: bool,
}

impl<S> Filter<S> for BridgeFilter {
    fn enabled(&self, meta: &Metadata<'_>, _cx: &Context<'_, S>) -> bool {
        let level = map_level(*meta.level());
        if level > self.max_level {
            return false;
        }
        if meta.is_span() {
            return self.capture_span_fields && !Emitter::current().is_noop();
        }
        let Some(_reentrancy) = ReentrancyGuard::try_enter() else {
            return false;
        };
        !Emitter::current().is_noop()
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        let level = map_level(*meta.level());
        if level > self.max_level {
            return Interest::never();
        }
        if meta.is_span() {
            if self.capture_span_fields {
                // Re-evaluate `Emitter::current().is_noop()` dynamically in `enabled()` so
                // `Emitter::noop()` exporter worker tasks skip span field formatting and locking
                // without permanently disabling callsites for active threads.
                Interest::sometimes()
            } else {
                Interest::never()
            }
        } else {
            // Re-evaluate dynamically in `enabled()` so `Emitter::noop()` never permanently
            // poisons a callsite.
            Interest::sometimes()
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

struct BridgeLayer {
    layer_id: u64,
    max_level: Level,
    capture_span_fields: bool,
}

impl<S> Layer<S> for BridgeLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        if !self.capture_span_fields
            || map_level(*attrs.metadata().level()) > self.max_level
            || Emitter::current().is_noop()
        {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        if span.extensions().get::<SpanFields>().is_some() {
            return;
        }
        // Record into local `SpanFields` BEFORE acquiring the span extensions lock so formatting
        // callbacks that emit nested `tracing` events cannot deadlock against `on_event`.
        let mut fields = SpanFields::with_capacity(self.layer_id, attrs.metadata().fields().len());
        attrs.record(&mut SpanVisitor {
            target: &mut fields,
        });
        let mut exts = span.extensions_mut();
        if exts.get_mut::<SpanFields>().is_none() {
            exts.insert(fields);
        }
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, S>) {
        if !self.capture_span_fields {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        if map_level(*span.metadata().level()) > self.max_level {
            return;
        }
        if Emitter::current().is_noop() {
            let has_owned_fields = span
                .extensions()
                .get::<SpanFields>()
                .is_some_and(|existing| {
                    existing.owner_layer_id == self.layer_id && !existing.is_empty()
                });
            if !has_owned_fields {
                return;
            }
            let mut visitor = KeyCollectVisitor::default();
            values.record(&mut visitor);
            let invalidated = visitor.keys;
            if invalidated.is_empty() {
                return;
            }
            let mut exts = span.extensions_mut();
            if let Some(fields) = exts.get_mut::<SpanFields>()
                && fields.owner_layer_id == self.layer_id
            {
                fields.fields.retain(|(k, _)| !invalidated.contains(k));
            }
            return;
        }
        if span
            .extensions()
            .get::<SpanFields>()
            .is_some_and(|existing| existing.owner_layer_id != self.layer_id)
        {
            return;
        }
        // Capture recorded fields outside `extensions_mut()` so custom `Debug`/`Display`
        // implementations emitting `tracing` events inside this span cannot deadlock.
        let mut delta = SpanFields::with_capacity(self.layer_id, 0);
        values.record(&mut SpanVisitor { target: &mut delta });
        if delta.is_empty() {
            return;
        }
        let mut exts = span.extensions_mut();
        if let Some(fields) = exts.get_mut::<SpanFields>() {
            if fields.owner_layer_id == self.layer_id {
                for (k, v) in delta.fields {
                    fields.upsert(k, v);
                }
            }
        } else {
            exts.insert(delta);
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, ctx: Context<'_, S>) {
        let Some(_reentrancy) = ReentrancyGuard::try_enter() else {
            return;
        };
        let metadata = event.metadata();
        let level = map_level(*metadata.level());
        // Re-check the configured severity ceiling directly so nested events emitted while
        // evaluating outer event arguments cannot bypass per-layer filter thread-local state.
        if level > self.max_level {
            return;
        }
        let emitter = Emitter::current();
        if emitter.is_noop() {
            return;
        }

        let mut collector = EventCollector::new();
        if self.capture_span_fields
            && let Some(scope) = ctx.event_scope(event)
        {
            for span in scope.from_root() {
                if map_level(*span.metadata().level()) > self.max_level {
                    continue;
                }
                let exts = span.extensions();
                if let Some(fields) = exts.get::<SpanFields>() {
                    for &(k, ref v) in &fields.fields {
                        if k != "message" {
                            collector.upsert_span_val(k, v);
                        }
                    }
                }
            }
        }
        event.record(&mut collector);

        let callsite_info = if level <= Level::Warn && !collector.contains_key("callsite") {
            metadata.file().zip(metadata.line())
        } else {
            None
        };
        let callsite_fields = callsite_info.map(|(file, line)| {
            [
                ("file", Value::Str(file)),
                ("line", Value::Uint(u64::from(line))),
            ]
        });

        let raw_entries = collector.entries();
        let total = raw_entries.len() + usize::from(callsite_fields.is_some());
        let mut stack_body = [("", Value::Null); STACK_FIELDS + 1];
        let mut heap_body = Vec::new();
        let body: &[(&str, Value<'_>)] = if total <= stack_body.len() {
            for (dst, &(k, v)) in stack_body.iter_mut().zip(raw_entries) {
                *dst = (k, v.resolve(&collector.arena));
            }
            if let Some(ref cs) = callsite_fields {
                stack_body[raw_entries.len()] = ("callsite", Value::Object(cs));
            }
            &stack_body[..total]
        } else {
            heap_body.reserve(total);
            heap_body.extend(
                raw_entries
                    .iter()
                    .map(|&(k, v)| (k, v.resolve(&collector.arena))),
            );
            if let Some(ref cs) = callsite_fields {
                heap_body.push(("callsite", Value::Object(cs)));
            }
            &heap_body
        };

        let baggage = Scope::current_baggage();
        let empty_resource = Resource::new();
        with_normalized_target(raw_event_name(metadata), |name| {
            let obs_event = Event {
                ts: Timestamp::now(),
                level,
                name,
                resource: &empty_resource,
                baggage: &baggage,
                body,
            };
            emitter.emit(&obs_event);
        });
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
    // Standard `tracing` event macros synthesize `"event <file>:<line>"`; preserve explicit
    // caller-assigned event names (including names like `"event received"`).
    if !name.is_empty() && !is_generated_event_name(name, meta) {
        name
    } else {
        meta.target()
    }
}

fn with_normalized_target<R>(target: &str, f: impl FnOnce(&str) -> R) -> R {
    if target.is_empty() {
        return f("tracing.event");
    }
    if !target.contains("::") {
        return f(target);
    }
    if target.len() <= 128 {
        let mut buf = [0u8; 128];
        let mut out_len = 0usize;
        let mut first = true;
        for part in target.split("::") {
            if !first {
                buf[out_len] = b'.';
                out_len += 1;
            }
            first = false;
            let bytes = part.as_bytes();
            buf[out_len..out_len + bytes.len()].copy_from_slice(bytes);
            out_len += bytes.len();
        }
        let normalized =
            std::str::from_utf8(&buf[..out_len]).expect("valid UTF-8 segments joined by '.'");
        return f(normalized);
    }
    let normalized = target.replace("::", ".");
    f(&normalized)
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::PoisonError;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use observe::Baggage;
    use observe::Emitter;
    use observe::Event;
    use observe::JsonValue;
    use observe::Level;
    use observe::MemorySink;
    use observe::Sink;
    use observe::attach_baggage;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    // `tracing_core` maintains a process-wide callsite interest cache and dispatcher registry;
    // serialize tests that install scoped subscribers so a `Debug`/unfiltered subscriber on
    // another test thread does not disable standalone `Interest::never()` short-circuiting.
    static TRACING_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_tracing_bridge_forwards_events_span_fields_and_short_circuits_debug() {
        let _tracing_lock = TRACING_TEST_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (emitter, mem) = Emitter::in_memory();
        let emitter = emitter.with_resource("service", "api");
        let _em = emitter.attach();
        let _bag = attach_baggage(Baggage::new().with("request_id", "req-tr-1"));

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

        // Debug callsite must short-circuit via PLF max_level_hint / Interest::never without
        // evaluating its field expression.
        assert_eq!(debug_evals.load(Ordering::Relaxed), 0);

        let events = mem.snapshot();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].name, "hyper.client");
        assert_eq!(events[0].level, Level::Info);
        assert_eq!(events[0].resource.get("service"), Some("api"));
        assert_eq!(events[0].baggage.get("request_id"), Some("req-tr-1"));
        assert_eq!(
            events[0].field("method").and_then(JsonValue::as_str),
            Some("POST")
        );
        assert_eq!(
            events[0].field("path").and_then(JsonValue::as_str),
            Some("/v1/orders")
        );
        assert_eq!(
            events[0].field("status").and_then(JsonValue::as_u64),
            Some(200)
        );
        assert_eq!(
            events[0].field("upstream").and_then(JsonValue::as_str),
            Some("inventory")
        );
        assert_eq!(
            events[0].field("message").and_then(JsonValue::as_str),
            Some("upstream ok")
        );

        assert_eq!(events[1].name, "sqlx.pool");
        assert_eq!(events[1].level, Level::Warn);
        assert_eq!(
            events[1].field("method").and_then(JsonValue::as_str),
            Some("POST")
        );
        let callsite = events[1].field("callsite").unwrap();
        assert!(callsite.get("file").and_then(JsonValue::as_str).is_some());
        assert!(callsite.get("line").and_then(JsonValue::as_u64).is_some());

        // `with_span_fields(false)` omits span fields; raising max_level enables debug; noop
        // suppresses everything cleanly.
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
            let _noop = Emitter::noop().attach();
            tracing::error!(target: "hyper::client", "suppressed inside noop scope");
        });
        let after = mem.snapshot();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].level, Level::Debug);
        assert_eq!(after[0].field("secret_span_field"), None);
        assert_eq!(
            after[0].field("detail").and_then(JsonValue::as_str),
            Some("verbose")
        );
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
                _ctx: Context<'_, S>,
            ) {
                self.spans.fetch_add(1, Ordering::Relaxed);
            }

            fn on_event(&self, _event: &tracing_core::Event<'_>, _ctx: Context<'_, S>) {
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
            let exact_emitter = Emitter::new(ExactNameSink {
                expected: "db.pool",
                mem: mem.clone(),
            });
            let err = TestErr("timeout");

            fn emit_reusable_callsite(err: &TestErr) {
                tracing::info!(target: "db::pool", error = %err, "reusable");
            }

            tracing::subscriber::with_default(sub, || {
                // 1. First hit under `Emitter::noop()` must NOT poison the callsite.
                {
                    let _noop = Emitter::noop().attach();
                    emit_reusable_callsite(&err);
                }
                // 2. Active emitter must receive both Display and `dyn Error` faithfully as
                //    strings.
                {
                    let _active = exact_emitter.attach();
                    emit_reusable_callsite(&err);
                    tracing::error!(
                        target: "db::pool",
                        error = &err as &(dyn std::error::Error + 'static),
                        "dyn error"
                    );
                    let _span = tracing::debug_span!("sibling_debug_span").entered();
                    tracing::debug!(target: "db::pool", "debug for sibling only");
                }
            });

            assert_eq!(spans.load(Ordering::Relaxed), 1);
            assert_eq!(sibling_events.load(Ordering::Relaxed), 4);

            let recorded = mem.snapshot();
            assert_eq!(recorded.len(), 2);
            for ev in &recorded {
                assert_eq!(ev.name, "db.pool");
                assert_eq!(
                    ev.field("error").and_then(JsonValue::as_str),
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

        let (emitter, mem) = Emitter::in_memory();
        let _em = emitter.attach();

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
            events[1].field("x").and_then(JsonValue::as_str),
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
            e.field("x").and_then(JsonValue::as_u64) == Some(1) && e.field("y").is_none()
        }));
        assert!(stacked_events.iter().any(|e| {
            e.field("x").and_then(JsonValue::as_u64) == Some(1)
                && e.field("y").and_then(JsonValue::as_u64) == Some(2)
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
            {
                let _noop = Emitter::noop().attach();
                s.record("late", tracing::field::debug(&CountingField(&fmt_count)));
            }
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
            {
                let _noop = Emitter::noop().attach();
                emit_probe_span_and_named_events();
            }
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
            && e.field("tracked").and_then(JsonValue::as_str) == Some("counted")
            && e.field("active_late").and_then(JsonValue::as_str) == Some("counted")
            && e.field("late").is_none()));
        assert!(named.iter().any(|e| e.name == "event received"
            && e.field("tracked").and_then(JsonValue::as_str) == Some("counted")
            && e.field("active_late").and_then(JsonValue::as_str) == Some("counted")
            && e.field("late").is_none()));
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

        let (emitter, mem) = Emitter::in_memory();
        let _em = emitter.attach();
        let fmt_calls = AtomicUsize::new(0);

        let sub = tracing_subscriber::registry().with(TracingBridge::new().layer());
        tracing::subscriber::with_default(sub, || {
            let span = tracing::info_span!("checkout", order = "A", keep = "yes");
            let _enter = span.enter();

            {
                let _g = Emitter::noop().attach();
                span.record(
                    "order",
                    tracing::field::debug(&CountingDebug {
                        value: "B",
                        calls: &fmt_calls,
                    }),
                );
            }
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
            events[0].field("keep").and_then(JsonValue::as_str),
            Some("yes")
        );
        assert_eq!(events[0].field("order"), None);
    }
}
