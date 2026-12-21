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

//! Input adapter bridging standard `log` crate records (including structured `log::kv` fields)
//! from third-party dependencies into the active [`observe::Emitter`] with automatic
//! [`observe::Baggage`] correlation.

use std::cell::Cell;

use log::kv::Error as KvError;
use log::kv::Key;
use log::kv::Value as KvValue;
use log::kv::VisitSource;
use log::kv::VisitValue;
use observe::Emitter;
use observe::Event;
use observe::Level;
use observe::Resource;
use observe::Scope;
use observe::Timestamp;
use observe::Value;

const STACK_FIELDS: usize = 16;

thread_local! {
    static IN_LOG_BRIDGE: Cell<bool> = const { Cell::new(false) };
}

struct ReentrancyGuard;

impl ReentrancyGuard {
    fn try_enter() -> Option<Self> {
        let entered = IN_LOG_BRIDGE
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
        let _ = IN_LOG_BRIDGE.try_with(|flag| flag.set(false));
    }
}

/// Standard `log` crate logger forwarding third-party library log records (including structured
/// `log::kv` fields) into the active [`observe::Emitter`] with automatic [`observe::Baggage`]
/// correlation.
///
/// Defaults its process-wide `log` ceiling to [`Level::Info`] so verbose third-party `debug!`/
/// `trace!` traffic short-circuits statically; call [`LogBridge::with_max_level`] to adjust it.
#[derive(Debug, Clone, Copy)]
pub struct LogBridge {
    max_level: Level,
}

impl Default for LogBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl LogBridge {
    /// Creates a [`LogBridge`] with default ceiling [`Level::Info`].
    pub const fn new() -> Self {
        Self {
            max_level: Level::Info,
        }
    }

    /// Configures the maximum [`Level`] accepted by this bridge (defaults to [`Level::Info`]).
    pub const fn with_max_level(mut self, level: Level) -> Self {
        self.max_level = level;
        self
    }

    /// Installs this bridge as the process-wide `log` logger with the configured level ceiling.
    ///
    /// # Errors
    ///
    /// Returns [`log::SetLoggerError`] if a global `log` logger has already been installed.
    pub fn install(self) -> Result<(), log::SetLoggerError> {
        static LOGGER_ERROR: LogBridge = LogBridge {
            max_level: Level::Error,
        };
        static LOGGER_WARN: LogBridge = LogBridge {
            max_level: Level::Warn,
        };
        static LOGGER_INFO: LogBridge = LogBridge {
            max_level: Level::Info,
        };
        static LOGGER_DEBUG: LogBridge = LogBridge {
            max_level: Level::Debug,
        };

        let (logger, filter): (&'static LogBridge, log::LevelFilter) = match self.max_level {
            Level::Error => (&LOGGER_ERROR, log::LevelFilter::Error),
            Level::Warn => (&LOGGER_WARN, log::LevelFilter::Warn),
            Level::Info => (&LOGGER_INFO, log::LevelFilter::Info),
            Level::Debug => (&LOGGER_DEBUG, log::LevelFilter::Trace),
        };
        log::set_logger(logger)?;
        log::set_max_level(filter);
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum KeySlot<'a> {
    Borrowed(&'a str),
    Owned(usize),
}

impl<'a> KeySlot<'a> {
    fn resolve(self, owned: &'a [String]) -> &'a str {
        match self {
            Self::Borrowed(s) => s,
            Self::Owned(idx) => owned[idx].as_str(),
        }
    }
}

#[derive(Clone, Copy)]
enum ValSlot<'a> {
    Direct(Value<'a>),
    OwnedStr(usize),
}

impl<'a> ValSlot<'a> {
    fn resolve(self, owned: &'a [String]) -> Value<'a> {
        match self {
            Self::Direct(v) => v,
            Self::OwnedStr(idx) => Value::Str(owned[idx].as_str()),
        }
    }
}

struct KvCollector<'a> {
    stack: [(KeySlot<'a>, ValSlot<'a>); STACK_FIELDS],
    stack_len: usize,
    heap: Vec<(KeySlot<'a>, ValSlot<'a>)>,
    owned_strings: Vec<String>,
}

impl<'a> KvCollector<'a> {
    fn new() -> Self {
        Self {
            stack: [(KeySlot::Borrowed(""), ValSlot::Direct(Value::Null)); STACK_FIELDS],
            stack_len: 0,
            heap: Vec::new(),
            owned_strings: Vec::new(),
        }
    }

    fn alloc_string(&mut self, s: String) -> usize {
        let idx = self.owned_strings.len();
        self.owned_strings.push(s);
        idx
    }

    fn entries(&self) -> &[(KeySlot<'a>, ValSlot<'a>)] {
        if self.heap.is_empty() {
            &self.stack[..self.stack_len]
        } else {
            &self.heap
        }
    }

    fn contains_key(&self, target: &str) -> bool {
        self.entries()
            .iter()
            .any(|&(k, _)| k.resolve(&self.owned_strings) == target)
    }

    fn upsert(&mut self, key: KeySlot<'a>, val: ValSlot<'a>) {
        let key_str = key.resolve(&self.owned_strings);
        if self.heap.is_empty() {
            if let Some(pos) = self.stack[..self.stack_len]
                .iter()
                .position(|&(k, _)| k.resolve(&self.owned_strings) == key_str)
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
        } else if let Some(pos) = self
            .heap
            .iter()
            .position(|&(k, _)| k.resolve(&self.owned_strings) == key_str)
        {
            self.heap[pos].1 = val;
            return;
        }
        self.heap.push((key, val));
    }
}

struct KvValueCapture<'a, 'b> {
    owned_strings: &'b mut Vec<String>,
    val: ValSlot<'a>,
}

impl<'v> VisitValue<'v> for KvValueCapture<'v, '_> {
    fn visit_any(&mut self, value: KvValue<'_>) -> Result<(), KvError> {
        let idx = self.owned_strings.len();
        self.owned_strings.push(value.to_string());
        self.val = ValSlot::OwnedStr(idx);
        Ok(())
    }

    fn visit_null(&mut self) -> Result<(), KvError> {
        self.val = ValSlot::Direct(Value::Null);
        Ok(())
    }

    fn visit_u64(&mut self, value: u64) -> Result<(), KvError> {
        self.val = ValSlot::Direct(Value::Uint(value));
        Ok(())
    }

    fn visit_i64(&mut self, value: i64) -> Result<(), KvError> {
        self.val = ValSlot::Direct(Value::Int(value));
        Ok(())
    }

    fn visit_u128(&mut self, value: u128) -> Result<(), KvError> {
        self.val = match u64::try_from(value) {
            Ok(u) => ValSlot::Direct(Value::Uint(u)),
            Err(_) => {
                let idx = self.owned_strings.len();
                self.owned_strings.push(value.to_string());
                ValSlot::OwnedStr(idx)
            }
        };
        Ok(())
    }

    fn visit_i128(&mut self, value: i128) -> Result<(), KvError> {
        self.val = if let Ok(i) = i64::try_from(value) {
            ValSlot::Direct(Value::Int(i))
        } else if let Ok(u) = u64::try_from(value) {
            ValSlot::Direct(Value::Uint(u))
        } else {
            let idx = self.owned_strings.len();
            self.owned_strings.push(value.to_string());
            ValSlot::OwnedStr(idx)
        };
        Ok(())
    }

    fn visit_f64(&mut self, value: f64) -> Result<(), KvError> {
        self.val = ValSlot::Direct(Value::from(value));
        Ok(())
    }

    fn visit_bool(&mut self, value: bool) -> Result<(), KvError> {
        self.val = ValSlot::Direct(Value::Bool(value));
        Ok(())
    }

    fn visit_str(&mut self, value: &str) -> Result<(), KvError> {
        let idx = self.owned_strings.len();
        self.owned_strings.push(value.to_owned());
        self.val = ValSlot::OwnedStr(idx);
        Ok(())
    }

    fn visit_borrowed_str(&mut self, value: &'v str) -> Result<(), KvError> {
        self.val = ValSlot::Direct(Value::Str(value));
        Ok(())
    }

    fn visit_char(&mut self, value: char) -> Result<(), KvError> {
        let idx = self.owned_strings.len();
        self.owned_strings.push(value.to_string());
        self.val = ValSlot::OwnedStr(idx);
        Ok(())
    }
}

impl<'kvs> VisitSource<'kvs> for KvCollector<'kvs> {
    fn visit_pair(&mut self, key: Key<'kvs>, value: KvValue<'kvs>) -> Result<(), KvError> {
        let key_slot = match key.to_borrowed_str() {
            Some(s) => KeySlot::Borrowed(s),
            None => KeySlot::Owned(self.alloc_string(key.as_str().to_owned())),
        };
        let mut capture = KvValueCapture {
            owned_strings: &mut self.owned_strings,
            val: ValSlot::Direct(Value::Null),
        };
        let val_slot = if value.visit(&mut capture).is_ok() {
            capture.val
        } else {
            ValSlot::OwnedStr(self.alloc_string(value.to_string()))
        };
        self.upsert(key_slot, val_slot);
        Ok(())
    }
}

impl log::Log for LogBridge {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        let Some(_reentrancy) = ReentrancyGuard::try_enter() else {
            return false;
        };
        let level = map_level(metadata.level());
        level <= self.max_level && !Emitter::current().is_noop()
    }

    fn log(&self, record: &log::Record<'_>) {
        let Some(_reentrancy) = ReentrancyGuard::try_enter() else {
            return;
        };
        let level = map_level(record.level());
        if level > self.max_level {
            return;
        }
        let emitter = Emitter::current();
        if emitter.is_noop() {
            return;
        }

        let mut collector = KvCollector::new();
        let _ = record.key_values().visit(&mut collector);

        let add_message = !collector.contains_key("message");
        let callsite_info = if level <= Level::Warn && !collector.contains_key("callsite") {
            record.file().zip(record.line())
        } else {
            None
        };
        let callsite_fields = callsite_info.map(|(file, line)| {
            [
                ("file", Value::Str(file)),
                ("line", Value::Uint(u64::from(line))),
            ]
        });

        let kv_entries = collector.entries();
        let total =
            kv_entries.len() + usize::from(add_message) + usize::from(callsite_fields.is_some());

        let mut stack_body = [("", Value::Null); STACK_FIELDS + 2];
        let mut heap_body = Vec::new();
        let body: &[(&str, Value<'_>)] = if total <= stack_body.len() {
            let mut n = 0;
            for &(k, v) in kv_entries {
                stack_body[n] = (
                    k.resolve(&collector.owned_strings),
                    v.resolve(&collector.owned_strings),
                );
                n += 1;
            }
            if add_message {
                stack_body[n] = ("message", Value::Fmt(*record.args()));
                n += 1;
            }
            if let Some(ref cs) = callsite_fields {
                stack_body[n] = ("callsite", Value::Object(cs));
                n += 1;
            }
            &stack_body[..n]
        } else {
            heap_body.reserve(total);
            for &(k, v) in kv_entries {
                heap_body.push((
                    k.resolve(&collector.owned_strings),
                    v.resolve(&collector.owned_strings),
                ));
            }
            if add_message {
                heap_body.push(("message", Value::Fmt(*record.args())));
            }
            if let Some(ref cs) = callsite_fields {
                heap_body.push(("callsite", Value::Object(cs)));
            }
            &heap_body
        };

        let baggage = Scope::current_baggage();
        let empty_resource = Resource::new();
        with_normalized_target(record.target(), |name| {
            let event = Event {
                ts: Timestamp::now(),
                level,
                name,
                resource: &empty_resource,
                baggage: &baggage,
                body,
            };
            emitter.emit(&event);
        });
    }

    fn flush(&self) {}
}

const fn map_level(level: log::Level) -> Level {
    match level {
        log::Level::Error => Level::Error,
        log::Level::Warn => Level::Warn,
        log::Level::Info => Level::Info,
        log::Level::Debug | log::Level::Trace => Level::Debug,
    }
}

fn with_normalized_target<R>(target: &str, f: impl FnOnce(&str) -> R) -> R {
    if target.is_empty() {
        return f("log.record");
    }
    if !target.contains("::") {
        return f(target);
    }
    // Replacing "::" with "." strictly shrinks the UTF-8 byte length, so any target <= 128 bytes
    // normalizes on the stack with zero heap allocation.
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
    use std::sync::Arc;

    use log::Log as _;
    use observe::Baggage;
    use observe::Emitter;
    use observe::Event;
    use observe::JsonValue;
    use observe::MemorySink;
    use observe::Sink;
    use observe::attach_baggage;

    use super::*;

    struct ReentrantSink {
        mem: Arc<MemorySink>,
        bridge: LogBridge,
    }

    impl Sink for ReentrantSink {
        fn emit(&self, event: &Event<'_>) {
            self.mem.emit(event);
            let record = log::Record::builder()
                .level(log::Level::Info)
                .target("reentrant::sink")
                .args(format_args!("recursive log"))
                .build();
            self.bridge.log(&record);
        }
    }

    #[test]
    fn test_log_bridge_forwarding_kv_level_ceiling_and_reentrancy() {
        let mem = Arc::new(MemorySink::new());
        let emitter = Emitter::new(ReentrantSink {
            mem: mem.clone(),
            bridge: LogBridge::new(),
        })
        .with_resource("service", "bridge-test");
        let _em_guard = emitter.attach();
        let _bag_guard = attach_baggage(Baggage::new().with("request_id", "req-log-1"));

        let default_bridge = LogBridge::new();
        assert!(
            default_bridge.enabled(
                &log::Metadata::builder()
                    .level(log::Level::Info)
                    .target("db::pool")
                    .build()
            )
        );
        assert!(
            !default_bridge.enabled(
                &log::Metadata::builder()
                    .level(log::Level::Debug)
                    .target("db::pool")
                    .build()
            )
        );

        let kvs: &[(&str, KvValue<'_>)] = &[
            ("wait_ms", KvValue::from(14u64)),
            ("ok", KvValue::from(false)),
            ("pool", KvValue::from("primary")),
        ];
        let warn_record = log::Record::builder()
            .level(log::Level::Warn)
            .target("db::pool")
            .file(Some("pool.rs"))
            .line(Some(42))
            .key_values(&kvs)
            .args(format_args!("slow checkout"))
            .build();
        default_bridge.log(&warn_record);

        let debug_bridge = LogBridge::new().with_max_level(Level::Debug);
        let debug_record = log::Record::builder()
            .level(log::Level::Debug)
            .target("db::pool")
            .args(format_args!("trace detail"))
            .build();
        debug_bridge.log(&debug_record);
        default_bridge.flush();

        let events = mem.snapshot();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].name, "db.pool");
        assert_eq!(events[0].level, Level::Warn);
        assert_eq!(events[0].resource.get("service"), Some("bridge-test"));
        assert_eq!(events[0].baggage.get("request_id"), Some("req-log-1"));
        assert_eq!(
            events[0].field("message").and_then(JsonValue::as_str),
            Some("slow checkout")
        );
        assert_eq!(
            events[0].field("wait_ms").and_then(JsonValue::as_u64),
            Some(14)
        );
        assert_eq!(
            events[0].field("ok").and_then(JsonValue::as_bool),
            Some(false)
        );
        assert_eq!(
            events[0].field("pool").and_then(JsonValue::as_str),
            Some("primary")
        );
        let callsite = events[0].field("callsite").unwrap();
        assert_eq!(
            callsite.get("file").and_then(JsonValue::as_str),
            Some("pool.rs")
        );
        assert_eq!(callsite.get("line").and_then(JsonValue::as_u64), Some(42));

        assert_eq!(events[1].level, Level::Debug);
        assert_eq!(
            events[1].field("message").and_then(JsonValue::as_str),
            Some("trace detail")
        );

        // `Emitter::noop()` short-circuits cleanly.
        {
            let _noop = Emitter::noop().attach();
            assert!(
                !default_bridge.enabled(
                    &log::Metadata::builder()
                        .level(log::Level::Error)
                        .target("db::pool")
                        .build()
                )
            );
            default_bridge.log(&warn_record);
        }
        assert_eq!(mem.snapshot().len(), 2);

        // Explicit `log::kv` `"message"` takes precedence over `record.args()`.
        let kv_mem = Arc::new(MemorySink::new());
        let _kv_em = Emitter::new(kv_mem.clone()).attach();
        let msg_kvs: &[(&str, KvValue<'_>)] = &[("message", KvValue::from("structured-msg"))];
        let kv_record = log::Record::builder()
            .level(log::Level::Info)
            .target("app::kv")
            .key_values(&msg_kvs)
            .args(format_args!("fallback-args"))
            .build();
        default_bridge.log(&kv_record);
        let kv_events = kv_mem.snapshot();
        assert_eq!(kv_events.len(), 1);
        assert_eq!(
            kv_events[0].field("message").and_then(JsonValue::as_str),
            Some("structured-msg")
        );
    }
}
