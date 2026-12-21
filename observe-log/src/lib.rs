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

use log::kv;
use observe::Context;
use observe::Fields;
use observe::Level;
use observe::Value;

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
    pub const fn new() -> Self {
        Self {
            max_level: Level::Info,
        }
    }

    pub const fn with_max_level(mut self, level: Level) -> Self {
        self.max_level = level;
        self
    }

    pub fn install(self) -> Result<(), log::SetLoggerError> {
        let max = match self.max_level {
            Level::Error => log::LevelFilter::Error,
            Level::Warn => log::LevelFilter::Warn,
            Level::Info => log::LevelFilter::Info,
            Level::Debug => log::LevelFilter::Trace,
        };
        log::set_boxed_logger(Box::new(self))?;
        log::set_max_level(max);
        Ok(())
    }

    fn select(&self, metadata: &log::Metadata<'_>) -> Option<(Context, Level)> {
        let level = match metadata.level() {
            log::Level::Error => Level::Error,
            log::Level::Warn => Level::Warn,
            log::Level::Info => Level::Info,
            log::Level::Debug | log::Level::Trace => Level::Debug,
        };
        if level > self.max_level {
            return None;
        }
        Some((Context::current_if_enabled(Some(level))?, level))
    }
}

impl log::Log for LogBridge {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        self.select(metadata).is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let Some((ctx, level)) = self.select(record.metadata()) else {
            return;
        };
        let mut entries = Entries::default();
        let _ = record.key_values().visit(&mut entries);
        let mut body: Vec<(&str, Value<'_>)> = Vec::with_capacity(entries.0.len() + 2);
        for (key, value) in &entries.0 {
            body.push((key.as_str(), value));
        }
        if !body.iter().any(|(key, _)| *key == "message") {
            body.push(("message", record.args()));
        }
        let callsite = record.file().zip(record.line());
        let location;
        let fields;
        if level <= Level::Warn
            && !body.iter().any(|(key, _)| *key == "callsite")
            && let Some((file, line)) = &callsite
        {
            location = [("file", file as Value<'_>), ("line", line as Value<'_>)];
            fields = Fields(&location);
            body.push(("callsite", &fields));
        }
        let name = match record.target() {
            "" => Cow::Borrowed("log.record"),
            target if target.contains("::") => Cow::Owned(target.replace("::", ".")),
            target => Cow::Borrowed(target),
        };
        ctx.emit(&name, Some(level), Fields(&body));
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(Vec<(kv::Key<'a>, kv::Value<'a>)>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        if let Some((_, current)) = self.0.iter_mut().find(|(k, _)| k.as_str() == key.as_str()) {
            *current = value;
        } else {
            self.0.push((key, value));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use log::Log as _;
    use observe::Emitter;
    use observe::Event;
    use observe::MemorySink;
    use observe::Sink;

    use super::*;

    struct Reentrant(MemorySink);

    impl Sink for Reentrant {
        fn emit(&self, event: &Event<'_>) {
            self.0.emit(event);
            LogBridge::new().log(&log::Record::builder().args(format_args!("nested")).build());
        }
    }

    #[test]
    fn typed_records_respect_both_ceilings_and_context() {
        let memory = MemorySink::new();
        let emitter = Emitter::builder()
            .resource("service", "api")
            .logs(Level::Warn, Reentrant(memory.clone()))
            .build();
        let entries = [
            ("n", kv::Value::from(7)),
            ("message", kv::Value::from("structured")),
            ("n", kv::Value::from(42)),
            ("ok", kv::Value::from(false)),
            ("details", kv::Value::from_serde(&[2, 3])),
        ];
        let record = log::Record::builder()
            .level(log::Level::Warn)
            .target("db::pool")
            .file(Some("pool.rs"))
            .line(Some(7))
            .key_values(&entries)
            .args(format_args!("fallback"))
            .build();
        let bridge = LogBridge::new();
        assert!(!bridge.enabled(record.metadata()));
        emitter.context().with("request_id", "req-42").run(|| {
            assert!(bridge.enabled(record.metadata()));
            bridge.log(&record);
            bridge.with_max_level(Level::Error).log(&record);
            let info = log::Record::builder().level(log::Level::Info).build();
            assert!(!bridge.enabled(info.metadata()));
            bridge.log(&info);
        });
        let events = memory.take();
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.name, "db.pool");
        assert_eq!(event.level, Some(Level::Warn));
        assert_eq!(event.context.get("request_id"), Some("req-42"));
        assert_eq!(event.resource.get("service"), Some("api"));
        assert_eq!(event.body["n"], 42);
        assert_eq!(event.body["message"], "structured");
        assert_eq!(event.body["ok"], false);
        assert_eq!(event.body["details"][1], 3);
        assert_eq!(event.body["callsite"]["file"], "pool.rs");
        assert_eq!(event.body["callsite"]["line"], 7);
    }
}
