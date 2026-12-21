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

use std::fmt::Write as _;
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::Event;
use crate::Level;
use crate::OwnedEvent;

pub trait Sink: Send + Sync + 'static {
    fn emit(&self, event: &Event<'_>);
}

impl<S: Sink + ?Sized> Sink for Arc<S> {
    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<S: Sink + ?Sized> Sink for Box<S> {
    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<A: Sink, B: Sink> Sink for (A, B) {
    fn emit(&self, event: &Event<'_>) {
        self.0.emit(event);
        self.1.emit(event);
    }
}

pub struct JsonSink<W> {
    writer: Mutex<W>,
}

impl<W: io::Write + Send + 'static> JsonSink<W> {
    pub const fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
        }
    }
}

impl JsonSink<io::Stdout> {
    pub fn stdout() -> Self {
        Self::new(io::stdout())
    }
}

impl JsonSink<io::Stderr> {
    pub fn stderr() -> Self {
        Self::new(io::stderr())
    }
}

impl<W: io::Write + Send + 'static> Sink for JsonSink<W> {
    fn emit(&self, event: &Event<'_>) {
        let mut bytes = Vec::with_capacity(256);
        if serde_json::to_writer(&mut bytes, event).is_err() {
            bytes.clear();
            if serde_json::to_writer(&mut bytes, &event.to_owned()).is_err() {
                return;
            }
        }
        bytes.push(b'\n');
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = writer.write_all(&bytes);
    }
}

#[derive(Clone, Default)]
pub struct MemorySink {
    events: Arc<Mutex<Vec<OwnedEvent>>>,
}

impl MemorySink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> Vec<OwnedEvent> {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn take(&self) -> Vec<OwnedEvent> {
        std::mem::take(&mut *self.events.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub fn clear(&self) {
        drop(self.take());
    }
}

impl Sink for MemorySink {
    fn emit(&self, event: &Event<'_>) {
        let event = event.to_owned();
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
    }
}

#[derive(Debug, Clone)]
pub struct TerminalSink {
    color: bool,
    show_resource: bool,
}

impl Default for TerminalSink {
    fn default() -> Self {
        Self::new()
    }
}

impl TerminalSink {
    pub fn new() -> Self {
        Self {
            color: io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none(),
            show_resource: false,
        }
    }

    pub const fn color(mut self, color: bool) -> Self {
        self.color = color;
        self
    }

    pub const fn show_resource(mut self, show: bool) -> Self {
        self.show_resource = show;
        self
    }
}

impl Sink for TerminalSink {
    fn emit(&self, event: &Event<'_>) {
        let (label, color) = match event.level {
            None => ("EVENT", 36),
            Some(Level::Error) => ("ERROR", 31),
            Some(Level::Warn) => ("WARN", 33),
            Some(Level::Info) => ("INFO", 32),
            Some(Level::Debug) => ("DEBUG", 35),
        };
        let mut line = format!("{} ", event.ts);
        if self.color {
            let _ = write!(line, "\x1b[{color}m{label:5}\x1b[0m");
        } else {
            let _ = write!(line, "{label:5}");
        }
        let _ = write!(line, " {}", event.name);
        if self.show_resource {
            for (key, value) in event.resource.iter() {
                let _ = write!(line, " {key}={value:?}");
            }
        }
        for (key, value) in event.context.iter() {
            let _ = write!(line, " {key}={value:?}");
        }
        for (key, value) in event.body.iter() {
            let value = serde_json::to_string(value).unwrap_or_else(|_| "null".into());
            let _ = write!(line, " {key}={value}");
        }
        line.push('\n');
        let _ = io::stderr().write_all(line.as_bytes());
    }
}
