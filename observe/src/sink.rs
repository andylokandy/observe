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

use std::cell::RefCell;
use std::fmt::Write as _;
use std::io;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::event::Event;
use crate::event::Level;
use crate::owned::OwnedEvent;
use crate::value::visit_deduped_entries;

thread_local! {
    static ACTIVE_JSON_SINKS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

struct JsonSinkReentryGuard {
    addr: usize,
}

impl JsonSinkReentryGuard {
    fn try_enter(addr: usize) -> Option<Self> {
        ACTIVE_JSON_SINKS.with(|active| {
            let mut list = active.borrow_mut();
            if list.contains(&addr) {
                return None;
            }
            list.push(addr);
            Some(Self { addr })
        })
    }
}

impl Drop for JsonSinkReentryGuard {
    fn drop(&mut self) {
        ACTIVE_JSON_SINKS.with(|active| {
            let mut list = active.borrow_mut();
            if let Some(pos) = list.iter().rposition(|&x| x == self.addr) {
                list.remove(pos);
            }
        });
    }
}

/// Single-method data-plane destination receiving borrowed [`Event`] records.
///
/// Combine multiple sinks directly as `(sink_a, sink_b)`, share ownership via `Arc<S>`, or wrap an
/// inner `Sink` in any user-defined struct for severity/module/baggage filtering, redaction,
/// rate-limiting, audit tapping, or asynchronous export.
pub trait Sink: Send + Sync + 'static {
    /// Records one borrowed event without blocking callers on network I/O.
    fn emit(&self, event: &Event<'_>);
}

impl<S: Sink + ?Sized> Sink for Arc<S> {
    #[inline]
    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<S: Sink + ?Sized> Sink for Box<S> {
    #[inline]
    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<A: Sink, B: Sink> Sink for (A, B) {
    #[inline]
    fn emit(&self, event: &Event<'_>) {
        self.0.emit(event);
        self.1.emit(event);
    }
}

/// Local developer sink writing concise level-colored lines to `stderr`.
///
/// Accepts all events; compose with a user-defined [`Sink`] wrapper to filter by severity, event
/// name, or [`Baggage`][crate::Baggage].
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
    /// Creates a [`TerminalSink`] with ANSI colors enabled.
    pub const fn new() -> Self {
        Self {
            color: true,
            show_resource: false,
        }
    }

    /// Creates a [`TerminalSink`] respecting the standard `NO_COLOR` environment variable.
    pub fn from_env() -> Self {
        let color = std::env::var_os("NO_COLOR").is_none();
        Self {
            color,
            show_resource: false,
        }
    }

    /// Enables or disables ANSI terminal colors.
    pub const fn color(mut self, color: bool) -> Self {
        self.color = color;
        self
    }

    /// Controls whether static [`Resource`][crate::Resource] dimensions are printed on each line
    /// (defaults to `false` to keep local development output concise).
    pub const fn show_resource(mut self, show: bool) -> Self {
        self.show_resource = show;
        self
    }

    pub(crate) fn format_line(&self, event: &Event<'_>) -> String {
        let mut line = String::with_capacity(160);
        let badge = level_badge(event.level);
        let (badge_color, reset, dim) = if self.color {
            let color = match event.level {
                Level::Error => "\x1b[31m",
                Level::Warn => "\x1b[33m",
                Level::Info => "\x1b[32m",
                Level::Debug => "\x1b[34m",
            };
            (color, "\x1b[0m", "\x1b[90m")
        } else {
            ("", "", "")
        };
        let _ = write!(
            line,
            "{dim}{}{reset} {badge_color}{badge:5}{reset} ",
            event.ts
        );
        write_terminal_sanitized(&mut line, event.name);
        let has_inline_message = event
            .field("message")
            .and_then(|v| {
                v.with_str(|msg| {
                    line.push(' ');
                    write_terminal_sanitized(&mut line, msg);
                })
            })
            .is_some();
        let has_resource = self.show_resource && !event.resource.is_empty();
        let has_baggage = !event.baggage.is_empty();
        if has_resource || has_baggage {
            let _ = write!(line, " {dim}");
            let mut first = true;
            if has_resource {
                for (k, v) in event.resource.iter() {
                    if !first {
                        line.push(' ');
                    }
                    first = false;
                    write_terminal_sanitized(&mut line, k);
                    line.push('=');
                    write_terminal_sanitized(&mut line, v);
                }
            }
            if has_baggage {
                for (k, v) in event.baggage.iter() {
                    if !first {
                        line.push(' ');
                    }
                    first = false;
                    write_terminal_sanitized(&mut line, k);
                    line.push('=');
                    write_terminal_sanitized(&mut line, v);
                }
            }
            let _ = write!(line, "{reset}");
        }
        let mut first_field = true;
        let Ok(()) = visit_deduped_entries(event.body, |k, v| {
            if has_inline_message && k == "message" {
                return Ok::<(), std::convert::Infallible>(());
            }
            if first_field {
                line.push_str(" |");
                first_field = false;
            }
            line.push(' ');
            write_terminal_sanitized(&mut line, k);
            line.push('=');
            let _ = write!(SanitizedFmtWriter(&mut line), "{v}");
            Ok(())
        });
        line
    }
}

struct SanitizedFmtWriter<'a>(&'a mut String);

impl std::fmt::Write for SanitizedFmtWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        write_terminal_sanitized(self.0, s);
        Ok(())
    }
}

fn write_terminal_sanitized(out: &mut String, raw: &str) {
    if !raw.chars().any(char::is_control) {
        out.push_str(raw);
        return;
    }
    for ch in raw.chars() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{{{:04x}}}", u32::from(c));
            }
            c => out.push(c),
        }
    }
}

impl Sink for TerminalSink {
    fn emit(&self, event: &Event<'_>) {
        let line = self.format_line(event);
        let mut stderr = io::stderr().lock();
        let _ = writeln!(stderr, "{line}");
    }
}

/// Sink writing canonical 6-field NDJSON (one RFC 8259 JSON object per line) to any [`io::Write`]
/// destination (`stdout`, `stderr`, files, or buffers).
///
/// Serializes each event into a local buffer outside the writer lock so reentrant `Display` or
/// `Serialize` implementations cannot deadlock on the underlying writer.
#[derive(Debug)]
pub struct JsonSink<W> {
    writer: Mutex<W>,
}

impl<W: io::Write + Send + 'static> JsonSink<W> {
    /// Creates a [`JsonSink`] writing newline-delimited canonical JSON events to `writer`.
    pub const fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
        }
    }
}

impl JsonSink<io::Stdout> {
    /// Creates a [`JsonSink`] writing newline-delimited canonical JSON events to `stdout`.
    pub fn stdout() -> Self {
        Self::new(io::stdout())
    }
}

impl JsonSink<io::Stderr> {
    /// Creates a [`JsonSink`] writing newline-delimited canonical JSON events to `stderr`.
    pub fn stderr() -> Self {
        Self::new(io::stderr())
    }
}

impl<W: io::Write + Send + 'static> Sink for JsonSink<W> {
    fn emit(&self, event: &Event<'_>) {
        // Guard against same-thread reentry (including explicit `emitter.emit()` or direct
        // `sink.emit()` calls from inside `W::write`) before locking the non-reentrant mutex.
        let Some(_reentry_guard) =
            JsonSinkReentryGuard::try_enter(std::ptr::from_ref(&self.writer).addr())
        else {
            return;
        };
        let mut buf = Vec::with_capacity(256);
        if serde_json::to_writer(&mut buf, event).is_err() {
            return;
        }
        buf.push(b'\n');
        // Suppress ambient macro emission while writing so custom `io::Write` implementations
        // that log via `observe` short-circuit immediately without formatting unused events.
        let _noop = crate::Emitter::noop().attach();
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = writer.write_all(&buf);
    }
}

/// In-memory event collector for fast parallel unit tests and timeline inspection.
#[derive(Default)]
pub struct MemorySink {
    events: Mutex<Vec<OwnedEvent>>,
}

impl MemorySink {
    /// Creates an empty [`MemorySink`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a cloned snapshot of all collected events in arrival order.
    pub fn snapshot(&self) -> Vec<OwnedEvent> {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Drains and returns all collected events in arrival order without cloning.
    pub fn take(&self) -> Vec<OwnedEvent> {
        let mut guard = self.events.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *guard)
    }

    /// Clears all stored events.
    pub fn clear(&self) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

impl Sink for MemorySink {
    fn emit(&self, event: &Event<'_>) {
        // Capture outside the mutex so reentrant `Display`/`Serialize` implementations emitting
        // nested events cannot deadlock on `self.events`.
        let owned = event.to_owned();
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(owned);
    }
}

const fn level_badge(level: Level) -> &'static str {
    match level {
        Level::Error => "ERROR",
        Level::Warn => "WARN",
        Level::Info => "INFO",
        Level::Debug => "DEBUG",
    }
}
