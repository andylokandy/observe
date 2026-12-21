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
use std::fmt;
use std::sync::Arc;

use arc_swap::ArcSwapOption;

use crate::event::Event;
use crate::event::Level;
use crate::resource::Resource;
use crate::scope;
use crate::scope::Scope;
use crate::scope::ScopeGuard;
use crate::scope::ScopedEmitterCheck;
use crate::sink::MemorySink;
use crate::sink::Sink;
use crate::timestamp::Timestamp;
use crate::value::Value;

static DEFAULT_EMITTER: ArcSwapOption<EmitterInner> = ArcSwapOption::const_empty();

#[derive(Clone)]
pub(crate) struct EmitterInner {
    sink: Arc<dyn Sink>,
    resource: Resource,
}

/// Lightweight handle pairing authoritative static [`Resource`] identity with a destination
/// [`Sink`].
///
/// Use [`Emitter::set_default`] for process-wide instrumentation, [`Emitter::attach`] /
/// [`FutureExt::in_emitter`][crate::FutureExt::in_emitter] for scoped overrides (parallel unit
/// tests, in-process multi-node simulations), and [`Emitter::noop`] to suppress recursive
/// telemetry inside background exporters and error callbacks.
///
/// Filtering policy (by severity, event name, or causal [`Baggage`][crate::Baggage]) lives inside
/// user-composed [`Sink`] implementations rather than in [`Emitter`].
#[derive(Clone, Default)]
pub struct Emitter {
    inner: Option<Arc<EmitterInner>>,
}

impl fmt::Debug for Emitter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            Some(inner) => f
                .debug_struct("Emitter")
                .field("resource", &inner.resource)
                .finish(),
            None => f.write_str("Emitter(noop)"),
        }
    }
}

impl Emitter {
    /// Returns a zero-overhead permanently disabled [`Emitter`], useful for suppressing recursive
    /// telemetry inside exporter tasks and error handlers.
    pub const fn noop() -> Self {
        Self { inner: None }
    }

    /// Creates an [`Emitter`] backed by `sink` with an empty [`Resource`].
    pub fn new(sink: impl Sink) -> Self {
        Self {
            inner: Some(Arc::new(EmitterInner {
                sink: Arc::new(sink),
                resource: Resource::new(),
            })),
        }
    }

    /// Creates an isolated in-memory `(Emitter, Arc<MemorySink>)` pair for parallel unit tests
    /// with zero global state or lock contention.
    pub fn in_memory() -> (Self, Arc<MemorySink>) {
        let sink = Arc::new(MemorySink::new());
        let emitter = Self {
            inner: Some(Arc::new(EmitterInner {
                sink: sink.clone(),
                resource: Resource::new(),
            })),
        };
        (emitter, sink)
    }

    /// Derives an [`Emitter`] with one added or updated authoritative [`Resource`] dimension (such
    /// as `service`, `version`, `region`, or `instance_id`), sharing the underlying [`Sink`].
    pub fn with_resource(
        &self,
        key: impl Into<Cow<'static, str>>,
        value: impl fmt::Display,
    ) -> Self {
        let Some(inner) = &self.inner else {
            return Self::noop();
        };
        let mut next = (**inner).clone();
        next.resource = next.resource.with(key, value);
        Self {
            inner: Some(Arc::new(next)),
        }
    }

    /// Returns the static [`Resource`] attached to this [`Emitter`].
    pub fn resource(&self) -> Resource {
        match &self.inner {
            Some(inner) => inner.resource.clone(),
            None => Resource::new(),
        }
    }

    /// Installs or clears the process-wide fallback [`Emitter`] used when no scoped [`Emitter`] is
    /// bound on the current thread or future.
    pub fn set_default(emitter: Option<Emitter>) {
        let next = emitter.and_then(|em| em.inner);
        let prev = DEFAULT_EMITTER.swap(next);
        drop(prev);
    }

    /// Returns the active [`Emitter`] for the current task/thread (from the active [`Scope`]
    /// stack, falling back to the process default or [`Emitter::noop`]).
    pub fn current() -> Self {
        match scope::try_with_active_emitter(|em| em.cloned()) {
            Some(Some(scoped)) => scoped,
            Some(None) => Self::default_emitter(),
            // Thread-local storage is already tearing down; fail safe to `noop` so late TLS
            // destructors on suppressed exporter threads cannot fall back to the global default.
            None => Self::noop(),
        }
    }

    /// Returns `true` when this [`Emitter`] has no destination [`Sink`] ([`Emitter::noop`]).
    #[inline]
    pub fn is_noop(&self) -> bool {
        self.inner.is_none()
    }

    #[inline]
    pub(crate) fn active() -> Option<Self> {
        match scope::try_check_scoped_emitter() {
            ScopedEmitterCheck::Disabled => None,
            ScopedEmitterCheck::Scoped(em) => Some(em),
            ScopedEmitterCheck::UseDefault => {
                let guard = DEFAULT_EMITTER.load();
                let inner = guard.as_ref()?;
                Some(Self {
                    inner: Some(Arc::clone(inner)),
                })
            }
        }
    }

    fn default_emitter() -> Self {
        Self {
            inner: DEFAULT_EMITTER.load_full(),
        }
    }

    /// Emits a borrowed [`Event`] directly through this [`Emitter`], stamping this [`Emitter`]'s
    /// authoritative [`Resource`].
    pub fn emit(&self, event: &Event<'_>) {
        let Some(inner) = &self.inner else {
            return;
        };
        let stamped = Event {
            ts: event.ts,
            level: event.level,
            name: event.name,
            resource: &inner.resource,
            baggage: event.baggage,
            body: event.body,
        };
        inner.sink.emit(&stamped);
    }

    #[doc(hidden)]
    #[inline(never)]
    pub fn __emit_macro(&self, level: Level, name: &str, body: &[(&str, Value<'_>)]) {
        let Some(inner) = &self.inner else {
            return;
        };
        let baggage = Scope::current_baggage();
        let event = Event {
            ts: Timestamp::now(),
            level,
            name,
            resource: &inner.resource,
            baggage: &baggage,
            body,
        };
        inner.sink.emit(&event);
    }

    /// Creates a [`Scope`] carrying empty [`Baggage`][crate::Baggage] explicitly bound to this
    /// [`Emitter`].
    pub fn scope(&self) -> Scope {
        Scope::new().with_emitter(self.clone())
    }

    /// Attaches this [`Emitter`] to the current thread (preserving the current
    /// [`Baggage`][crate::Baggage]) until the returned [`ScopeGuard`] drops.
    #[must_use = "ScopeGuard restores the previous emitter on drop"]
    pub fn attach(&self) -> ScopeGuard {
        scope::attach_emitter(self.clone())
    }
}

#[doc(hidden)]
#[inline]
pub fn __active_emitter() -> Option<Emitter> {
    Emitter::active()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Baggage;

    #[test]
    fn test_direct_emit_stamps_authoritative_resource_and_noop() {
        let (root, mem) = Emitter::in_memory();
        let child = root.with_resource("service", "worker");

        let forged_res = Resource::new().with("service", "forged");
        let empty_bag = Baggage::new();
        root.emit(&Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Warn,
            name: "kept.warn",
            resource: &forged_res,
            baggage: &empty_bag,
            body: &[],
        });
        child.emit(&Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Debug,
            name: "child.debug",
            resource: &forged_res,
            baggage: &empty_bag,
            body: &[],
        });

        let noop = Emitter::noop();
        assert!(noop.is_noop());
        noop.emit(&Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Error,
            name: "suppressed.error",
            resource: &forged_res,
            baggage: &empty_bag,
            body: &[],
        });

        let snap = mem.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].name, "kept.warn");
        assert!(snap[0].resource.is_empty());
        assert_eq!(snap[1].name, "child.debug");
        assert_eq!(snap[1].resource.get("service"), Some("worker"));
    }
}
