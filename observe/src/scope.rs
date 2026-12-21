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

use std::cell::Cell;
use std::cell::RefCell;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task;
use std::task::Poll;
use std::thread::LocalKey;

use baggage::Baggage;

use crate::emitter::Emitter;

/// Execution scope pairing portable causal [`Baggage`] with an optional explicit [`Emitter`]
/// override.
///
/// Propagate a [`Scope`] synchronously via [`Scope::attach`] or asynchronously across `.await`
/// points and cancellation drops via [`FutureExt::in_scope`].
///
/// When `emitter` is `None` (the default on [`Scope::new`]), attaching or polling the scope
/// **inherits** the enclosing thread/task's active [`Emitter`] without resetting it. When
/// `emitter` is `Some(em)` (for example via [`Emitter::scope`] or [`Scope::with_emitter`]), the
/// scope **overrides** the active [`Emitter`] with `em` (including [`Emitter::noop`] for
/// suppression).
#[derive(Debug, Clone, Default)]
pub struct Scope {
    baggage: Baggage,
    emitter: Option<Emitter>,
}

impl Scope {
    /// Creates an empty [`Scope`] with empty [`Baggage`] that inherits the active [`Emitter`].
    pub const fn new() -> Self {
        Self {
            baggage: Baggage::new(),
            emitter: None,
        }
    }

    /// Captures the current thread's active [`Scope`] (both active [`Baggage`] and active scoped
    /// [`Emitter`] override, if any) for propagation across task spawns.
    pub fn current() -> Self {
        Self {
            baggage: Self::current_baggage(),
            emitter: try_with_active_emitter(|em| em.cloned()).flatten(),
        }
    }

    /// Returns a clone of the current thread's active [`Baggage`].
    pub fn current_baggage() -> Baggage {
        BAGGAGE_STACK
            .try_with(|stack| {
                if !stack.has_active.get() {
                    Baggage::new()
                } else {
                    stack.inner.borrow().top().cloned().unwrap_or_default()
                }
            })
            .unwrap_or_default()
    }

    /// Returns a reference to the [`Baggage`] carried by this scope.
    pub const fn baggage(&self) -> &Baggage {
        &self.baggage
    }

    /// Returns the explicit [`Emitter`] override carried by this scope, or `None` when inheriting
    /// the active [`Emitter`].
    pub const fn emitter(&self) -> Option<&Emitter> {
        self.emitter.as_ref()
    }

    /// Replaces the [`Baggage`] carried by this scope.
    pub fn with_baggage(mut self, baggage: Baggage) -> Self {
        self.baggage = baggage;
        self
    }

    /// Sets an explicit [`Emitter`] override on this scope.
    pub fn with_emitter(mut self, emitter: Emitter) -> Self {
        self.emitter = Some(emitter);
        self
    }

    /// Clears any explicit [`Emitter`] override on this scope so it inherits the active
    /// [`Emitter`].
    pub fn without_emitter(mut self) -> Self {
        self.emitter = None;
        self
    }

    /// Installs this [`Scope`] on the current thread until the returned [`ScopeGuard`] drops.
    ///
    /// Always replaces the active [`Baggage`] with `self.baggage`, and overrides the active
    /// [`Emitter`] only when `self.emitter` is `Some(...)` (inheriting it otherwise).
    pub fn attach(self) -> ScopeGuard {
        let baggage_id = push_baggage_slot(self.baggage);
        let emitter_id = match self.emitter {
            Some(em) => push_emitter_slot(em),
            None => 0,
        };
        ScopeGuard::new(baggage_id, emitter_id)
    }
}

/// Returns a clone of the current thread's active [`Baggage`] (symmetric with [`attach_baggage`]).
pub fn current_baggage() -> Baggage {
    Scope::current_baggage()
}

/// Attaches `baggage` to the current thread while preserving the active [`Emitter`], restoring the
/// previous [`Baggage`] when the returned [`ScopeGuard`] drops.
pub fn attach_baggage(baggage: Baggage) -> ScopeGuard {
    ScopeGuard::new(push_baggage_slot(baggage), 0)
}

pub(crate) fn attach_emitter(emitter: Emitter) -> ScopeGuard {
    ScopeGuard::new(0, push_emitter_slot(emitter))
}

struct IdStack<T> {
    next_id: u64,
    frames: Vec<(u64, T)>,
}

impl<T> IdStack<T> {
    const fn new() -> Self {
        Self {
            next_id: 1,
            frames: Vec::new(),
        }
    }

    fn top(&self) -> Option<&T> {
        self.frames.last().map(|(_, value)| value)
    }

    fn push(&mut self, value: T) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        self.frames.push((id, value));
        id
    }

    fn pop(&mut self, id: u64) -> Option<T> {
        if self.frames.last().is_some_and(|(fid, _)| *fid == id) {
            return self.frames.pop().map(|(_, value)| value);
        }
        let pos = self.frames.iter().rposition(|(fid, _)| *fid == id)?;
        Some(self.frames.remove(pos).1)
    }
}

struct BaggageStack {
    depth: Cell<usize>,
    has_active: Cell<bool>,
    inner: RefCell<IdStack<Baggage>>,
}

impl BaggageStack {
    const fn new() -> Self {
        Self {
            depth: Cell::new(0),
            has_active: Cell::new(false),
            inner: RefCell::new(IdStack::new()),
        }
    }

    fn push(&self, value: Baggage) -> u64 {
        let active = !value.is_empty();
        let mut inner = self.inner.borrow_mut();
        let id = inner.push(value);
        self.depth.set(inner.frames.len());
        self.has_active.set(active);
        id
    }

    fn pop(&self, id: u64) -> Option<Baggage> {
        let mut inner = self.inner.borrow_mut();
        let removed = inner.pop(id);
        self.depth.set(inner.frames.len());
        self.has_active
            .set(inner.top().is_some_and(|b| !b.is_empty()));
        removed
    }
}

struct EmitterStack {
    depth: Cell<usize>,
    inner: RefCell<IdStack<Emitter>>,
}

impl EmitterStack {
    const fn new() -> Self {
        Self {
            depth: Cell::new(0),
            inner: RefCell::new(IdStack::new()),
        }
    }

    fn push(&self, value: Emitter) -> u64 {
        let mut inner = self.inner.borrow_mut();
        let id = inner.push(value);
        self.depth.set(inner.frames.len());
        id
    }

    fn pop(&self, id: u64) -> Option<Emitter> {
        let mut inner = self.inner.borrow_mut();
        let removed = inner.pop(id);
        self.depth.set(inner.frames.len());
        removed
    }
}

thread_local! {
    static BAGGAGE_STACK: BaggageStack = const { BaggageStack::new() };
    static EMITTER_STACK: EmitterStack = const { EmitterStack::new() };
}

fn enter_baggage_slot(slot: &mut Option<Baggage>) -> u64 {
    if slot.is_none() {
        return 0;
    }
    BAGGAGE_STACK
        .try_with(|stack| {
            let candidate = slot.as_ref().expect("checked Some above");
            if stack.depth.get() == 0 && candidate.is_empty() {
                0
            } else {
                stack.push(slot.take().expect("checked Some above"))
            }
        })
        .unwrap_or(0)
}

fn enter_emitter_slot(slot: &mut Option<Emitter>) -> u64 {
    if slot.is_none() {
        return 0;
    }
    EMITTER_STACK
        .try_with(|stack| stack.push(slot.take().expect("checked Some above")))
        .unwrap_or(0)
}

fn push_baggage_slot(value: Baggage) -> u64 {
    let mut slot = Some(value);
    enter_baggage_slot(&mut slot)
}

fn push_emitter_slot(value: Emitter) -> u64 {
    let mut slot = Some(value);
    enter_emitter_slot(&mut slot)
}

fn pop_baggage_slot(key: &'static LocalKey<BaggageStack>, id: u64) -> Option<Baggage> {
    if id == 0 {
        return None;
    }
    key.try_with(|stack| stack.pop(id)).ok().flatten()
}

fn pop_emitter_slot(key: &'static LocalKey<EmitterStack>, id: u64) -> Option<Emitter> {
    if id == 0 {
        return None;
    }
    key.try_with(|stack| stack.pop(id)).ok().flatten()
}

#[inline]
pub(crate) fn try_with_active_emitter<R>(f: impl FnOnce(Option<&Emitter>) -> R) -> Option<R> {
    EMITTER_STACK
        .try_with(|stack| {
            if stack.depth.get() == 0 {
                f(None)
            } else {
                let inner = stack.inner.borrow();
                f(inner.top())
            }
        })
        .ok()
}

pub(crate) enum ScopedEmitterCheck {
    Disabled,
    Scoped(Emitter),
    UseDefault,
}

#[inline]
pub(crate) fn try_check_scoped_emitter() -> ScopedEmitterCheck {
    match EMITTER_STACK.try_with(|stack| {
        if stack.depth.get() == 0 {
            ScopedEmitterCheck::UseDefault
        } else {
            let inner = stack.inner.borrow();
            match inner.top() {
                Some(em) if !em.is_noop() => ScopedEmitterCheck::Scoped(em.clone()),
                Some(_) => ScopedEmitterCheck::Disabled,
                None => ScopedEmitterCheck::UseDefault,
            }
        }
    }) {
        Ok(res) => res,
        // TLS tearing down -> fail safe to noop.
        Err(_) => ScopedEmitterCheck::Disabled,
    }
}

/// RAII guard restoring the previous thread-local [`Scope`] when dropped.
#[must_use = "dropping ScopeGuard immediately restores the previous scope"]
#[derive(Debug)]
pub struct ScopeGuard {
    baggage_id: u64,
    emitter_id: u64,
    not_send: PhantomData<*const ()>,
}

impl ScopeGuard {
    const fn new(baggage_id: u64, emitter_id: u64) -> Self {
        Self {
            baggage_id,
            emitter_id,
            not_send: PhantomData,
        }
    }
}

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        // Release both RefCell borrows BEFORE dropping removed values so sink destructors
        // querying `Scope::current()` or emitting events cannot re-borrow TLS stacks.
        let removed_baggage = pop_baggage_slot(&BAGGAGE_STACK, self.baggage_id);
        let removed_emitter = pop_emitter_slot(&EMITTER_STACK, self.emitter_id);
        drop(removed_baggage);
        drop(removed_emitter);
    }
}

struct PollScopeGuard<'a> {
    baggage_slot: &'a mut Option<Baggage>,
    baggage_id: u64,
    emitter_slot: &'a mut Option<Emitter>,
    emitter_id: u64,
}

impl<'a> PollScopeGuard<'a> {
    fn enter(baggage_slot: &'a mut Option<Baggage>, emitter_slot: &'a mut Option<Emitter>) -> Self {
        let baggage_id = enter_baggage_slot(baggage_slot);
        let emitter_id = enter_emitter_slot(emitter_slot);
        Self {
            baggage_slot,
            baggage_id,
            emitter_slot,
            emitter_id,
        }
    }
}

impl Drop for PollScopeGuard<'_> {
    fn drop(&mut self) {
        // Move active slots back out of TLS into `InScope` without touching `Arc` reference counts.
        if let Some(restored) = pop_baggage_slot(&BAGGAGE_STACK, self.baggage_id) {
            *self.baggage_slot = Some(restored);
        }
        if let Some(restored) = pop_emitter_slot(&EMITTER_STACK, self.emitter_id) {
            *self.emitter_slot = Some(restored);
        }
    }
}

pin_project_lite::pin_project! {
    /// Future adapter installing a [`Scope`], [`Baggage`], or [`Emitter`] across every poll AND
    /// during cancellation drop cleanup.
    #[must_use = "futures do nothing unless awaited or polled"]
    pub struct InScope<F> {
        #[pin]
        future: Option<F>,
        baggage: Option<Baggage>,
        emitter: Option<Emitter>,
    }

    impl<F> PinnedDrop for InScope<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            if this.future.is_some() {
                let _guard = PollScopeGuard::enter(this.baggage, this.emitter);
                this.future.set(None);
            }
        }
    }
}

impl<F: Future> Future for InScope<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _guard = PollScopeGuard::enter(this.baggage, this.emitter);
        this.future
            .as_pin_mut()
            .expect("InScope future polled after drop")
            .poll(cx)
    }
}

/// Extension trait attaching a [`Scope`], [`Baggage`], or [`Emitter`] to any [`Future`].
pub trait FutureExt: Future + Sized {
    /// Propagates `scope` across every poll and cancellation drop.
    ///
    /// Replaces the active [`Baggage`] with `scope.baggage()`, and overrides the active
    /// [`Emitter`] when `scope.emitter()` is `Some(...)` (inheriting it when `None`).
    fn in_scope(self, scope: Scope) -> InScope<Self> {
        InScope {
            future: Some(self),
            baggage: Some(scope.baggage),
            emitter: scope.emitter,
        }
    }

    /// Propagates `baggage` across every poll and cancellation drop while inheriting the active
    /// [`Emitter`].
    fn in_baggage(self, baggage: Baggage) -> InScope<Self> {
        InScope {
            future: Some(self),
            baggage: Some(baggage),
            emitter: None,
        }
    }

    /// Propagates `emitter` across every poll and cancellation drop while inheriting the active
    /// [`Baggage`].
    fn in_emitter(self, emitter: Emitter) -> InScope<Self> {
        InScope {
            future: Some(self),
            baggage: None,
            emitter: Some(emitter),
        }
    }
}

impl<F: Future + Sized> FutureExt for F {}
