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

//! Ergonomic Tokio periodic component snapshot scheduler and lightweight atomic helpers for
//! [`observe`].
//!
//! Components own their own hot-path state (plain atomics, [`Counter`], [`Gauge`], or fixed-bucket
//! latency arrays) and emit ordinary structured [`observe::Event`] snapshots on a shared cadence:
//!
//! - [`every`] / [`every_on`] spawn a single lightweight Tokio task sharing one cadence across any
//!   number of components with zero trait boilerplate.
//! - [`SnapshotScheduler`] / [`SnapshotHandle`] support dynamic runtime registration (including
//!   [`Weak`]-backed auto-cleanup when components drop) without a global metric registry.
//! - Every tick executes inside `emitter.scope().attach()` so component snapshots carry the
//!   emitter's authoritative [`observe::Resource`] and never inherit stray request
//!   [`observe::Baggage`].
//! - Uses monotonic `Instant` timing with `MissedTickBehavior::Skip`, non-blocking cancellation on
//!   `Drop`, and deterministic final snapshot capture (`Tick::is_final == true`) on
//!   [`SnapshotTask::shutdown`] / [`SnapshotScheduler::shutdown`].

use std::fmt;
use std::future::Future as _;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use observe::Emitter;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// Error returned when creating or shutting down a snapshot task or scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotError {
    message: String,
}

impl SnapshotError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Returns a human-readable description of the snapshot error.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SnapshotError {}

/// Metadata passed to each periodic snapshot callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    /// Actual monotonic duration elapsed since the previous snapshot capture (or task start on
    /// sequence `1`).
    pub elapsed: Duration,
    /// Actual monotonic duration elapsed since the snapshot task started.
    pub since_start: Duration,
    /// Monotonically increasing 1-based capture sequence number.
    pub sequence: u64,
    /// `true` on the final snapshot executed during graceful [`SnapshotTask::shutdown`] /
    /// [`SnapshotScheduler::shutdown`].
    pub is_final: bool,
}

/// Thin, registry-free monotonic counter (`AtomicU64` with `Ordering::Relaxed`).
///
/// Cumulative counters are drop-resilient across queue saturation and transient transport outages;
/// pair with [`Delta`] when an observer also wants non-destructive per-window deltas.
#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    /// Creates a counter initialized to `0`.
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// Increments the counter by `1`.
    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the counter by `n`.
    #[inline]
    pub fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    /// Reads the current cumulative total.
    #[inline]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Thin, registry-free instantaneous signed gauge (`AtomicI64` with `Ordering::Relaxed`).
#[derive(Debug, Default)]
pub struct Gauge(AtomicI64);

impl Gauge {
    /// Creates a gauge initialized to `value`.
    pub const fn new(value: i64) -> Self {
        Self(AtomicI64::new(value))
    }

    /// Sets the current gauge value.
    #[inline]
    pub fn set(&self, value: i64) {
        self.0.store(value, Ordering::Relaxed);
    }

    /// Increments the gauge by `1`.
    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrements the gauge by `1`.
    #[inline]
    pub fn dec(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }

    /// Adds `delta` to the gauge.
    #[inline]
    pub fn add(&self, delta: i64) {
        self.0.fetch_add(delta, Ordering::Relaxed);
    }

    /// Subtracts `delta` from the gauge.
    #[inline]
    pub fn sub(&self, delta: i64) {
        self.0.fetch_sub(delta, Ordering::Relaxed);
    }

    /// Reads the current gauge value.
    #[inline]
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Non-destructive per-observer delta tracker over a cumulative [`Counter`].
///
/// Unlike destructive `swap(0)`, multiple observers can independently sample the same [`Counter`]
/// without mutating component state. Note that [`Delta::sample`] advances this observer's baseline
/// before event delivery, so if a downstream exporter drops that snapshot event, that single
/// interval's delta field is lost while the cumulative [`Counter`] remains intact for backend
/// rate/increase recovery.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Delta {
    last: u64,
}

impl Delta {
    /// Creates a delta tracker anchored at `0`.
    pub const fn new() -> Self {
        Self { last: 0 }
    }

    /// Creates a delta tracker anchored at `counter`'s current value.
    pub fn from_counter(counter: &Counter) -> Self {
        Self {
            last: counter.get(),
        }
    }

    /// Returns the increment observed on `counter` since the previous [`Delta::sample`] call.
    #[inline]
    pub fn sample(&mut self, counter: &Counter) -> u64 {
        let current = counter.get();
        let diff = current.wrapping_sub(self.last);
        self.last = current;
        diff
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopSignal {
    Running,
    ShutdownFinal,
    CancelImmediate,
}

fn validate_period(period: Duration) -> Result<(), SnapshotError> {
    if period.is_zero() {
        return Err(SnapshotError::new(
            "snapshot period must be greater than zero",
        ));
    }
    if Instant::now().checked_add(period).is_none()
        || tokio::time::Instant::now().checked_add(period).is_none()
    {
        return Err(SnapshotError::new(
            "snapshot period exceeds representable Instant range",
        ));
    }
    Ok(())
}

/// Handle to a running periodic snapshot task spawned via [`every`] or [`every_on`].
///
/// Dropping [`SnapshotTask`] cancels the background task immediately without blocking. For
/// graceful process shutdown, call [`SnapshotTask::shutdown`] to perform one final capture
/// (`Tick::is_final == true`) and wait for the task to exit before flushing exporters.
#[must_use = "dropping SnapshotTask immediately cancels periodic snapshots"]
pub struct SnapshotTask {
    stop_tx: watch::Sender<StopSignal>,
    join: Option<JoinHandle<()>>,
}

impl fmt::Debug for SnapshotTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotTask")
            .field("active", &self.join.is_some())
            .finish()
    }
}

impl SnapshotTask {
    /// Stops periodic ticking, executes one final capture (`Tick::is_final == true`) under a clean
    /// `emitter.scope()`, and awaits task completion.
    ///
    /// # Errors
    ///
    /// Returns [`SnapshotError`] if the snapshot callback panicked or the task was externally
    /// aborted.
    pub async fn shutdown(mut self) -> Result<(), SnapshotError> {
        let _ = self.stop_tx.send_replace(StopSignal::ShutdownFinal);
        let Some(join) = self.join.take() else {
            return Ok(());
        };
        join.await
            .map_err(|err| SnapshotError::new(format!("snapshot task failed: {err}")))
    }
}

impl Drop for SnapshotTask {
    fn drop(&mut self) {
        if self.join.is_some() {
            let _ = self.stop_tx.send_replace(StopSignal::CancelImmediate);
        }
    }
}

/// Spawns a periodic snapshot task on the current Tokio runtime executing `capture` every `period`
/// inside a clean `emitter.scope()` (empty [`observe::Baggage`], authoritative
/// [`observe::Resource`]).
///
/// Multiple components sharing a cadence can be sampled inside one closure so the process keeps a
/// single timer task with explicit ownership.
///
/// # Errors
///
/// Returns [`SnapshotError`] if called outside a Tokio runtime or if `period` is zero or overflows
/// `Instant`.
pub fn every(
    emitter: Emitter,
    period: Duration,
    capture: impl FnMut(Tick) + Send + 'static,
) -> Result<SnapshotTask, SnapshotError> {
    let handle = tokio::runtime::Handle::try_current().map_err(|err| {
        SnapshotError::new(format!(
            "observe_snapshot::every requires a Tokio runtime: {err}"
        ))
    })?;
    every_on(&handle, emitter, period, capture)
}

/// Spawns a periodic snapshot task onto `handle` executing `capture` every `period` inside a clean
/// `emitter.scope()`.
///
/// # Errors
///
/// Returns [`SnapshotError`] if `period` is zero or overflows `Instant`.
pub fn every_on(
    handle: &tokio::runtime::Handle,
    emitter: Emitter,
    period: Duration,
    mut capture: impl FnMut(Tick) + Send + 'static,
) -> Result<SnapshotTask, SnapshotError> {
    validate_period(period)?;
    let (stop_tx, mut stop_rx) = watch::channel(StopSignal::Running);
    let join = handle.spawn(async move {
        let started = Instant::now();
        let mut last_tick = started;
        let mut sequence = 0u64;
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            let signal = {
                let mut tick_fut = std::pin::pin!(interval.tick());
                let mut stop_fut =
                    std::pin::pin!(stop_rx.wait_for(|&sig| sig != StopSignal::Running));
                std::future::poll_fn(|cx| {
                    if let Poll::Ready(res) = stop_fut.as_mut().poll(cx) {
                        return Poll::Ready(
                            res.map(|sig| *sig).unwrap_or(StopSignal::CancelImmediate),
                        );
                    }
                    if tick_fut.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(StopSignal::Running);
                    }
                    Poll::Pending
                })
                .await
            };

            match signal {
                StopSignal::Running => {
                    let now = Instant::now();
                    sequence = sequence.saturating_add(1);
                    let tick = Tick {
                        elapsed: now.saturating_duration_since(last_tick),
                        since_start: now.saturating_duration_since(started),
                        sequence,
                        is_final: false,
                    };
                    last_tick = now;
                    let _scope = emitter.scope().attach();
                    capture(tick);
                }
                StopSignal::ShutdownFinal => {
                    let now = Instant::now();
                    sequence = sequence.saturating_add(1);
                    let tick = Tick {
                        elapsed: now.saturating_duration_since(last_tick),
                        since_start: now.saturating_duration_since(started),
                        sequence,
                        is_final: true,
                    };
                    let _scope = emitter.scope().attach();
                    capture(tick);
                    return;
                }
                StopSignal::CancelImmediate => return,
            }
        }
    });
    Ok(SnapshotTask {
        stop_tx,
        join: Some(join),
    })
}

enum CallbackSlot {
    Guarded {
        alive: Arc<AtomicBool>,
        f: Box<dyn FnMut(Tick) + Send>,
    },
    WeakFn(Box<dyn FnMut(Tick) -> bool + Send>),
}

struct SchedulerState {
    closed: bool,
    slots: Vec<CallbackSlot>,
}

struct ClearOnExit(Arc<Mutex<SchedulerState>>);

impl Drop for ClearOnExit {
    fn drop(&mut self) {
        let drained = {
            let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            guard.closed = true;
            std::mem::take(&mut guard.slots)
        };
        drop(drained);
    }
}

/// RAII guard unregistering a callback registered via [`SnapshotScheduler::register_fn`] or
/// [`SnapshotHandle::register_fn`].
#[must_use = "dropping SnapshotGuard unregisters the snapshot callback"]
#[derive(Debug)]
pub struct SnapshotGuard {
    alive: Arc<AtomicBool>,
}

impl Drop for SnapshotGuard {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
    }
}

/// Cloneable registration handle for a [`SnapshotScheduler`], designed for dependency injection
/// into subsystems that dynamically spawn and drop components.
#[derive(Clone)]
pub struct SnapshotHandle {
    state: Arc<Mutex<SchedulerState>>,
}

impl fmt::Debug for SnapshotHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (closed, registered) = {
            let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            (guard.closed, guard.slots.len())
        };
        f.debug_struct("SnapshotHandle")
            .field("registered", &registered)
            .field("closed", &closed)
            .finish()
    }
}

impl SnapshotHandle {
    /// Registers a closure invoked on each tick until the returned [`SnapshotGuard`] is dropped.
    ///
    /// If the owning [`SnapshotScheduler`] has already stopped, `capture` is dropped immediately
    /// and a no-op guard is returned.
    pub fn register_fn(&self, capture: impl FnMut(Tick) + Send + 'static) -> SnapshotGuard {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.closed {
            drop(guard);
            drop(capture);
            return SnapshotGuard {
                alive: Arc::new(AtomicBool::new(false)),
            };
        }
        let alive = Arc::new(AtomicBool::new(true));
        guard.slots.push(CallbackSlot::Guarded {
            alive: Arc::clone(&alive),
            f: Box::new(capture),
        });
        SnapshotGuard { alive }
    }

    /// Registers a component behind a [`Weak`] pointer; once the component is dropped, its entry
    /// is automatically pruned on the next tick without requiring a guard.
    ///
    /// If the owning [`SnapshotScheduler`] has already stopped, `capture` is dropped immediately.
    pub fn register_weak<T: Send + Sync + 'static>(
        &self,
        target: Weak<T>,
        mut capture: impl FnMut(&T, Tick) + Send + 'static,
    ) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.closed {
            drop(guard);
            drop(capture);
            return;
        }
        guard.slots.push(CallbackSlot::WeakFn(Box::new(move |tick| {
            if let Some(strong) = target.upgrade() {
                capture(&strong, tick);
                true
            } else {
                false
            }
        })));
    }
}

/// Dependency-injected dynamic snapshot scheduler sharing one Tokio timer task across components
/// that may be registered and dropped at runtime.
#[must_use = "dropping SnapshotScheduler immediately cancels periodic snapshots"]
pub struct SnapshotScheduler {
    handle: SnapshotHandle,
    task: SnapshotTask,
}

impl fmt::Debug for SnapshotScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotScheduler")
            .field("handle", &self.handle)
            .field("task", &self.task)
            .finish()
    }
}

impl SnapshotScheduler {
    /// Spawns a [`SnapshotScheduler`] on the current Tokio runtime ticking every `period`.
    ///
    /// # Errors
    ///
    /// Returns [`SnapshotError`] if called outside a Tokio runtime or if `period` is invalid.
    pub fn spawn(emitter: Emitter, period: Duration) -> Result<Self, SnapshotError> {
        let rt = tokio::runtime::Handle::try_current().map_err(|err| {
            SnapshotError::new(format!(
                "SnapshotScheduler::spawn requires a Tokio runtime: {err}"
            ))
        })?;
        Self::spawn_on(&rt, emitter, period)
    }

    /// Spawns a [`SnapshotScheduler`] onto `handle` ticking every `period`.
    ///
    /// # Errors
    ///
    /// Returns [`SnapshotError`] if `period` is zero or overflows `Instant`.
    pub fn spawn_on(
        handle: &tokio::runtime::Handle,
        emitter: Emitter,
        period: Duration,
    ) -> Result<Self, SnapshotError> {
        let state = Arc::new(Mutex::new(SchedulerState {
            closed: false,
            slots: Vec::new(),
        }));
        let task_cleanup = ClearOnExit(Arc::clone(&state));
        let task = every_on(handle, emitter, period, move |tick| {
            let state_ref = &task_cleanup.0;
            // Drain active slots out of the mutex before invoking callbacks so callbacks can
            // register/unregister entries without deadlocking.
            let mut batch = {
                let mut guard = state_ref.lock().unwrap_or_else(PoisonError::into_inner);
                std::mem::take(&mut guard.slots)
            };
            let mut retained = Vec::with_capacity(batch.len());
            for mut slot in batch.drain(..) {
                let keep = match &mut slot {
                    CallbackSlot::Guarded { alive, f } => {
                        if alive.load(Ordering::Acquire) {
                            f(tick);
                            alive.load(Ordering::Acquire)
                        } else {
                            false
                        }
                    }
                    CallbackSlot::WeakFn(f) => f(tick),
                };
                if keep && !tick.is_final {
                    retained.push(slot);
                }
            }
            if tick.is_final {
                // Close and drain any callbacks registered during the final tick outside the lock
                // so closures holding `SnapshotHandle` clones cannot form a leak cycle.
                let trailing = {
                    let mut guard = state_ref.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.closed = true;
                    std::mem::take(&mut guard.slots)
                };
                drop(trailing);
                drop(retained);
            } else {
                let mut guard = state_ref.lock().unwrap_or_else(PoisonError::into_inner);
                retained.append(&mut guard.slots);
                guard.slots = retained;
            }
        })?;
        Ok(Self {
            handle: SnapshotHandle { state },
            task,
        })
    }

    /// Returns a cloneable [`SnapshotHandle`] for registering callbacks from subsystems.
    pub fn handle(&self) -> SnapshotHandle {
        self.handle.clone()
    }

    /// Registers a closure invoked on each tick until the returned [`SnapshotGuard`] is dropped.
    pub fn register_fn(&self, capture: impl FnMut(Tick) + Send + 'static) -> SnapshotGuard {
        self.handle.register_fn(capture)
    }

    /// Registers a [`Weak`]-referenced component automatically pruned once dropped.
    pub fn register_weak<T: Send + Sync + 'static>(
        &self,
        target: Weak<T>,
        capture: impl FnMut(&T, Tick) + Send + 'static,
    ) {
        self.handle.register_weak(target, capture);
    }

    /// Stops periodic ticking, executes one final capture (`Tick::is_final == true`) across all
    /// live registered callbacks, and awaits task completion.
    ///
    /// # Errors
    ///
    /// Returns [`SnapshotError`] if a callback panicked or the task was externally aborted.
    pub async fn shutdown(self) -> Result<(), SnapshotError> {
        self.task.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use observe::Baggage;
    use observe::JsonValue;
    use observe::attach_baggage;
    use observe::current_baggage;

    use super::*;

    #[test]
    fn test_counter_gauge_delta_and_validation() {
        let counter = Counter::new();
        assert_eq!(counter.get(), 0);
        counter.inc();
        counter.add(4);
        assert_eq!(counter.get(), 5);

        let mut d1 = Delta::new();
        let mut d2 = Delta::from_counter(&counter);
        assert_eq!(d1.sample(&counter), 5);
        assert_eq!(d2.sample(&counter), 0);
        counter.add(3);
        assert_eq!(d1.sample(&counter), 3);
        assert_eq!(d2.sample(&counter), 3);
        assert_eq!(counter.get(), 8);

        let gauge = Gauge::new(10);
        gauge.inc();
        gauge.sub(4);
        gauge.add(2);
        gauge.dec();
        assert_eq!(gauge.get(), 8);
        gauge.set(-3);
        assert_eq!(gauge.get(), -3);

        // Outside a Tokio runtime, `every` and `SnapshotScheduler::spawn` fail cleanly.
        assert!(every(Emitter::noop(), Duration::from_secs(1), |_| {}).is_err());
        assert!(SnapshotScheduler::spawn(Emitter::noop(), Duration::from_secs(1)).is_err());
    }

    #[tokio::test]
    async fn test_every_scope_isolation_monotonic_ticks_and_final_shutdown() {
        assert!(every(Emitter::noop(), Duration::ZERO, |_| {}).is_err());

        let (root, mem) = Emitter::in_memory();
        let emitter = root
            .with_resource("service", "cache")
            .with_resource("instance_id", "api-0");

        let hits = Arc::new(Counter::new());
        let hits_task = Arc::clone(&hits);
        let mut delta = Delta::new();

        // Spawn and shut down while request baggage is attached to the caller thread; snapshots
        // MUST stay completely isolated from request baggage, and caller baggage MUST stay intact.
        let req_bag = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-99");
        let task = {
            let _bag_guard = attach_baggage(req_bag.clone());
            every(emitter.clone(), Duration::from_millis(15), move |tick| {
                observe::info!(
                    "cache.snapshot",
                    hits_total = hits_task.get(),
                    hits_delta = delta.sample(&hits_task),
                    elapsed_s = tick.elapsed.as_secs_f64(),
                    seq = tick.sequence,
                    is_final = tick.is_final,
                );
            })
            .unwrap()
        };

        hits.add(10);
        tokio::time::sleep(Duration::from_millis(40)).await;
        hits.add(5);

        {
            let _bag_guard = attach_baggage(req_bag.clone());
            task.shutdown().await.unwrap();
            assert_eq!(current_baggage(), req_bag);
        }

        let events = mem.take();
        assert!(events.len() >= 2, "expected periodic + final snapshots");
        for (idx, ev) in events.iter().enumerate() {
            assert_eq!(ev.name, "cache.snapshot");
            assert_eq!(ev.resource.get("service"), Some("cache"));
            assert_eq!(ev.resource.get("instance_id"), Some("api-0"));
            assert!(
                ev.baggage.is_empty(),
                "snapshot must never inherit caller baggage"
            );
            assert_eq!(
                ev.field("seq").and_then(JsonValue::as_u64),
                Some((idx + 1) as u64)
            );
        }
        let last = events.last().unwrap();
        assert_eq!(
            last.field("is_final").and_then(JsonValue::as_bool),
            Some(true)
        );
        assert_eq!(
            last.field("hits_total").and_then(JsonValue::as_u64),
            Some(15)
        );
        let sum_deltas: u64 = events
            .iter()
            .map(|e| e.field("hits_delta").and_then(JsonValue::as_u64).unwrap())
            .sum();
        assert_eq!(sum_deltas, 15);
    }

    #[tokio::test]
    async fn test_scheduler_dynamic_weak_guard_reentrancy_and_panic_reporting() {
        let (root, mem) = Emitter::in_memory();
        let emitter = root.with_resource("service", "storage");
        let scheduler =
            SnapshotScheduler::spawn(emitter.clone(), Duration::from_millis(15)).unwrap();
        let handle = scheduler.handle();

        struct Shard {
            id: u32,
            ops: Counter,
        }
        let shard = Arc::new(Shard {
            id: 7,
            ops: Counter::new(),
        });
        shard.ops.add(42);
        handle.register_weak(Arc::downgrade(&shard), |s, tick| {
            observe::info!(
                "shard.snapshot",
                shard_id = s.id,
                ops_total = s.ops.get(),
                is_final = tick.is_final,
            );
        });

        let handle_reentrant = handle.clone();
        let registered_once = Arc::new(AtomicBool::new(false));
        let registered_once_c = Arc::clone(&registered_once);
        let guard = scheduler.register_fn(move |tick| {
            if !registered_once_c.swap(true, Ordering::AcqRel) {
                // Reentrant registration inside a callback must not deadlock.
                let _ = handle_reentrant.register_fn(|_| {});
            }
            observe::info!("guarded.snapshot", seq = tick.sequence);
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        drop(shard);
        drop(guard);

        scheduler.shutdown().await.unwrap();

        let events = mem.take();
        assert!(events.iter().any(|e| {
            e.name == "shard.snapshot"
                && e.field("shard_id").and_then(JsonValue::as_u64) == Some(7)
                && e.field("ops_total").and_then(JsonValue::as_u64) == Some(42)
        }));
        assert!(events.iter().any(|e| e.name == "guarded.snapshot"));
        // Dropped shard and guard must not emit on final tick.
        assert!(!events.iter().any(|e| {
            e.name == "shard.snapshot"
                && e.field("is_final").and_then(JsonValue::as_bool) == Some(true)
        }));

        // Callback panic surfaces cleanly from `shutdown()`.
        let panicking = every(emitter, Duration::from_millis(5), |_| {
            panic!("snapshot boom");
        })
        .unwrap();
        let err = panicking.shutdown().await.unwrap_err();
        assert!(err.message().contains("snapshot task failed"));
    }

    #[tokio::test]
    async fn test_scheduler_clears_callbacks_on_shutdown_and_drop_breaking_handle_cycles() {
        // 1. Callback capturing a `SnapshotHandle` clone and registering during the final tick
        // must not leak after `shutdown()`.
        let scheduler =
            SnapshotScheduler::spawn(Emitter::noop(), Duration::from_secs(600)).unwrap();
        let handle = scheduler.handle();
        let inside = handle.clone();
        let sentinel = Arc::new(());
        let weak = Arc::downgrade(&sentinel);
        let guard = handle.register_fn(move |_| {
            std::hint::black_box(&sentinel);
            let _ = inside.register_fn(|_| {});
        });
        scheduler.shutdown().await.unwrap();
        drop(guard);
        assert_eq!(weak.strong_count(), 0);

        // Post-shutdown registration must drop closures immediately.
        let post_sentinel = Arc::new(());
        let post_weak = Arc::downgrade(&post_sentinel);
        let _dead_guard = handle.register_fn(move |_| {
            std::hint::black_box(&post_sentinel);
        });
        assert_eq!(post_weak.strong_count(), 0);
        drop(handle);

        // 2. Dropping `SnapshotScheduler` without `shutdown()` also clears callbacks cleanly.
        let scheduler2 =
            SnapshotScheduler::spawn(Emitter::noop(), Duration::from_secs(600)).unwrap();
        let handle2 = scheduler2.handle();
        let inside2 = handle2.clone();
        let sentinel2 = Arc::new(());
        let weak2 = Arc::downgrade(&sentinel2);
        let guard2 = handle2.register_fn(move |_| {
            std::hint::black_box((&sentinel2, &inside2));
        });
        drop(scheduler2);
        drop(guard2);
        drop(handle2);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(weak2.strong_count(), 0);
    }
}
