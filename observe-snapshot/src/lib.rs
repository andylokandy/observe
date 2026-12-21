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

use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use observe::Emitter;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio::time::MissedTickBehavior;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    pub elapsed: Duration,
    pub since_start: Duration,
    pub sequence: u64,
    pub is_final: bool,
}

#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default)]
pub struct Gauge(AtomicI64);

impl Gauge {
    pub const fn new(value: i64) -> Self {
        Self(AtomicI64::new(value))
    }

    #[inline]
    pub fn set(&self, value: i64) {
        self.0.store(value, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn dec(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn add(&self, delta: i64) {
        self.0.fetch_add(delta, Ordering::Relaxed);
    }

    #[inline]
    pub fn sub(&self, delta: i64) {
        self.0.fetch_sub(delta, Ordering::Relaxed);
    }

    #[inline]
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Delta {
    last: u64,
}

impl Delta {
    pub const fn new() -> Self {
        Self { last: 0 }
    }

    pub fn from_counter(counter: &Counter) -> Self {
        Self {
            last: counter.get(),
        }
    }

    #[inline]
    pub fn sample(&mut self, counter: &Counter) -> u64 {
        let current = counter.get();
        let diff = current.wrapping_sub(self.last);
        self.last = current;
        diff
    }
}

#[derive(Debug)]
#[must_use]
pub struct SnapshotTask {
    stop: oneshot::Sender<()>,
    join: JoinHandle<()>,
}

impl SnapshotTask {
    pub async fn shutdown(self) -> Result<(), SnapshotError> {
        let _ = self.stop.send(());
        self.join
            .await
            .map_err(|err| SnapshotError::new(format!("snapshot task failed: {err}")))
    }
}

pub fn every(
    emitter: Emitter,
    period: Duration,
    capture: impl FnMut(Tick) + Send + 'static,
) -> Result<SnapshotTask, SnapshotError> {
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|err| SnapshotError::new(format!("snapshot requires a Tokio runtime: {err}")))?;
    every_on(&handle, emitter, period, capture)
}

pub fn every_on(
    handle: &tokio::runtime::Handle,
    emitter: Emitter,
    period: Duration,
    mut capture: impl FnMut(Tick) + Send + 'static,
) -> Result<SnapshotTask, SnapshotError> {
    if period.is_zero() {
        return Err(SnapshotError::new(
            "snapshot period must be greater than zero",
        ));
    }
    let started = Instant::now();
    let Some(first) = started.checked_add(period) else {
        return Err(SnapshotError::new(
            "snapshot period exceeds representable Instant range",
        ));
    };
    let (stop, mut shutdown) = oneshot::channel();
    let join = handle.spawn(emitter.context().bind(async move {
        let mut last = started;
        let mut sequence = 0u64;
        let mut interval = tokio::time::interval_at(first, period);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let is_final = tokio::select! {
                biased;
                result = &mut shutdown => {
                    if result.is_err() {
                        return;
                    }
                    true
                }
                _ = interval.tick() => false,
            };
            let now = Instant::now();
            sequence = sequence.saturating_add(1);
            capture(Tick {
                elapsed: now.saturating_duration_since(last),
                since_start: now.saturating_duration_since(started),
                sequence,
                is_final,
            });
            if is_final {
                return;
            }
            last = now;
        }
    }));
    Ok(SnapshotTask { stop, join })
}

type Capture = Box<dyn FnMut(Tick) -> bool + Send>;

#[must_use]
#[derive(Debug)]
pub struct SnapshotGuard {
    alive: Arc<AtomicBool>,
}

impl Drop for SnapshotGuard {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
    }
}

#[derive(Debug, Clone)]
pub struct SnapshotHandle {
    slots: Weak<Mutex<Vec<Capture>>>,
}

impl SnapshotHandle {
    pub fn register_fn(&self, mut capture: impl FnMut(Tick) + Send + 'static) -> SnapshotGuard {
        let alive = Arc::new(AtomicBool::new(true));
        let guard = SnapshotGuard {
            alive: alive.clone(),
        };
        if let Some(slots) = self.slots.upgrade() {
            let mut slots = slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.push(Box::new(move |tick| {
                if !alive.load(Ordering::Acquire) {
                    return false;
                }
                capture(tick);
                alive.load(Ordering::Acquire)
            }));
        }
        guard
    }

    pub fn register_weak<T: Send + Sync + 'static>(
        &self,
        target: Weak<T>,
        mut capture: impl FnMut(&T, Tick) + Send + 'static,
    ) {
        if let Some(slots) = self.slots.upgrade() {
            let mut slots = slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.push(Box::new(move |tick| {
                let Some(component) = target.upgrade() else {
                    return false;
                };
                capture(&component, tick);
                true
            }));
        }
    }
}

#[must_use]
#[derive(Debug)]
pub struct SnapshotScheduler {
    handle: SnapshotHandle,
    task: SnapshotTask,
}

impl SnapshotScheduler {
    pub fn spawn(emitter: Emitter, period: Duration) -> Result<Self, SnapshotError> {
        let handle = tokio::runtime::Handle::try_current().map_err(|err| {
            SnapshotError::new(format!("snapshot requires a Tokio runtime: {err}"))
        })?;
        Self::spawn_on(&handle, emitter, period)
    }

    pub fn spawn_on(
        runtime: &tokio::runtime::Handle,
        emitter: Emitter,
        period: Duration,
    ) -> Result<Self, SnapshotError> {
        let slots = Arc::new(Mutex::new(Vec::<Capture>::new()));
        let handle = SnapshotHandle {
            slots: Arc::downgrade(&slots),
        };
        let task = every_on(runtime, emitter, period, move |tick| {
            let mut batch = {
                let mut slots = slots.lock().unwrap_or_else(PoisonError::into_inner);
                std::mem::take(&mut *slots)
            };
            batch.retain_mut(|capture| capture(tick));
            if !tick.is_final {
                let mut slots = slots.lock().unwrap_or_else(PoisonError::into_inner);
                batch.append(&mut *slots);
                *slots = batch;
            }
        })?;
        Ok(Self { handle, task })
    }

    pub fn handle(&self) -> SnapshotHandle {
        self.handle.clone()
    }

    pub fn register_fn(&self, capture: impl FnMut(Tick) + Send + 'static) -> SnapshotGuard {
        self.handle.register_fn(capture)
    }

    pub fn register_weak<T: Send + Sync + 'static>(
        &self,
        target: Weak<T>,
        capture: impl FnMut(&T, Tick) + Send + 'static,
    ) {
        self.handle.register_weak(target, capture);
    }

    pub async fn shutdown(self) -> Result<(), SnapshotError> {
        self.task.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use observe::Context;
    use observe::MemorySink;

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

        assert!(every(Emitter::default(), Duration::from_secs(1), |_| {}).is_err());
        assert!(SnapshotScheduler::spawn(Emitter::default(), Duration::from_secs(1)).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn test_every_scope_isolation_monotonic_ticks_and_final_shutdown() {
        assert!(every(Emitter::default(), Duration::ZERO, |_| {}).is_err());

        let mem = MemorySink::new();
        let emitter = Emitter::builder()
            .resource("service", "cache")
            .resource("instance_id", "api-0")
            .events(mem.clone())
            .build();

        let hits = Arc::new(Counter::new());
        let hits_task = Arc::clone(&hits);
        let mut delta = Delta::new();

        let request = emitter.context().with("request_id", "req-99");
        request
            .bind(async {
                let task = every(emitter, Duration::from_millis(15), move |tick| {
                    observe::event!(
                        "cache.snapshot",
                        hits_total = hits_task.get(),
                        hits_delta = delta.sample(&hits_task),
                        elapsed_s = tick.elapsed.as_secs_f64(),
                        seq = tick.sequence,
                        is_final = tick.is_final,
                    );
                })
                .unwrap();
                hits.add(10);
                tokio::time::sleep(Duration::from_millis(40)).await;
                hits.add(5);
                task.shutdown().await.unwrap();
                assert_eq!(Context::current().get("request_id"), Some("req-99"));
            })
            .await;

        let events = mem.take();
        assert!(events.len() >= 2, "expected periodic + final snapshots");
        for (idx, ev) in events.iter().enumerate() {
            assert_eq!(ev.name, "cache.snapshot");
            assert_eq!(ev.resource.get("service"), Some("cache"));
            assert_eq!(ev.resource.get("instance_id"), Some("api-0"));
            assert!(ev.context.is_empty());
            assert_eq!(ev.level, None);
            assert_eq!(ev.body["seq"], (idx + 1) as u64);
            assert!(ev.body["elapsed_s"].as_f64().unwrap() > 0.0);
        }
        let last = events.last().unwrap();
        assert_eq!(last.body["is_final"], true);
        assert_eq!(last.body["hits_total"], 15);
        let sum_deltas: u64 = events
            .iter()
            .map(|e| e.body["hits_delta"].as_u64().unwrap())
            .sum();
        assert_eq!(sum_deltas, 15);
    }

    #[tokio::test(start_paused = true)]
    async fn test_scheduler_dynamic_weak_guard_reentrancy_and_panic_reporting() {
        let mem = MemorySink::new();
        let emitter = Emitter::builder()
            .resource("service", "storage")
            .events(mem.clone())
            .build();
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
            observe::event!(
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
                let _ = handle_reentrant.register_fn(|_| {});
            }
            observe::event!("guarded.snapshot", seq = tick.sequence);
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        drop(shard);
        drop(guard);

        scheduler.shutdown().await.unwrap();

        let events = mem.take();
        assert!(events.iter().any(|e| {
            e.name == "shard.snapshot" && e.body["shard_id"] == 7 && e.body["ops_total"] == 42
        }));
        assert!(events.iter().any(|e| e.name == "guarded.snapshot"));

        assert!(
            !events
                .iter()
                .any(|e| { e.name == "shard.snapshot" && e.body["is_final"] == true })
        );

        let panicking = every(emitter, Duration::from_millis(5), |_| {
            panic!("snapshot boom");
        })
        .unwrap();
        let err = panicking.shutdown().await.unwrap_err();
        assert!(err.message().contains("snapshot task failed"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_scheduler_clears_callbacks_on_shutdown_and_drop_breaking_handle_cycles() {
        let scheduler =
            SnapshotScheduler::spawn(Emitter::default(), Duration::from_secs(600)).unwrap();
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

        let post_sentinel = Arc::new(());
        let post_weak = Arc::downgrade(&post_sentinel);
        let _dead_guard = handle.register_fn(move |_| {
            std::hint::black_box(&post_sentinel);
        });
        assert_eq!(post_weak.strong_count(), 0);
        drop(handle);

        let scheduler2 =
            SnapshotScheduler::spawn(Emitter::default(), Duration::from_secs(600)).unwrap();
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
