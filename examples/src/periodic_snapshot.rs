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

//! Causal discrete request events alongside periodic component snapshots scheduled via
//! [`observe_snapshot`] (`Counter`, `Gauge`, `Delta`, `every`, and graceful `shutdown()`).
//!
//! Run with:
//! ```shell
//! cargo run --example periodic_snapshot
//! ```

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use observe::Baggage;
use observe::Emitter;
use observe::FutureExt as _;
use observe::JsonValue;
use observe_snapshot::Counter;
use observe_snapshot::Delta;
use observe_snapshot::Gauge;
use observe_snapshot::Tick;

/// Component tracking high-frequency cache activity in lightweight atomics.
#[derive(Default)]
struct CacheComponent {
    hits: Counter,
    misses: Counter,
    read_bytes: Counter,
    entries: Gauge,
    memory_bytes: Gauge,
}

impl CacheComponent {
    fn record_hit(&self, bytes: u64) {
        self.hits.inc();
        self.read_bytes.add(bytes);
    }

    fn record_miss(&self, fill_bytes: u64) {
        self.misses.inc();
        self.entries.inc();
        self.memory_bytes.add(fill_bytes as i64);
    }

    fn snapshot(&self, tick: &Tick, hits_delta: &mut Delta) {
        observe::info!(
            "cache.snapshot",
            sequence = tick.sequence,
            elapsed_s = tick.elapsed.as_secs_f64(),
            is_final = tick.is_final,
            hits_total = self.hits.get(),
            hits_delta = hits_delta.sample(&self.hits),
            misses_total = self.misses.get(),
            read_bytes_total = self.read_bytes.get(),
            entries = self.entries.get(),
            memory_bytes = self.memory_bytes.get(),
        );
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (root_emitter, mem) = Emitter::in_memory();
    let emitter = root_emitter
        .with_resource("service", "orders")
        .with_resource("instance_id", "api-0");

    let cache = Arc::new(CacheComponent::default());

    // Schedule periodic component snapshots inside a clean `emitter.scope()` (empty Baggage,
    // authoritative Resource), sharing one lightweight Tokio timer task.
    let mut hits_delta = Delta::new();
    let snapshots = observe_snapshot::every(emitter.clone(), Duration::from_millis(25), {
        let cache = Arc::clone(&cache);
        move |tick| cache.snapshot(&tick, &mut hits_delta)
    })
    .expect("spawn snapshot task");

    // Request 1: causal discrete request events correlated via W3C `Baggage`.
    async {
        let started = Instant::now();
        observe::info!("http.request", method = "POST", path = "/v1/orders");

        cache.record_miss(4_096);
        cache.record_hit(4_096);
        cache.record_hit(2_048);
        tokio::time::sleep(Duration::from_millis(35)).await;

        observe::info!(
            "order.finished",
            order_id = "ord-501",
            status = "confirmed",
            duration_s = started.elapsed().as_secs_f64(),
        );
    }
    .in_scope(
        emitter.scope().with_baggage(
            Baggage::new()
                .with("tenant_id", "acme")
                .with("request_id", "req-101"),
        ),
    )
    .await;

    // Request 2: additional cache hits followed by graceful snapshot shutdown (which emits one
    // final snapshot with `is_final = true` before returning).
    cache.record_hit(1_024);
    snapshots.shutdown().await.expect("shutdown snapshots");

    let events = mem.take();
    let snap_events: Vec<_> = events
        .iter()
        .filter(|ev| ev.name == "cache.snapshot")
        .collect();
    assert!(snap_events.len() >= 2);
    for snap in &snap_events {
        assert!(snap.baggage.is_empty());
        assert_eq!(snap.resource.get("instance_id"), Some("api-0"));
    }
    let last_snap = snap_events.last().unwrap();
    assert_eq!(
        last_snap.field("is_final").and_then(JsonValue::as_bool),
        Some(true)
    );
    assert_eq!(
        last_snap.field("hits_total").and_then(JsonValue::as_u64),
        Some(3)
    );
    assert_eq!(
        last_snap.field("misses_total").and_then(JsonValue::as_u64),
        Some(1)
    );

    println!("Captured {} causal and snapshot events:", events.len());
    for ev in &events {
        println!("  {}", serde_json::to_string(ev).unwrap());
    }
}
