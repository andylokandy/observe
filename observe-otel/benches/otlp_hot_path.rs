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

//! Foreground producer latency benchmarks for [`observe_otel::OtlpSink`], covering normal
//! capture+enqueue, saturated queue fast-reject, oversize rejection, and multi-producer
//! contention (`1`, `4`, `16` threads).
//!
//! Run with:
//! ```shell
//! cargo bench -p observe-otel --bench otlp_hot_path
//! ```

use std::hint::black_box;
use std::time::Duration;
use std::time::Instant;

use observe::Baggage;
use observe::Emitter;
use observe::attach_baggage;
use observe_otel::Compression;
use observe_otel::OtlpSink;
use observe_otel::OtlpSinkConfig;

fn percentile(sorted_ns: &[u64], pct: f64) -> u64 {
    if sorted_ns.is_empty() {
        return 0;
    }
    let idx = ((sorted_ns.len() - 1) as f64 * pct).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)]
}

fn bench_concurrent_producers(rt: &tokio::runtime::Handle, threads: usize, iters: usize) {
    let total_events = threads * iters;
    let sink = OtlpSink::spawn_on(
        rt,
        OtlpSinkConfig::new("http://127.0.0.1:4318")
            .compression(Compression::None)
            .max_queue_events(total_events.saturating_add(1_024))
            .max_queue_bytes(128 * 1024 * 1024)
            .max_batch_events(total_events.saturating_add(1_024))
            .max_batch_bytes(128 * 1024 * 1024)
            .push_interval(Duration::from_secs(3600))
            .shutdown_drain_timeout(Duration::ZERO),
    )
    .expect("spawn OtlpSink");
    let emitter = Emitter::new(sink.clone())
        .with_resource("service", "bench")
        .with_resource("instance_id", "bench-0");
    let bag = Baggage::new()
        .with("tenant_id", "acme")
        .with("request_id", "req-bench-1")
        .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736");

    let mut all_latencies = Vec::with_capacity(threads * iters);
    let started = Instant::now();
    std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(threads);
        for _ in 0..threads {
            let em = emitter.clone();
            let b = bag.clone();
            handles.push(s.spawn(move || {
                let _em = em.attach();
                let _bag = attach_baggage(b);
                let mut local = Vec::with_capacity(iters);
                for i in 0..iters {
                    let t0 = Instant::now();
                    observe::info!(
                        "checkout.finished",
                        status = black_box(200u16),
                        duration_s = black_box(0.018f64),
                        seq = black_box(i as u64),
                    );
                    local.push(t0.elapsed().as_nanos() as u64);
                }
                local
            }));
        }
        for h in handles {
            all_latencies.extend(h.join().unwrap());
        }
    });
    let elapsed = started.elapsed();
    all_latencies.sort_unstable();
    let p50 = percentile(&all_latencies, 0.50);
    let p99 = percentile(&all_latencies, 0.99);
    let p999 = percentile(&all_latencies, 0.999);
    let throughput_m = (all_latencies.len() as f64) / elapsed.as_secs_f64() / 1e6;
    println!(
        "otlp_emit_{threads:02}t  p50={p50:5} ns  p99={p99:6} ns  p999={p999:7} ns  ({throughput_m:5.2} M ops/s)"
    );
    let stats = sink.stats();
    assert_eq!(
        stats.delivered, 0,
        "producer bench must not flush over HTTP"
    );
    assert_eq!(stats.queued_events, total_events);
    rt.block_on(sink.shutdown());
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    println!("observe-otel foreground producer benchmarks:");

    // 1. Single & multi-producer foreground capture + enqueue latency.
    bench_concurrent_producers(rt.handle(), 1, 50_000);
    bench_concurrent_producers(rt.handle(), 4, 25_000);
    bench_concurrent_producers(rt.handle(), 16, 10_000);

    // 2. Saturated queue fast-reject (no capture work performed).
    {
        let sink = OtlpSink::spawn_on(
            rt.handle(),
            OtlpSinkConfig::new("http://127.0.0.1:4318")
                .compression(Compression::None)
                .max_queue_events(2)
                .max_batch_events(16)
                .push_interval(Duration::from_secs(3600))
                .shutdown_drain_timeout(Duration::ZERO),
        )
        .expect("spawn saturated OtlpSink");
        let _em = Emitter::new(sink.clone()).attach();
        observe::error!("fill.1");
        observe::error!("fill.2");

        let iters = 500_000u64;
        let t0 = Instant::now();
        for i in 0..iters {
            observe::info!("saturated.drop", seq = black_box(i));
        }
        let ns = t0.elapsed().as_nanos() as f64 / iters as f64;
        println!("otlp_saturated_fast_reject          {ns:9.2} ns/op");
        rt.block_on(sink.shutdown());
    }

    // 3. Oversize payload fast-reject mid-capture (no foreground stderr/callback blocking).
    {
        let sink = OtlpSink::spawn_on(
            rt.handle(),
            OtlpSinkConfig::new("http://127.0.0.1:4318")
                .compression(Compression::None)
                .max_single_event_bytes(256)
                .push_interval(Duration::from_secs(3600))
                .shutdown_drain_timeout(Duration::ZERO)
                .on_error(|_| {}),
        )
        .expect("spawn oversize OtlpSink");
        let _em = Emitter::new(sink.clone()).attach();
        let big = "x".repeat(64 * 1024);

        let iters = 100_000u64;
        let t0 = Instant::now();
        for _ in 0..iters {
            observe::info!("oversize.event", payload = black_box(big.as_str()));
        }
        let ns = t0.elapsed().as_nanos() as f64 / iters as f64;
        println!("otlp_oversize_mid_capture_reject    {ns:9.2} ns/op");
        rt.block_on(sink.shutdown());
    }
}
