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

//! Zero-dependency micro-benchmarks for `observe` hot paths.
//!
//! Run with:
//! ```shell
//! cargo bench -p observe --bench hot_path
//! ```

use std::hint::black_box;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;

use observe::Context;
use observe::Emitter;
use observe::Event;
use observe::JsonSink;
use observe::Level;
use observe::Sink;

struct CountingSink(AtomicU64);

impl Sink for CountingSink {
    fn emit(&self, event: &Event<'_>) {
        black_box(event);
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct DiscardWriter;

impl io::Write for DiscardWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        black_box(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn bench(name: &str, iters: u64, mut f: impl FnMut()) {
    for _ in 0..(iters / 10).max(1_000) {
        f();
    }
    let mut samples_ns = [0.0f64; 5];
    for sample in &mut samples_ns {
        let start = Instant::now();
        for _ in 0..iters {
            f();
        }
        let elapsed = start.elapsed();
        *sample = elapsed.as_nanos() as f64 / iters as f64;
    }
    samples_ns.sort_by(f64::total_cmp);
    let median_ns = samples_ns[samples_ns.len() / 2];
    let ops_per_sec = if median_ns > 0.0 {
        1e9 / median_ns
    } else {
        f64::INFINITY
    };
    println!(
        "{name:38} {median_ns:9.2} ns/op   ({:8.2} M ops/s)",
        ops_per_sec / 1e6
    );
}

fn main() {
    bench("unbound_debug", 2_000_000, || {
        observe::debug!("query.plan", plan = black_box(42));
    });

    let emitter = Emitter::builder()
        .resource("service", "query")
        .events(CountingSink(AtomicU64::new(0)))
        .logs(Level::Info, CountingSink(AtomicU64::new(0)))
        .build();
    let query = emitter.context().with("query_id", "q42").child("root");
    query.run(|| {
        bench("filtered_debug", 1_000_000, || {
            observe::debug!("query.plan", plan = format!("plan={}", black_box(42)));
        });

        bench("enabled_info_4_scalars", 1_000_000, || {
            observe::info!(
                "query.detail",
                status = black_box(200u64),
                duration_s = black_box(0.018f64),
                retries = black_box(0u64),
                ok = black_box(true),
            );
        });

        bench("event_with_context", 1_000_000, || {
            let rows = black_box(42u64);
            observe::event!("partition.read", rows, read_bytes = black_box(4096));
        });

        bench("current_context", 1_000_000, || {
            black_box(Context::current());
        });

        bench("child_context", 100_000, || {
            black_box(query.child(black_box(42)));
        });
    });

    let json = Emitter::builder()
        .resource("service", "query")
        .events(JsonSink::new(DiscardWriter))
        .build();
    json.context().with("query_id", "q42").run(|| {
        bench("json_sink_ndjson", 200_000, || {
            observe::event!(
                "query.finished",
                outcome = "ok",
                duration_s = black_box(0.018f64),
                rows = black_box(42u64),
            );
        });
    });
}
