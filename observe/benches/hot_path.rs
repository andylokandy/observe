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

use observe::Baggage;
use observe::Emitter;
use observe::Event;
use observe::FutureExt as _;
use observe::JsonSink;
use observe::Level;
use observe::Scope;
use observe::Sink;
use observe::TraceParent;
use observe::attach_baggage;

struct CountingSink(AtomicU64);

impl Sink for CountingSink {
    fn emit(&self, event: &Event<'_>) {
        black_box(event);
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct InfoOnlySink<S>(S);

impl<S: Sink> Sink for InfoOnlySink<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.level <= Level::Info {
            self.0.emit(event);
        }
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
    println!("observe hot-path benchmarks (median of 5 runs):");

    // 1. Short-circuited debug! under Emitter::noop().
    {
        let _em = Emitter::noop().attach();
        bench("noop_debug_short_circuit", 2_000_000, || {
            observe::debug!("checkout.detail", user_id = black_box(42u64));
        });
    }

    // 2. User-filtered debug! dropped inside InfoOnlySink.
    {
        let em = Emitter::new(InfoOnlySink(CountingSink(AtomicU64::new(0))))
            .with_resource("service", "checkout");
        let _em = em.attach();
        let err = "lazy formatted message";
        bench("user_sink_filtered_debug_lazy_fmt", 1_000_000, || {
            observe::debug!(
                "checkout.detail",
                user_id = black_box(42u64),
                detail = "{err}",
            );
        });
    }

    // 3. Enabled info! with 4 scalar fields (empty baggage, zero-alloc stack Event).
    {
        let em = Emitter::new(CountingSink(AtomicU64::new(0))).with_resource("service", "checkout");
        let _em = em.attach();
        bench("enabled_info_4_scalars", 1_000_000, || {
            observe::info!(
                "checkout.finished",
                status = black_box(200u64),
                duration_s = black_box(0.018f64),
                retries = black_box(0u64),
                ok = black_box(true),
            );
        });
    }

    // 4. Enabled info! inside active 3-key Baggage scope.
    {
        let em = Emitter::new(CountingSink(AtomicU64::new(0))).with_resource("service", "checkout");
        let tp =
            TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap();
        let bag = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-991")
            .with("trace_id", tp.trace_id());
        let _em = em.attach();
        let _bag = attach_baggage(bag);
        bench("enabled_info_with_baggage", 1_000_000, || {
            observe::info!(
                "checkout.finished",
                status = black_box(200u64),
                duration_s = black_box(0.018f64),
                ok = black_box(true),
            );
        });
    }

    // 5. Adjacent vs interleaved dotted keys with callsite + `{}` fmt.
    {
        let em = Emitter::new(CountingSink(AtomicU64::new(0))).with_resource("service", "checkout");
        let _em = em.attach();
        let err = "upstream timeout";
        bench("warn_dotted_adjacent_callsite_fmt", 1_000_000, || {
            observe::warn!(
                "rpc.failed",
                error.r#type = "TimeoutError",
                error.message = "{err}",
                status = black_box(504u16),
            );
        });
        bench("warn_dotted_interleaved_lazy_tail", 1_000_000, || {
            observe::warn!(
                "rpc.failed",
                error.r#type = "TimeoutError",
                status = black_box(504u16),
                error.message = "{err}",
            );
        });
    }

    // 6. JsonSink canonical 6-field NDJSON serialization.
    {
        let em = Emitter::new(JsonSink::new(DiscardWriter)).with_resource("service", "checkout");
        let _em = em.attach();
        let _bag = attach_baggage(Baggage::new().with("request_id", "req-json-1"));
        bench("json_sink_6field_ndjson", 200_000, || {
            observe::info!(
                "checkout.finished",
                status = black_box(200u64),
                duration_s = black_box(0.018f64),
                ok = black_box(true),
            );
        });
    }

    // 7. W3C baggage + TraceParent encode/decode roundtrip.
    {
        let tp =
            TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap();
        let bag = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-991")
            .with("trace_id", tp.trace_id());
        bench("baggage_w3c_roundtrip", 200_000, || {
            let parsed_tp = TraceParent::parse(black_box(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ))
            .unwrap();
            black_box(parsed_tp);
            let hdr = bag.encode_baggage().unwrap();
            let decoded = Baggage::decode_baggage([hdr.as_str()]);
            black_box(decoded);
        });
    }

    // 8. 4-thread concurrent `InScope::poll` with enabled `info!` sharing one `Emitter` +
    //    `Baggage`.
    {
        let shared_em =
            Emitter::new(CountingSink(AtomicU64::new(0))).with_resource("service", "checkout");
        let shared_bag = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-mt-1");
        let iters_per_thread = 200_000u64;
        let start = Instant::now();
        std::thread::scope(|s| {
            for _ in 0..4 {
                let scope = shared_em.scope().with_baggage(shared_bag.clone());
                s.spawn(move || {
                    struct YieldOnce(bool);
                    impl std::future::Future for YieldOnce {
                        type Output = ();
                        fn poll(
                            mut self: std::pin::Pin<&mut Self>,
                            _cx: &mut std::task::Context<'_>,
                        ) -> std::task::Poll<()> {
                            observe::info!("checkout.step", step = 1u64);
                            if self.0 {
                                std::task::Poll::Ready(())
                            } else {
                                self.0 = true;
                                std::task::Poll::Pending
                            }
                        }
                    }
                    let waker = std::task::Waker::noop();
                    let mut cx = std::task::Context::from_waker(waker);
                    for _ in 0..iters_per_thread {
                        let mut fut = std::pin::pin!(YieldOnce(false).in_scope(scope.clone()));
                        let _ = std::future::Future::poll(fut.as_mut(), &mut cx);
                        let _ = std::future::Future::poll(fut.as_mut(), &mut cx);
                    }
                });
            }
        });
        let total_polls = 4 * iters_per_thread * 2;
        let ns_per_poll = start.elapsed().as_nanos() as f64 / total_polls as f64;
        println!(
            "{:38} {:9.2} ns/poll ({:8.2} M polls/s, 4 threads)",
            "mt_4t_in_scope_enabled_info",
            ns_per_poll,
            (1e9 / ns_per_poll) / 1e6
        );
    }

    // 9. Unset default emitter short-circuit check via Scope::current().
    {
        Emitter::set_default(None);
        let captured = Scope::current();
        bench("in_scope_unset_default_short_circuit", 1_000_000, || {
            let mut fut = std::pin::pin!(
                async {
                    observe::debug!("checkout.detail", route = black_box("/v1/orders"));
                }
                .in_scope(captured.clone())
            );
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            let _ = black_box(std::future::Future::poll(fut.as_mut(), &mut cx));
        });
    }
}
