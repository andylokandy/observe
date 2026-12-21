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

//! Async scope propagation across tasks and distributed RPCs via W3C `baggage` and `traceparent`.
//!
//! Run with:
//! ```shell
//! cargo run --example async_context_and_baggage
//! ```

use std::time::Instant;

use observe::Baggage;
use observe::Emitter;
use observe::FutureExt as _;
use observe::TraceParent;
use observe::current_baggage;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (root_emitter, mem) = Emitter::in_memory();
    let gateway_emitter = root_emitter
        .with_resource("service", "gateway")
        .with_resource("instance_id", "gateway-0")
        .with_resource("region", "ap-east-1");
    let worker_emitter = root_emitter
        .with_resource("service", "worker")
        .with_resource("instance_id", "worker-1")
        .with_resource("region", "ap-east-1");

    // 1. Public ingress parses incoming W3C `traceparent` via `TraceParent::parse`, binds
    //    `trace_id` explicitly alongside request correlation IDs, and attaches the node-local
    //    `Emitter` without polluting `Baggage` with hidden `trace_flags`.
    let inbound_tp = TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("valid W3C traceparent");
    let req_baggage = Baggage::new()
        .with("trace_id", inbound_tp.trace_id())
        .with("request_id", "req-9001")
        .with("tenant_id", "acme")
        .with("query_id", "q-77");
    let req_scope = gateway_emitter.scope().with_baggage(req_baggage);

    async {
        observe::info!("http.request_started", method = "POST", path = "/v1/query");

        // 2. Encode portable baggage onto the wire W3C `baggage` header. Static `resource`
        //    dimensions (`service`, `instance_id`, `region`) never leak onto wire baggage.
        let wire_baggage = current_baggage().encode_baggage().expect("baggage header");
        println!(
            "Outbound W3C header -> {}: {wire_baggage}",
            Baggage::BAGGAGE_HEADER
        );

        // 3. Fan out two concurrent worker tasks on a remote node, each decoding the incoming
        //    baggage header and binding its own node-local `Emitter`.
        let mut handles = Vec::new();
        for task_id in 0..2u64 {
            let header = wire_baggage.clone();
            let remote_emitter = worker_emitter.clone();
            handles.push(tokio::spawn(async move {
                let remote_baggage = Baggage::decode_baggage([header.as_str()])
                    .with("task_id", format!("t-{task_id}"));
                let remote_scope = remote_emitter.scope().with_baggage(remote_baggage);

                async move {
                    let started = Instant::now();
                    observe::info!(
                        "worker.task_finished",
                        rows = (task_id + 1) * 128,
                        duration_s = started.elapsed().as_secs_f64(),
                    );
                }
                .in_scope(remote_scope)
                .await;
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }

        observe::info!("http.request_finished", status_code = 200u16);
    }
    .in_scope(req_scope)
    .await;

    println!("\nCorrelated multi-node events:");
    for ev in mem.snapshot() {
        println!("  {}", serde_json::to_string(&ev).unwrap());
    }
}
