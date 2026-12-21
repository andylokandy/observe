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

use std::time::Instant;

use observe::Context;
use observe::Emitter;
use observe::JsonSink;
use observe::Level;
use observe::MemorySink;
use observe_w3c::Propagator;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let output = MemorySink::new();
    let gateway = Emitter::builder()
        .resource("service", "gateway")
        .events((JsonSink::stdout(), output.clone()))
        .logs(Level::Warn, JsonSink::stderr())
        .build();
    let worker = Emitter::builder()
        .resource("service", "worker")
        .events((JsonSink::stdout(), output.clone()))
        .build();

    let request = gateway
        .context()
        .with("query_id", "q42")
        .with("session_id", "local")
        .child("root");
    request.bind(execute(worker)).await;

    let events = output.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].name, "query.started");
    assert_eq!(events[1].resource.get("service"), Some("worker"));
    assert_eq!(events[1].context.get("query_id"), Some("q42"));
    assert_eq!(events[1].context.get("parent_id"), Some("root"));
    assert_eq!(events[1].context.get("op_id"), Some("scan-7"));
    assert_eq!(events[1].context.get("session_id"), None);
    assert_eq!(events[2].context, events[0].context);
    assert_eq!(events[2].body["outcome"], "ok");
}

async fn execute(worker: Emitter) {
    let start = Instant::now();
    observe::event!("query.started");
    let propagation = Propagator::new(["query_id", "op_id"]);
    let headers = propagation.inject(&Context::current());
    let remote = propagation.extract(
        &worker.context(),
        headers.baggage.as_deref(),
        headers.traceparent.as_deref(),
    );
    let scan = remote.child("scan-7");
    let result = tokio::spawn(scan.bind(read_partition())).await;
    let outcome = if result.is_ok() { "ok" } else { "failed" };
    observe::event!(
        "query.finished",
        outcome,
        duration_s = start.elapsed().as_secs_f64()
    );
}

async fn read_partition() {
    tokio::task::yield_now().await;
    let rows = 1024;
    let read_bytes = 8192;
    observe::event!("partition.read", rows, read_bytes);
}
