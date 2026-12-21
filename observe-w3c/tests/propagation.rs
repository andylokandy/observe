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

use observe::Emitter;
use observe::MemorySink;
use observe_w3c::Headers;
use observe_w3c::Propagator;
use observe_w3c::TraceParent;

#[test]
fn only_selected_context_crosses_the_boundary() {
    let prop = Propagator::new(["query_id", "op_id", "service", "tenant_id"]);
    let client = Emitter::builder().resource("service", "api").build();
    let query = client
        .context()
        .with("query_id", "q=1,2")
        .with("local", "private")
        .child("root");
    let headers = prop.inject(&query);
    let memory = MemorySink::new();
    let worker = Emitter::builder()
        .resource("service", "worker")
        .events(memory.clone())
        .build();
    let local = worker.context().with("tenant_id", "verified");
    let incoming = prop.extract(
        &local,
        [
            headers.baggage.as_deref().unwrap(),
            "tenant_id=remote,other=x",
        ],
        None,
    );
    incoming
        .child("scan-7")
        .run(|| observe::event!("partition.read"));
    let events = memory.take();
    let event = &events[0];
    assert_eq!(event.resource.get("service"), Some("worker"));
    assert_eq!(event.context.get("query_id"), Some("q=1,2"));
    assert_eq!(event.context.get("tenant_id"), Some("verified"));
    assert_eq!(event.context.get("parent_id"), Some("root"));
    assert_eq!(event.context.get("op_id"), Some("scan-7"));
    assert_eq!(event.context.len(), 4);
    assert_eq!(local.get("query_id"), None);
    assert_eq!(Propagator::default().inject(&query), Headers::default());
}

#[test]
fn traceparent_is_opt_in_and_remote_span_is_not_local() {
    let header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let local = Emitter::default().context();
    let prop = Propagator::new(["trace_id", "span_id", "trace_flags"]);
    let baggage = ["trace_id=ignored,span_id=ignored,trace_flags=ff"];
    assert_eq!(
        prop.extract(&local, baggage, Some(header)).get("trace_id"),
        None
    );
    let prop = prop.with_trace_context();
    let ctx = prop.extract(&local, baggage, Some(header));
    assert_eq!(ctx.get("parent_span_id"), Some("00f067aa0ba902b7"));
    assert_eq!(ctx.get("span_id"), None);
    assert_eq!(prop.inject(&ctx), Headers::default());
    let outgoing = prop.inject(&ctx.with("span_id", "1111111111111111"));
    assert_eq!(outgoing.baggage, None);
    let next: TraceParent = outgoing.traceparent.unwrap().parse().unwrap();
    assert_eq!(next.trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(next.parent_id(), "1111111111111111");
    assert!(next.is_sampled());
    assert_eq!(
        next.to_string(),
        "00-4bf92f3577b34da6a3ce929d0e0e4736-1111111111111111-01"
    );
    for invalid in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
    ] {
        assert_eq!(
            prop.extract(&local, baggage, Some(invalid)).get("trace_id"),
            None
        );
    }
}
