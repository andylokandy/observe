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
use std::future::pending;
use std::io;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::Mutex;

use observe::Context;
use observe::Emitter;
use observe::Event;
use observe::JsonSink;
use observe::Level;
use observe::MemorySink;
use observe::OwnedEvent;
use observe::Sink;
use serde::Serialize;
use serde::ser::SerializeSeq as _;
use serde_json::Value;
use tokio::sync::oneshot;

#[derive(Default)]
struct Capture(Mutex<Vec<Value>>);

impl Sink for Capture {
    fn emit(&self, event: &Event<'_>) {
        let value = serde_json::to_value(event).unwrap();
        self.0.lock().unwrap().push(value);
    }
}

#[test]
fn filtering_and_fanout() {
    const FINISHED: &str = "query.finished";

    let facts = Arc::new(Capture::default());
    let warnings = Arc::new(Capture::default());
    let all = Arc::new(Capture::default());
    let emitter = Emitter::builder()
        .events(facts.clone())
        .events(all.clone())
        .logs(Level::Warn, warnings.clone())
        .logs(Level::Info, all.clone())
        .build();

    let count = Cell::new(0);
    let evaluate = || {
        count.set(count.get() + 1);
        count.get()
    };
    observe::event!("no.context", n = evaluate());
    let log_only = Emitter::builder().logs(Level::Debug, all.clone()).build();
    log_only
        .context()
        .run(|| observe::event!("disabled", n = evaluate()));
    let facts_only = Emitter::builder().events(facts.clone()).build();
    facts_only
        .context()
        .run(|| observe::error!("disabled", n = evaluate()));
    emitter.context().run(|| {
        observe::debug!("plan.detail", n = evaluate());
        assert_eq!(count.get(), 0);
        let outcome = String::from("failed");
        let stats = serde_json::json!({"rows": 7, "buckets": [2, 5]});
        observe::event!(
            FINISHED,
            outcome,
            stats,
            n = evaluate(),
            route = "/query/{id}"
        );
        assert_eq!(count.get(), 1);
        observe::info!("query.explain", message = format!("outcome={outcome}"));
        observe::warn!("storage.retry", n = evaluate());
        assert_eq!(count.get(), 2);
    });
    let facts = facts.0.lock().unwrap();
    let warnings = warnings.0.lock().unwrap();
    let all = all.0.lock().unwrap();
    assert_eq!((facts.len(), warnings.len(), all.len()), (1, 1, 3));
    assert_eq!(facts[0], all[0]);
    assert_eq!(warnings[0], all[2]);
    assert!(facts[0]["level"].is_null());
    assert_eq!(facts[0]["body"]["route"], "/query/{id}");
    assert_eq!(facts[0]["body"]["stats"]["buckets"][1], 5);
    assert_eq!(warnings[0]["level"], "warn");
    assert_eq!(all[1]["body"]["message"], "outcome=failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn children_keep_the_right_parent() {
    let sink = Arc::new(Capture::default());
    let emitter = Emitter::builder()
        .resource("instance_id", "worker-3")
        .events(sink.clone())
        .build();
    let query = emitter.context().with("query_id", "q42").child("root");
    query
        .bind(async {
            let mut tasks = Vec::new();
            for id in 0..16 {
                let context = Context::current().child(id);
                tasks.push(tokio::spawn(context.bind(async move {
                    observe::event!(
                        "fragment.finished",
                        id,
                        result = async {
                            tokio::task::yield_now().await;
                            id + 1
                        }
                        .await,
                    );
                })));
            }
            for task in tasks {
                task.await.unwrap();
            }
            tokio::spawn(async {
                observe::event!("detached.work");
            })
            .await
            .unwrap();
            observe::event!("query.finished");
        })
        .await;
    assert!(Context::current().get("query_id").is_none());
    let events = sink.0.lock().unwrap();
    assert_eq!(events.len(), 17);
    for event in &events[..16] {
        assert_eq!(event["resource"]["instance_id"], "worker-3");
        assert_eq!(event["context"]["query_id"], "q42");
        assert_eq!(event["context"]["parent_id"], "root");
        assert_eq!(
            event["body"]["result"],
            event["body"]["id"].as_u64().unwrap() + 1
        );
        assert_eq!(event["context"]["op_id"], event["body"]["id"].to_string());
    }
    assert_eq!(events[16]["context"]["op_id"], "root");
    assert!(events[16]["context"].get("parent_id").is_none());
}

#[tokio::test]
async fn cancellation_runs_cleanup_in_the_original_context() {
    struct OnDrop;
    impl Drop for OnDrop {
        fn drop(&mut self) {
            observe::event!("scan.cancelled");
        }
    }
    let sink = Arc::new(Capture::default());
    let emitter = Emitter::builder().events(sink.clone()).build();
    let outer = emitter.context().with("query_id", "outer");
    let inner = emitter.context().with("query_id", "inner");
    outer
        .bind(async {
            let (started, ready) = oneshot::channel();
            let task = tokio::spawn(inner.bind(async move {
                let _guard = OnDrop;
                observe::event!("scan.started");
                started.send(()).unwrap();
                pending::<()>().await;
            }));
            ready.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            observe::event!("outer.finished");
        })
        .await;
    let events = sink.0.lock().unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["context"]["query_id"], "inner");
    assert_eq!(events[1]["name"], "scan.cancelled");
    assert_eq!(events[1]["context"]["query_id"], "inner");
    assert_eq!(events[2]["context"]["query_id"], "outer");
}

#[test]
fn nested_scopes_survive_unwinding_and_sink_reentry() {
    struct Recursive;

    impl Sink for Recursive {
        fn emit(&self, event: &Event<'_>) {
            observe::event!("recursive", n = unreachable_value());
            if event.name == "panic" {
                panic!("sink failed");
            }
        }
    }

    fn unreachable_value() -> u8 {
        panic!("recursive argument was evaluated");
    }

    let memory = MemorySink::new();
    let outer = Emitter::builder()
        .events((Recursive, memory.clone()))
        .build()
        .context()
        .with("id", "outer");
    outer.run(|| {
        let inner = Context::current().with("id", "inner");
        let result = catch_unwind(AssertUnwindSafe(|| {
            inner.run(|| observe::event!("panic"));
        }));
        assert!(result.is_err());
        observe::event!("recovered");
    });
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "recovered");
    assert_eq!(events[0].context.get("id"), Some("outer"));
    assert!(memory.take().is_empty());
}

#[test]
fn json_and_memory_share_one_typed_record() {
    #[derive(Serialize)]
    struct Stats {
        rows: u64,
        buckets: [u32; 3],
    }

    struct Invalid;

    impl Serialize for Invalid {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut seq = serializer.serialize_seq(None)?;
            seq.serialize_element(&"partial")?;
            Err(serde::ser::Error::custom("interrupted"))
        }
    }

    #[derive(Default, Clone)]
    struct Output(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Output {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let memory = MemorySink::new();
    let output = Output::default();
    let emitter = Emitter::builder()
        .resource("service", "local")
        .events(JsonSink::new(output.clone()))
        .events(memory.clone())
        .build();
    emitter.context().with("service", "peer").run(|| {
        let stats = Stats {
            rows: u64::MAX,
            buckets: [2, 3, 5],
        };
        let name = String::from("abc");
        observe::event!(
            "query.finished",
            stats,
            r#type = "read",
            name,
            service = "body",
            label = format!("{name}\n")
        );
        assert_eq!(name, "abc");
        observe::event!("query.diagnostic", stats = Invalid, outcome = "failed");
    });
    let bytes = output.0.lock().unwrap();
    assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 2);
    let records: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<OwnedEvent>()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(records, memory.take());
    let record = &records[0];
    assert_eq!(record.resource.get("service"), Some("local"));
    assert_eq!(record.context.get("service"), Some("peer"));
    assert_eq!(record.body["service"], "body");
    assert_eq!(record.body["stats"]["rows"], u64::MAX);
    assert_eq!(record.body["stats"]["buckets"][2], 5);
    assert_eq!(record.body["type"], "read");
    assert_eq!(record.body["label"], "abc\n");
    assert_eq!(records[1].name, "query.diagnostic");
    assert_eq!(records[1].context, record.context);
    assert_eq!(records[1].body["stats"], Value::Null);
    assert_eq!(records[1].body["outcome"], "failed");
}
