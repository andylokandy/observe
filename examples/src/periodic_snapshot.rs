use std::sync::Arc;
use std::time::Duration;

use observe::Emitter;
use observe::JsonSink;
use observe::MemorySink;
use observe_snapshot::Counter;
use observe_snapshot::Delta;
use observe_snapshot::Gauge;
use observe_snapshot::every;

#[derive(Default)]
struct Cache {
    hits: Counter,
    misses: Counter,
    entries: Gauge,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let output = MemorySink::new();
    let emitter = Emitter::builder()
        .resource("service", "orders")
        .resource("instance_id", "api-0")
        .events((JsonSink::stdout(), output.clone()))
        .build();
    let cache = Arc::new(Cache::default());
    let mut delta = Delta::new();
    let component = cache.clone();
    let snapshots = every(emitter.clone(), Duration::from_millis(25), move |tick| {
        observe::event!(
            "cache.snapshot",
            hits_total = component.hits.get(),
            hits_delta = delta.sample(&component.hits),
            misses_total = component.misses.get(),
            entries = component.entries.get(),
            elapsed_s = tick.elapsed.as_secs_f64(),
            is_final = tick.is_final,
        );
    })
    .unwrap();

    emitter
        .context()
        .with("request_id", "req-1")
        .bind(async {
            cache.misses.inc();
            cache.entries.inc();
            cache.hits.add(2);
            tokio::time::sleep(Duration::from_millis(35)).await;
            cache.hits.inc();
            observe::event!("request.finished", outcome = "ok");
            snapshots.shutdown().await.unwrap();
        })
        .await;
    let events = output.take();
    let last = events.last().unwrap();
    assert!(last.context.is_empty());
    assert_eq!(last.name, "cache.snapshot");
    assert_eq!(last.body["is_final"], true);
    assert_eq!(last.body["hits_total"], 3);
    assert_eq!(last.body["misses_total"], 1);
}
