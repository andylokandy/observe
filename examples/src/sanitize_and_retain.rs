use observe::Emitter;
use observe::Event;
use observe::Fields;
use observe::Level;
use observe::MemorySink;
use observe::Sink;

struct Redact<S>(S);

impl<S: Sink> Sink for Redact<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.body.get("authorization").is_none() {
            self.0.emit(event);
            return;
        }
        let mut fields: Vec<_> = event.body.iter().collect();
        for (key, value) in &mut fields {
            if *key == "authorization" {
                *value = &"[REDACTED]";
            }
        }
        self.0.emit(&Event {
            body: Fields(&fields),
            ..*event
        });
    }
}

fn main() {
    let all = MemorySink::new();
    let audit = MemorySink::new();
    let emitter = Emitter::builder()
        .resource("service", "billing")
        .events(Redact((all.clone(), audit.clone())))
        .logs(Level::Warn, Redact(all.clone()))
        .build();
    emitter.context().with("order_id", "ord-42").run(|| {
        observe::warn!("payment.retry", attempt = 2);
        observe::event!(
            "payment.finished",
            outcome = "ok",
            authorization = "private"
        );
    });
    let events = all.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].body["authorization"], "[REDACTED]");
    assert_eq!(audit.take(), events[1..]);
    for event in events {
        println!("{}", serde_json::to_string(&event).unwrap());
    }
}
