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
