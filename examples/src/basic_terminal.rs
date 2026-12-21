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

use observe::Emitter;
use observe::Level;
use observe::TerminalSink;
use serde::Serialize;

#[derive(Serialize)]
struct Stats {
    rows: u64,
    read_bytes: u64,
}

fn main() {
    let terminal = TerminalSink::new().show_resource(true);
    let emitter = Emitter::builder()
        .resource("service", "query")
        .resource("instance_id", "api-0")
        .events(terminal.clone())
        .logs(Level::Warn, terminal)
        .build();

    let query = emitter
        .context()
        .with("tenant_id", "acme")
        .with("query_id", "q42")
        .child("root");
    query.run(|| {
        let started = Instant::now();
        observe::event!("query.started", route = "/queries/{id}");
        observe::debug!("query.plan", plan = format!("scan {}", 7));
        observe::warn!("storage.retry", attempt = 1);
        let stats = Stats {
            rows: 1024,
            read_bytes: 8192,
        };
        observe::event!(
            "query.finished",
            outcome = "ok",
            duration_s = started.elapsed().as_secs_f64(),
            stats,
        );
    });
}
