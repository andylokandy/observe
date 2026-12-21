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
use observe::Level;
use observe::TerminalSink;
use observe_tracing::TracingBridge;

fn main() {
    TracingBridge::new().install().unwrap();
    let emitter = Emitter::builder()
        .resource("service", "gateway")
        .logs(Level::Info, TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        let _span = tracing::info_span!("request", method = "POST", path = "/v1/orders").entered();
        tracing::info!(target: "hyper::client", status = 200u16, "upstream response received");
        tracing::warn!(target: "sqlx::pool", waited_s = 0.018f64, "connection pool saturated");
    });
}
