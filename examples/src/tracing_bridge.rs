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

//! Forwarding `tracing` events (and enclosing span fields) from third-party async crates into
//! [`Emitter`] via [`observe_tracing::TracingBridge`].
//!
//! Run with:
//! ```shell
//! cargo run --example tracing_bridge
//! ```

use observe::Baggage;
use observe::Emitter;
use observe::TerminalSink;
use observe::attach_baggage;
use observe_tracing::TracingBridge;

fn main() {
    TracingBridge::new()
        .install()
        .expect("install TracingBridge");

    let emitter = Emitter::new(TerminalSink::new())
        .with_resource("instance_id", "api-0")
        .with_resource("service", "gateway");
    let _em_guard = emitter.attach();

    {
        let _bag = attach_baggage(Baggage::new().with("request_id", "req-tracing-1"));
        let _req_span =
            tracing::info_span!("http_request", method = "POST", path = "/v1/checkout").entered();
        tracing::info!(target: "hyper::client", status = 200u16, "upstream response received");
        tracing::warn!(target: "sqlx::pool", waited_s = 0.018f64, "connection pool saturated");
        tracing::debug!(target: "hyper::client", "short-circuited by default Info ceiling");
    }
}
