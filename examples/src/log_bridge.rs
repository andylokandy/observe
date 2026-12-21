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

//! Forwarding standard `log` crate records (including structured `log::kv` fields) from
//! third-party libraries into [`Emitter`] via [`observe_log::LogBridge`].
//!
//! Run with:
//! ```shell
//! cargo run --example log_bridge
//! ```

use observe::Baggage;
use observe::Emitter;
use observe::TerminalSink;
use observe::attach_baggage;
use observe_log::LogBridge;

fn main() {
    LogBridge::new().install().expect("install LogBridge");

    let emitter = Emitter::new(TerminalSink::new())
        .with_resource("instance_id", "app-0")
        .with_resource("service", "bridge-demo");
    let _em_guard = emitter.attach();

    {
        let _bag = attach_baggage(Baggage::new().with("request_id", "req-bridge-1"));
        log::info!(target: "db::pool", rows = 12u64, elapsed_s = 0.042f64; "executed query");
        log::debug!(target: "db::pool", "skipped statically by default Info ceiling");
    }
}
