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

//! Basic structured discrete event emission with a user-defined severity filter wrapper and
//! [`TerminalSink`].
//!
//! Run with:
//! ```shell
//! cargo run --example basic_terminal
//! ```

use std::time::Instant;

use observe::Baggage;
use observe::Emitter;
use observe::Event;
use observe::Level;
use observe::Sink;
use observe::TerminalSink;
use observe::attach_baggage;

/// Minimal user-defined severity filter wrapping any [`Sink`].
struct MinLevel<S> {
    max_level: Level,
    inner: S,
}

impl<S: Sink> Sink for MinLevel<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.level <= self.max_level {
            self.inner.emit(event);
        }
    }
}

#[derive(Debug)]
struct ItemSku(&'static str);

fn main() {
    let sink = MinLevel {
        max_level: Level::Info,
        inner: TerminalSink::from_env(),
    };
    let emitter = Emitter::new(sink)
        .with_resource("service", "checkout")
        .with_resource("instance_id", "checkout-0")
        .with_resource("region", "us-east-1")
        .with_resource("version", env!("CARGO_PKG_VERSION"));

    let _em_guard = emitter.attach();
    let _req_guard = attach_baggage(
        Baggage::new()
            .with("request_id", "req-0194")
            .with("tenant_id", "acme"),
    );

    let started = Instant::now();
    let sku = ItemSku("SKU-42");
    let id = "ord-901";
    let remaining = 2u64;

    // Raw string `r"/orders/{id}"` keeps literal braces; regular string `"{sku:?}"` interpolates.
    observe::info!(
        "order.started",
        route = r"/orders/{id}",
        order_id = id,
        items = 3u64,
        sku = "{sku:?}",
    );
    observe::debug!("order.pricing_rule", discount_pct = 15u8);
    observe::warn!(
        "inventory.low_stock",
        inventory.sku = sku.0,
        inventory.remaining = remaining,
        message = "inventory below safety threshold ({remaining} left)",
    );
    observe::info!(
        "order.finished",
        status = "confirmed",
        duration_s = started.elapsed().as_secs_f64(),
    );
}
