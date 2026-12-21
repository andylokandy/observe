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

//! Transparent user-composed 1-method [`Sink`] wrappers: causal baggage-driven filtering,
//! zero-copy / stack-buffer field redaction, and zero-clone audit tapping built directly on
//! [`Event`], with zero policy DSL or middleware traits in `observe` core.
//!
//! Run with:
//! ```shell
//! cargo run --example sanitize_and_retain
//! ```

use std::sync::Arc;

use observe::Baggage;
use observe::Emitter;
use observe::Event;
use observe::JsonValue;
use observe::Level;
use observe::MemorySink;
use observe::Sink;
use observe::Value;
use observe::attach_baggage;

/// User-defined [`Sink`] wrapper enforcing `Info` by default while dynamically unlocking `Debug`
/// across causal flows carrying `baggage["debug"] == "1"`.
struct CausalFilterSink<S> {
    inner: S,
}

impl<S: Sink> Sink for CausalFilterSink<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.level <= Level::Info || event.baggage.get("debug") == Some("1") {
            self.inner.emit(event);
        }
    }
}

/// User-defined [`Sink`] wrapper redacting sensitive `authorization` fields on the stack without
/// heap allocation (passing untouched events straight through with zero copying).
struct RedactSink<S> {
    inner: S,
}

impl<S: Sink> Sink for RedactSink<S> {
    fn emit(&self, event: &Event<'_>) {
        if event.field("authorization").is_none() {
            self.inner.emit(event);
            return;
        }
        let mut stack_buf = [("", Value::Null); 16];
        let mut heap_buf = Vec::new();
        let body: &[(&str, Value<'_>)] = if event.body.len() <= stack_buf.len() {
            for (dst, &(k, v)) in stack_buf.iter_mut().zip(event.body.iter()) {
                *dst = if k == "authorization" {
                    (k, Value::Str("[REDACTED]"))
                } else {
                    (k, v)
                };
            }
            &stack_buf[..event.body.len()]
        } else {
            heap_buf.extend(event.body.iter().map(|&(k, v)| {
                if k == "authorization" {
                    (k, Value::Str("[REDACTED]"))
                } else {
                    (k, v)
                }
            }));
            &heap_buf
        };
        let redacted = Event { body, ..*event };
        self.inner.emit(&redacted);
    }
}

/// User-defined [`Sink`] wrapper tapping `error` and `audit.*` events into a dedicated secondary
/// audit [`Sink`] `A` while forwarding 100% of accepted events to `S` with zero cloning.
struct AuditTapSink<S, A> {
    inner: S,
    audit: A,
}

impl<S: Sink, A: Sink> Sink for AuditTapSink<S, A> {
    fn emit(&self, event: &Event<'_>) {
        if event.level == Level::Error || event.name.starts_with("audit.") {
            self.audit.emit(event);
        }
        self.inner.emit(event);
    }
}

fn main() {
    let primary_mem = Arc::new(MemorySink::new());
    let audit_mem = Arc::new(MemorySink::new());

    // Compose `CausalFilterSink` -> `RedactSink` -> `AuditTapSink` with zero cloning and
    // stack-only redaction before events reach either primary or audit storage.
    let pipeline = CausalFilterSink {
        inner: RedactSink {
            inner: AuditTapSink {
                inner: primary_mem.clone(),
                audit: audit_mem.clone(),
            },
        },
    };
    let emitter = Emitter::new(pipeline)
        .with_resource("service", "billing")
        .with_resource("instance_id", "api-0");
    let _em_guard = emitter.attach();

    {
        let _bag = attach_baggage(
            Baggage::new()
                .with("tenant_id", "acme")
                .with("order_id", "ord-1001"),
        );
        observe::debug!("order.step_skipped", step = "tax_lookup");
        observe::info!("order.completed", duration_s = 0.012f64);
    }
    {
        let _bag = attach_baggage(
            Baggage::new()
                .with("tenant_id", "acme")
                .with("order_id", "ord-1002")
                .with("debug", "1"),
        );
        observe::debug!("order.step_traced", step = "fraud_check");
        observe::info!(
            "order.completed",
            duration_s = 0.184f64,
            authorization = "Bearer super-secret",
        );
    }
    {
        let _bag = attach_baggage(
            Baggage::new()
                .with("tenant_id", "acme")
                .with("actor_id", "usr-42"),
        );
        observe::info!(
            "audit.api_key_rotated",
            key_id = "key-9",
            authorization = "Bearer admin-secret",
        );
    }
    {
        let _bag = attach_baggage(
            Baggage::new()
                .with("tenant_id", "acme")
                .with("order_id", "ord-1003"),
        );
        observe::error!(
            "payment.declined",
            error.r#type = "CardExpired",
            error.provider = "stripe",
        );
    }

    let primary = primary_mem.snapshot();
    assert_eq!(primary.len(), 5);
    assert_eq!(primary[0].name, "order.completed");
    assert_eq!(primary[0].baggage.get("order_id"), Some("ord-1001"));
    assert_eq!(primary[1].name, "order.step_traced");
    assert_eq!(primary[1].level, Level::Debug);
    assert_eq!(
        primary[2]
            .field("authorization")
            .and_then(JsonValue::as_str),
        Some("[REDACTED]")
    );
    assert_eq!(primary[3].name, "audit.api_key_rotated");
    assert_eq!(
        primary[3]
            .field("authorization")
            .and_then(JsonValue::as_str),
        Some("[REDACTED]")
    );
    assert_eq!(primary[4].name, "payment.declined");
    assert_eq!(primary[4].level, Level::Error);

    let audit = audit_mem.snapshot();
    assert_eq!(audit.len(), 2);
    assert_eq!(audit[0].name, "audit.api_key_rotated");
    assert_eq!(
        audit[0].field("authorization").and_then(JsonValue::as_str),
        Some("[REDACTED]")
    );
    assert_eq!(audit[1].name, "payment.declined");
    assert_eq!(audit[1].level, Level::Error);

    println!(
        "Primary sink retained all {} causal events (100% fidelity):",
        primary.len()
    );
    for ev in &primary {
        println!("  {}", serde_json::to_string(ev).unwrap());
    }
    println!("Audit sink tapped {} security/error events:", audit.len());
    for ev in &audit {
        println!("  {}", serde_json::to_string(ev).unwrap());
    }
}
