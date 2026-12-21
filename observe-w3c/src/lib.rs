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

use observe::Context;

mod traceparent;
pub use baggage::Baggage;

pub use self::traceparent::TraceParent;
pub use self::traceparent::TraceParentError;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Headers {
    pub baggage: Option<String>,
    pub traceparent: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct Propagator {
    keys: Vec<&'static str>,
    trace_context: bool,
}

impl Propagator {
    pub fn new(keys: impl IntoIterator<Item = &'static str>) -> Self {
        let mut permitted = Vec::new();
        for key in keys {
            if !matches!(
                key,
                "trace_id" | "span_id" | "parent_span_id" | "trace_flags"
            ) {
                permitted.push(key);
            }
        }
        Self {
            keys: permitted,
            trace_context: false,
        }
    }

    pub fn with_trace_context(mut self) -> Self {
        self.trace_context = true;
        self
    }

    pub fn inject(&self, context: &Context) -> Headers {
        let selected = self
            .keys
            .iter()
            .filter_map(|&key| context.get(key).map(|value| (key, value)));
        let baggage = Baggage::new().with_many(selected).encode_baggage();
        let mut traceparent = None;
        if self.trace_context
            && let Some(trace_id) = context.get("trace_id")
            && let Some(span_id) = context.get("span_id")
        {
            let flags = context.get("trace_flags").unwrap_or("00");
            if flags.len() == 2
                && flags.as_bytes().iter().all(u8::is_ascii_hexdigit)
                && let Ok(flags) = u8::from_str_radix(flags, 16)
                && let Some(parent) = TraceParent::new(trace_id, span_id, flags)
            {
                traceparent = Some(parent.to_string());
            }
        }
        Headers {
            baggage,
            traceparent,
        }
    }

    pub fn extract<'a>(
        &self,
        local: &Context,
        baggage: impl IntoIterator<Item = &'a str>,
        traceparent: Option<&str>,
    ) -> Context {
        let mut context = local.clone();
        if !self.keys.is_empty() {
            let incoming = Baggage::decode_baggage(baggage);
            for &key in &self.keys {
                if context.get(key).is_none()
                    && let Some(value) = incoming.get(key)
                {
                    context = context.with(key, value);
                }
            }
        }
        if self.trace_context
            && context.get("trace_id").is_none()
            && let Some(parent) = traceparent.and_then(TraceParent::parse)
        {
            context = context
                .with("trace_id", parent.trace_id())
                .with("parent_span_id", parent.parent_id())
                .with("trace_flags", parent.flags_hex());
        }
        context
    }
}
