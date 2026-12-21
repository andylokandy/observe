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

use std::fmt;
use std::sync::Arc;

use crate::Attributes;
use crate::Context;
use crate::Event;
use crate::Fields;
use crate::Level;
use crate::Sink;
use crate::Timestamp;

#[derive(Clone, Default)]
pub struct Emitter(Arc<EmitterBuilder>);

impl Emitter {
    pub fn builder() -> EmitterBuilder {
        EmitterBuilder::default()
    }

    pub fn context(&self) -> Context {
        Context::new(self.clone())
    }

    pub(crate) fn enabled(&self, level: Option<Level>) -> bool {
        match level {
            None => !self.0.events.is_empty(),
            Some(level) => self.0.max_level.is_some_and(|max| level <= max),
        }
    }

    pub(crate) fn emit(
        &self,
        context: &Attributes,
        name: &str,
        level: Option<Level>,
        body: Fields<'_>,
    ) {
        let event = Event {
            ts: Timestamp::now(),
            name,
            level,
            resource: &self.0.resource,
            context,
            body,
        };
        match level {
            None => {
                for sink in &self.0.events {
                    sink.emit(&event);
                }
            }
            Some(level) => {
                for (max, sink) in &self.0.logs {
                    if level <= *max {
                        sink.emit(&event);
                    }
                }
            }
        }
    }
}

#[derive(Default)]
pub struct EmitterBuilder {
    resource: Attributes,
    events: Vec<Box<dyn Sink>>,
    logs: Vec<(Level, Box<dyn Sink>)>,
    max_level: Option<Level>,
}

impl EmitterBuilder {
    pub fn resource(mut self, key: &str, value: impl fmt::Display) -> Self {
        self.resource.insert(key, value);
        self
    }

    pub fn events(mut self, sink: impl Sink) -> Self {
        self.events.push(Box::new(sink));
        self
    }

    pub fn logs(mut self, max_level: Level, sink: impl Sink) -> Self {
        self.max_level = self.max_level.max(Some(max_level));
        self.logs.push((max_level, Box::new(sink)));
        self
    }

    pub fn build(self) -> Emitter {
        Emitter(Arc::new(self))
    }
}
