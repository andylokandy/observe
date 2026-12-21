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

use baggage::Baggage;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de;
use serde::ser::SerializeStruct as _;

use crate::owned::OwnedEvent;
use crate::resource::Resource;
use crate::timestamp::Timestamp;
use crate::value::BodySlice;
use crate::value::Value;

/// Standard four-level severity scale for [`Event`] records.
///
/// Ordered from most severe (`Error`) to most verbose (`Debug`), so a filter with `max_level`
/// accepts `level <= max_level`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
}

impl Level {
    /// Returns the canonical lowercase wire representation (`"error"`, `"warn"`, `"info"`,
    /// `"debug"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
        }
    }

    /// Parses a case-insensitive level name (`"error"`, `"warn"`, `"info"`, `"debug"`, accepting
    /// `"fatal"`/`"critical"` as `"error"`, `"warning"` as `"warn"`, and `"trace"` as `"debug"`).
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.eq_ignore_ascii_case("error")
            || raw.eq_ignore_ascii_case("fatal")
            || raw.eq_ignore_ascii_case("critical")
        {
            Some(Self::Error)
        } else if raw.eq_ignore_ascii_case("warn") || raw.eq_ignore_ascii_case("warning") {
            Some(Self::Warn)
        } else if raw.eq_ignore_ascii_case("info") {
            Some(Self::Info)
        } else if raw.eq_ignore_ascii_case("debug") || raw.eq_ignore_ascii_case("trace") {
            Some(Self::Debug)
        } else {
            None
        }
    }
}

impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Level {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Level {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LevelVisitor;

        impl de::Visitor<'_> for LevelVisitor {
            type Value = Level;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("one of error, warn, info, debug")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Level::parse(v)
                    .ok_or_else(|| E::unknown_variant(v, &["error", "warn", "info", "debug"]))
            }
        }

        deserializer.deserialize_str(LevelVisitor)
    }
}

/// Borrowed, immutable discrete observability event with 6 orthogonal fields:
/// `(ts, level, name, resource, baggage, body)`.
///
/// Constructed directly on the stack during macro emission with zero heap allocation on scalar,
/// string, formatted, array, and object fields, and serializes directly to the canonical 6-field
/// RFC 8259 JSON envelope.
#[derive(Debug, Clone, Copy)]
pub struct Event<'a> {
    pub ts: Timestamp,
    pub level: Level,
    pub name: &'a str,
    pub resource: &'a Resource,
    pub baggage: &'a Baggage,
    pub body: &'a [(&'a str, Value<'a>)],
}

impl<'a> Event<'a> {
    /// Looks up the value associated with `key` in `self.body` (last-write-wins).
    #[inline]
    pub fn field(&self, key: &str) -> Option<Value<'a>> {
        self.body
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| *v)
    }

    /// Captures this borrowed [`Event`] into a standalone [`OwnedEvent`].
    pub fn to_owned(&self) -> OwnedEvent {
        OwnedEvent::from_event(self)
    }
}

impl Serialize for Event<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("Event", 6)?;
        state.serialize_field("ts", &self.ts)?;
        state.serialize_field("level", &self.level)?;
        state.serialize_field("name", self.name)?;
        state.serialize_field("resource", self.resource)?;
        state.serialize_field("baggage", self.baggage)?;
        state.serialize_field("body", &BodySlice(self.body))?;
        state.end()
    }
}
