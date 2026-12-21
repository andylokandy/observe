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

//! Owned event snapshot ([`OwnedEvent`]) backed by [`serde_json::Value`] for
//! [`MemorySink`][crate::MemorySink], tests, and JSON deserialization.

use std::fmt;

use baggage::Baggage;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de;
use serde::ser::SerializeStruct as _;

use crate::event::Event;
use crate::event::Level;
use crate::resource::Resource;
use crate::timestamp::Timestamp;
use crate::value::visit_deduped_entries;

/// Owned snapshot of an [`Event`] backed by [`serde_json::Map`] and [`serde_json::Value`], used
/// by [`MemorySink`][crate::MemorySink] and JSON deserialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedEvent {
    pub ts: Timestamp,
    pub level: Level,
    pub name: String,
    pub resource: Resource,
    pub baggage: Baggage,
    pub body: serde_json::Map<String, serde_json::Value>,
}

impl OwnedEvent {
    /// Captures a borrowed [`Event`] into an [`OwnedEvent`].
    pub fn from_event(event: &Event<'_>) -> Self {
        let mut body = serde_json::Map::new();
        let Ok(()) = visit_deduped_entries(event.body, |k, v| {
            body.insert(k.to_owned(), v.to_json());
            Ok::<(), std::convert::Infallible>(())
        });
        Self {
            ts: event.ts,
            level: event.level,
            name: event.name.to_owned(),
            resource: event.resource.clone(),
            baggage: event.baggage.clone(),
            body,
        }
    }

    /// Looks up the value associated with `key` in `self.body`.
    #[inline]
    pub fn field(&self, key: &str) -> Option<&serde_json::Value> {
        self.body.get(key)
    }
}

impl From<&Event<'_>> for OwnedEvent {
    fn from(event: &Event<'_>) -> Self {
        Self::from_event(event)
    }
}

impl Serialize for OwnedEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("Event", 6)?;
        state.serialize_field("ts", &self.ts)?;
        state.serialize_field("level", &self.level)?;
        state.serialize_field("name", &self.name)?;
        state.serialize_field("resource", &self.resource)?;
        state.serialize_field("baggage", &self.baggage)?;
        state.serialize_field("body", &self.body)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for OwnedEvent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        enum Field {
            Ts,
            Level,
            Name,
            Resource,
            Baggage,
            Body,
            Ignore,
        }

        impl<'de> Deserialize<'de> for Field {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct FieldVisitor;
                impl de::Visitor<'_> for FieldVisitor {
                    type Value = Field;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str("field identifier")
                    }
                    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                        Ok(match v {
                            0 => Field::Ts,
                            1 => Field::Level,
                            2 => Field::Name,
                            3 => Field::Resource,
                            4 => Field::Baggage,
                            5 => Field::Body,
                            _ => Field::Ignore,
                        })
                    }
                    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                        self.visit_bytes(v.as_bytes())
                    }
                    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                        Ok(match v {
                            b"ts" => Field::Ts,
                            b"level" => Field::Level,
                            b"name" => Field::Name,
                            b"resource" => Field::Resource,
                            b"baggage" => Field::Baggage,
                            b"body" => Field::Body,
                            _ => Field::Ignore,
                        })
                    }
                }
                deserializer.deserialize_identifier(FieldVisitor)
            }
        }

        fn set_once<'de, T: Deserialize<'de>, A: de::MapAccess<'de>>(
            slot: &mut Option<T>,
            name: &'static str,
            map: &mut A,
        ) -> Result<(), A::Error> {
            if slot.is_some() {
                return Err(de::Error::duplicate_field(name));
            }
            *slot = Some(map.next_value()?);
            Ok(())
        }

        struct EventVisitor;
        impl<'de> de::Visitor<'de> for EventVisitor {
            type Value = OwnedEvent;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("struct Event")
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let ts = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(0, &"struct Event with 6 elements"))?;
                let level = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(1, &"struct Event with 6 elements"))?;
                let name = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(2, &"struct Event with 6 elements"))?;
                Ok(OwnedEvent {
                    ts,
                    level,
                    name,
                    resource: seq.next_element()?.unwrap_or_default(),
                    baggage: seq.next_element()?.unwrap_or_default(),
                    body: seq.next_element()?.unwrap_or_default(),
                })
            }

            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let (mut ts, mut level, mut name) = (None, None, None);
                let (mut resource, mut baggage, mut body) = (None, None, None);
                while let Some(key) = map.next_key::<Field>()? {
                    match key {
                        Field::Ts => set_once(&mut ts, "ts", &mut map)?,
                        Field::Level => set_once(&mut level, "level", &mut map)?,
                        Field::Name => set_once(&mut name, "name", &mut map)?,
                        Field::Resource => set_once(&mut resource, "resource", &mut map)?,
                        Field::Baggage => set_once(&mut baggage, "baggage", &mut map)?,
                        Field::Body => set_once(&mut body, "body", &mut map)?,
                        Field::Ignore => {
                            let _ = map.next_value::<de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(OwnedEvent {
                    ts: ts.ok_or_else(|| de::Error::missing_field("ts"))?,
                    level: level.ok_or_else(|| de::Error::missing_field("level"))?,
                    name: name.ok_or_else(|| de::Error::missing_field("name"))?,
                    resource: resource.unwrap_or_default(),
                    baggage: baggage.unwrap_or_default(),
                    body: body.unwrap_or_default(),
                })
            }
        }

        const FIELDS: &[&str] = &["ts", "level", "name", "resource", "baggage", "body"];
        deserializer.deserialize_struct("Event", FIELDS, EventVisitor)
    }
}
