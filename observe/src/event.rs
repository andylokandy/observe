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

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;

use crate::Timestamp;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Error,
    Warn,
    Info,
    Debug,
}

impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
        })
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Attributes(Arc<BTreeMap<Arc<str>, Arc<str>>>);

impl Attributes {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(AsRef::as_ref)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_ref(), v.as_ref()))
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn insert(&mut self, key: &str, value: impl fmt::Display) {
        Arc::make_mut(&mut self.0).insert(key.into(), value.to_string().into());
    }

    pub(crate) fn child(&mut self, id: impl fmt::Display) {
        let fields = Arc::make_mut(&mut self.0);
        match fields.insert("op_id".into(), id.to_string().into()) {
            Some(parent) => {
                fields.insert("parent_id".into(), parent);
            }
            None => {
                fields.remove("parent_id");
            }
        }
    }
}

pub type Value<'a> = &'a dyn erased_serde::Serialize;

#[derive(Clone, Copy, Default)]
pub struct Fields<'a>(pub &'a [(&'a str, Value<'a>)]);

impl<'a> Fields<'a> {
    pub fn get(self, key: &str) -> Option<Value<'a>> {
        self.0
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| *v)
    }

    pub fn iter(self) -> impl ExactSizeIterator<Item = (&'a str, Value<'a>)> {
        self.0.iter().copied()
    }

    pub fn len(self) -> usize {
        self.0.len()
    }

    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for Fields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (key, value) in self.iter() {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

#[derive(Clone, Copy, Serialize)]
pub struct Event<'a> {
    pub ts: Timestamp,
    pub name: &'a str,
    pub level: Option<Level>,
    pub resource: &'a Attributes,
    pub context: &'a Attributes,
    pub body: Fields<'a>,
}

impl Event<'_> {
    pub fn to_owned(&self) -> OwnedEvent {
        let mut body = serde_json::Map::new();
        for (key, value) in self.body.iter() {
            let value = serde_json::to_value(value).unwrap_or(serde_json::Value::Null);
            body.insert(key.to_owned(), value);
        }
        OwnedEvent {
            ts: self.ts,
            name: self.name.to_owned(),
            level: self.level,
            resource: self.resource.clone(),
            context: self.context.clone(),
            body,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedEvent {
    pub ts: Timestamp,
    pub name: String,
    pub level: Option<Level>,
    pub resource: Attributes,
    pub context: Attributes,
    pub body: serde_json::Map<String, serde_json::Value>,
}
