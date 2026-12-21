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

use std::borrow::Cow;
use std::fmt;

use baggage::Baggage;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

/// Authoritative, immutable emitter/process identity (`Map<Str, Str>`) such as `service`,
/// `version`, `region`, or `instance_id`.
///
/// Reuses [`Baggage`]'s reference-counted key-value slice representation for zero-allocation static
/// keys and O(1) cloning while maintaining a distinct compile-time type so static local identity
/// can never be accidentally encoded onto outbound W3C `baggage` headers or passed to
/// [`attach_baggage`][crate::attach_baggage].
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Resource(Baggage);

impl Serialize for Resource {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Resource {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Baggage::deserialize(deserializer).map(Self)
    }
}

impl fmt::Debug for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl Resource {
    /// Maximum distinct key-value entries retained in a [`Resource`] (`64`).
    pub const MAX_ENTRIES: usize = Baggage::MAX_ENTRIES;

    /// Returns an empty [`Resource`].
    pub const fn new() -> Self {
        Self(Baggage::new())
    }

    /// Returns `true` when no resource dimensions are set.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the number of resource dimensions.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Looks up the value bound to `key`.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)
    }

    /// Iterates over all `(key, value)` pairs in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter()
    }

    /// Returns a derived [`Resource`] with one `(key, value)` added or updated (ignoring empty
    /// keys and capping distinct keys at [`Resource::MAX_ENTRIES`]).
    pub fn with(&self, key: impl Into<Cow<'static, str>>, value: impl fmt::Display) -> Self {
        Self(self.0.with(key, value))
    }

    /// Returns a derived [`Resource`] with multiple `(key, value)` pairs added or updated in one
    /// batched allocation (last-write-wins, ignoring empty keys, capped at
    /// [`Resource::MAX_ENTRIES`]).
    pub fn with_many<K, V, I>(&self, kvs: I) -> Self
    where
        K: Into<Cow<'static, str>>,
        V: fmt::Display,
        I: IntoIterator<Item = (K, V)>,
    {
        Self(self.0.with_many(kvs))
    }

    /// Overlays dimensions from `overlay` onto `self` (last-write-wins, capped at
    /// [`Resource::MAX_ENTRIES`]).
    pub fn merge_from(&self, overlay: &Self) -> Self {
        Self(self.0.merge_from(&overlay.0))
    }

    /// Returns a derived [`Resource`] with `key` removed, or an unchanged clone when `key` is
    /// absent.
    pub fn without(&self, key: &str) -> Self {
        Self(self.0.without(key))
    }
}
