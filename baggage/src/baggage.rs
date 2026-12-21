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
use std::sync::Arc;

use crate::wire;

/// Maximum UTF-8 byte length stored inline inside [`SharedStr`] without heap allocation.
///
/// Chosen so `SharedStr` keeps the same size as a two-variant `Static` / `Shared` enum
/// (`3 * size_of::<usize>()` bytes: 22 inline bytes on 64-bit targets, 10 on 32-bit).
const INLINE_CAP: usize = 3 * size_of::<usize>() - 2;

/// Stack-buffered formatting capacity before spilling to the heap when formatting `fmt::Display`
/// values into [`SharedStr`].
const STACK_FMT_CAP: usize = 256;

type BaggageEntries = Arc<[(SharedStr, SharedStr)]>;

#[derive(Clone)]
enum SharedStr {
    Static(&'static str),
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Shared(Arc<str>),
}

impl SharedStr {
    fn from_str(s: &str) -> Self {
        if s.is_empty() {
            return Self::Static("");
        }
        if s.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..s.len()].copy_from_slice(s.as_bytes());
            Self::Inline {
                len: u8::try_from(s.len()).expect("inline SharedStr length fits in u8"),
                buf,
            }
        } else {
            Self::Shared(Arc::from(s))
        }
    }

    fn from_display(value: &impl fmt::Display) -> Self {
        let mut buf = StackFmt::new();
        fmt::write(&mut buf, format_args!("{value}"))
            .expect("a Display implementation returned an error unexpectedly");
        buf.into_shared_str()
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Static(s) => s.as_bytes(),
            Self::Inline { len, buf } => &buf[..usize::from(*len)],
            Self::Shared(s) => s.as_bytes(),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Static(s) => s,
            Self::Inline { len, buf } => std::str::from_utf8(&buf[..usize::from(*len)])
                .expect("inline SharedStr contains valid UTF-8"),
            Self::Shared(s) => s,
        }
    }
}

impl PartialEq for SharedStr {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for SharedStr {}

impl From<Cow<'static, str>> for SharedStr {
    fn from(cow: Cow<'static, str>) -> Self {
        match cow {
            Cow::Borrowed(s) => Self::Static(s),
            Cow::Owned(s) => Self::from_str(&s),
        }
    }
}

enum FmtOverflow {
    Single(Arc<str>),
    Spilled(String),
}

struct StackFmt {
    buf: [u8; STACK_FMT_CAP],
    len: usize,
    overflow: Option<FmtOverflow>,
}

impl StackFmt {
    fn new() -> Self {
        Self {
            buf: [0u8; STACK_FMT_CAP],
            len: 0,
            overflow: None,
        }
    }

    fn into_shared_str(self) -> SharedStr {
        if let Some(overflow) = self.overflow {
            return match overflow {
                FmtOverflow::Single(s) => SharedStr::Shared(s),
                FmtOverflow::Spilled(s) => SharedStr::Shared(Arc::from(s)),
            };
        }
        if self.len == 0 {
            return SharedStr::Static("");
        }
        let bytes = &self.buf[..self.len];
        if bytes.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            SharedStr::Inline {
                len: u8::try_from(bytes.len()).expect("inline SharedStr length fits in u8"),
                buf,
            }
        } else {
            let text =
                std::str::from_utf8(bytes).expect("StackFmt only appends valid UTF-8 slices");
            SharedStr::Shared(Arc::from(text))
        }
    }
}

impl fmt::Write for StackFmt {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if s.is_empty() {
            return Ok(());
        }
        if let Some(overflow) = &mut self.overflow {
            match overflow {
                FmtOverflow::Single(first) => {
                    let mut owned = String::with_capacity(first.len().saturating_add(s.len()));
                    owned.push_str(first);
                    owned.push_str(s);
                    *overflow = FmtOverflow::Spilled(owned);
                }
                FmtOverflow::Spilled(owned) => {
                    owned.push_str(s);
                }
            }
            return Ok(());
        }
        if let Some(end) = self.len.checked_add(s.len())
            && end <= STACK_FMT_CAP
        {
            self.buf[self.len..end].copy_from_slice(s.as_bytes());
            self.len = end;
            return Ok(());
        }
        if self.len == 0 {
            self.overflow = Some(FmtOverflow::Single(Arc::from(s)));
            return Ok(());
        }
        let prefix = std::str::from_utf8(&self.buf[..self.len])
            .expect("StackFmt only appends valid UTF-8 slices");
        let mut owned = String::with_capacity(self.len.saturating_add(s.len()));
        owned.push_str(prefix);
        owned.push_str(s);
        self.overflow = Some(FmtOverflow::Spilled(owned));
        Ok(())
    }
}

/// Immutable W3C Baggage key-value map (`Map<Str, Str>`) with a streamlined W3C `baggage` HTTP
/// header wire codec.
///
/// `Baggage` targets controlled internal trust boundaries rather than lossless relay of general
/// third-party W3C Baggage headers:
///
/// - Entries are uniformly strings so cross-service correlation never suffers type drift, and keys
///   carry no built-in scope filtering—trust boundaries decide what crosses the wire.
/// - Distinct entries are capped at [`Baggage::MAX_ENTRIES`] (`64`), intentionally stricter than
///   the W3C Baggage specification's 180-member recommendation, alongside the standard
///   [`Baggage::MAX_BYTES`] (`8192`) wire byte budget.
/// - Optional `;property` metadata is stripped on [`Baggage::decode_baggage`] and never emitted by
///   [`Baggage::encode_baggage`] (best-effort lossy interop with general W3C Baggage peers).
///
/// Cloning is O(1) via an atomically reference-counted backing slice, with inline storage for short
/// strings and static zero-allocation storage for borrowed `'static` keys.
#[derive(Clone, Default)]
pub struct Baggage {
    entries: Option<BaggageEntries>,
}

impl PartialEq for Baggage {
    fn eq(&self, other: &Self) -> bool {
        if let (Some(a), Some(b)) = (&self.entries, &other.entries)
            && Arc::ptr_eq(a, b)
        {
            return true;
        }
        let a = self.entries_slice();
        let b = other.entries_slice();
        a.len() == b.len()
            && a.iter().all(|(k, v)| {
                b.iter()
                    .find(|(ok, _)| ok.as_bytes() == k.as_bytes())
                    .is_some_and(|(_, ov)| ov.as_bytes() == v.as_bytes())
            })
    }
}

impl Eq for Baggage {}

impl fmt::Debug for Baggage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for (key, value) in self.entries_slice() {
            map.entry(&key.as_str(), &value.as_str());
        }
        map.finish()
    }
}

impl Baggage {
    /// Standard W3C Baggage HTTP header name (`"baggage"`).
    pub const BAGGAGE_HEADER: &'static str = wire::BAGGAGE_HEADER;

    /// Maximum distinct key-value entries retained in a [`Baggage`] map (`64`).
    ///
    /// Intentionally stricter than the W3C Baggage specification's 180-member recommendation to
    /// bound per-event memory and correlation fan-out within controlled internal trust boundaries.
    pub const MAX_ENTRIES: usize = wire::MAX_BAGGAGE_ENTRIES;

    /// Maximum total wire bytes accepted or emitted for W3C `baggage` headers (`8192`).
    pub const MAX_BYTES: usize = wire::MAX_BAGGAGE_BYTES;

    /// Returns an empty baggage map with no entries.
    pub const fn new() -> Self {
        Self { entries: None }
    }

    pub(crate) fn from_unique_pairs<'a>(pairs: Vec<(&'a str, Cow<'a, str>)>) -> Self {
        if pairs.is_empty() {
            return Self::new();
        }
        let entries: BaggageEntries = pairs
            .into_iter()
            .map(|(key, value)| (SharedStr::from_str(key), SharedStr::from_str(&value)))
            .collect();
        Self {
            entries: Some(entries),
        }
    }

    fn entries_slice(&self) -> &[(SharedStr, SharedStr)] {
        self.entries.as_deref().unwrap_or(&[])
    }

    /// Returns `true` if this baggage map contains no entries.
    pub fn is_empty(&self) -> bool {
        self.entries_slice().is_empty()
    }

    /// Returns the number of entries in this baggage map.
    pub fn len(&self) -> usize {
        self.entries_slice().len()
    }

    /// Looks up the string value bound to `key`.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries_slice()
            .iter()
            .find(|(entry_key, _)| entry_key.as_bytes() == key.as_bytes())
            .map(|(_, value)| value.as_str())
    }

    /// Iterates over all `(key, value)` entries in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries_slice()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    /// Returns a derived baggage map with one `(key, value)` entry added or updated.
    ///
    /// Accepts any [`fmt::Display`] value (`&str`, `String`, numbers, domain IDs) to avoid
    /// repetitive `.to_string()` boilerplate at call sites. Empty keys are ignored. Distinct keys
    /// are capped at [`Baggage::MAX_ENTRIES`] (`64`): once full, updating an existing key still
    /// succeeds (last-write-wins) while new distinct keys are ignored without formatting their
    /// values.
    pub fn with(&self, key: impl Into<Cow<'static, str>>, value: impl fmt::Display) -> Self {
        let key = key.into();
        if key.is_empty() {
            return self.clone();
        }
        let existing = self.entries_slice();
        if let Some(pos) = existing
            .iter()
            .position(|(k, _)| k.as_bytes() == key.as_bytes())
        {
            let value = SharedStr::from_display(&value);
            let stored_key = match key {
                Cow::Borrowed(s) => SharedStr::Static(s),
                Cow::Owned(_) => existing[pos].0.clone(),
            };
            let entries: BaggageEntries = existing[..pos]
                .iter()
                .cloned()
                .chain(std::iter::once((stored_key, value)))
                .chain(existing[pos + 1..].iter().cloned())
                .collect();
            Self {
                entries: Some(entries),
            }
        } else if existing.len() < wire::MAX_BAGGAGE_ENTRIES {
            let key = SharedStr::from(key);
            let value = SharedStr::from_display(&value);
            let entries: BaggageEntries = existing
                .iter()
                .cloned()
                .chain(std::iter::once((key, value)))
                .collect();
            Self {
                entries: Some(entries),
            }
        } else {
            self.clone()
        }
    }

    /// Returns a derived baggage map with multiple `(key, value)` entries added or updated in a
    /// single batched update (one slice allocation, last-write-wins, skipping empty keys).
    ///
    /// Distinct keys are capped at [`Baggage::MAX_ENTRIES`] (`64`): once full, updates to existing
    /// keys still succeed while additional distinct keys are ignored without formatting their
    /// values. Prefer this over chaining multiple [`Baggage::with`] calls when binding several keys
    /// at once.
    pub fn with_many<K, V, I>(&self, kvs: I) -> Self
    where
        K: Into<Cow<'static, str>>,
        V: fmt::Display,
        I: IntoIterator<Item = (K, V)>,
    {
        let iter = kvs.into_iter();
        let extra_hint = iter.size_hint().0;
        let existing_entries = self.entries_slice();
        let capacity = existing_entries
            .len()
            .saturating_add(extra_hint.max(1))
            .min(wire::MAX_BAGGAGE_ENTRIES);
        let init_entries = || {
            let mut vec = Vec::with_capacity(capacity);
            vec.extend(existing_entries.iter().cloned());
            vec
        };
        let mut entries: Option<Vec<(SharedStr, SharedStr)>> = None;
        for (key, value) in iter {
            let key = key.into();
            if key.is_empty() {
                continue;
            }
            let current = entries.as_deref().unwrap_or(existing_entries);
            if let Some(pos) = current
                .iter()
                .position(|(k, _)| k.as_bytes() == key.as_bytes())
            {
                let value = SharedStr::from_display(&value);
                let slot = &mut entries.get_or_insert_with(init_entries)[pos];
                if let Cow::Borrowed(s) = key {
                    slot.0 = SharedStr::Static(s);
                }
                slot.1 = value;
            } else if current.len() < wire::MAX_BAGGAGE_ENTRIES {
                let key = SharedStr::from(key);
                let value = SharedStr::from_display(&value);
                entries.get_or_insert_with(init_entries).push((key, value));
            }
        }
        match entries {
            Some(entries) => Self {
                entries: Some(Arc::from(entries)),
            },
            None => self.clone(),
        }
    }

    /// Overlays entries from `overlay` onto `self` (last-write-wins) by cloning shared key and
    /// value handles with zero per-entry `String` allocations.
    ///
    /// Distinct keys are capped at [`Baggage::MAX_ENTRIES`] (`64`): once full, updates to existing
    /// keys still succeed while additional distinct keys from `overlay` are ignored.
    pub fn merge_from(&self, overlay: &Self) -> Self {
        let overlay_entries = overlay.entries_slice();
        if overlay_entries.is_empty() {
            return self.clone();
        }
        let base_entries = self.entries_slice();
        if base_entries.is_empty() {
            return overlay.clone();
        }
        if let (Some(a), Some(b)) = (&self.entries, &overlay.entries)
            && Arc::ptr_eq(a, b)
        {
            return self.clone();
        }
        let mut entries = Vec::with_capacity(
            base_entries
                .len()
                .saturating_add(overlay_entries.len())
                .min(wire::MAX_BAGGAGE_ENTRIES),
        );
        entries.extend(base_entries.iter().cloned());
        for (key, value) in overlay_entries {
            if let Some(existing) = entries
                .iter_mut()
                .find(|(k, _)| k.as_bytes() == key.as_bytes())
            {
                if matches!(key, SharedStr::Static(_)) {
                    existing.0 = key.clone();
                }
                existing.1 = value.clone();
            } else if entries.len() < wire::MAX_BAGGAGE_ENTRIES {
                entries.push((key.clone(), value.clone()));
            }
        }
        Self {
            entries: Some(Arc::from(entries)),
        }
    }

    /// Returns a derived baggage map with `key` removed, or an unchanged clone reusing the backing
    /// allocation when `key` is absent.
    pub fn without(&self, key: &str) -> Self {
        let existing = self.entries_slice();
        let Some(pos) = existing
            .iter()
            .position(|(k, _)| k.as_bytes() == key.as_bytes())
        else {
            return self.clone();
        };
        if existing.len() == 1 {
            return Self::new();
        }
        let entries: BaggageEntries = existing[..pos]
            .iter()
            .cloned()
            .chain(existing[pos + 1..].iter().cloned())
            .collect();
        Self {
            entries: Some(entries),
        }
    }

    /// Encodes this baggage map into a canonical single-line W3C `baggage` header value.
    ///
    /// Emits lexicographically sorted unique keys without `;property` metadata, skips invalid
    /// RFC 9110 HTTP token keys and oversized entries that would exceed [`Baggage::MAX_BYTES`]
    /// (`8192`), and caps output at [`Baggage::MAX_ENTRIES`] (`64`) entries (stricter than W3C's
    /// 180-member recommendation).
    pub fn encode_baggage(&self) -> Option<String> {
        wire::encode(self)
    }

    /// Decodes one or more W3C `baggage` HTTP header values into a [`Baggage`] map.
    ///
    /// Implements a streamlined W3C Baggage subset for best-effort lossy interoperability with
    /// general W3C Baggage peers: strips optional `;property` metadata, resolves duplicates with
    /// last-entry-wins precedence, skips malformed members (fail-open), and enforces
    /// [`Baggage::MAX_ENTRIES`] (`64`, stricter than W3C's 180-member recommendation) and
    /// [`Baggage::MAX_BYTES`] (`8192`) caps.
    pub fn decode_baggage<'a>(headers: impl IntoIterator<Item = &'a str>) -> Self {
        wire::decode(headers)
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for Baggage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;

        let entries = self.entries_slice();
        let mut map = serializer.serialize_map(Some(entries.len()))?;
        for (key, value) in entries {
            map.serialize_entry(key.as_str(), value.as_str())?;
        }
        map.end()
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for SharedStr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SharedStrVisitor;

        impl serde::de::Visitor<'_> for SharedStrVisitor {
            type Value = SharedStr;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(SharedStr::from_str(v))
            }
        }

        deserializer.deserialize_str(SharedStrVisitor)
    }
}

#[cfg(feature = "serde")]
struct ValidateStr;

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for ValidateStr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ValidateStrVisitor;

        impl serde::de::Visitor<'_> for ValidateStrVisitor {
            type Value = ValidateStr;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, _v: &str) -> Result<Self::Value, E> {
                Ok(ValidateStr)
            }
        }

        deserializer.deserialize_str(ValidateStrVisitor)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Baggage {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BaggageVisitor;

        impl<'de> serde::de::Visitor<'de> for BaggageVisitor {
            type Value = Baggage;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of string keys to string values")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries: Vec<(SharedStr, SharedStr)> =
                    Vec::with_capacity(map.size_hint().unwrap_or(0).min(wire::MAX_BAGGAGE_ENTRIES));
                while let Some(key) = map.next_key::<SharedStr>()? {
                    if key.as_bytes().is_empty() {
                        let _ = map.next_value::<ValidateStr>()?;
                        continue;
                    }
                    if let Some(existing) = entries
                        .iter_mut()
                        .find(|(k, _)| k.as_bytes() == key.as_bytes())
                    {
                        existing.1 = map.next_value::<SharedStr>()?;
                    } else if entries.len() < wire::MAX_BAGGAGE_ENTRIES {
                        let value = map.next_value::<SharedStr>()?;
                        entries.push((key, value));
                    } else {
                        let _ = map.next_value::<ValidateStr>()?;
                    }
                }
                Ok(Baggage {
                    entries: (!entries.is_empty()).then(|| Arc::from(entries)),
                })
            }
        }

        deserializer.deserialize_map(BaggageVisitor)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn test_baggage_basic_ops_and_equality() {
        fn assert_send_sync<T: Send + Sync + 'static>() {}
        assert_send_sync::<Baggage>();

        let empty = Baggage::new();
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.get("tenant_id"), None);
        assert_eq!(empty.iter().next(), None);
        assert_eq!(empty, Baggage::default());
        assert_eq!(format!("{empty:?}"), "{}");

        let one = empty.with("tenant_id", "acme").with("attempt", 3u32);
        assert!(!one.is_empty());
        assert_eq!(one.len(), 2);
        assert_eq!(one.get("tenant_id"), Some("acme"));
        assert_eq!(one.get("attempt"), Some("3"));
        assert_eq!(
            one.iter().collect::<Vec<_>>(),
            vec![("tenant_id", "acme"), ("attempt", "3")]
        );
        assert_eq!(
            format!("{one:?}"),
            r#"{"tenant_id": "acme", "attempt": "3"}"#
        );

        // Empty key is ignored without allocating a new backing slice.
        let same = one.with("", "ignored");
        assert!(Arc::ptr_eq(
            one.entries.as_ref().unwrap(),
            same.entries.as_ref().unwrap()
        ));

        // Equality is order-independent and treats static and dynamic keys identically.
        let reversed = Baggage::new()
            .with(String::from("attempt"), 3u32)
            .with(String::from("tenant_id"), "acme");
        assert_eq!(one, reversed);
        assert_ne!(one, one.with("attempt", 4u32));
        assert_ne!(one, one.with("extra", "1"));
        assert_ne!(one, Baggage::new().with("tenant_id", "acme"));

        // Static and dynamic keys deduplicate identically on overwrite.
        let dynamic_then_static = Baggage::new()
            .with(String::from("tenant_id"), "old")
            .with("tenant_id", "new");
        let static_then_dynamic = Baggage::new()
            .with("tenant_id", "old")
            .with(String::from("tenant_id"), "new");
        assert_eq!(dynamic_then_static.len(), 1);
        assert_eq!(static_then_dynamic.len(), 1);
        assert_eq!(dynamic_then_static, static_then_dynamic);
        assert_eq!(dynamic_then_static.get("tenant_id"), Some("new"));
    }

    #[test]
    fn test_with_many_and_merge_from() {
        let batched = Baggage::new().with("tenant_id", "old").with_many([
            ("tenant_id", "acme"),
            ("request_id", "req-9"),
            ("", "ignored"),
            ("region", "us-east-1"),
            ("request_id", "req-10"),
        ]);
        assert_eq!(batched.len(), 3);
        assert_eq!(
            batched.iter().collect::<Vec<_>>(),
            vec![
                ("tenant_id", "acme"),
                ("request_id", "req-10"),
                ("region", "us-east-1"),
            ]
        );

        let unchanged = batched.with_many([("", "ignored")]);
        assert!(Arc::ptr_eq(
            batched.entries.as_ref().unwrap(),
            unchanged.entries.as_ref().unwrap()
        ));
        let unchanged_empty = batched.with_many(std::iter::empty::<(&'static str, &str)>());
        assert!(Arc::ptr_eq(
            batched.entries.as_ref().unwrap(),
            unchanged_empty.entries.as_ref().unwrap()
        ));

        // `merge_from` overlays entries last-write-wins while preserving base order.
        let base = Baggage::new()
            .with("tenant_id", "acme")
            .with("service", "forged");
        let overlay = Baggage::new()
            .with(String::from("service"), "real")
            .with("version", "1.0");
        let merged = base.merge_from(&overlay);
        assert_eq!(
            merged.iter().collect::<Vec<_>>(),
            vec![
                ("tenant_id", "acme"),
                ("service", "real"),
                ("version", "1.0"),
            ]
        );

        // Merging with empty base, empty overlay, or self reuses the backing Arc without
        // allocating.
        let merged_empty_overlay = base.merge_from(&Baggage::new());
        assert!(Arc::ptr_eq(
            base.entries.as_ref().unwrap(),
            merged_empty_overlay.entries.as_ref().unwrap()
        ));
        let merged_empty_base = Baggage::new().merge_from(&overlay);
        assert!(Arc::ptr_eq(
            overlay.entries.as_ref().unwrap(),
            merged_empty_base.entries.as_ref().unwrap()
        ));
        let merged_self = base.merge_from(&base);
        assert!(Arc::ptr_eq(
            base.entries.as_ref().unwrap(),
            merged_self.entries.as_ref().unwrap()
        ));
    }

    #[test]
    fn test_with_and_with_many_enforce_entry_cap() {
        struct TrackedValue<'a> {
            formatted: &'a Cell<usize>,
            text: String,
        }

        impl fmt::Display for TrackedValue<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.formatted.set(self.formatted.get() + 1);
                f.write_str(&self.text)
            }
        }

        let mut via_with = Baggage::new();
        for idx in 0..80usize {
            via_with = via_with.with(format!("k{idx:02}"), format!("v{idx}"));
        }
        via_with = via_with
            .with("k00", "updated0")
            .with("k63", "updated63")
            .with("k64", "ignored64");
        assert_eq!(via_with.len(), wire::MAX_BAGGAGE_ENTRIES);
        assert_eq!(via_with.get("k00"), Some("updated0"));
        assert_eq!(via_with.get("k63"), Some("updated63"));
        assert_eq!(via_with.get("k64"), None);
        assert_eq!(via_with.get("k79"), None);

        let formatted = Cell::new(0usize);
        let mut batch = Vec::with_capacity(83);
        for idx in 0..80usize {
            batch.push((
                format!("k{idx:02}"),
                TrackedValue {
                    formatted: &formatted,
                    text: format!("v{idx}"),
                },
            ));
        }
        batch.push((
            "k00".to_owned(),
            TrackedValue {
                formatted: &formatted,
                text: "updated0".to_owned(),
            },
        ));
        batch.push((
            "k63".to_owned(),
            TrackedValue {
                formatted: &formatted,
                text: "updated63".to_owned(),
            },
        ));
        batch.push((
            "k80".to_owned(),
            TrackedValue {
                formatted: &formatted,
                text: "ignored80".to_owned(),
            },
        ));

        let via_with_many = Baggage::new().with_many(batch);
        assert_eq!(via_with_many.len(), wire::MAX_BAGGAGE_ENTRIES);
        assert_eq!(via_with_many.get("k00"), Some("updated0"));
        assert_eq!(via_with_many.get("k63"), Some("updated63"));
        assert_eq!(via_with_many.get("k64"), None);
        assert_eq!(via_with_many.get("k80"), None);
        assert_eq!(via_with_many, via_with);
        // Only the 64 admitted keys + 2 updates to admitted keys format their values; the 17
        // rejected 65th+ keys do not allocate value strings.
        assert_eq!(formatted.get(), wire::MAX_BAGGAGE_ENTRIES + 2);

        // When already at capacity and all incoming items are empty or rejected new keys,
        // `with_many` neither formats values nor reallocates the backing slice.
        let before = formatted.get();
        let unchanged_at_cap = via_with_many.with_many([
            (
                "",
                TrackedValue {
                    formatted: &formatted,
                    text: "empty".to_owned(),
                },
            ),
            (
                "k64",
                TrackedValue {
                    formatted: &formatted,
                    text: "rejected64".to_owned(),
                },
            ),
            (
                "k99",
                TrackedValue {
                    formatted: &formatted,
                    text: "rejected99".to_owned(),
                },
            ),
        ]);
        assert_eq!(formatted.get(), before);
        assert!(Arc::ptr_eq(
            via_with_many.entries.as_ref().unwrap(),
            unchanged_at_cap.entries.as_ref().unwrap()
        ));

        #[cfg(feature = "serde")]
        {
            let json_with = serde_json::to_string(&via_with).unwrap();
            let roundtripped_with: Baggage = serde_json::from_str(&json_with).unwrap();
            assert_eq!(roundtripped_with.len(), wire::MAX_BAGGAGE_ENTRIES);
            assert_eq!(roundtripped_with, via_with);

            let json_many = serde_json::to_string(&via_with_many).unwrap();
            let roundtripped_many: Baggage = serde_json::from_str(&json_many).unwrap();
            assert_eq!(roundtripped_many.len(), wire::MAX_BAGGAGE_ENTRIES);
            assert_eq!(roundtripped_many, via_with_many);
        }
    }

    #[test]
    fn test_merge_from_enforces_entry_cap_and_updates_overlaps() {
        let base = Baggage::new()
            .with_many((0..40usize).map(|idx| (format!("k{idx:02}"), format!("base-{idx}"))));
        let overlay = Baggage::new().with_many(
            (30..69usize)
                .chain(std::iter::once(0))
                .map(|idx| (format!("k{idx:02}"), format!("overlay-{idx}"))),
        );
        assert_eq!(base.len(), 40);
        assert_eq!(overlay.len(), 40);

        let merged = base.merge_from(&overlay);
        assert_eq!(merged.len(), wire::MAX_BAGGAGE_ENTRIES);
        // `k00` appears last in `overlay` (after the 64-entry cap is hit) and still updates.
        assert_eq!(merged.get("k00"), Some("overlay-0"));
        for idx in 1..30usize {
            let expected = format!("base-{idx}");
            assert_eq!(merged.get(&format!("k{idx:02}")), Some(expected.as_str()));
        }
        for idx in 30..wire::MAX_BAGGAGE_ENTRIES {
            let expected = format!("overlay-{idx}");
            assert_eq!(merged.get(&format!("k{idx:02}")), Some(expected.as_str()));
        }
        for idx in wire::MAX_BAGGAGE_ENTRIES..69usize {
            assert_eq!(merged.get(&format!("k{idx:02}")), None);
        }

        #[cfg(feature = "serde")]
        {
            let roundtripped: Baggage =
                serde_json::from_str(&serde_json::to_string(&merged).unwrap()).unwrap();
            assert_eq!(roundtripped.len(), wire::MAX_BAGGAGE_ENTRIES);
            assert_eq!(roundtripped, merged);
        }
    }

    #[test]
    fn test_with_many_clamps_huge_size_hint() {
        struct HugeSizeHintIter<I> {
            inner: I,
        }

        impl<I: Iterator> Iterator for HugeSizeHintIter<I> {
            type Item = I::Item;

            fn next(&mut self) -> Option<Self::Item> {
                self.inner.next()
            }

            fn size_hint(&self) -> (usize, Option<usize>) {
                (usize::MAX / 2, None)
            }
        }

        let baggage = Baggage::new().with_many(HugeSizeHintIter {
            inner: [("k1", "v1"), ("k2", "v2")].into_iter(),
        });
        assert_eq!(baggage.len(), 2);
        assert_eq!(baggage.get("k1"), Some("v1"));
        assert_eq!(baggage.get("k2"), Some("v2"));

        let derived = baggage.with_many(HugeSizeHintIter {
            inner: [("k2", "v2-new"), ("k3", "v3")].into_iter(),
        });
        assert_eq!(derived.len(), 3);
        assert_eq!(derived.get("k1"), Some("v1"));
        assert_eq!(derived.get("k2"), Some("v2-new"));
        assert_eq!(derived.get("k3"), Some("v3"));
    }

    #[test]
    fn test_without_removes_keys_and_preserves_backing_when_absent() {
        assert_eq!(Baggage::BAGGAGE_HEADER, "baggage");
        assert_eq!(Baggage::MAX_ENTRIES, 64);
        assert_eq!(Baggage::MAX_BYTES, 8192);

        let empty = Baggage::new();
        assert!(empty.without("missing").is_empty());

        let two = Baggage::new().with("tenant_id", "acme").with("debug", "1");
        let unchanged = two.without("missing");
        assert!(Arc::ptr_eq(
            two.entries.as_ref().unwrap(),
            unchanged.entries.as_ref().unwrap()
        ));

        let stripped = two.without("debug");
        assert_eq!(stripped.len(), 1);
        assert_eq!(stripped.get("tenant_id"), Some("acme"));
        assert_eq!(stripped.get("debug"), None);

        let cleared = stripped.without("tenant_id");
        assert!(cleared.is_empty());
        assert!(cleared.entries.is_none());
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_roundtrip() {
        let empty = Baggage::new();
        let empty_json = serde_json::to_value(&empty).unwrap();
        assert_eq!(empty_json, serde_json::json!({}));
        let empty_decoded: Baggage = serde_json::from_value(empty_json).unwrap();
        assert_eq!(empty_decoded, empty);
        assert!(empty_decoded.entries.is_none());

        let baggage = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-1")
            .with("_internal", "keep");
        let json = serde_json::to_value(&baggage).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "tenant_id": "acme",
                "request_id": "req-1",
                "_internal": "keep",
            })
        );
        let decoded: Baggage = serde_json::from_value(json).unwrap();
        assert_eq!(decoded, baggage);

        // Deserialization preserves insertion order, skips empty keys, and resolves duplicates
        // last-write-wins.
        let ordered: Baggage =
            serde_json::from_str(r#"{"z":"1","":"skip","a":"2","z":"3"}"#).unwrap();
        assert_eq!(
            ordered.iter().collect::<Vec<_>>(),
            vec![("z", "3"), ("a", "2")]
        );

        assert!(serde_json::from_str::<Baggage>("[1, 2, 3]").is_err());
        // Empty keys and keys rejected past the 64-entry cap still validate string value types.
        assert!(serde_json::from_str::<Baggage>(r#"{"":123}"#).is_err());

        // Deserialization enforces the 64-entry cap while allowing last-write-wins updates to
        // already-admitted keys.
        let mut fields = Vec::new();
        for idx in 0..80 {
            fields.push(format!("\"k{idx:02}\":\"v{idx}\""));
        }
        fields.push("\"k00\":\"updated0\"".to_owned());
        fields.push("\"k63\":\"updated63\"".to_owned());
        let capped: Baggage = serde_json::from_str(&format!("{{{}}}", fields.join(","))).unwrap();
        assert_eq!(capped.len(), 64);
        assert_eq!(capped.get("k00"), Some("updated0"));
        assert_eq!(capped.get("k63"), Some("updated63"));
        assert_eq!(capped.get("k64"), None);

        let mut bad_overflow_fields = Vec::new();
        for idx in 0..64 {
            bad_overflow_fields.push(format!("\"k{idx:02}\":\"v{idx}\""));
        }
        bad_overflow_fields.push("\"k64\":123".to_owned());
        assert!(
            serde_json::from_str::<Baggage>(&format!("{{{}}}", bad_overflow_fields.join(",")))
                .is_err()
        );
    }

    #[test]
    fn test_shared_str_inline_stack_and_overflow_display_boundaries() {
        const {
            assert!(size_of::<SharedStr>() == 3 * size_of::<usize>());
        }

        struct MultiChunk<'a>(&'a [&'a str]);

        impl fmt::Display for MultiChunk<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                for chunk in self.0 {
                    f.write_str(chunk)?;
                }
                Ok(())
            }
        }

        let inline_ascii = "a".repeat(INLINE_CAP);
        let over_inline_ascii = "b".repeat(INLINE_CAP + 1);
        let inline_utf8 = "中".repeat(INLINE_CAP / 3);
        let stack_exact = "c".repeat(STACK_FMT_CAP);
        let single_overflow = "d".repeat(STACK_FMT_CAP + 40);
        let prefix_near_stack = "e".repeat(STACK_FMT_CAP - 1);
        let tail_chunk = "f".repeat(25);

        let bag = Baggage::new()
            .with("empty", "")
            .with("inline", &inline_ascii)
            .with("inline_utf8", &inline_utf8)
            .with("over_inline", &over_inline_ascii)
            .with("stack_exact", &stack_exact)
            .with("single_over", MultiChunk(&["", &single_overflow, ""]))
            .with("spill_from_buf", MultiChunk(&[&prefix_near_stack, "中"]))
            .with(
                "spill_from_single",
                MultiChunk(&[&single_overflow, &tail_chunk]),
            );

        assert_eq!(bag.get("empty"), Some(""));
        assert_eq!(bag.get("inline"), Some(inline_ascii.as_str()));
        assert_eq!(bag.get("inline_utf8"), Some(inline_utf8.as_str()));
        assert_eq!(bag.get("over_inline"), Some(over_inline_ascii.as_str()));
        assert_eq!(bag.get("stack_exact"), Some(stack_exact.as_str()));
        assert_eq!(bag.get("single_over"), Some(single_overflow.as_str()));
        assert_eq!(
            bag.get("spill_from_buf"),
            Some(format!("{prefix_near_stack}中").as_str())
        );
        assert_eq!(
            bag.get("spill_from_single"),
            Some(format!("{single_overflow}{tail_chunk}").as_str())
        );

        let slice = bag.entries_slice();
        assert!(matches!(slice[0].1, SharedStr::Static("")));
        assert!(matches!(slice[1].1, SharedStr::Inline { .. }));
        assert!(matches!(slice[2].1, SharedStr::Inline { .. }));
        assert!(matches!(slice[3].1, SharedStr::Shared(_)));
        assert!(matches!(slice[4].1, SharedStr::Shared(_)));
        assert!(matches!(slice[5].1, SharedStr::Shared(_)));
        assert!(matches!(slice[6].1, SharedStr::Shared(_)));
        assert!(matches!(slice[7].1, SharedStr::Shared(_)));

        // `with` skips formatting values for empty keys and rejected 65th+ keys without allocating.
        let formatted = Cell::new(0usize);
        struct CountedDisplay<'a>(&'a Cell<usize>);
        impl fmt::Display for CountedDisplay<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.set(self.0.get() + 1);
                f.write_str("val")
            }
        }
        let same_empty = bag.with("", CountedDisplay(&formatted));
        assert_eq!(formatted.get(), 0);
        assert!(Arc::ptr_eq(
            bag.entries.as_ref().unwrap(),
            same_empty.entries.as_ref().unwrap()
        ));

        let mut full = Baggage::new();
        for idx in 0..Baggage::MAX_ENTRIES {
            full = full.with(format!("k{idx:02}"), idx);
        }
        let unchanged = full.with("k64", CountedDisplay(&formatted));
        assert_eq!(formatted.get(), 0);
        assert!(Arc::ptr_eq(
            full.entries.as_ref().unwrap(),
            unchanged.entries.as_ref().unwrap()
        ));
    }
}
