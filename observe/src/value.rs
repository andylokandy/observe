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
use std::cell::Cell;
use std::collections::HashSet;
use std::fmt;
use std::fmt::Write as _;
use std::sync::Arc;

use serde::Serialize;
use serde::Serializer;
use serde::ser;

pub(crate) const MAX_CAPTURE_DEPTH: u8 = 128;
pub(crate) const MAX_CAPTURE_NODES: usize = 4_096;
const MAX_CALL_DEPTH: u8 = 250;
const MAX_MAP_KEY_BYTES: usize = 4_096;
const LINEAR_DEDUP_LIMIT: usize = 16;

thread_local! {
    static DIRECT_BOUNDED_SER: Cell<bool> = const { Cell::new(false) };
    static SERDE_CALL_DEPTH: Cell<u8> = const { Cell::new(0) };
}

struct CellResetGuard<'a, T: Copy> {
    cell: &'a Cell<T>,
    prev: T,
}

impl<T: Copy> Drop for CellResetGuard<'_, T> {
    fn drop(&mut self) {
        self.cell.set(self.prev);
    }
}

/// Streaming visitor consuming structured [`Value`] trees under unified depth, node-count,
/// deduplication, and fail-open error-recovery rules.
///
/// Visitor errors (`Self::Error`) abort traversal immediately (for example formatter I/O errors or
/// sink byte-budget caps), whereas value-side failures (non-finite floats, `Display` errors,
/// `Serialize` failures, or node-limit overflows) degrade fail-open to `null` or
/// `"<serialize error: ...>"` strings.
pub trait ValueVisitor {
    type Error;

    fn visit_null(&mut self) -> Result<(), Self::Error>;
    fn visit_bool(&mut self, value: bool) -> Result<(), Self::Error>;
    fn visit_i64(&mut self, value: i64) -> Result<(), Self::Error>;
    fn visit_u64(&mut self, value: u64) -> Result<(), Self::Error>;
    fn visit_f64(&mut self, value: f64) -> Result<(), Self::Error>;
    fn visit_str(&mut self, value: &str) -> Result<(), Self::Error>;
    fn visit_seq_start(&mut self, len: Option<usize>) -> Result<(), Self::Error>;
    fn visit_seq_end(&mut self) -> Result<(), Self::Error>;
    fn visit_map_start(&mut self, len: Option<usize>) -> Result<(), Self::Error>;
    fn visit_map_key(&mut self, key: &str) -> Result<(), Self::Error>;
    fn visit_map_end(&mut self) -> Result<(), Self::Error>;

    /// Optional remaining byte budget checked while capturing formatted strings or
    /// `serde::Serialize` payloads so byte-capped sinks can abort before materializing oversized
    /// values.
    fn remaining_bytes(&self) -> Option<usize> {
        None
    }

    /// Invoked when a formatted string or `serde::Serialize` payload exceeds
    /// [`ValueVisitor::remaining_bytes`].
    fn visit_byte_limit_exceeded(&mut self) -> Result<(), Self::Error> {
        self.visit_str("<serialize error: structured value exceeded byte limit>")
    }
}

/// Stack-backed scratch buffer for zero-allocation formatting of short [`fmt::Arguments`].
pub(crate) struct StackBuf {
    buf: [u8; 256],
    len: usize,
    heap: String,
}

impl StackBuf {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            buf: [0u8; 256],
            len: 0,
            heap: String::new(),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        if self.heap.is_empty() {
            self.len
        } else {
            self.heap.len()
        }
    }

    #[inline]
    pub(crate) fn as_str(&self) -> &str {
        if self.heap.is_empty() {
            std::str::from_utf8(&self.buf[..self.len]).expect("StackBuf only writes valid UTF-8")
        } else {
            self.heap.as_str()
        }
    }
}

impl fmt::Write for StackBuf {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if self.heap.is_empty() {
            let bytes = s.as_bytes();
            if self.len + bytes.len() <= self.buf.len() {
                self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
                self.len += bytes.len();
                return Ok(());
            }
            self.heap.reserve(self.len + bytes.len());
            self.heap.push_str(
                std::str::from_utf8(&self.buf[..self.len])
                    .expect("StackBuf only writes valid UTF-8"),
            );
        }
        self.heap.push_str(s);
        Ok(())
    }
}

/// Borrowed, `Copy` structured [`Event`][crate::Event] body value constructed directly on the
/// stack with zero heap allocation on scalar, string, formatted, array, and object hot paths.
#[derive(Clone, Copy)]
pub enum Value<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(&'a str),
    Fmt(fmt::Arguments<'a>),
    Array(&'a [Value<'a>]),
    Object(&'a [(&'a str, Value<'a>)]),
    Serde(&'a dyn erased_serde::Serialize),
}

impl<'a> Value<'a> {
    /// Wraps any [`Serialize`] reference in [`Value::Serde`] without requiring callers to import
    /// `erased-serde` directly.
    #[inline]
    pub fn serde<T: Serialize>(value: &'a T) -> Self {
        Self::Serde(value)
    }

    /// Returns `true` when `self` is [`Value::Null`] or a non-finite [`Value::Float`].
    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(*self, Self::Null) || matches!(*self, Self::Float(f) if !f.is_finite())
    }

    /// Returns `Some(bool)` when `self` is [`Value::Bool`].
    #[inline]
    pub const fn as_bool(&self) -> Option<bool> {
        match *self {
            Self::Bool(b) => Some(b),
            _ => None,
        }
    }

    /// Returns `Some(i64)` when `self` is an integer representable in `i64`.
    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            Self::Int(i) => Some(i),
            Self::Uint(u) => i64::try_from(u).ok(),
            _ => None,
        }
    }

    /// Returns `Some(u64)` when `self` is a non-negative integer representable in `u64`.
    #[inline]
    pub fn as_u64(&self) -> Option<u64> {
        match *self {
            Self::Uint(u) => Some(u),
            Self::Int(i) => u64::try_from(i).ok(),
            _ => None,
        }
    }

    /// Returns `Some(f64)` when `self` is a finite number (`Float`, `Int`, or `Uint`).
    #[inline]
    pub const fn as_f64(&self) -> Option<f64> {
        match *self {
            Self::Float(f) if f.is_finite() => Some(f),
            Self::Int(i) => Some(i as f64),
            Self::Uint(u) => Some(u as f64),
            _ => None,
        }
    }

    /// Returns `Some(&str)` when `self` is [`Value::Str`] or a static literal [`Value::Fmt`].
    ///
    /// For dynamic [`Value::Fmt`] values, use [`Value::with_str`] to inspect the formatted text
    /// without heap allocation on short strings.
    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        match *self {
            Self::Str(s) => Some(s),
            Self::Fmt(args) => args.as_str(),
            _ => None,
        }
    }

    /// Passes string content for [`Value::Str`] or [`Value::Fmt`] to `f` without heap allocation
    /// for short formatted strings, returning `None` for non-string variants.
    pub fn with_str<R>(&self, f: impl FnOnce(&str) -> R) -> Option<R> {
        match *self {
            Self::Str(s) => Some(f(s)),
            Self::Fmt(args) => Some(format_args_with(args, f)),
            _ => None,
        }
    }

    /// Returns `Some(&[Value])` when `self` is [`Value::Array`].
    #[inline]
    pub const fn as_array(&self) -> Option<&'a [Self]> {
        match *self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Returns `Some(&[(&str, Value)])` when `self` is [`Value::Object`].
    #[inline]
    pub const fn as_object(&self) -> Option<&'a [(&'a str, Self)]> {
        match *self {
            Self::Object(entries) => Some(entries),
            _ => None,
        }
    }

    /// Looks up the value bound to `key` when `self` is [`Value::Object`] (last-write-wins).
    #[inline]
    pub fn get(&self, key: &str) -> Option<Self> {
        self.as_object()?
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| *v)
    }

    /// Streams this value into `visitor` under unified depth (`128`), node-count (`4,096`),
    /// last-write-wins key deduplication, and fail-open error-recovery rules.
    pub fn visit<V: ValueVisitor>(&self, visitor: &mut V) -> Result<(), V::Error> {
        let mut remaining = MAX_CAPTURE_NODES;
        visit_value_root(*self, &mut remaining, visitor)
    }

    /// Captures this borrowed [`Value`] into a standalone [`serde_json::Value`], enforcing unified
    /// depth, node-count, deduplication, and fail-open rules.
    pub fn to_json(&self) -> serde_json::Value {
        let mut builder = JsonValueBuilder::new();
        let Ok(()) = self.visit(&mut builder);
        builder.finish()
    }
}

struct BoundedStackBuf {
    buf: StackBuf,
    limit: Option<usize>,
    exceeded: bool,
}

impl BoundedStackBuf {
    const fn new(limit: Option<usize>) -> Self {
        Self {
            buf: StackBuf::new(),
            limit,
            exceeded: false,
        }
    }
}

impl fmt::Write for BoundedStackBuf {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if let Some(max) = self.limit
            && self.buf.len().saturating_add(s.len()) > max
        {
            self.exceeded = true;
            return Err(fmt::Error);
        }
        self.buf.write_str(s)
    }
}

fn visit_fmt_bounded<V: ValueVisitor>(
    args: fmt::Arguments<'_>,
    visitor: &mut V,
) -> Result<(), V::Error> {
    let limit = visitor.remaining_bytes();
    if let Some(s) = args.as_str() {
        if limit.is_some_and(|max| s.len() > max) {
            return visitor.visit_byte_limit_exceeded();
        }
        return visitor.visit_str(s);
    }
    let mut buf = BoundedStackBuf::new(limit);
    match fmt::write(&mut buf, args) {
        Ok(()) => visitor.visit_str(buf.buf.as_str()),
        Err(_) if buf.exceeded => visitor.visit_byte_limit_exceeded(),
        Err(err) => visitor.visit_str(&format!("<serialize error: {err}>")),
    }
}

pub(crate) fn format_args_with<R>(args: fmt::Arguments<'_>, f: impl FnOnce(&str) -> R) -> R {
    if let Some(s) = args.as_str() {
        f(s)
    } else {
        let mut buf = StackBuf::new();
        match fmt::write(&mut buf, args) {
            Ok(()) => f(buf.as_str()),
            Err(err) => f(&format!("<serialize error: {err}>")),
        }
    }
}

/// Visits active `(key, value)` pairs in `entries` preserving order with last-write-wins
/// deduplication and zero heap allocation for objects up to 16 entries.
pub(crate) fn visit_deduped_entries<'a, E>(
    entries: &'a [(&'a str, Value<'a>)],
    mut f: impl FnMut(&'a str, Value<'a>) -> Result<(), E>,
) -> Result<(), E> {
    if entries.len() <= LINEAR_DEDUP_LIMIT {
        for (idx, &(k, v)) in entries.iter().enumerate() {
            if entries[idx + 1..].iter().any(|(later, _)| *later == k) {
                continue;
            }
            f(k, v)?;
        }
        return Ok(());
    }
    let cap = entries.len().min(MAX_CAPTURE_NODES);
    let mut seen = HashSet::with_capacity(cap);
    let mut active = Vec::with_capacity(cap);
    for &(k, v) in entries.iter().rev() {
        if seen.insert(k) {
            active.push((k, v));
        }
    }
    for (k, v) in active.into_iter().rev() {
        f(k, v)?;
    }
    Ok(())
}

fn count_deduped_entries_capped(entries: &[(&str, Value<'_>)], limit: usize) -> Option<usize> {
    if entries.len() <= LINEAR_DEDUP_LIMIT {
        let count = entries
            .iter()
            .enumerate()
            .filter(|(idx, (k, _))| !entries[idx + 1..].iter().any(|(later, _)| later == k))
            .count();
        return (count <= limit).then_some(count);
    }
    let mut seen = HashSet::with_capacity(entries.len().min(limit));
    for &(k, _) in entries {
        if seen.insert(k) && seen.len() > limit {
            return None;
        }
    }
    Some(seen.len())
}

/// Walks a borrowed `Value` tree without heap allocation to verify `MAX_CAPTURE_NODES` before
/// opening containers on a streaming visitor.
fn precheck_borrowed_tree(val: Value<'_>, depth: u8, remaining: &mut usize) -> Result<bool, ()> {
    if *remaining == 0 {
        return Err(());
    }
    *remaining -= 1;
    match val {
        Value::Null
        | Value::Bool(_)
        | Value::Int(_)
        | Value::Uint(_)
        | Value::Float(_)
        | Value::Str(_)
        | Value::Fmt(_) => Ok(false),
        Value::Array(_) | Value::Object(_) if depth >= MAX_CAPTURE_DEPTH => Ok(false),
        Value::Array(items) => {
            if items.len() > *remaining {
                return Err(());
            }
            let mut has_serde = false;
            for &item in items {
                has_serde |= precheck_borrowed_tree(item, depth + 1, remaining)?;
            }
            Ok(has_serde)
        }
        Value::Object(entries) => {
            if count_deduped_entries_capped(entries, *remaining).is_none() {
                return Err(());
            }
            let mut has_serde = false;
            let res: Result<(), ()> = visit_deduped_entries(entries, |_, v| {
                has_serde |= precheck_borrowed_tree(v, depth + 1, remaining)?;
                Ok(())
            });
            res?;
            Ok(has_serde)
        }
        Value::Serde(_) => Ok(true),
    }
}

fn visit_value_root<V: ValueVisitor>(
    val: Value<'_>,
    remaining: &mut usize,
    visitor: &mut V,
) -> Result<(), V::Error> {
    DIRECT_BOUNDED_SER.with(|flag| {
        let prev = flag.replace(false);
        let _guard = CellResetGuard { cell: flag, prev };
        if matches!(val, Value::Array(_) | Value::Object(_)) {
            let mut check_rem = *remaining;
            match precheck_borrowed_tree(val, 0, &mut check_rem) {
                Ok(false) => {
                    *remaining = check_rem;
                    return visit_borrowed_checked(val, 0, visitor);
                }
                Ok(true) => {
                    // Contains a nested `Value::Serde`; capture via unified node and byte budgets
                    // so serialization overflow degrades fail-open (or aborts immediately on
                    // byte-limit) without emitting partial frames.
                    let mut builder = JsonValueBuilder::new();
                    let nodes_cell = Cell::new(*remaining);
                    let bytes_cell = visitor.remaining_bytes().map(Cell::new);
                    let captured = match try_visit_with_budget(
                        val,
                        0,
                        &nodes_cell,
                        bytes_cell.as_ref(),
                        &mut builder,
                    ) {
                        Ok(()) => {
                            *remaining = nodes_cell.get();
                            builder.finish()
                        }
                        Err(TryVisitErr::ByteLimit) => {
                            return visitor.visit_byte_limit_exceeded();
                        }
                        Err(TryVisitErr::NodeLimit) => serde_json::Value::String(format!(
                            "<serialize error: structured value exceeded maximum node count of {MAX_CAPTURE_NODES}>"
                        )),
                    };
                    return visit_json_value(&captured, 0, visitor);
                }
                Err(()) => {
                    return visitor.visit_str(&format!(
                        "<serialize error: structured value exceeded maximum node count of {MAX_CAPTURE_NODES}>"
                    ));
                }
            }
        }
        visit_leaf_or_serde(val, 0, remaining, visitor)
    })
}

fn visit_borrowed_checked<V: ValueVisitor>(
    val: Value<'_>,
    depth: u8,
    visitor: &mut V,
) -> Result<(), V::Error> {
    match val {
        Value::Null => visitor.visit_null(),
        Value::Bool(b) => visitor.visit_bool(b),
        Value::Int(i) => visitor.visit_i64(i),
        Value::Uint(u) => visitor.visit_u64(u),
        Value::Float(f) if f.is_finite() => visitor.visit_f64(f),
        Value::Float(_) => visitor.visit_null(),
        Value::Str(s) => visitor.visit_str(s),
        Value::Fmt(args) => visit_fmt_bounded(args, visitor),
        Value::Array(_) | Value::Object(_) if depth >= MAX_CAPTURE_DEPTH => visitor.visit_null(),
        Value::Array(items) => {
            visitor.visit_seq_start(Some(items.len()))?;
            for &item in items {
                visit_borrowed_checked(item, depth + 1, visitor)?;
            }
            visitor.visit_seq_end()
        }
        Value::Object(entries) => {
            let len = count_deduped_entries_capped(entries, MAX_CAPTURE_NODES);
            visitor.visit_map_start(len)?;
            visit_deduped_entries(entries, |k, v| {
                visitor.visit_map_key(k)?;
                visit_borrowed_checked(v, depth + 1, visitor)
            })?;
            visitor.visit_map_end()
        }
        Value::Serde(_) => unreachable!("checked tree has no Serde leaves"),
    }
}

fn visit_leaf_or_serde<V: ValueVisitor>(
    val: Value<'_>,
    depth: u8,
    remaining: &mut usize,
    visitor: &mut V,
) -> Result<(), V::Error> {
    match val {
        Value::Null => visitor.visit_null(),
        Value::Bool(b) => visitor.visit_bool(b),
        Value::Int(i) => visitor.visit_i64(i),
        Value::Uint(u) => visitor.visit_u64(u),
        Value::Float(f) if f.is_finite() => visitor.visit_f64(f),
        Value::Float(_) => visitor.visit_null(),
        Value::Str(s) => visitor.visit_str(s),
        Value::Fmt(args) => visit_fmt_bounded(args, visitor),
        Value::Serde(erased) => {
            let nodes_cell = Cell::new(*remaining);
            let bytes_cell = visitor.remaining_bytes().map(Cell::new);
            let captured = match run_bounded_erased(
                erased,
                depth,
                &nodes_cell,
                bytes_cell.as_ref(),
                JsonSerializer,
            ) {
                Ok(v) => v,
                Err(BoundedErr::ByteLimit) => return visitor.visit_byte_limit_exceeded(),
                Err(BoundedErr::NodeLimit) => serde_json::Value::String(format!(
                    "<serialize error: structured value exceeded maximum node count of {MAX_CAPTURE_NODES}>"
                )),
                Err(BoundedErr::Serialize(err)) => {
                    serde_json::Value::String(format!("<serialize error: {err}>"))
                }
            };
            *remaining = nodes_cell.get();
            visit_json_value(&captured, depth, visitor)
        }
        Value::Array(_) | Value::Object(_) => unreachable!("handled by visit_value_root"),
    }
}

enum TryVisitErr {
    NodeLimit,
    ByteLimit,
}

fn charge_budget_cell(remaining: &Cell<usize>) -> Result<(), TryVisitErr> {
    let cur = remaining.get();
    if cur == 0 {
        return Err(TryVisitErr::NodeLimit);
    }
    remaining.set(cur - 1);
    Ok(())
}

fn charge_bytes_budget_cell(
    remaining_bytes: Option<&Cell<usize>>,
    bytes: usize,
) -> Result<(), TryVisitErr> {
    if let Some(rem) = remaining_bytes {
        let cur = rem.get();
        if bytes > cur {
            return Err(TryVisitErr::ByteLimit);
        }
        rem.set(cur - bytes);
    }
    Ok(())
}

fn try_visit_with_budget(
    val: Value<'_>,
    depth: u8,
    remaining_nodes: &Cell<usize>,
    remaining_bytes: Option<&Cell<usize>>,
    builder: &mut JsonValueBuilder,
) -> Result<(), TryVisitErr> {
    match val {
        Value::Null => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            let Ok(()) = builder.visit_null();
            Ok(())
        }
        Value::Bool(b) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            let Ok(()) = builder.visit_bool(b);
            Ok(())
        }
        Value::Int(i) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            let Ok(()) = builder.visit_i64(i);
            Ok(())
        }
        Value::Uint(u) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            let Ok(()) = builder.visit_u64(u);
            Ok(())
        }
        Value::Float(f) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            if f.is_finite() {
                let Ok(()) = builder.visit_f64(f);
            } else {
                let Ok(()) = builder.visit_null();
            }
            Ok(())
        }
        Value::Str(s) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, s.len().saturating_add(1))?;
            let Ok(()) = builder.visit_str(s);
            Ok(())
        }
        Value::Fmt(args) => {
            charge_budget_cell(remaining_nodes)?;
            let limit = remaining_bytes.map(Cell::get);
            if let Some(s) = args.as_str() {
                charge_bytes_budget_cell(remaining_bytes, s.len().saturating_add(1))?;
                let Ok(()) = builder.visit_str(s);
                return Ok(());
            }
            let mut buf = BoundedStackBuf::new(limit);
            match fmt::write(&mut buf, args) {
                Ok(()) => {
                    charge_bytes_budget_cell(
                        remaining_bytes,
                        buf.buf.as_str().len().saturating_add(1),
                    )?;
                    let Ok(()) = builder.visit_str(buf.buf.as_str());
                    Ok(())
                }
                Err(_) if buf.exceeded => Err(TryVisitErr::ByteLimit),
                Err(err) => {
                    let msg = format!("<serialize error: {err}>");
                    charge_bytes_budget_cell(remaining_bytes, msg.len().saturating_add(1))?;
                    let Ok(()) = builder.visit_str(&msg);
                    Ok(())
                }
            }
        }
        Value::Array(_) | Value::Object(_) if depth >= MAX_CAPTURE_DEPTH => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            let Ok(()) = builder.visit_null();
            Ok(())
        }
        Value::Array(items) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            if items.len() > remaining_nodes.get() {
                return Err(TryVisitErr::NodeLimit);
            }
            let Ok(()) = builder.visit_seq_start(Some(items.len()));
            for &item in items {
                try_visit_with_budget(item, depth + 1, remaining_nodes, remaining_bytes, builder)?;
            }
            let Ok(()) = builder.visit_seq_end();
            Ok(())
        }
        Value::Object(entries) => {
            charge_budget_cell(remaining_nodes)?;
            charge_bytes_budget_cell(remaining_bytes, 1)?;
            let Some(unique_len) = count_deduped_entries_capped(entries, remaining_nodes.get())
            else {
                return Err(TryVisitErr::NodeLimit);
            };
            let Ok(()) = builder.visit_map_start(Some(unique_len));
            visit_deduped_entries(entries, |k, v| {
                charge_bytes_budget_cell(remaining_bytes, k.len().saturating_add(1))?;
                let Ok(()) = builder.visit_map_key(k);
                try_visit_with_budget(v, depth + 1, remaining_nodes, remaining_bytes, builder)
            })?;
            let Ok(()) = builder.visit_map_end();
            Ok(())
        }
        Value::Serde(erased) => match run_bounded_erased(
            erased,
            depth,
            remaining_nodes,
            remaining_bytes,
            JsonSerializer,
        ) {
            Ok(captured) => {
                builder.push_ready(captured);
                Ok(())
            }
            Err(BoundedErr::ByteLimit) => Err(TryVisitErr::ByteLimit),
            Err(BoundedErr::NodeLimit) => {
                if remaining_nodes.get() == 0 {
                    return Err(TryVisitErr::NodeLimit);
                }
                charge_budget_cell(remaining_nodes)?;
                let msg = format!(
                    "<serialize error: structured value exceeded maximum node count of {MAX_CAPTURE_NODES}>"
                );
                charge_bytes_budget_cell(remaining_bytes, msg.len().saturating_add(1))?;
                builder.push_ready(serde_json::Value::String(msg));
                Ok(())
            }
            Err(BoundedErr::Serialize(err)) => {
                charge_budget_cell(remaining_nodes)?;
                let msg = format!("<serialize error: {err}>");
                charge_bytes_budget_cell(remaining_bytes, msg.len().saturating_add(1))?;
                builder.push_ready(serde_json::Value::String(msg));
                Ok(())
            }
        },
    }
}

pub(crate) fn visit_json_value<V: ValueVisitor>(
    val: &serde_json::Value,
    depth: u8,
    visitor: &mut V,
) -> Result<(), V::Error> {
    match val {
        serde_json::Value::Null => visitor.visit_null(),
        serde_json::Value::Bool(b) => visitor.visit_bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                visitor.visit_u64(u)
            } else if let Some(i) = n.as_i64() {
                visitor.visit_i64(i)
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    visitor.visit_f64(f)
                } else {
                    visitor.visit_null()
                }
            } else {
                visitor.visit_null()
            }
        }
        serde_json::Value::String(s) => visitor.visit_str(s.as_str()),
        serde_json::Value::Array(_) | serde_json::Value::Object(_)
            if depth >= MAX_CAPTURE_DEPTH =>
        {
            visitor.visit_null()
        }
        serde_json::Value::Array(items) => {
            visitor.visit_seq_start(Some(items.len()))?;
            for item in items {
                visit_json_value(item, depth + 1, visitor)?;
            }
            visitor.visit_seq_end()
        }
        serde_json::Value::Object(entries) => {
            visitor.visit_map_start(Some(entries.len()))?;
            for (k, v) in entries {
                visitor.visit_map_key(k.as_str())?;
                visit_json_value(v, depth + 1, visitor)?;
            }
            visitor.visit_map_end()
        }
    }
}

// ============================================================================
// Formatting & Debug for `Value<'_>` (Powered by `ValueVisitor`)
// ============================================================================

struct FmtJsonVisitor<'a, 'b> {
    f: &'a mut fmt::Formatter<'b>,
    /// Stack of `(is_map, needs_comma, awaiting_map_val)` flags per open container.
    stack: Vec<(bool, bool, bool)>,
}

impl<'a, 'b> FmtJsonVisitor<'a, 'b> {
    fn new(f: &'a mut fmt::Formatter<'b>) -> Self {
        Self {
            f,
            stack: Vec::new(),
        }
    }

    fn before_value(&mut self) -> fmt::Result {
        if let Some((is_map, needs_comma, awaiting_val)) = self.stack.last_mut() {
            if *is_map {
                if *awaiting_val {
                    *awaiting_val = false;
                }
            } else {
                if *needs_comma {
                    self.f.write_char(',')?;
                }
                *needs_comma = true;
            }
        }
        Ok(())
    }
}

impl ValueVisitor for FmtJsonVisitor<'_, '_> {
    type Error = fmt::Error;

    fn visit_null(&mut self) -> fmt::Result {
        self.before_value()?;
        self.f.write_str("null")
    }

    fn visit_bool(&mut self, value: bool) -> fmt::Result {
        self.before_value()?;
        write!(self.f, "{value}")
    }

    fn visit_i64(&mut self, value: i64) -> fmt::Result {
        self.before_value()?;
        write!(self.f, "{value}")
    }

    fn visit_u64(&mut self, value: u64) -> fmt::Result {
        self.before_value()?;
        write!(self.f, "{value}")
    }

    fn visit_f64(&mut self, value: f64) -> fmt::Result {
        self.before_value()?;
        if value.is_finite() {
            write!(self.f, "{value:?}")
        } else {
            self.f.write_str("null")
        }
    }

    fn visit_str(&mut self, value: &str) -> fmt::Result {
        self.before_value()?;
        write_json_escaped_str(self.f, value)
    }

    fn visit_seq_start(&mut self, _len: Option<usize>) -> fmt::Result {
        self.before_value()?;
        self.f.write_char('[')?;
        self.stack.push((false, false, false));
        Ok(())
    }

    fn visit_seq_end(&mut self) -> fmt::Result {
        self.stack.pop();
        self.f.write_char(']')
    }

    fn visit_map_start(&mut self, _len: Option<usize>) -> fmt::Result {
        self.before_value()?;
        self.f.write_char('{')?;
        self.stack.push((true, false, false));
        Ok(())
    }

    fn visit_map_key(&mut self, key: &str) -> fmt::Result {
        if let Some((_, needs_comma, awaiting_val)) = self.stack.last_mut() {
            if *needs_comma {
                self.f.write_char(',')?;
            }
            *needs_comma = true;
            *awaiting_val = true;
        }
        write_json_escaped_str(self.f, key)?;
        self.f.write_char(':')
    }

    fn visit_map_end(&mut self) -> fmt::Result {
        self.stack.pop();
        self.f.write_char('}')
    }
}

impl fmt::Display for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.visit(&mut FmtJsonVisitor::new(f))
    }
}

impl fmt::Debug for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Null => f.write_str("Null"),
            Self::Bool(b) => f.debug_tuple("Bool").field(&b).finish(),
            Self::Int(i) => f.debug_tuple("Int").field(&i).finish(),
            Self::Uint(u) => f.debug_tuple("Uint").field(&u).finish(),
            Self::Float(v) => f.debug_tuple("Float").field(&v).finish(),
            Self::Str(s) => f.debug_tuple("Str").field(&s).finish(),
            Self::Fmt(args) => f.debug_tuple("Fmt").field(&args).finish(),
            Self::Array(items) => f.debug_tuple("Array").field(&items).finish(),
            Self::Object(entries) => f.debug_tuple("Object").field(&entries).finish(),
            Self::Serde(_) => f
                .debug_tuple("Serde")
                .field(&format_args!("{self}"))
                .finish(),
        }
    }
}

// ============================================================================
// `JsonValueBuilder` (`ValueVisitor` -> `serde_json::Value`)
// ============================================================================

enum BuilderFrame {
    Seq(Vec<serde_json::Value>),
    Map {
        entries: serde_json::Map<String, serde_json::Value>,
        pending_key: Option<String>,
    },
}

struct JsonValueBuilder {
    stack: Vec<BuilderFrame>,
    root: Option<serde_json::Value>,
}

impl JsonValueBuilder {
    const fn new() -> Self {
        Self {
            stack: Vec::new(),
            root: None,
        }
    }

    fn push_ready(&mut self, value: serde_json::Value) {
        match self.stack.last_mut() {
            Some(BuilderFrame::Seq(items)) => items.push(value),
            Some(BuilderFrame::Map {
                entries,
                pending_key,
            }) => {
                if let Some(key) = pending_key.take() {
                    entries.insert(key, value);
                }
            }
            None => self.root = Some(value),
        }
    }

    fn finish(self) -> serde_json::Value {
        self.root.unwrap_or(serde_json::Value::Null)
    }
}

impl ValueVisitor for JsonValueBuilder {
    type Error = std::convert::Infallible;

    fn visit_null(&mut self) -> Result<(), Self::Error> {
        self.push_ready(serde_json::Value::Null);
        Ok(())
    }

    fn visit_bool(&mut self, value: bool) -> Result<(), Self::Error> {
        self.push_ready(serde_json::Value::Bool(value));
        Ok(())
    }

    fn visit_i64(&mut self, value: i64) -> Result<(), Self::Error> {
        self.push_ready(serde_json::Value::from(value));
        Ok(())
    }

    fn visit_u64(&mut self, value: u64) -> Result<(), Self::Error> {
        self.push_ready(serde_json::Value::from(value));
        Ok(())
    }

    fn visit_f64(&mut self, value: f64) -> Result<(), Self::Error> {
        let json = serde_json::Number::from_f64(value)
            .map_or(serde_json::Value::Null, serde_json::Value::Number);
        self.push_ready(json);
        Ok(())
    }

    fn visit_str(&mut self, value: &str) -> Result<(), Self::Error> {
        self.push_ready(serde_json::Value::String(value.to_owned()));
        Ok(())
    }

    fn visit_seq_start(&mut self, len: Option<usize>) -> Result<(), Self::Error> {
        self.stack.push(BuilderFrame::Seq(Vec::with_capacity(
            len.unwrap_or(0).min(MAX_CAPTURE_NODES),
        )));
        Ok(())
    }

    fn visit_seq_end(&mut self) -> Result<(), Self::Error> {
        if let Some(BuilderFrame::Seq(items)) = self.stack.pop() {
            self.push_ready(serde_json::Value::Array(items));
        }
        Ok(())
    }

    fn visit_map_start(&mut self, _len: Option<usize>) -> Result<(), Self::Error> {
        self.stack.push(BuilderFrame::Map {
            entries: serde_json::Map::new(),
            pending_key: None,
        });
        Ok(())
    }

    fn visit_map_key(&mut self, key: &str) -> Result<(), Self::Error> {
        if let Some(BuilderFrame::Map { pending_key, .. }) = self.stack.last_mut() {
            *pending_key = Some(key.to_owned());
        }
        Ok(())
    }

    fn visit_map_end(&mut self) -> Result<(), Self::Error> {
        if let Some(BuilderFrame::Map { entries, .. }) = self.stack.pop() {
            self.push_ready(serde_json::Value::Object(entries));
        }
        Ok(())
    }
}

// ============================================================================
// Conversions & Autoref Specialization Helpers (Zero-Alloc Macro Dispatch)
// ============================================================================

macro_rules! impl_value_from {
    (signed: $($t:ty),+) => {$(
        impl From<$t> for Value<'_> {
            #[inline] fn from(v: $t) -> Self { Self::Int(v as i64) }
        }
    )+};
    (unsigned: $($t:ty),+) => {$(
        impl From<$t> for Value<'_> {
            #[inline] fn from(v: $t) -> Self { Self::Uint(v as u64) }
        }
    )+};
}

impl_value_from!(signed: i8, i16, i32, i64, isize);
impl_value_from!(unsigned: u8, u16, u32, u64, usize);

impl From<bool> for Value<'_> {
    #[inline]
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<f32> for Value<'_> {
    #[inline]
    fn from(v: f32) -> Self {
        Self::from(f64::from(v))
    }
}

impl From<f64> for Value<'_> {
    #[inline]
    fn from(v: f64) -> Self {
        if v.is_finite() {
            Self::Float(v)
        } else {
            Self::Null
        }
    }
}

impl<'a> From<&'a str> for Value<'a> {
    #[inline]
    fn from(v: &'a str) -> Self {
        Self::Str(v)
    }
}

impl<'a> From<&'a String> for Value<'a> {
    #[inline]
    fn from(v: &'a String) -> Self {
        Self::Str(v.as_str())
    }
}

impl<'a> From<fmt::Arguments<'a>> for Value<'a> {
    #[inline]
    fn from(v: fmt::Arguments<'a>) -> Self {
        Self::Fmt(v)
    }
}

impl<'a> From<&'a [Value<'a>]> for Value<'a> {
    #[inline]
    fn from(v: &'a [Value<'a>]) -> Self {
        Self::Array(v)
    }
}

impl<'a> From<&'a [(&'a str, Value<'a>)]> for Value<'a> {
    #[inline]
    fn from(v: &'a [(&'a str, Value<'a>)]) -> Self {
        Self::Object(v)
    }
}

impl<'a, T: Into<Value<'a>>> From<Option<T>> for Value<'a> {
    #[inline]
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Null, Into::into)
    }
}

/// Internal wrapper used by event macros for autoref specialization.
#[doc(hidden)]
pub struct __Wrap<'a, T: ?Sized>(pub &'a T);

/// Types that convert directly to stack-borrowed [`Value`] without going through `serde`.
#[doc(hidden)]
pub trait __DirectValue {
    fn __to_value(&self) -> Value<'_>;
}

macro_rules! impl_direct_copy {
    ($($t:ty => $ctor:expr),+ $(,)?) => {$(
        impl __DirectValue for $t {
            #[inline] fn __to_value(&self) -> Value<'_> { ($ctor)(*self) }
        }
    )+};
}

macro_rules! impl_direct_as_str {
    ($($t:ty),+ $(,)?) => {$(
        impl __DirectValue for $t {
            #[inline] fn __to_value(&self) -> Value<'_> { Value::Str(self.as_ref()) }
        }
    )+};
}

impl_direct_copy!(
    () => |()| Value::Null,
    bool => Value::Bool,
    i8 => |v: i8| Value::Int(i64::from(v)),
    i16 => |v: i16| Value::Int(i64::from(v)),
    i32 => |v: i32| Value::Int(i64::from(v)),
    i64 => Value::Int,
    isize => |v: isize| Value::Int(v as i64),
    u8 => |v: u8| Value::Uint(u64::from(v)),
    u16 => |v: u16| Value::Uint(u64::from(v)),
    u32 => |v: u32| Value::Uint(u64::from(v)),
    u64 => Value::Uint,
    usize => |v: usize| Value::Uint(v as u64),
    f32 => Value::from,
    f64 => Value::from,
);
impl_direct_as_str!(str, String, Cow<'_, str>, Box<str>, Arc<str>);

impl __DirectValue for fmt::Arguments<'_> {
    #[inline]
    fn __to_value(&self) -> Value<'_> {
        Value::Fmt(*self)
    }
}

impl __DirectValue for Value<'_> {
    #[inline]
    fn __to_value(&self) -> Value<'_> {
        *self
    }
}

impl<T: __DirectValue + ?Sized> __DirectValue for &T {
    #[inline]
    fn __to_value(&self) -> Value<'_> {
        (**self).__to_value()
    }
}

impl<T: __DirectValue + ?Sized> __DirectValue for &mut T {
    #[inline]
    fn __to_value(&self) -> Value<'_> {
        (**self).__to_value()
    }
}

impl<T: __DirectValue> __DirectValue for Option<T> {
    #[inline]
    fn __to_value(&self) -> Value<'_> {
        self.as_ref().map_or(Value::Null, __DirectValue::__to_value)
    }
}

/// Single-trait autoref specialization: `&&__Wrap<'a, T>` dispatches directly to [`__DirectValue`]
/// (zero-alloc, no `serde`), while `&__Wrap<'a, T>` falls back to [`Value::Serde`] for arbitrary
/// [`Serialize`] types.
#[doc(hidden)]
pub trait __ToObserveValue<'a> {
    fn __observe_value(self) -> Value<'a>;
}

impl<'a, T: __DirectValue + ?Sized> __ToObserveValue<'a> for &&__Wrap<'a, T> {
    #[inline]
    fn __observe_value(self) -> Value<'a> {
        self.0.__to_value()
    }
}

impl<'a, T: Serialize> __ToObserveValue<'a> for &__Wrap<'a, T> {
    #[inline]
    fn __observe_value(self) -> Value<'a> {
        Value::Serde(self.0)
    }
}

// ============================================================================
// Streaming `Serialize` for `Value<'_>` & Bounded `erased_serde` Capture
// ============================================================================

pub(crate) struct BodySlice<'a>(pub(crate) &'a [(&'a str, Value<'a>)]);

impl Serialize for BodySlice<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Isolate top-level event serialization from any enclosing `BoundedSerializer` capture
        // so reentrant events emitted inside custom `Serialize` impls run their own fail-open pass.
        DIRECT_BOUNDED_SER.with(|flag| {
            let prev = flag.replace(false);
            let _guard = CellResetGuard { cell: flag, prev };
            BodySliceDepth(self.0, 0, false).serialize(serializer)
        })
    }
}

struct BodySliceDepth<'a>(&'a [(&'a str, Value<'a>)], u8, bool);

impl Serialize for BodySliceDepth<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use ser::SerializeMap as _;

        if self.1 > MAX_CAPTURE_DEPTH {
            return serializer.serialize_unit();
        }
        let mut map = serializer.serialize_map(None)?;
        visit_deduped_entries(self.0, |k, v| {
            map.serialize_entry(k, &ValueSerializeDepth(v, self.1, self.2))
        })?;
        map.end()
    }
}

struct ValueSerializeDepth<'a>(Value<'a>, u8, bool);

impl Serialize for ValueSerializeDepth<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use ser::SerializeSeq as _;

        match self.0 {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(b) => serializer.serialize_bool(b),
            Value::Int(i) => serializer.serialize_i64(i),
            Value::Uint(u) => serializer.serialize_u64(u),
            Value::Float(f) if f.is_finite() => serializer.serialize_f64(f),
            Value::Float(_) => serializer.serialize_unit(),
            Value::Str(s) => serializer.serialize_str(s),
            Value::Fmt(args) if self.2 => serializer.collect_str(&args),
            Value::Fmt(args) => format_args_with(args, |s| serializer.serialize_str(s)),
            Value::Array(_) | Value::Object(_) if self.1 >= MAX_CAPTURE_DEPTH => {
                serializer.serialize_unit()
            }
            Value::Array(items) if self.2 => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for &item in items {
                    seq.serialize_element(&ValueSerializeDepth(
                        item,
                        self.1.saturating_add(1),
                        true,
                    ))?;
                }
                seq.end()
            }
            Value::Object(entries) if self.2 => {
                BodySliceDepth(entries, self.1.saturating_add(1), true).serialize(serializer)
            }
            Value::Array(_) | Value::Object(_) if self.1 == 0 => {
                let mut remaining = MAX_CAPTURE_NODES;
                match precheck_borrowed_tree(self.0, 0, &mut remaining) {
                    Ok(false) => match self.0 {
                        Value::Array(items) => {
                            let mut seq = serializer.serialize_seq(Some(items.len()))?;
                            for &item in items {
                                seq.serialize_element(&ValueSerializeDepth(item, 1, false))?;
                            }
                            seq.end()
                        }
                        Value::Object(entries) => {
                            BodySliceDepth(entries, 1, false).serialize(serializer)
                        }
                        _ => unreachable!(),
                    },
                    Ok(true) => self.0.to_json().serialize(serializer),
                    Err(()) => serializer.serialize_str(&format!(
                        "<serialize error: structured value exceeded maximum node count of {MAX_CAPTURE_NODES}>"
                    )),
                }
            }
            Value::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for &item in items {
                    seq.serialize_element(&ValueSerializeDepth(item, self.1 + 1, false))?;
                }
                seq.end()
            }
            Value::Object(entries) => {
                BodySliceDepth(entries, self.1 + 1, false).serialize(serializer)
            }
            Value::Serde(val) => {
                let direct = self.2 || DIRECT_BOUNDED_SER.with(|flag| flag.replace(false));
                if direct {
                    return SERDE_CALL_DEPTH.with(|cell| {
                        let cur = cell.get();
                        if cur >= MAX_CALL_DEPTH {
                            return Err(ser::Error::custom(format!(
                                "structured value exceeded maximum nesting depth of {MAX_CAPTURE_DEPTH}"
                            )));
                        }
                        cell.set(cur + 1);
                        let _guard = CellResetGuard { cell, prev: cur };
                        DIRECT_BOUNDED_SER.with(|flag| {
                            let prev = flag.replace(true);
                            let _dguard = CellResetGuard { cell: flag, prev };
                            erased_serde::serialize(val, serializer)
                        })
                    });
                }
                let nodes_cell = Cell::new(MAX_CAPTURE_NODES);
                let captured = match run_bounded_erased(
                    val,
                    self.1,
                    &nodes_cell,
                    None,
                    JsonSerializer,
                ) {
                    Ok(v) => v,
                    Err(BoundedErr::NodeLimit) => serde_json::Value::String(format!(
                        "<serialize error: structured value exceeded maximum node count of {MAX_CAPTURE_NODES}>"
                    )),
                    Err(BoundedErr::ByteLimit) => serde_json::Value::String(
                        "<serialize error: structured value exceeded byte limit>".to_owned(),
                    ),
                    Err(BoundedErr::Serialize(err)) => {
                        serde_json::Value::String(format!("<serialize error: {err}>"))
                    }
                };
                captured.serialize(serializer)
            }
        }
    }
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let direct = DIRECT_BOUNDED_SER.with(|flag| flag.replace(false));
        ValueSerializeDepth(*self, 0, direct).serialize(serializer)
    }
}

// ============================================================================
// Bounded `erased_serde::Serialize` -> `serde_json::Value` Capture
// ============================================================================

#[derive(Debug)]
struct CaptureError(String);

impl fmt::Display for CaptureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CaptureError {}

impl ser::Error for CaptureError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

enum BoundedErr {
    ByteLimit,
    NodeLimit,
    Serialize(String),
}

fn node_limit_err<E: ser::Error>() -> E {
    E::custom(format!(
        "structured value exceeded maximum node count of {MAX_CAPTURE_NODES}"
    ))
}

fn charge_nodes<E: ser::Error>(
    remaining: &Cell<usize>,
    node_limit_hit: &Cell<bool>,
    count: usize,
) -> Result<(), E> {
    let cur = remaining.get();
    if count > cur {
        node_limit_hit.set(true);
        return Err(node_limit_err());
    }
    remaining.set(cur - count);
    Ok(())
}

fn charge_bytes<E: ser::Error>(
    remaining_bytes: Option<&Cell<usize>>,
    byte_limit_hit: &Cell<bool>,
    bytes: usize,
) -> Result<(), E> {
    if let Some(rem) = remaining_bytes {
        let cur = rem.get();
        if bytes > cur {
            byte_limit_hit.set(true);
            return Err(E::custom("structured value exceeded byte limit"));
        }
        rem.set(cur - bytes);
    }
    Ok(())
}

fn precheck_container<E: ser::Error>(
    remaining: &Cell<usize>,
    node_limit_hit: &Cell<bool>,
    base_cost: usize,
    len: Option<usize>,
) -> Result<(), E> {
    let min_total = base_cost.checked_add(len.unwrap_or(0)).ok_or_else(|| {
        node_limit_hit.set(true);
        node_limit_err::<E>()
    })?;
    if min_total > remaining.get() {
        node_limit_hit.set(true);
        return Err(node_limit_err());
    }
    remaining.set(remaining.get() - base_cost);
    Ok(())
}

fn run_bounded_erased<S: Serializer>(
    val: &dyn erased_serde::Serialize,
    depth: u8,
    remaining_nodes: &Cell<usize>,
    remaining_bytes: Option<&Cell<usize>>,
    serializer: S,
) -> Result<S::Ok, BoundedErr> {
    let node_limit_hit = Cell::new(false);
    let byte_limit_hit = Cell::new(false);
    let mut slot = Some(serializer);
    let res = SERDE_CALL_DEPTH.with(|cell| {
        let prev_depth = cell.get();
        let next_depth = prev_depth.saturating_add(1).max(depth);
        if prev_depth >= MAX_CALL_DEPTH || next_depth > MAX_CALL_DEPTH {
            return Err(ser::Error::custom(format!(
                "structured value exceeded maximum nesting depth of {MAX_CAPTURE_DEPTH}"
            )));
        }
        cell.set(next_depth);
        let _depth_guard = CellResetGuard {
            cell,
            prev: prev_depth,
        };
        DIRECT_BOUNDED_SER.with(|flag| {
            let prev_direct = flag.replace(true);
            let _direct_guard = CellResetGuard {
                cell: flag,
                prev: prev_direct,
            };
            erased_serde::serialize(
                val,
                BoundedSerializer {
                    inner: &mut slot,
                    depth,
                    call_depth: next_depth,
                    remaining_nodes,
                    remaining_bytes,
                    node_limit_hit: &node_limit_hit,
                    byte_limit_hit: &byte_limit_hit,
                },
            )
        })
    });
    match res {
        Ok(ok) => Ok(ok),
        Err(err) => {
            if byte_limit_hit.get() {
                Err(BoundedErr::ByteLimit)
            } else if node_limit_hit.get() {
                Err(BoundedErr::NodeLimit)
            } else {
                Err(BoundedErr::Serialize(err.to_string()))
            }
        }
    }
}

struct BoundedValue<'a, 'b, T: ?Sized> {
    value: &'a T,
    depth: u8,
    call_depth: u8,
    remaining_nodes: &'b Cell<usize>,
    remaining_bytes: Option<&'b Cell<usize>>,
    node_limit_hit: &'b Cell<bool>,
    byte_limit_hit: &'b Cell<bool>,
}

impl<T: Serialize + ?Sized> Serialize for BoundedValue<'_, '_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut slot = Some(serializer);
        DIRECT_BOUNDED_SER.with(|flag| {
            let prev = flag.replace(true);
            let _guard = CellResetGuard { cell: flag, prev };
            self.value.serialize(BoundedSerializer {
                inner: &mut slot,
                depth: self.depth,
                call_depth: self.call_depth,
                remaining_nodes: self.remaining_nodes,
                remaining_bytes: self.remaining_bytes,
                node_limit_hit: self.node_limit_hit,
                byte_limit_hit: self.byte_limit_hit,
            })
        })
    }
}

struct BoundedSerializer<'b, S> {
    inner: &'b mut Option<S>,
    depth: u8,
    call_depth: u8,
    remaining_nodes: &'b Cell<usize>,
    remaining_bytes: Option<&'b Cell<usize>>,
    node_limit_hit: &'b Cell<bool>,
    byte_limit_hit: &'b Cell<bool>,
}

impl<'b, S: Serializer> BoundedSerializer<'b, S> {
    fn take_inner(&mut self) -> Result<S, S::Error> {
        self.inner
            .take()
            .ok_or_else(|| ser::Error::custom("serializer already consumed"))
    }

    fn enter_compound<C>(
        &mut self,
        base_cost: usize,
        depth_delta: u8,
        len: Option<usize>,
        start: impl FnOnce(S) -> Result<C, S::Error>,
    ) -> Result<BoundedCompound<'b, C, S::Ok>, S::Error> {
        precheck_container(self.remaining_nodes, self.node_limit_hit, base_cost, len)?;
        charge_bytes(self.remaining_bytes, self.byte_limit_hit, 1)?;
        let next_depth = self.depth.saturating_add(depth_delta);
        let next_call = self.call_depth.saturating_add(depth_delta);
        if next_depth > MAX_CAPTURE_DEPTH || next_call > MAX_CALL_DEPTH {
            return Ok(BoundedCompound::Truncated {
                ok: self.take_inner()?.serialize_unit()?,
                remaining_nodes: self.remaining_nodes,
                node_limit_hit: self.node_limit_hit,
            });
        }
        Ok(BoundedCompound::Active {
            inner: start(self.take_inner()?)?,
            depth: next_depth,
            call_depth: next_call,
            remaining_nodes: self.remaining_nodes,
            remaining_bytes: self.remaining_bytes,
            node_limit_hit: self.node_limit_hit,
            byte_limit_hit: self.byte_limit_hit,
        })
    }
}

enum BoundedCompound<'b, C, Ok> {
    Active {
        inner: C,
        depth: u8,
        call_depth: u8,
        remaining_nodes: &'b Cell<usize>,
        remaining_bytes: Option<&'b Cell<usize>>,
        node_limit_hit: &'b Cell<bool>,
        byte_limit_hit: &'b Cell<bool>,
    },
    Truncated {
        ok: Ok,
        remaining_nodes: &'b Cell<usize>,
        node_limit_hit: &'b Cell<bool>,
    },
}

macro_rules! forward_bounded_leaf {
    ($($method:ident($($arg:ident : $ty:ty),*)),+ $(,)?) => {$(
        fn $method(mut self, $($arg: $ty),*) -> Result<Self::Ok, Self::Error> {
            charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
            charge_bytes(self.remaining_bytes, self.byte_limit_hit, 1)?;
            self.take_inner()?.$method($($arg),*)
        }
    )+};
}

impl<'b, S: Serializer> Serializer for BoundedSerializer<'b, S> {
    type Ok = S::Ok;
    type Error = S::Error;

    type SerializeSeq = BoundedCompound<'b, S::SerializeSeq, S::Ok>;
    type SerializeTuple = BoundedCompound<'b, S::SerializeTuple, S::Ok>;
    type SerializeTupleStruct = BoundedCompound<'b, S::SerializeTupleStruct, S::Ok>;
    type SerializeTupleVariant = BoundedCompound<'b, S::SerializeTupleVariant, S::Ok>;
    type SerializeMap = BoundedCompound<'b, S::SerializeMap, S::Ok>;
    type SerializeStruct = BoundedCompound<'b, S::SerializeStruct, S::Ok>;
    type SerializeStructVariant = BoundedCompound<'b, S::SerializeStructVariant, S::Ok>;

    forward_bounded_leaf!(
        serialize_bool(v: bool),
        serialize_i8(v: i8),
        serialize_i16(v: i16),
        serialize_i32(v: i32),
        serialize_i64(v: i64),
        serialize_u8(v: u8),
        serialize_u16(v: u16),
        serialize_u32(v: u32),
        serialize_u64(v: u64),
        serialize_none(),
        serialize_unit(),
        serialize_unit_struct(name: &'static str),
        serialize_unit_variant(name: &'static str, idx: u32, variant: &'static str),
    );

    fn serialize_char(mut self, v: char) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(
            self.remaining_bytes,
            self.byte_limit_hit,
            v.len_utf8().saturating_add(1),
        )?;
        self.take_inner()?.serialize_char(v)
    }

    fn serialize_str(mut self, v: &str) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(
            self.remaining_bytes,
            self.byte_limit_hit,
            v.len().saturating_add(1),
        )?;
        self.take_inner()?.serialize_str(v)
    }

    fn collect_str<T: ?Sized + fmt::Display>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        let limit = self.remaining_bytes.map(Cell::get);
        let mut buf = BoundedStackBuf::new(limit);
        match fmt::write(&mut buf, format_args!("{value}")) {
            Ok(()) => self.serialize_str(buf.buf.as_str()),
            Err(_) if buf.exceeded => {
                self.byte_limit_hit.set(true);
                Err(ser::Error::custom("structured value exceeded byte limit"))
            }
            Err(err) => Err(ser::Error::custom(err)),
        }
    }

    fn serialize_i128(mut self, v: i128) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(self.remaining_bytes, self.byte_limit_hit, 1)?;
        let s = self.take_inner()?;
        if let Ok(i) = i64::try_from(v) {
            s.serialize_i64(i)
        } else if let Ok(u) = u64::try_from(v) {
            s.serialize_u64(u)
        } else {
            s.serialize_str(&v.to_string())
        }
    }

    fn serialize_u128(mut self, v: u128) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(self.remaining_bytes, self.byte_limit_hit, 1)?;
        let s = self.take_inner()?;
        if let Ok(u) = u64::try_from(v) {
            s.serialize_u64(u)
        } else {
            s.serialize_str(&v.to_string())
        }
    }

    fn serialize_f32(mut self, v: f32) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(self.remaining_bytes, self.byte_limit_hit, 1)?;
        let s = self.take_inner()?;
        if v.is_finite() {
            s.serialize_f32(v)
        } else {
            s.serialize_unit()
        }
    }

    fn serialize_f64(mut self, v: f64) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(self.remaining_bytes, self.byte_limit_hit, 1)?;
        let s = self.take_inner()?;
        if v.is_finite() {
            s.serialize_f64(v)
        } else {
            s.serialize_unit()
        }
    }

    fn serialize_bytes(mut self, v: &[u8]) -> Result<Self::Ok, Self::Error> {
        let cost = 1usize.checked_add(v.len()).ok_or_else(|| {
            self.node_limit_hit.set(true);
            node_limit_err::<Self::Error>()
        })?;
        charge_nodes(self.remaining_nodes, self.node_limit_hit, cost)?;
        charge_bytes(self.remaining_bytes, self.byte_limit_hit, cost)?;
        self.take_inner()?.serialize_bytes(v)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        if self.call_depth >= MAX_CALL_DEPTH {
            return Err(ser::Error::custom(format!(
                "structured value exceeded maximum nesting depth of {MAX_CAPTURE_DEPTH}"
            )));
        }
        DIRECT_BOUNDED_SER.with(|flag| {
            let prev = flag.replace(true);
            let _guard = CellResetGuard { cell: flag, prev };
            value.serialize(BoundedSerializer {
                inner: self.inner,
                depth: self.depth,
                call_depth: self.call_depth + 1,
                remaining_nodes: self.remaining_nodes,
                remaining_bytes: self.remaining_bytes,
                node_limit_hit: self.node_limit_hit,
                byte_limit_hit: self.byte_limit_hit,
            })
        })
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.serialize_some(value)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        mut self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        charge_nodes(self.remaining_nodes, self.node_limit_hit, 1)?;
        charge_bytes(
            self.remaining_bytes,
            self.byte_limit_hit,
            variant.len().saturating_add(1),
        )?;
        if self.depth >= MAX_CAPTURE_DEPTH || self.call_depth >= MAX_CALL_DEPTH {
            return self.take_inner()?.serialize_unit();
        }
        self.take_inner()?.serialize_newtype_variant(
            name,
            variant_index,
            variant,
            &BoundedValue {
                value,
                depth: self.depth + 1,
                call_depth: self.call_depth + 1,
                remaining_nodes: self.remaining_nodes,
                remaining_bytes: self.remaining_bytes,
                node_limit_hit: self.node_limit_hit,
                byte_limit_hit: self.byte_limit_hit,
            },
        )
    }

    fn serialize_seq(mut self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        self.enter_compound(1, 1, len, |s| s.serialize_seq(len))
    }

    fn serialize_tuple(mut self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        self.enter_compound(1, 1, Some(len), |s| s.serialize_tuple(len))
    }

    fn serialize_tuple_struct(
        mut self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        self.enter_compound(1, 1, Some(len), |s| s.serialize_tuple_struct(name, len))
    }

    fn serialize_tuple_variant(
        mut self,
        name: &'static str,
        idx: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        self.enter_compound(2, 2, Some(len), |s| {
            s.serialize_tuple_variant(name, idx, variant, len)
        })
    }

    fn serialize_map(mut self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        self.enter_compound(1, 1, len, |s| s.serialize_map(len))
    }

    fn serialize_struct(
        mut self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        self.enter_compound(1, 1, Some(len), |s| s.serialize_struct(name, len))
    }

    fn serialize_struct_variant(
        mut self,
        name: &'static str,
        idx: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        self.enter_compound(2, 2, Some(len), |s| {
            s.serialize_struct_variant(name, idx, variant, len)
        })
    }
}

macro_rules! impl_bounded_seq_like {
    ($($trait:ident :: $method:ident),+ $(,)?) => {$(
        impl<C: ser::$trait> ser::$trait for BoundedCompound<'_, C, C::Ok> {
            type Ok = C::Ok;
            type Error = C::Error;

            fn $method<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
                match self {
                    Self::Active {
                        inner,
                        depth,
                        call_depth,
                        remaining_nodes,
                        remaining_bytes,
                        node_limit_hit,
                        byte_limit_hit,
                    } => inner.$method(&BoundedValue {
                        value,
                        depth: *depth,
                        call_depth: *call_depth,
                        remaining_nodes,
                        remaining_bytes: *remaining_bytes,
                        node_limit_hit,
                        byte_limit_hit,
                    }),
                    Self::Truncated {
                        remaining_nodes,
                        node_limit_hit,
                        ..
                    } => charge_nodes(remaining_nodes, node_limit_hit, 1),
                }
            }

            fn end(self) -> Result<Self::Ok, Self::Error> {
                match self {
                    Self::Active { inner, .. } => inner.end(),
                    Self::Truncated { ok, .. } => Ok(ok),
                }
            }
        }
    )+};
}

macro_rules! impl_bounded_struct_like {
    ($($trait:ident),+ $(,)?) => {$(
        impl<C: ser::$trait> ser::$trait for BoundedCompound<'_, C, C::Ok> {
            type Ok = C::Ok;
            type Error = C::Error;

            fn serialize_field<T: ?Sized + Serialize>(
                &mut self,
                key: &'static str,
                value: &T,
            ) -> Result<(), Self::Error> {
                match self {
                    Self::Active {
                        inner,
                        depth,
                        call_depth,
                        remaining_nodes,
                        remaining_bytes,
                        node_limit_hit,
                        byte_limit_hit,
                    } => {
                        charge_bytes(
                            *remaining_bytes,
                            byte_limit_hit,
                            key.len().saturating_add(1),
                        )?;
                        inner.serialize_field(key, &BoundedValue {
                            value,
                            depth: *depth,
                            call_depth: *call_depth,
                            remaining_nodes,
                            remaining_bytes: *remaining_bytes,
                            node_limit_hit,
                            byte_limit_hit,
                        })
                    }
                    Self::Truncated {
                        remaining_nodes,
                        node_limit_hit,
                        ..
                    } => charge_nodes(remaining_nodes, node_limit_hit, 1),
                }
            }

            fn end(self) -> Result<Self::Ok, Self::Error> {
                match self {
                    Self::Active { inner, .. } => inner.end(),
                    Self::Truncated { ok, .. } => Ok(ok),
                }
            }
        }
    )+};
}

impl_bounded_seq_like!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field,
);
impl_bounded_struct_like!(SerializeStruct, SerializeStructVariant);

impl<C: ser::SerializeMap> ser::SerializeMap for BoundedCompound<'_, C, C::Ok> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        match self {
            Self::Active {
                inner,
                depth,
                call_depth,
                remaining_nodes,
                remaining_bytes,
                node_limit_hit,
                byte_limit_hit,
            } => {
                // Refund a single scalar key node so `SerializeMap` matches `SerializeStruct` node
                // accounting while still bounding composite map keys and capping key byte length
                // before allocation.
                let before_nodes = remaining_nodes.get();
                let outer_bytes = remaining_bytes.map(Cell::get);
                let max_key_charge = MAX_MAP_KEY_BYTES.saturating_add(1);
                let key_budget = outer_bytes.map_or(max_key_charge, |rem| rem.min(max_key_charge));
                let key_bytes_cell = Cell::new(key_budget);
                let key_byte_hit = Cell::new(false);
                let res = inner.serialize_key(&BoundedValue {
                    value: key,
                    depth: *depth,
                    call_depth: *call_depth,
                    remaining_nodes,
                    remaining_bytes: Some(&key_bytes_cell),
                    node_limit_hit,
                    byte_limit_hit: &key_byte_hit,
                });
                if key_byte_hit.get() {
                    if outer_bytes.is_some_and(|rem| rem < max_key_charge) {
                        byte_limit_hit.set(true);
                        return Err(ser::Error::custom("structured value exceeded byte limit"));
                    }
                    return Err(ser::Error::custom(format!(
                        "map key exceeded maximum length of {MAX_MAP_KEY_BYTES} bytes"
                    )));
                }
                if res.is_ok() {
                    let spent_nodes = before_nodes.saturating_sub(remaining_nodes.get());
                    if spent_nodes == 1 {
                        remaining_nodes.set(before_nodes);
                    }
                    if let Some(rem) = remaining_bytes {
                        let spent_bytes = key_budget.saturating_sub(key_bytes_cell.get());
                        rem.set(rem.get().saturating_sub(spent_bytes));
                    }
                }
                res
            }
            Self::Truncated { .. } => Ok(()),
        }
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        match self {
            Self::Active {
                inner,
                depth,
                call_depth,
                remaining_nodes,
                remaining_bytes,
                node_limit_hit,
                byte_limit_hit,
            } => inner.serialize_value(&BoundedValue {
                value,
                depth: *depth,
                call_depth: *call_depth,
                remaining_nodes,
                remaining_bytes: *remaining_bytes,
                node_limit_hit,
                byte_limit_hit,
            }),
            Self::Truncated {
                remaining_nodes,
                node_limit_hit,
                ..
            } => charge_nodes(remaining_nodes, node_limit_hit, 1),
        }
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        match self {
            Self::Active { inner, .. } => inner.end(),
            Self::Truncated { ok, .. } => Ok(ok),
        }
    }
}

/// Fail-open serializer building `serde_json::Value` directly (supporting non-string map keys,
/// `i128`/`u128` string fallback, and non-finite float -> `null` when wrapped in
/// [`BoundedSerializer`]).
struct JsonSerializer;

macro_rules! impl_json_ser_leaves {
    ($($method:ident($($arg:ident : $ty:ty),*) => $body:expr),+ $(,)?) => {$(
        fn $method(self, $($arg: $ty),*) -> Result<serde_json::Value, CaptureError> { Ok($body) }
    )+};
}

impl Serializer for JsonSerializer {
    type Ok = serde_json::Value;
    type Error = CaptureError;

    type SerializeSeq = JsonSeq;
    type SerializeTuple = JsonSeq;
    type SerializeTupleStruct = JsonSeq;
    type SerializeTupleVariant = JsonSeq;
    type SerializeMap = JsonMap;
    type SerializeStruct = JsonMap;
    type SerializeStructVariant = JsonMap;

    impl_json_ser_leaves!(
        serialize_bool(v: bool) => serde_json::Value::Bool(v),
        serialize_i8(v: i8) => serde_json::Value::from(i64::from(v)),
        serialize_i16(v: i16) => serde_json::Value::from(i64::from(v)),
        serialize_i32(v: i32) => serde_json::Value::from(i64::from(v)),
        serialize_i64(v: i64) => serde_json::Value::from(v),
        serialize_u8(v: u8) => serde_json::Value::from(u64::from(v)),
        serialize_u16(v: u16) => serde_json::Value::from(u64::from(v)),
        serialize_u32(v: u32) => serde_json::Value::from(u64::from(v)),
        serialize_u64(v: u64) => serde_json::Value::from(v),
        serialize_f32(v: f32) => serde_json::Number::from_f64(f64::from(v))
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        serialize_f64(v: f64) => serde_json::Number::from_f64(v)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        serialize_char(v: char) => serde_json::Value::String(v.to_string()),
        serialize_str(v: &str) => serde_json::Value::String(v.to_owned()),
        serialize_bytes(v: &[u8]) => serde_json::Value::Array(
            v.iter().map(|&b| serde_json::Value::from(u64::from(b))).collect()
        ),
        serialize_none() => serde_json::Value::Null,
        serialize_unit() => serde_json::Value::Null,
        serialize_unit_struct(_name: &'static str) => serde_json::Value::Null,
        serialize_unit_variant(_name: &'static str, _idx: u32, variant: &'static str) => {
            serde_json::Value::String(variant.to_owned())
        },
    );

    fn serialize_some<T: ?Sized + Serialize>(
        self,
        value: &T,
    ) -> Result<serde_json::Value, CaptureError> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<serde_json::Value, CaptureError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _idx: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<serde_json::Value, CaptureError> {
        let mut map = serde_json::Map::new();
        map.insert(variant.to_owned(), value.serialize(self)?);
        Ok(serde_json::Value::Object(map))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<JsonSeq, CaptureError> {
        Ok(JsonSeq {
            variant: None,
            items: Vec::with_capacity(len.unwrap_or(0).min(MAX_CAPTURE_NODES)),
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<JsonSeq, CaptureError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<JsonSeq, CaptureError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _idx: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<JsonSeq, CaptureError> {
        Ok(JsonSeq {
            variant: Some(variant),
            items: Vec::with_capacity(len.min(MAX_CAPTURE_NODES)),
        })
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<JsonMap, CaptureError> {
        Ok(JsonMap {
            variant: None,
            is_json_number: false,
            entries: serde_json::Map::new(),
            next_key: None,
        })
    }

    fn serialize_struct(self, name: &'static str, _len: usize) -> Result<JsonMap, CaptureError> {
        Ok(JsonMap {
            variant: None,
            is_json_number: name == SERDE_JSON_NUMBER_TOKEN,
            entries: serde_json::Map::new(),
            next_key: None,
        })
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _idx: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<JsonMap, CaptureError> {
        Ok(JsonMap {
            variant: Some(variant),
            is_json_number: false,
            entries: serde_json::Map::new(),
            next_key: None,
        })
    }
}

const SERDE_JSON_NUMBER_TOKEN: &str = "$serde_json::private::Number";

struct JsonSeq {
    variant: Option<&'static str>,
    items: Vec<serde_json::Value>,
}

impl JsonSeq {
    fn push<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CaptureError> {
        self.items.push(value.serialize(JsonSerializer)?);
        Ok(())
    }

    fn finish(self) -> serde_json::Value {
        let arr = serde_json::Value::Array(self.items);
        match self.variant {
            Some(v) => {
                let mut map = serde_json::Map::new();
                map.insert(v.to_owned(), arr);
                serde_json::Value::Object(map)
            }
            None => arr,
        }
    }
}

macro_rules! impl_json_seq {
    ($($trait:ident :: $method:ident),+ $(,)?) => {$(
        impl ser::$trait for JsonSeq {
            type Ok = serde_json::Value;
            type Error = CaptureError;
            fn $method<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), CaptureError> { self.push(v) }
            fn end(self) -> Result<serde_json::Value, CaptureError> { Ok(self.finish()) }
        }
    )+};
}

impl_json_seq!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field,
);

struct JsonMap {
    variant: Option<&'static str>,
    is_json_number: bool,
    entries: serde_json::Map<String, serde_json::Value>,
    next_key: Option<String>,
}

impl JsonMap {
    fn finish(self) -> serde_json::Value {
        // Preserve `serde_json::Number` semantics when another crate in the dependency graph
        // enables `serde_json/arbitrary_precision` (which serializes numbers as a private
        // single-field struct named `$serde_json::private::Number`).
        if self.is_json_number
            && self.entries.len() == 1
            && let Some(serde_json::Value::String(raw)) = self.entries.get(SERDE_JSON_NUMBER_TOKEN)
            && let Ok(num) = serde_json::from_str::<serde_json::Number>(raw)
        {
            return serde_json::Value::Number(num);
        }
        let obj = serde_json::Value::Object(self.entries);
        match self.variant {
            Some(v) => {
                let mut map = serde_json::Map::new();
                map.insert(v.to_owned(), obj);
                serde_json::Value::Object(map)
            }
            None => obj,
        }
    }
}

struct BoundedKeyWriter {
    buf: Vec<u8>,
    max: usize,
}

impl std::io::Write for BoundedKeyWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(data.len()) > self.max {
            return Err(std::io::Error::other("map key limit exceeded"));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl ser::SerializeMap for JsonMap {
    type Ok = serde_json::Value;
    type Error = CaptureError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), CaptureError> {
        let mut key_val = key.serialize(JsonSerializer)?;
        let key_str = match &mut key_val {
            serde_json::Value::String(s) => {
                if s.len() > MAX_MAP_KEY_BYTES {
                    return Err(CaptureError(format!(
                        "map key exceeded maximum length of {MAX_MAP_KEY_BYTES} bytes"
                    )));
                }
                std::mem::take(s)
            }
            other => {
                let mut writer = BoundedKeyWriter {
                    buf: Vec::new(),
                    max: MAX_MAP_KEY_BYTES,
                };
                if serde_json::to_writer(&mut writer, other).is_err() {
                    return Err(CaptureError(format!(
                        "map key exceeded maximum length of {MAX_MAP_KEY_BYTES} bytes"
                    )));
                }
                String::from_utf8(writer.buf).map_err(|err| CaptureError(err.to_string()))?
            }
        };
        self.next_key = Some(key_str);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CaptureError> {
        let key = self.next_key.take().ok_or_else(|| {
            CaptureError("serialize_value called before serialize_key".to_owned())
        })?;
        self.entries.insert(key, value.serialize(JsonSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<serde_json::Value, CaptureError> {
        Ok(self.finish())
    }
}

macro_rules! impl_json_struct {
    ($($trait:ident),+ $(,)?) => {$(
        impl ser::$trait for JsonMap {
            type Ok = serde_json::Value;
            type Error = CaptureError;
            fn serialize_field<T: ?Sized + Serialize>(&mut self, k: &'static str, v: &T) -> Result<(), CaptureError> {
                self.entries.insert(k.to_owned(), v.serialize(JsonSerializer)?);
                Ok(())
            }
            fn end(self) -> Result<serde_json::Value, CaptureError> { Ok(self.finish()) }
        }
    )+};
}

impl_json_struct!(SerializeStruct, SerializeStructVariant);

// ============================================================================
// Macro Runtime Helpers
// ============================================================================

/// Formats `args` into a `String` without panicking if a `Display` implementation returns
/// `fmt::Error`, matching the fail-open behavior of unhoisted [`Value::Fmt`].
#[doc(hidden)]
pub fn __format_fail_open(args: fmt::Arguments<'_>) -> String {
    if let Some(s) = args.as_str() {
        return s.to_owned();
    }
    let mut out = String::new();
    if let Err(err) = fmt::write(&mut out, args) {
        return format!("<serialize error: {err}>");
    }
    out
}

/// Converts any `AsRef<str>` reference into an owned `String` for hoisted dynamic event names.
#[doc(hidden)]
pub fn __owned_str<S: AsRef<str> + ?Sized>(s: &S) -> String {
    s.as_ref().to_owned()
}

/// Re-borrows a macro-hoisted [`serde_json::Value`] as a [`Value`] without redundant `serde`
/// roundtrips for scalars and strings.
#[doc(hidden)]
pub fn __hoisted_value(value: &serde_json::Value) -> Value<'_> {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                Value::Uint(u)
            } else if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                Value::from(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::Str(s.as_str()),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => Value::Serde(value),
    }
}

pub(crate) fn write_json_escaped_str(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_char('"')?;
    for ch in s.chars() {
        match ch {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\x08' => f.write_str("\\b")?,
            '\x0c' => f.write_str("\\f")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            c if (c as u32) < 0x20 => write!(f, "\\u{:04x}", c as u32)?,
            c => f.write_char(c)?,
        }
    }
    f.write_char('"')
}
