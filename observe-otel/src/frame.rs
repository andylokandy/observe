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

//! Compact single-buffer binary frame capturing borrowed [`observe::Event`] metadata and body
//! fields on the foreground thread with bounded byte limits and buffer recycling so OTLP
//! projection, Protobuf encoding, and compression stay on the background worker.

use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::PoisonError;

use observe::Event;
use observe::Level;
use observe::Timestamp;
use observe::ValueVisitor;
use prost::encoding::encoded_len_varint;

use crate::proto;

const LINEAR_DEDUP_LIMIT: usize = 16;
const MAX_OTLP_VALUE_DEPTH: u8 = 24;
const POOL_MAX_BUFFERS: usize = 64;
const POOL_MAX_CACHED_CAP: usize = 8 * 1024;
pub(crate) const POOL_INIT_CAP: usize = 128;

const TAG_NULL: u8 = 0;
const TAG_FALSE: u8 = 1;
const TAG_TRUE: u8 = 2;
const TAG_I64: u8 = 3;
const TAG_U64: u8 = 4;
const TAG_F64: u8 = 5;
const TAG_STR: u8 = 6;
const TAG_SEQ_START: u8 = 7;
const TAG_SEQ_END: u8 = 8;
const TAG_MAP_START: u8 = 9;
const TAG_MAP_END: u8 = 10;
const TAG_MAP_KEY: u8 = 11;

/// Small bounded pool of reusable `Vec<u8>` capture buffers so steady-state foreground event
/// capture incurs zero heap allocations.
pub(crate) struct BufferPool {
    buffers: Mutex<Vec<Vec<u8>>>,
}

impl BufferPool {
    pub(crate) const fn new() -> Self {
        Self {
            buffers: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn checkout(&self) -> Vec<u8> {
        let mut guard = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(POOL_INIT_CAP))
    }

    pub(crate) fn recycle(&self, mut buf: Vec<u8>) {
        if buf.capacity() == 0 || buf.capacity() > POOL_MAX_CACHED_CAP {
            return;
        }
        buf.clear();
        let mut guard = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() < POOL_MAX_BUFFERS {
            guard.push(buf);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FrameLimitExceeded;

/// Captures `event.name` and deduplicated `event.body` into `buf` using a compact binary frame,
/// aborting immediately if either the frame size or a strict Protobuf wire-size lower bound
/// (including non-shadowed baggage attributes and the standalone resource batch envelope) exceeds
/// `max_single_event_bytes` or `max_batch_bytes`.
pub(crate) fn capture_event_frame(
    event: &Event<'_>,
    buf: &mut Vec<u8>,
    res_len: usize,
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
) -> Result<(), FrameLimitExceeded> {
    buf.clear();
    let base_proto = {
        let ts_bytes = if event.ts == Timestamp::UNIX_EPOCH {
            0
        } else {
            9
        };
        let sev_text_len = match event.level {
            Level::Info | Level::Warn => 4,
            Level::Debug | Level::Error => 5,
        };
        let name_bytes = if event.name.is_empty() {
            0
        } else {
            proto::ld_field_len(12, event.name.len())
        };
        // severity_number (2 bytes) + severity_text (2 + len) + ts + event_name
        ts_bytes + 2 + (2 + sev_text_len) + name_bytes
    };

    let mut writer = FrameWriter {
        buf,
        max_frame_bytes: max_single_event_bytes.saturating_add(64),
        max_single_event_bytes,
        max_batch_bytes,
        res_len,
        proto_est: 0,
        depth: 0,
        suppress_proto: false,
    };
    writer.charge_proto(base_proto)?;
    writer.write_str_raw(event.name)?;

    let write_field = |writer: &mut FrameWriter<'_>, k: &str, v: observe::Value<'_>| {
        match k {
            "trace_id" => {
                // Valid 32-char hex promotes to 18-byte raw `trace_id`; even `trace_id = null`
                // encodes as a 14-byte `KeyValue` attribute, so 14 bytes is a strict lower bound.
                writer.charge_proto(14)?;
                writer.suppress_proto = true;
            }
            "span_id" => {
                writer.charge_proto(10)?;
                writer.suppress_proto = true;
            }
            "trace_flags" => {
                // Flags == 0 encodes to 0 bytes in proto3.
                writer.suppress_proto = true;
            }
            "message" => {
                // Promoted `message` becomes `LogRecord.body` (field 5: >= 2 bytes wrapper);
                // non-string `message` stays an even larger `KeyValue` attribute.
                writer.charge_proto(2)?;
                writer.suppress_proto = false;
            }
            _ => {
                // `KeyValue` attribute (field 6): outer tag+len (>=2) + optional non-empty key
                // field + value tag+len (>=2).
                let key_bytes = if k.is_empty() {
                    0
                } else {
                    1 + encoded_len_varint(k.len() as u64) + k.len()
                };
                writer.charge_proto(4 + key_bytes)?;
                writer.suppress_proto = false;
            }
        }
        writer.write_str_raw(k)?;
        let res = v.visit(writer);
        writer.suppress_proto = false;
        res
    };

    if event.body.len() <= LINEAR_DEDUP_LIMIT {
        for (bk, bv) in event.baggage.iter() {
            if !event.body.iter().any(|(k, _)| *k == bk) {
                writer.charge_proto(baggage_entry_min_proto_bytes(bk, bv))?;
            }
        }
        for (idx, &(k, v)) in event.body.iter().enumerate() {
            if event.body[idx + 1..].iter().any(|(later, _)| *later == k) {
                continue;
            }
            write_field(&mut writer, k, v)?;
        }
    } else {
        let cap = event.body.len().min(max_single_event_bytes.min(4_096));
        let mut seen = HashSet::with_capacity(cap);
        let mut active = Vec::with_capacity(cap);
        for &(k, v) in event.body.iter().rev() {
            if seen.insert(k) {
                if seen.len() > max_single_event_bytes {
                    return Err(FrameLimitExceeded);
                }
                active.push((k, v));
            }
        }
        for (bk, bv) in event.baggage.iter() {
            if !seen.contains(bk) {
                writer.charge_proto(baggage_entry_min_proto_bytes(bk, bv))?;
            }
        }
        for (k, v) in active.into_iter().rev() {
            write_field(&mut writer, k, v)?;
        }
    }
    Ok(())
}

fn baggage_entry_min_proto_bytes(key: &str, val: &str) -> usize {
    match key {
        "trace_id" => 14,
        "span_id" => 10,
        "trace_flags" => 0,
        _ => proto::string_kv_len(6, key, val),
    }
}

struct FrameWriter<'a> {
    buf: &'a mut Vec<u8>,
    max_frame_bytes: usize,
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
    res_len: usize,
    proto_est: usize,
    depth: u8,
    suppress_proto: bool,
}

impl FrameWriter<'_> {
    #[inline]
    fn ensure_space(&self, extra: usize) -> Result<(), FrameLimitExceeded> {
        if self.buf.len().saturating_add(extra) > self.max_frame_bytes {
            return Err(FrameLimitExceeded);
        }
        Ok(())
    }

    #[inline]
    fn charge_proto(&mut self, extra: usize) -> Result<(), FrameLimitExceeded> {
        self.proto_est = self.proto_est.saturating_add(extra);
        if self.proto_est > self.max_single_event_bytes
            || proto::standalone_logs_batch_len(self.res_len, self.proto_est) > self.max_batch_bytes
        {
            return Err(FrameLimitExceeded);
        }
        Ok(())
    }

    #[inline]
    fn charge_value_proto(&mut self, inner_bytes: usize) -> Result<(), FrameLimitExceeded> {
        if self.suppress_proto || self.depth > MAX_OTLP_VALUE_DEPTH {
            return Ok(());
        }
        // Inside an ArrayValue or KeyValueList, each nested AnyValue carries at least a 2-byte
        // field tag + length wrapper in addition to its payload.
        let wrapper = if self.depth > 0 { 2 } else { 0 };
        self.charge_proto(inner_bytes.saturating_add(wrapper))
    }

    #[inline]
    fn write_u8(&mut self, byte: u8) -> Result<(), FrameLimitExceeded> {
        self.ensure_space(1)?;
        self.buf.push(byte);
        Ok(())
    }

    fn write_varint(&mut self, mut v: u64) -> Result<(), FrameLimitExceeded> {
        let mut tmp = [0u8; 10];
        let mut len = 0;
        loop {
            let mut byte = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                byte |= 0x80;
            }
            tmp[len] = byte;
            len += 1;
            if v == 0 {
                break;
            }
        }
        self.ensure_space(len)?;
        self.buf.extend_from_slice(&tmp[..len]);
        Ok(())
    }

    fn write_str_raw(&mut self, s: &str) -> Result<(), FrameLimitExceeded> {
        self.write_varint(s.len() as u64)?;
        self.ensure_space(s.len())?;
        self.buf.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

impl ValueVisitor for FrameWriter<'_> {
    type Error = FrameLimitExceeded;

    fn visit_null(&mut self) -> Result<(), Self::Error> {
        self.charge_value_proto(0)?;
        self.write_u8(TAG_NULL)
    }

    fn visit_bool(&mut self, value: bool) -> Result<(), Self::Error> {
        self.charge_value_proto(2)?;
        self.write_u8(if value { TAG_TRUE } else { TAG_FALSE })
    }

    fn visit_i64(&mut self, value: i64) -> Result<(), Self::Error> {
        // Protobuf `int64` encodes negative values as 10-byte two's-complement varints (+1 tag).
        self.charge_value_proto(1 + encoded_len_varint(value as u64))?;
        self.write_u8(TAG_I64)?;
        let zigzag = ((value << 1) ^ (value >> 63)) as u64;
        self.write_varint(zigzag)
    }

    fn visit_u64(&mut self, value: u64) -> Result<(), Self::Error> {
        let proto_bytes = if i64::try_from(value).is_ok() {
            1 + encoded_len_varint(value)
        } else {
            // `u64 > i64::MAX` encodes as a 19..=20-byte decimal string (+2 tag/len).
            21
        };
        self.charge_value_proto(proto_bytes)?;
        self.write_u8(TAG_U64)?;
        self.write_varint(value)
    }

    fn visit_f64(&mut self, value: f64) -> Result<(), Self::Error> {
        if !value.is_finite() {
            self.charge_value_proto(0)?;
            return self.write_u8(TAG_NULL);
        }
        self.charge_value_proto(9)?;
        self.ensure_space(9)?;
        self.buf.push(TAG_F64);
        self.buf.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn visit_str(&mut self, value: &str) -> Result<(), Self::Error> {
        self.charge_value_proto(1 + encoded_len_varint(value.len() as u64) + value.len())?;
        self.write_u8(TAG_STR)?;
        self.write_str_raw(value)
    }

    fn visit_seq_start(&mut self, _len: Option<usize>) -> Result<(), Self::Error> {
        self.charge_value_proto(0)?;
        self.depth = self.depth.saturating_add(1);
        self.write_u8(TAG_SEQ_START)
    }

    fn visit_seq_end(&mut self) -> Result<(), Self::Error> {
        self.depth = self.depth.saturating_sub(1);
        self.write_u8(TAG_SEQ_END)
    }

    fn visit_map_start(&mut self, _len: Option<usize>) -> Result<(), Self::Error> {
        self.charge_value_proto(0)?;
        self.depth = self.depth.saturating_add(1);
        self.write_u8(TAG_MAP_START)
    }

    fn visit_map_key(&mut self, key: &str) -> Result<(), Self::Error> {
        if !self.suppress_proto && self.depth <= MAX_OTLP_VALUE_DEPTH {
            // Nested `KeyValue` inside `KeyValueList`: outer tag+len (>=2) + optional non-empty
            // key field.
            let key_bytes = if key.is_empty() {
                0
            } else {
                1 + encoded_len_varint(key.len() as u64) + key.len()
            };
            self.charge_proto(2 + key_bytes)?;
        }
        self.write_u8(TAG_MAP_KEY)?;
        self.write_str_raw(key)
    }

    fn visit_map_end(&mut self) -> Result<(), Self::Error> {
        self.depth = self.depth.saturating_sub(1);
        self.write_u8(TAG_MAP_END)
    }

    fn remaining_bytes(&self) -> Option<usize> {
        let frame_rem = self.max_frame_bytes.saturating_sub(self.buf.len());
        if self.suppress_proto {
            Some(frame_rem)
        } else {
            let proto_rem = self.max_single_event_bytes.saturating_sub(self.proto_est);
            Some(frame_rem.min(proto_rem))
        }
    }

    fn visit_byte_limit_exceeded(&mut self) -> Result<(), Self::Error> {
        Err(FrameLimitExceeded)
    }
}

/// Borrowed view of a value decoded from a compact binary frame.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FrameVal<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(&'a str),
    Array(Vec<FrameVal<'a>>),
    Object(Vec<(&'a str, FrameVal<'a>)>),
}

impl<'a> FrameVal<'a> {
    pub(crate) fn as_str(&self) -> Option<&'a str> {
        match *self {
            Self::Str(s) => Some(s),
            _ => None,
        }
    }

    pub(crate) fn as_u64(&self) -> Option<u64> {
        match *self {
            Self::Uint(u) => Some(u),
            Self::Int(i) => u64::try_from(i).ok(),
            _ => None,
        }
    }

    pub(crate) fn as_object(&self) -> Option<&[(&'a str, Self)]> {
        match self {
            Self::Object(entries) => Some(entries.as_slice()),
            _ => None,
        }
    }

    pub(crate) fn get(&self, key: &str) -> Option<&Self> {
        self.as_object()?
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v)
    }
}

/// Decoded zero-copy view of a captured frame referencing slices directly inside `frame: &[u8]`.
pub(crate) struct DecodedFrame<'a> {
    pub name: &'a str,
    pub body: Vec<(&'a str, FrameVal<'a>)>,
}

impl<'a> DecodedFrame<'a> {
    pub(crate) fn field(&self, key: &str) -> Option<&FrameVal<'a>> {
        self.body
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v)
    }
}

pub(crate) fn decode_event_frame(buf: &[u8]) -> Option<DecodedFrame<'_>> {
    let mut r = FrameReader { buf, pos: 0 };
    let name = r.read_str()?;
    let mut body = Vec::new();
    while r.pos < r.buf.len() {
        let key = r.read_str()?;
        let val = r.read_val(0)?;
        body.push((key, val));
    }
    Some(DecodedFrame { name, body })
}

struct FrameReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> FrameReader<'a> {
    fn read_u8(&mut self) -> Option<u8> {
        let &b = self.buf.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    fn peek_u8(&self) -> Option<u8> {
        self.buf.get(self.pos).copied()
    }

    fn read_varint(&mut self) -> Option<u64> {
        let mut out = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            if shift >= 64 {
                return None;
            }
            out |= u64::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                return Some(out);
            }
            shift += 7;
        }
    }

    fn read_str(&mut self) -> Option<&'a str> {
        let len = usize::try_from(self.read_varint()?).ok()?;
        let end = self.pos.checked_add(len)?;
        let bytes = self.buf.get(self.pos..end)?;
        self.pos = end;
        std::str::from_utf8(bytes).ok()
    }

    fn read_val(&mut self, depth: u8) -> Option<FrameVal<'a>> {
        if depth > 130 {
            return None;
        }
        match self.read_u8()? {
            TAG_NULL => Some(FrameVal::Null),
            TAG_FALSE => Some(FrameVal::Bool(false)),
            TAG_TRUE => Some(FrameVal::Bool(true)),
            TAG_I64 => {
                let zz = self.read_varint()?;
                let val = ((zz >> 1) as i64) ^ (-((zz & 1) as i64));
                Some(FrameVal::Int(val))
            }
            TAG_U64 => Some(FrameVal::Uint(self.read_varint()?)),
            TAG_F64 => {
                let end = self.pos.checked_add(8)?;
                let bytes: [u8; 8] = self.buf.get(self.pos..end)?.try_into().ok()?;
                self.pos = end;
                Some(FrameVal::Float(f64::from_le_bytes(bytes)))
            }
            TAG_STR => Some(FrameVal::Str(self.read_str()?)),
            TAG_SEQ_START => {
                let mut items = Vec::new();
                while self.peek_u8()? != TAG_SEQ_END {
                    items.push(self.read_val(depth + 1)?);
                }
                self.pos += 1;
                Some(FrameVal::Array(items))
            }
            TAG_MAP_START => {
                let mut entries = Vec::new();
                loop {
                    match self.read_u8()? {
                        TAG_MAP_END => break,
                        TAG_MAP_KEY => {
                            let k = self.read_str()?;
                            let v = self.read_val(depth + 1)?;
                            entries.push((k, v));
                        }
                        _ => return None,
                    }
                }
                Some(FrameVal::Object(entries))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use observe::Baggage;
    use observe::Level;
    use observe::Resource;
    use observe::Value;

    use super::*;

    #[test]
    fn test_nested_map_keys_length_10_and_special_prefixes_roundtrip() {
        let res = Resource::new();
        let bag = Baggage::new();
        for (key, val) in [
            ("request_id", Value::Str("req-42")),
            ("duration_s", Value::Float(0.25)),
            ("\trequestid", Value::Uint(1)),
            ("abcdefghij", Value::Bool(true)),
        ] {
            let nested = [(key, val)];
            let body = [
                ("context", Value::Object(&nested)),
                ("tenant_id", Value::Uint(2)),
            ];
            let ev = Event {
                ts: Timestamp::UNIX_EPOCH,
                level: Level::Info,
                name: "frame.test",
                resource: &res,
                baggage: &bag,
                body: &body,
            };
            let mut buf = Vec::new();
            capture_event_frame(&ev, &mut buf, 0, 4096, 65_536).unwrap();
            let decoded = decode_event_frame(&buf).expect("frame must decode cleanly");
            assert_eq!(decoded.name, "frame.test");
            assert_eq!(decoded.body.len(), 2);
            let ctx = decoded
                .field("context")
                .and_then(FrameVal::as_object)
                .unwrap();
            assert_eq!(ctx.len(), 1);
            assert_eq!(ctx[0].0, key);
            assert_eq!(
                decoded.field("tenant_id").and_then(FrameVal::as_u64),
                Some(2)
            );
        }
    }

    #[test]
    fn test_capture_aborts_early_on_oversized_fmt_and_serde() {
        struct HugeFmt<'a>(&'a Cell<usize>);
        impl std::fmt::Display for HugeFmt<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                for _ in 0..1_000 {
                    self.0.set(self.0.get() + 1);
                    f.write_str(&"x".repeat(1_024))?;
                }
                Ok(())
            }
        }

        let res = Resource::new();
        let bag = Baggage::new();
        let writes = Cell::new(0);
        let huge = HugeFmt(&writes);
        let body = [("v", Value::Fmt(format_args!("{huge}")))];
        let ev = Event {
            ts: Timestamp::UNIX_EPOCH,
            level: Level::Info,
            name: "frame.big",
            resource: &res,
            baggage: &bag,
            body: &body,
        };
        let mut buf = Vec::new();
        assert_eq!(
            capture_event_frame(&ev, &mut buf, 0, 320, 65_536),
            Err(FrameLimitExceeded)
        );
        assert_eq!(
            writes.get(),
            1,
            "oversized Value::Fmt must abort on the first chunk"
        );
    }
}
