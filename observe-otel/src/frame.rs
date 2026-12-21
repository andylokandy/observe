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
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::PoisonError;

use observe::Event;
use prost::encoding::encoded_len_varint;
use serde::Serialize;
use serde::Serializer;
use serde::ser;

use crate::encode;
use crate::encode::CODE_FILE_KEY;
use crate::encode::CODE_LINE_KEY;
use crate::proto;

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
pub(crate) enum CaptureError {
    Oversize,
    Invalid,
}

impl fmt::Display for CaptureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Oversize => f.write_str("exceeded size limits"),
            Self::Invalid => f.write_str("could not be serialized"),
        }
    }
}

impl std::error::Error for CaptureError {}

impl ser::Error for CaptureError {
    fn custom<T: fmt::Display>(_: T) -> Self {
        Self::Invalid
    }
}

pub(crate) fn capture_event_frame(
    event: &Event<'_>,
    buf: &mut Vec<u8>,
    res_len: usize,
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
) -> Result<usize, CaptureError> {
    buf.clear();
    let check = |len| {
        if len > max_single_event_bytes
            || proto::standalone_logs_batch_len(res_len, len) > max_batch_bytes
        {
            return Err(CaptureError::Oversize);
        }
        Ok(())
    };

    let mut size = if encode::clamp_timestamp_nanos(event.ts) != 0 {
        9
    } else {
        0
    };
    if event.level.is_some() {
        let (_, severity) = encode::otlp_severity(event.level);
        size += 2 + proto::ld_field_len(3, severity.len());
    }
    if !event.name.is_empty() {
        size += proto::ld_field_len(12, event.name.len());
    }
    let (trace_id, span_id, flags) = encode::promoted_trace_context(event.context);
    if trace_id.is_some() {
        size += 18;
    }
    if span_id.is_some() {
        size += 10;
    }
    if flags.unwrap_or(0) != 0 {
        size += 5;
    }
    check(size)?;

    let mut writer = FrameWriter {
        buf,
        limit: max_single_event_bytes
            .min(max_batch_bytes)
            .saturating_add(16),
        depth: 0,
        map_key: false,
        wrappers: 0,
    };
    writer.text(event.name)?;
    let mut promoted_callsite = false;
    for (index, (key, value)) in event.body.iter().enumerate() {
        if event.body.0[index + 1..]
            .iter()
            .any(|(other, _)| *other == key)
        {
            continue;
        }
        writer.text(key)?;
        let start = writer.buf.len();
        let len = match value.serialize(&mut writer) {
            Ok(len) => len,
            Err(CaptureError::Invalid) => {
                writer.buf.truncate(start);
                writer.depth = 0;
                writer.serialize_none()?
            }
            Err(CaptureError::Oversize) => return Err(CaptureError::Oversize),
        };
        let tag = writer.buf[start];
        let field_len = if key == "message" && tag == TAG_STR {
            proto::ld_field_len(5, len)
        } else if key == "callsite"
            && tag == TAG_MAP_START
            && event.body.get(CODE_FILE_KEY).is_none()
            && event.body.get(CODE_LINE_KEY).is_none()
            && let Some((file, line)) = read_callsite(&writer.buf[start..])
        {
            promoted_callsite = true;
            proto::string_kv_len(6, CODE_FILE_KEY, file)
                + proto::kv_len(6, proto::key_len_bytes(CODE_LINE_KEY), uint_len(line))
        } else {
            proto::kv_len(6, proto::key_len_bytes(key), len)
        };
        size = size.saturating_add(field_len);
        check(size)?;
    }
    for (key, value) in event.context.iter() {
        if !encode::skip_context_attr(
            event.body.get(key).is_some(),
            key,
            trace_id.is_some(),
            span_id.is_some(),
            flags.is_some(),
            promoted_callsite,
        ) {
            size = size.saturating_add(proto::string_kv_len(6, key, value));
            check(size)?;
        }
    }
    Ok(size)
}

fn read_callsite(buf: &[u8]) -> Option<(&str, u64)> {
    let mut reader = FrameReader { buf, pos: 0 };
    encode::callsite(&reader.read_val(0)?)
}

fn uint_len(value: u64) -> usize {
    if i64::try_from(value).is_ok() {
        1 + encoded_len_varint(value)
    } else {
        proto::ld_field_len(1, value.ilog10() as usize + 1)
    }
}

struct FrameWriter<'a> {
    buf: &'a mut Vec<u8>,
    limit: usize,
    depth: u8,
    map_key: bool,
    wrappers: u8,
}

impl fmt::Write for FrameWriter<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if self.buf.len().saturating_add(value.len()) > self.limit {
            return Err(fmt::Error);
        }
        self.buf.extend_from_slice(value.as_bytes());
        Ok(())
    }
}

impl<'buf> FrameWriter<'buf> {
    fn byte(&mut self, value: u8) -> Result<(), CaptureError> {
        if self.buf.len() >= self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.push(value);
        Ok(())
    }

    fn varint(&mut self, value: u64) -> Result<(), CaptureError> {
        if self.buf.len().saturating_add(encoded_len_varint(value)) > self.limit {
            return Err(CaptureError::Oversize);
        }
        prost::encoding::encode_varint(value, self.buf);
        Ok(())
    }

    fn text(&mut self, value: &str) -> Result<(), CaptureError> {
        self.varint(value.len() as u64)?;
        if self.buf.len().saturating_add(value.len()) > self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn transparent<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<usize, CaptureError> {
        if self.wrappers == 64 {
            return Err(CaptureError::Invalid);
        }
        self.wrappers += 1;
        let result = value.serialize(&mut *self);
        self.wrappers -= 1;
        result
    }

    fn start(
        &mut self,
        tag: u8,
        variant: Option<&str>,
    ) -> Result<Container<'_, 'buf>, CaptureError> {
        if self.map_key {
            return Err(CaptureError::Invalid);
        }
        if self.depth + u8::from(variant.is_some()) >= encode::MAX_OTLP_VALUE_DEPTH {
            self.byte(TAG_NULL)?;
            return Ok(Container {
                writer: self,
                tag: TAG_NULL,
                size: 0,
                key: None,
                variant: None,
            });
        }
        if let Some(name) = variant {
            self.depth += 1;
            self.byte(TAG_MAP_START)?;
            self.byte(TAG_MAP_KEY)?;
            self.text(name)?;
        }
        self.depth += 1;
        self.byte(tag)?;
        Ok(Container {
            writer: self,
            tag,
            size: 0,
            key: None,
            variant: variant.map(proto::key_len_bytes),
        })
    }
}

struct Container<'a, 'buf> {
    writer: &'a mut FrameWriter<'buf>,
    tag: u8,
    size: usize,
    key: Option<usize>,
    variant: Option<usize>,
}

impl Container<'_, '_> {
    fn add(&mut self, size: usize) -> Result<(), CaptureError> {
        self.size = self.size.saturating_add(size);
        if self.size > self.writer.limit {
            return Err(CaptureError::Oversize);
        }
        Ok(())
    }

    fn finish(self) -> Result<usize, CaptureError> {
        if self.tag == TAG_NULL {
            return Ok(0);
        }
        if self.key.is_some() {
            return Err(CaptureError::Invalid);
        }
        self.writer.depth -= 1;
        let mut size = if self.tag == TAG_MAP_START {
            self.writer.byte(TAG_MAP_END)?;
            proto::ld_field_len(6, self.size)
        } else {
            self.writer.byte(TAG_SEQ_END)?;
            proto::ld_field_len(5, self.size)
        };
        if let Some(key) = self.variant {
            self.writer.byte(TAG_MAP_END)?;
            self.writer.depth -= 1;
            size = proto::ld_field_len(6, proto::kv_len(1, key, size));
        }
        Ok(size)
    }
}

macro_rules! narrow {
    ($($method:ident($number:ty) => $target:ident),*) => {$(
        fn $method(self, value: $number) -> Result<usize, Self::Error> {
            self.$target(value.into())
        }
    )*};
}

impl<'a, 'buf> Serializer for &'a mut FrameWriter<'buf> {
    type Ok = usize;
    type Error = CaptureError;
    type SerializeSeq = Container<'a, 'buf>;
    type SerializeTuple = Container<'a, 'buf>;
    type SerializeTupleStruct = Container<'a, 'buf>;
    type SerializeTupleVariant = Container<'a, 'buf>;
    type SerializeMap = Container<'a, 'buf>;
    type SerializeStruct = Container<'a, 'buf>;
    type SerializeStructVariant = Container<'a, 'buf>;

    narrow!(
        serialize_u8(u8) => serialize_u64,
        serialize_u16(u16) => serialize_u64,
        serialize_u32(u32) => serialize_u64,
        serialize_i8(i8) => serialize_i64,
        serialize_i16(i16) => serialize_i64,
        serialize_i32(i32) => serialize_i64,
        serialize_f32(f32) => serialize_f64
    );

    fn serialize_bool(self, value: bool) -> Result<usize, Self::Error> {
        if self.map_key {
            return self.collect_str(&value);
        }
        self.byte(if value { TAG_TRUE } else { TAG_FALSE })?;
        Ok(2)
    }

    fn serialize_i64(self, value: i64) -> Result<usize, Self::Error> {
        if self.map_key {
            return self.collect_str(&value);
        }
        self.byte(TAG_I64)?;
        self.varint(((value << 1) ^ (value >> 63)) as u64)?;
        Ok(1 + encoded_len_varint(value as u64))
    }

    fn serialize_u64(self, value: u64) -> Result<usize, Self::Error> {
        if self.map_key {
            return self.collect_str(&value);
        }
        self.byte(TAG_U64)?;
        self.varint(value)?;
        Ok(uint_len(value))
    }

    fn serialize_i128(self, value: i128) -> Result<usize, Self::Error> {
        if let Ok(int) = i64::try_from(value) {
            self.serialize_i64(int)
        } else {
            self.collect_str(&value)
        }
    }

    fn serialize_u128(self, value: u128) -> Result<usize, Self::Error> {
        if let Ok(int) = u64::try_from(value) {
            self.serialize_u64(int)
        } else {
            self.collect_str(&value)
        }
    }

    fn serialize_f64(self, value: f64) -> Result<usize, Self::Error> {
        if !value.is_finite() {
            return self.serialize_none();
        }
        if self.map_key {
            return self.collect_str(&value);
        }
        self.byte(TAG_F64)?;
        if self.buf.len().saturating_add(8) > self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.extend_from_slice(&value.to_le_bytes());
        Ok(9)
    }

    fn serialize_char(self, value: char) -> Result<usize, Self::Error> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, value: &str) -> Result<usize, Self::Error> {
        self.byte(if self.map_key { TAG_MAP_KEY } else { TAG_STR })?;
        self.text(value)?;
        if self.map_key {
            Ok(proto::key_len_bytes(value))
        } else {
            Ok(proto::ld_field_len(1, value.len()))
        }
    }

    fn collect_str<T: fmt::Display + ?Sized>(self, value: &T) -> Result<usize, Self::Error> {
        self.byte(if self.map_key { TAG_MAP_KEY } else { TAG_STR })?;
        let start = self.buf.len();
        write!(self, "{value}").map_err(|_| CaptureError::Oversize)?;
        let end = self.buf.len();
        let len = end - start;
        let width = encoded_len_varint(len as u64);
        if end.saturating_add(width) > self.limit {
            return Err(CaptureError::Oversize);
        }
        self.buf.resize(end + width, 0);
        self.buf.copy_within(start..end, start + width);
        prost::encoding::encode_varint(len as u64, &mut &mut self.buf[start..start + width]);
        if self.map_key && len == 0 {
            Ok(0)
        } else {
            Ok(proto::ld_field_len(1, len))
        }
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<usize, Self::Error> {
        let mut seq = self.serialize_seq(Some(value.len()))?;
        if seq.tag != TAG_NULL {
            for v in value {
                ser::SerializeSeq::serialize_element(&mut seq, v)?;
            }
        }
        seq.finish()
    }

    fn serialize_none(self) -> Result<usize, Self::Error> {
        if self.map_key {
            return Err(CaptureError::Invalid);
        }
        self.byte(TAG_NULL)?;
        Ok(0)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<usize, Self::Error> {
        self.transparent(value)
    }

    fn serialize_unit(self) -> Result<usize, Self::Error> {
        self.serialize_none()
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<usize, Self::Error> {
        self.serialize_none()
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<usize, Self::Error> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<usize, Self::Error> {
        self.transparent(value)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<usize, Self::Error> {
        let mut map = self.serialize_map(Some(1))?;
        ser::SerializeMap::serialize_entry(&mut map, variant, value)?;
        map.finish()
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        self.start(TAG_SEQ_START, None)
    }

    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, Self::Error> {
        self.start(TAG_SEQ_START, None)
    }

    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        self.start(TAG_SEQ_START, None)
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        self.start(TAG_SEQ_START, Some(name))
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        self.start(TAG_MAP_START, None)
    }

    fn serialize_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        self.start(TAG_MAP_START, None)
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        self.start(TAG_MAP_START, Some(name))
    }
}

macro_rules! sequence {
    ($($trait:ident::$method:ident),*) => {$(
        impl ser::$trait for Container<'_, '_> {
            type Ok = usize;
            type Error = CaptureError;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Self::Error> {
                if self.tag == TAG_NULL {
                    return Ok(());
                }
                let len = value.serialize(&mut *self.writer)?;
                self.add(proto::ld_field_len(1, len))
            }

            fn end(self) -> Result<usize, Self::Error> {
                self.finish()
            }
        }
    )*};
}

sequence!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field
);

impl ser::SerializeMap for Container<'_, '_> {
    type Ok = usize;
    type Error = CaptureError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Self::Error> {
        if self.tag == TAG_NULL {
            return Ok(());
        }
        if self.key.is_some() {
            return Err(CaptureError::Invalid);
        }
        self.writer.map_key = true;
        let size = key.serialize(&mut *self.writer);
        self.writer.map_key = false;
        self.key = Some(size?);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Self::Error> {
        if self.tag == TAG_NULL {
            return Ok(());
        }
        let key = self.key.take().ok_or(CaptureError::Invalid)?;
        let len = value.serialize(&mut *self.writer)?;
        self.add(proto::kv_len(1, key, len))
    }

    fn end(self) -> Result<usize, Self::Error> {
        self.finish()
    }
}

macro_rules! object {
    ($($trait:ident),*) => {$(
        impl ser::$trait for Container<'_, '_> {
            type Ok = usize;
            type Error = CaptureError;

            fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<(), Self::Error> {
                if self.tag == TAG_NULL {
                    return Ok(());
                }
                self.writer.byte(TAG_MAP_KEY)?;
                self.writer.text(key)?;
                let len = value.serialize(&mut *self.writer)?;
                self.add(proto::kv_len(1, proto::key_len_bytes(key), len))
            }

            fn end(self) -> Result<usize, Self::Error> {
                self.finish()
            }
        }
    )*};
}

object!(SerializeStruct, SerializeStructVariant);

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
