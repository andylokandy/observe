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
use std::str::FromStr;

/// Error returned when parsing a malformed W3C `traceparent` header value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceParentError;

impl fmt::Display for TraceParentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid W3C traceparent header")
    }
}

impl std::error::Error for TraceParentError {}

/// Decoupled, stack-allocated W3C Trace Context `traceparent` value
/// (`00-{trace_id}-{parent_id}-{flags}`).
///
/// [`TraceParent`] parses and formats W3C `traceparent` headers without mutating or polluting W3C
/// [`Baggage`][crate::Baggage] headers and without fabricating synthetic random span IDs. At trust
/// boundaries that correlate logs with upstream traces, bind [`TraceParent::trace_id`] onto a fresh
/// [`Baggage`][crate::Baggage] before overlaying sanitized peer baggage via `merge_from` (stripping
/// any untrusted `trace_id`, `span_id`, and `trace_flags` keys first).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct TraceParent {
    trace_id: [u8; 32],
    parent_id: [u8; 16],
    flags_hex: [u8; 2],
    flags: u8,
}

impl TraceParent {
    /// Standard W3C Trace Context HTTP header name (`"traceparent"`).
    pub const HEADER: &'static str = "traceparent";

    /// Constructs a version-`00` [`TraceParent`] from validated lowercase hexadecimal `trace_id`
    /// (32 chars, non-zero), `parent_id` (16 chars, non-zero), and raw 8-bit `flags`.
    pub fn new(trace_id: &str, parent_id: &str, flags: u8) -> Option<Self> {
        if !is_valid_hex_id(trace_id.as_bytes(), 32) || !is_valid_hex_id(parent_id.as_bytes(), 16) {
            return None;
        }
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut tid = [0u8; 32];
        tid.copy_from_slice(trace_id.as_bytes());
        let mut pid = [0u8; 16];
        pid.copy_from_slice(parent_id.as_bytes());
        let flags_hex = [HEX[(flags >> 4) as usize], HEX[(flags & 0x0f) as usize]];
        Some(Self {
            trace_id: tid,
            parent_id: pid,
            flags_hex,
            flags,
        })
    }

    /// Parses a W3C `traceparent` header value, returning `None` if malformed, version `ff`, or
    /// carrying an all-zero `trace_id` or `parent_id`.
    ///
    /// Trims optional leading and trailing HTTP OWS (`SP` / `HTAB`), enforces strict version-`00`
    /// 4-field layout, and accepts future version (`01..=fe`) trailing fields per W3C Trace
    /// Context §3.2.2.5.
    pub fn parse(header: &str) -> Option<Self> {
        let mut parts = trim_http_ows(header).split('-');
        let version = parts.next()?;
        let trace_id = parts.next()?;
        let parent_id = parts.next()?;
        let flags_raw = parts.next()?;

        if version.len() != 2 || !is_lower_hex(version.as_bytes()) || version == "ff" {
            return None;
        }
        if version == "00" && parts.next().is_some() {
            return None;
        }
        if !is_valid_hex_id(trace_id.as_bytes(), 32) || !is_valid_hex_id(parent_id.as_bytes(), 16) {
            return None;
        }
        let fb = flags_raw.as_bytes();
        if fb.len() != 2 || !is_lower_hex(fb) {
            return None;
        }
        let flags = (lower_hex_nibble(fb[0])? << 4) | lower_hex_nibble(fb[1])?;
        let mut tid = [0u8; 32];
        tid.copy_from_slice(trace_id.as_bytes());
        let mut pid = [0u8; 16];
        pid.copy_from_slice(parent_id.as_bytes());
        Some(Self {
            trace_id: tid,
            parent_id: pid,
            flags_hex: [fb[0], fb[1]],
            flags,
        })
    }

    /// Returns the 32-character lowercase hexadecimal `trace_id`.
    pub fn trace_id(&self) -> &str {
        std::str::from_utf8(&self.trace_id).expect("validated lowercase ASCII hex")
    }

    /// Returns the 16-character lowercase hexadecimal `parent_id`.
    pub fn parent_id(&self) -> &str {
        std::str::from_utf8(&self.parent_id).expect("validated lowercase ASCII hex")
    }

    /// Returns the raw 8-bit W3C trace flags byte.
    pub const fn flags(&self) -> u8 {
        self.flags
    }

    /// Returns the 2-character lowercase hexadecimal representation of `flags` (for example
    /// `"01"`).
    pub fn flags_hex(&self) -> &str {
        std::str::from_utf8(&self.flags_hex).expect("validated lowercase ASCII hex")
    }

    /// Returns `true` when the W3C `sampled` flag (`flags & 0x01`) is set.
    pub const fn is_sampled(&self) -> bool {
        (self.flags & 0x01) != 0
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "00-{}-{}-{}",
            self.trace_id(),
            self.parent_id(),
            self.flags_hex()
        )
    }
}

impl fmt::Debug for TraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TraceParent({self})")
    }
}

impl FromStr for TraceParent {
    type Err = TraceParentError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or(TraceParentError)
    }
}

fn trim_http_ows(input: &str) -> &str {
    input.trim_matches(|c| matches!(c, ' ' | '\t'))
}

fn is_lower_hex(bytes: &[u8]) -> bool {
    bytes.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_valid_hex_id(bytes: &[u8], expected_len: usize) -> bool {
    bytes.len() == expected_len && is_lower_hex(bytes) && bytes.iter().any(|&b| b != b'0')
}

const fn lower_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}
