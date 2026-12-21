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

use crate::baggage::Baggage;

pub(crate) const BAGGAGE_HEADER: &str = "baggage";

pub(crate) const MAX_BAGGAGE_ENTRIES: usize = 64;
pub(crate) const MAX_BAGGAGE_BYTES: usize = 8192;

pub(crate) fn encode(baggage: &Baggage) -> Option<String> {
    if baggage.is_empty() {
        return None;
    }
    let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(baggage.len());
    for (key, value) in baggage.iter() {
        if is_valid_key(key.as_bytes()) {
            pairs.push((key, value));
        }
    }
    pairs.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut out_len = 0usize;
    let mut emitted = 0usize;
    pairs.retain(|&(key, value)| {
        if emitted >= MAX_BAGGAGE_ENTRIES {
            return false;
        }
        let remaining = MAX_BAGGAGE_BYTES - out_len;
        let prefix_len = usize::from(out_len > 0) + key.len() + 1;
        if prefix_len.saturating_add(value.len()) > remaining {
            return false;
        }
        let entry_len = prefix_len.saturating_add(percent_encoded_len(value));
        if entry_len > remaining {
            return false;
        }
        out_len += entry_len;
        emitted += 1;
        true
    });

    if out_len == 0 {
        return None;
    }

    let mut out = String::with_capacity(out_len);
    for (idx, (key, value)) in pairs.into_iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(key);
        out.push('=');
        percent_encode(value, &mut out);
    }
    debug_assert_eq!(out.len(), out_len);
    Some(out)
}

pub(crate) fn decode<'a>(headers: impl IntoIterator<Item = &'a str>) -> Baggage {
    let mut pairs: Vec<(&'a str, Cow<'a, str>)> = Vec::new();
    let mut consumed_bytes = 0usize;

    'headers: for (header_idx, header) in headers.into_iter().enumerate() {
        if header_idx > 0 {
            if consumed_bytes >= MAX_BAGGAGE_BYTES {
                break;
            }
            // Charge 1 virtual comma separating consecutive HTTP `baggage` headers.
            consumed_bytes += 1;
        }
        if consumed_bytes >= MAX_BAGGAGE_BYTES {
            break;
        }
        let mut pos = 0usize;
        loop {
            let sep = usize::from(pos > 0);
            let remaining = MAX_BAGGAGE_BYTES - consumed_bytes;
            let Some(max_member_len) = remaining.checked_sub(sep) else {
                break 'headers;
            };
            let rest = &header[pos..];
            if rest.len() <= max_member_len {
                if let Some(comma) = rest.as_bytes().iter().position(|&b| b == b',') {
                    parse_member(&rest[..comma], &mut pairs);
                    consumed_bytes += sep + comma;
                    pos += comma + 1;
                } else {
                    parse_member(rest, &mut pairs);
                    consumed_bytes += sep + rest.len();
                    break;
                }
            } else if let Some(comma) = rest.as_bytes()[..=max_member_len]
                .iter()
                .position(|&b| b == b',')
            {
                parse_member(&rest[..comma], &mut pairs);
                consumed_bytes += sep + comma;
                pos += comma + 1;
            } else {
                break 'headers;
            }
        }
    }

    Baggage::from_unique_pairs(pairs)
}

fn trim_http_ows(input: &str) -> &str {
    input.trim_matches(|c| matches!(c, ' ' | '\t'))
}

fn parse_member<'a>(member: &'a str, pairs: &mut Vec<(&'a str, Cow<'a, str>)>) {
    let entry = trim_http_ows(member.split(';').next().unwrap_or_default());
    let Some((raw_key, raw_value)) = entry.split_once('=') else {
        return;
    };
    let key = trim_http_ows(raw_key);
    if !is_valid_key(key.as_bytes()) {
        return;
    }
    if let Some(existing) = pairs.iter_mut().find(|(k, _)| *k == key) {
        existing.1 = percent_decode(trim_http_ows(raw_value));
    } else if pairs.len() < MAX_BAGGAGE_ENTRIES {
        pairs.push((key, percent_decode(trim_http_ows(raw_value))));
    }
}

const fn is_valid_key_byte(byte: u8) -> bool {
    byte.is_ascii_graphic()
        && !matches!(
            byte,
            b'(' | b')'
                | b','
                | b'/'
                | b':'
                | b';'
                | b'<'
                | b'='
                | b'>'
                | b'?'
                | b'@'
                | b'['
                | b'\\'
                | b']'
                | b'{'
                | b'}'
                | b'"'
        )
}

fn is_valid_key(key: &[u8]) -> bool {
    !key.is_empty() && key.iter().copied().all(is_valid_key_byte)
}

const fn is_unescaped_value_byte(byte: u8) -> bool {
    byte.is_ascii_graphic() && !matches!(byte, b'"' | b',' | b';' | b'\\' | b'%')
}

fn percent_encoded_len(input: &str) -> usize {
    input
        .bytes()
        .map(|byte| if is_unescaped_value_byte(byte) { 1 } else { 3 })
        .sum()
}

fn percent_encode(input: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let bytes = input.as_bytes();
    let mut chunk_start = 0;
    for (idx, &byte) in bytes.iter().enumerate() {
        if !is_unescaped_value_byte(byte) {
            if chunk_start < idx {
                out.push_str(&input[chunk_start..idx]);
            }
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
            chunk_start = idx + 1;
        }
    }
    if chunk_start < bytes.len() {
        out.push_str(&input[chunk_start..]);
    }
}

fn percent_decode(input: &str) -> Cow<'_, str> {
    let bytes = input.as_bytes();
    let mut scan = 0;
    let first_escape = loop {
        let Some(rel) = bytes[scan..].iter().position(|&b| b == b'%') else {
            return Cow::Borrowed(input);
        };
        let pos = scan + rel;
        if pos + 2 < bytes.len()
            && hex_val(bytes[pos + 1]).is_some()
            && hex_val(bytes[pos + 2]).is_some()
        {
            break pos;
        }
        scan = pos + 1;
    };
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(&bytes[..first_escape]);
    let mut idx = first_escape;
    while idx < bytes.len() {
        if bytes[idx] == b'%'
            && idx + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[idx + 1]), hex_val(bytes[idx + 2]))
        {
            out.push((hi << 4) | lo);
            idx += 3;
            continue;
        }
        out.push(bytes[idx]);
        idx += 1;
    }
    match String::from_utf8(out) {
        Ok(s) => Cow::Owned(s),
        Err(err) => Cow::Owned(String::from_utf8_lossy(err.as_bytes()).into_owned()),
    }
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_baggage_deterministic_encode_symmetric_underscore_and_lenient_decode() {
        assert_eq!(Baggage::new().encode_baggage(), None);
        assert!(Baggage::decode_baggage(std::iter::empty()).is_empty());

        let baggage = Baggage::new()
            .with("tenant_id", "acme")
            .with("request_id", "req-1")
            .with("note", "a,b;c %20 中文")
            .with("_internal", "keep-me")
            .with("bad key", "ignored");
        let encoded = baggage.encode_baggage().expect("baggage encoded");
        assert!(encoded.starts_with("_internal=keep-me,note="));
        assert!(!encoded.contains("bad key"));

        let decoded = Baggage::decode_baggage([
            encoded.as_str(),
            "tenant_id=override;ttl=60;extra=1, bad_member, extra=val%3D1, _custom=yes;p=1",
        ]);
        assert_eq!(decoded.get("_internal"), Some("keep-me"));
        assert_eq!(decoded.get("_custom"), Some("yes"));
        assert_eq!(decoded.get("tenant_id"), Some("override"));
        assert_eq!(decoded.get("request_id"), Some("req-1"));
        assert_eq!(decoded.get("note"), Some("a,b;c %20 中文"));
        assert_eq!(decoded.get("extra"), Some("val=1"));
        assert_eq!(decoded.get("bad key"), None);
    }

    #[test]
    fn test_encode_skips_oversized_entries_and_caps_emitted_count() {
        let huge = "x".repeat(MAX_BAGGAGE_BYTES);
        assert_eq!(Baggage::new().encode_baggage(), None);
        assert!(Baggage::decode_baggage(std::iter::empty()).is_empty());

        let baggage = Baggage::new()
            .with("a_huge", &huge)
            .with("b_small", "ok")
            .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736");
        let encoded = baggage.encode_baggage().expect("smaller keys still encode");
        assert_eq!(
            encoded,
            "b_small=ok,trace_id=4bf92f3577b34da6a3ce929d0e0e4736"
        );

        // Via public `Baggage::with` (capped at 64 stored entries), an oversized entry is skipped
        // on encode while all 63 remaining valid keys are emitted.
        let mut public_many = Baggage::new().with("a_huge", &huge);
        for i in 0..(MAX_BAGGAGE_ENTRIES - 1) {
            public_many = public_many.with(format!("k{i:02}"), i);
        }
        assert_eq!(public_many.len(), MAX_BAGGAGE_ENTRIES);
        let encoded_public = public_many.encode_baggage().expect("63 entries encoded");
        assert_eq!(encoded_public.split(',').count(), MAX_BAGGAGE_ENTRIES - 1);
        assert!(!encoded_public.contains("a_huge"));
        assert!(encoded_public.contains("k00=0"));
        assert!(encoded_public.contains("k62=62"));

        // Direct check on `wire::encode`'s own 64-emitted-entry loop cap after skipping an earlier
        // oversized entry.
        let mut owned_pairs = Vec::with_capacity(71);
        owned_pairs.push(("a_huge".to_owned(), huge));
        for i in 0..70usize {
            owned_pairs.push((format!("k{i:02}"), i.to_string()));
        }
        let raw_pairs: Vec<(&str, Cow<'_, str>)> = owned_pairs
            .iter()
            .map(|(k, v)| (k.as_str(), Cow::Borrowed(v.as_str())))
            .collect();
        let many = Baggage::from_unique_pairs(raw_pairs);
        let encoded_many = many.encode_baggage().expect("64 entries encoded");
        assert_eq!(encoded_many.split(',').count(), MAX_BAGGAGE_ENTRIES);
        assert!(!encoded_many.contains("a_huge"));
        assert!(encoded_many.contains("k63=63"));
        assert!(!encoded_many.contains("k64=64"));

        // An entry whose percent-encoded form exceeds MAX_BAGGAGE_BYTES is skipped even when its
        // raw byte length is smaller than MAX_BAGGAGE_BYTES.
        let spaces = " ".repeat(4000);
        let baggage_percent = Baggage::new().with("a_spaces", &spaces).with("z_keep", "1");
        assert_eq!(
            baggage_percent.encode_baggage().as_deref(),
            Some("z_keep=1")
        );

        // Single exact 8192-byte entry fits; 8193-byte entry alone yields None.
        let exact = Baggage::new().with("a", "x".repeat(MAX_BAGGAGE_BYTES - 2));
        assert_eq!(exact.encode_baggage().unwrap().len(), MAX_BAGGAGE_BYTES);
        let over = Baggage::new().with("a", "x".repeat(MAX_BAGGAGE_BYTES - 1));
        assert_eq!(over.encode_baggage(), None);
    }

    #[test]
    fn test_decode_enforces_byte_and_entry_budgets_per_member() {
        // Oversized single header still decodes all valid members within the first 8192 bytes and
        // ignores any member cut across the boundary without panicking on multi-byte UTF-8.
        let pad_ascii = "p".repeat(MAX_BAGGAGE_BYTES);
        let oversized = format!("tenant_id=acme,request_id=req-1,pad={pad_ascii},after=dropped");
        let decoded = Baggage::decode_baggage([oversized.as_str()]);
        assert_eq!(decoded.get("tenant_id"), Some("acme"));
        assert_eq!(decoded.get("request_id"), Some("req-1"));
        assert_eq!(decoded.get("pad"), None);
        assert_eq!(decoded.get("after"), None);

        let pad_utf8 = "中".repeat(3000);
        let oversized_utf8 = format!("a=1,wide={pad_utf8}");
        let decoded_utf8 = Baggage::decode_baggage([oversized_utf8.as_str()]);
        assert_eq!(decoded_utf8.get("a"), Some("1"));
        assert_eq!(decoded_utf8.get("wide"), None);

        // Exact 8192-byte prefix member is accepted while a trailing member past byte 8192 is not.
        let exact_val = "x".repeat(MAX_BAGGAGE_BYTES - "a=1,b=".len());
        let exact_header = format!("a=1,b={exact_val},c=3");
        let decoded_exact = Baggage::decode_baggage([exact_header.as_str()]);
        assert_eq!(decoded_exact.get("a"), Some("1"));
        assert_eq!(decoded_exact.get("b"), Some(exact_val.as_str()));
        assert_eq!(decoded_exact.get("c"), None);

        // Byte budget spans multiple header lines while still decoding complete prefix members of
        // the second header.
        let h1 = format!("h1={}", "a".repeat(4093));
        assert_eq!(h1.len(), 4096);
        let h2 = format!("h2=ok,overflow={}", "b".repeat(5000));
        let multi = Baggage::decode_baggage([h1.as_str(), h2.as_str()]);
        assert_eq!(multi.get("h1").map(str::len), Some(4093));
        assert_eq!(multi.get("h2"), Some("ok"));
        assert_eq!(multi.get("overflow"), None);

        // Multi-header decode charges 1 virtual comma byte between headers and bounds empty-header
        // iterators cleanly.
        let near_cap = format!("a={}", "x".repeat(MAX_BAGGAGE_BYTES - 5)); // 8189 bytes
        assert_eq!(near_cap.len(), MAX_BAGGAGE_BYTES - 3);
        let over_by_one = Baggage::decode_baggage([near_cap.as_str(), "b=1"]);
        assert_eq!(
            over_by_one.get("a").map(str::len),
            Some(MAX_BAGGAGE_BYTES - 5)
        );
        assert_eq!(over_by_one.get("b"), None);

        let exact_fit = Baggage::decode_baggage([near_cap.as_str(), "b="]);
        assert_eq!(exact_fit.get("b"), Some(""));

        let empty_iter = std::iter::repeat("");
        assert!(Baggage::decode_baggage(empty_iter).is_empty());

        // Valid RFC 9110 keys longer than 64 bytes round-trip as long as they fit the 8 KiB budget.
        let long_key = "k".repeat(65);
        let long_bag = Baggage::new().with(long_key.clone(), "ok");
        let encoded_long = long_bag.encode_baggage().expect("65-byte key encodes");
        let decoded_long = Baggage::decode_baggage([encoded_long.as_str()]);
        assert_eq!(decoded_long.get(&long_key), Some("ok"));

        // Entry cap limits distinct keys to 64 while still allowing last-entry-wins updates to
        // existing keys.
        let mut members: Vec<String> = (0..70usize).map(|i| format!("k{i:02}={i}")).collect();
        members.push("k00=updated".to_owned());
        let capped = Baggage::decode_baggage([members.join(",").as_str()]);
        assert_eq!(capped.len(), MAX_BAGGAGE_ENTRIES);
        assert_eq!(capped.get("k00"), Some("updated"));
        assert_eq!(capped.get("k63"), Some("63"));
        assert_eq!(capped.get("k64"), None);
    }

    #[test]
    fn test_percent_decode_borrows_unescaped_and_handles_invalid_escapes_and_utf8() {
        assert!(matches!(
            percent_decode("plain-value"),
            Cow::Borrowed("plain-value")
        ));
        assert!(matches!(percent_decode("100%"), Cow::Borrowed("100%")));
        assert!(matches!(percent_decode("%ZZ%2"), Cow::Borrowed("%ZZ%2")));

        let decoded = Baggage::decode_baggage([
            "plain=acme,literal_pct=100%25,bad_pct=100%ZZ%2,bad_utf8=a%FFb,mixed=x%20%E4%B8%AD%2",
        ]);
        assert_eq!(decoded.get("plain"), Some("acme"));
        assert_eq!(decoded.get("literal_pct"), Some("100%"));
        assert_eq!(decoded.get("bad_pct"), Some("100%ZZ%2"));
        assert_eq!(decoded.get("bad_utf8"), Some("a\u{FFFD}b"));
        assert_eq!(decoded.get("mixed"), Some("x 中%2"));
    }
}
