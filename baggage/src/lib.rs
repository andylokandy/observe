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

#![cfg_attr(docsrs, feature(doc_cfg))]

//! Zero-dependency W3C Baggage (`https://www.w3.org/TR/baggage/`) data model and HTTP wire codec.
//!
//! Provides an immutable, reference-counted [`Baggage`] map (`Map<Str, Str>`) with deterministic
//! W3C `baggage` HTTP header encoding and lenient fail-open decoding ([`Baggage::encode_baggage`],
//! [`Baggage::decode_baggage`]).
//!
//! # W3C Baggage Subset Contract
//!
//! This crate implements a deliberately streamlined W3C Baggage subset designed for controlled
//! internal trust boundaries rather than lossless relay of arbitrary third-party headers:
//!
//! - **64-entry cap:** Distinct entries are capped at [`Baggage::MAX_ENTRIES`] (`64`) across
//!   construction, deserialization, encoding, and decoding—intentionally stricter than the W3C
//!   Baggage specification's 180-member recommendation—while retaining the standard
//!   [`Baggage::MAX_BYTES`] (`8192`) total wire byte budget.
//! - **Lossy `;property` stripping:** [`Baggage::decode_baggage`] strips optional `;property`
//!   metadata from incoming members and [`Baggage::encode_baggage`] never emits properties,
//!   providing best-effort lossy interoperability with general W3C Baggage peers.
//! - **No implicit key filtering:** Keys carry no built-in scope prefixes; ingress gateways and
//!   outbound RPC boundaries decide which entries enter or cross the wire.

mod baggage;
pub use self::baggage::Baggage;

mod wire;
