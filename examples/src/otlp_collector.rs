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

//! End-to-end OpenTelemetry OTLP/HTTP binary Protobuf (`POST /v1/logs`) batch export with
//! [`Compression::Gzip`] against a local TCP collector stub.
//!
//! Run with:
//! ```shell
//! cargo run --example otlp_collector
//! ```

use std::io::Read as _;
use std::io::Write as _;
use std::net::TcpListener;
use std::time::Duration;

use flate2::read::GzDecoder;
use observe::Baggage;
use observe::Emitter;
use observe::attach_baggage;
use observe_otel::Compression;
use observe_otel::OtlpSink;
use observe_otel::OtlpSinkConfig;

fn read_varint(buf: &[u8], pos: &mut usize) -> u64 {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        let b = buf[*pos];
        *pos += 1;
        out |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return out;
        }
        shift += 7;
    }
}

fn decode_fields(buf: &[u8]) -> Vec<(u32, u8, &[u8])> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < buf.len() {
        let tag = read_varint(buf, &mut pos);
        let field = (tag >> 3) as u32;
        let wt = (tag & 0x07) as u8;
        match wt {
            0 => {
                let start = pos;
                let _ = read_varint(buf, &mut pos);
                out.push((field, wt, &buf[start..pos]));
            }
            1 => {
                out.push((field, wt, &buf[pos..pos + 8]));
                pos += 8;
            }
            2 => {
                let len = read_varint(buf, &mut pos) as usize;
                out.push((field, wt, &buf[pos..pos + len]));
                pos += len;
            }
            5 => {
                out.push((field, wt, &buf[pos..pos + 4]));
                pos += 4;
            }
            other => panic!("unexpected protobuf wire type {other}"),
        }
    }
    out
}

fn format_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn header_value<'a>(headers: &'a str, target: &str) -> Option<&'a str> {
    headers.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case(target).then(|| v.trim())
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind local OTLP collector");
    let addr = listener.local_addr().unwrap();

    let collector = std::thread::spawn(move || {
        // Expect 1 gzip-compressed `POST /v1/logs` OTLP Protobuf batch containing 3 causal
        // `ingest.batch_finished` events and 1 `ingest.snapshot` periodic snapshot event.
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp).unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let request_line = headers.lines().next().unwrap_or("");
        assert!(
            request_line.starts_with("POST /v1/logs "),
            "unexpected OTLP request: {request_line}"
        );
        assert_eq!(
            header_value(&headers, "content-type"),
            Some("application/x-protobuf")
        );
        assert_eq!(header_value(&headers, "content-encoding"), Some("gzip"));
        assert_eq!(
            header_value(&headers, "authorization"),
            Some("Bearer demo-token")
        );

        let content_length: usize = header_value(&headers, "content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        while buf.len() - header_end < content_length {
            let n = stream.read(&mut tmp).unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&tmp[..n]);
        }

        let compressed = &buf[header_end..header_end + content_length];
        let mut dec = GzDecoder::new(compressed);
        let mut raw = Vec::new();
        dec.read_to_end(&mut raw).expect("decode gzip OTLP batch");

        let top = decode_fields(&raw);
        let rl = decode_fields(top[0].2);
        let sl = decode_fields(rl.iter().find(|f| f.0 == 2).unwrap().2);
        let records: Vec<_> = sl.iter().filter(|f| f.0 == 2).collect();
        println!(
            "OTLP /v1/logs accepted {} log record(s) ({} bytes gzip vs {} bytes Protobuf)",
            records.len(),
            compressed.len(),
            raw.len(),
        );
        assert_eq!(records.len(), 4);

        let mut decoded_names = Vec::with_capacity(records.len());
        for (idx, rec) in records.into_iter().enumerate() {
            let fields = decode_fields(rec.2);
            let sev = fields
                .iter()
                .find(|f| f.0 == 3)
                .map_or("-", |f| std::str::from_utf8(f.2).unwrap());
            let name = fields
                .iter()
                .find(|f| f.0 == 12)
                .map_or("-", |f| std::str::from_utf8(f.2).unwrap());
            let flags = fields
                .iter()
                .find(|f| f.0 == 8)
                .map_or(0, |f| u32::from_le_bytes(f.2.try_into().unwrap()));
            let trace_id = fields
                .iter()
                .find(|f| f.0 == 9)
                .map_or_else(|| "-".to_owned(), |f| format_hex(f.2));
            let body = fields
                .iter()
                .find(|f| f.0 == 5)
                .and_then(|f| decode_fields(f.2).into_iter().find(|a| a.0 == 1))
                .map_or("-", |f| std::str::from_utf8(f.2).unwrap());
            let attr_count = fields.iter().filter(|f| f.0 == 6).count();
            println!(
                "  [{sev}] {name} flags={flags} trace_id={trace_id} body={body:?} attrs={attr_count}"
            );

            if idx < 3 {
                assert_eq!(name, "ingest.batch_finished");
                assert_eq!(flags, 0);
                assert_eq!(trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
            } else {
                assert_eq!(name, "ingest.snapshot");
                assert_eq!(flags, 0);
                assert_eq!(trace_id, "-");
                assert_eq!(attr_count, 5);
            }
            decoded_names.push(name.to_owned());
        }
        assert_eq!(
            decoded_names,
            vec![
                "ingest.batch_finished",
                "ingest.batch_finished",
                "ingest.batch_finished",
                "ingest.snapshot",
            ]
        );

        let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        stream.write_all(resp.as_bytes()).unwrap();
        stream.flush().unwrap();
    });

    let cfg = OtlpSinkConfig::new(format!("http://{addr}"))
        .header("Authorization", "Bearer demo-token")
        .compression(Compression::Gzip)
        .push_interval(Duration::from_secs(60));
    println!("Configured sink: {cfg:?}");

    let sink = OtlpSink::spawn(cfg).expect("init OtlpSink");
    let emitter = Emitter::new(sink.clone())
        .with_resource("service", "ingestor")
        .with_resource("instance_id", "edge-0");
    {
        let _em = emitter.attach();
        let tp =
            observe::TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                .expect("valid W3C traceparent");
        let _bag = attach_baggage(
            Baggage::new()
                .with("tenant_id", "acme")
                .with("request_id", "req-otlp-1")
                .with("trace_id", tp.trace_id()),
        );
        for batch in 0..3u64 {
            let duration_s = 0.005 + (batch as f64) * 0.003;
            observe::info!(
                "ingest.batch_finished",
                batch = batch,
                rows = 1_000u64,
                duration_s = duration_s,
                message = format_args!("ingested batch {batch}"),
            );
        }

        // Periodic component snapshot event carrying window deltas alongside `elapsed_s`, emitted
        // inside `emitter.scope()` for guaranteed `Baggage` isolation.
        {
            let _snap_scope = emitter.scope().attach();
            observe::info!(
                "ingest.snapshot",
                op = "write",
                elapsed_s = 1.0f64,
                batches = 3u64,
                rows = 3_000u64,
                tx_bytes = 12_288u64,
            );
        }
    }

    assert!(sink.flush().await);
    sink.shutdown().await;
    collector.join().unwrap();
    let stats = sink.stats();
    assert_eq!(stats.delivered, 4);
    assert_eq!(stats.dropped, 0);
}
