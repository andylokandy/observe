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

use std::io::Read as _;
use std::time::Duration;

use flate2::read::GzDecoder;
use observe::Emitter;
use observe::Level;
use observe::MemorySink;
use observe_otel::Compression;
use observe_otel::OtlpSink;
use observe_otel::OtlpSinkConfig;
use observe_tracing::TracingBridge;
use observe_w3c::Propagator;
use prost::Message;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::net::TcpListener;

#[derive(Message)]
struct Request {
    #[prost(message, repeated, tag = "1")]
    resources: Vec<ResourceLogs>,
}

#[derive(Message)]
struct ResourceLogs {
    #[prost(message, repeated, tag = "2")]
    scopes: Vec<ScopeLogs>,
}

#[derive(Message)]
struct ScopeLogs {
    #[prost(message, repeated, tag = "2")]
    records: Vec<Record>,
}

#[derive(Message)]
struct Record {
    #[prost(string, tag = "3")]
    severity: String,
    #[prost(bytes = "vec", tag = "9")]
    trace_id: Vec<u8>,
    #[prost(string, tag = "12")]
    name: String,
}

async fn collect(listener: TcpListener) -> Vec<Record> {
    let (stream, _) = listener.accept().await.unwrap();
    let mut io = BufReader::new(stream);
    let mut line = String::new();
    io.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("POST /v1/logs "));
    let mut size = None;
    loop {
        line.clear();
        assert!(io.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            size = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut compressed = vec![0; size.unwrap()];
    io.read_exact(&mut compressed).await.unwrap();
    let mut raw = Vec::new();
    GzDecoder::new(&compressed[..])
        .read_to_end(&mut raw)
        .unwrap();
    let mut request = Request::decode(raw.as_slice()).unwrap();
    io.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(6)).await;
    io.get_mut().write_all(b"0\r\n\r\n").await.unwrap();
    let records = std::mem::take(&mut request.resources[0].scopes[0].records);
    tokio::time::sleep(Duration::from_millis(20)).await;
    records
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    TracingBridge::new()
        .with_max_level(Level::Debug)
        .install()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let collector = tokio::spawn(collect(listener));
    let config = OtlpSinkConfig::new(format!("http://{addr}"))
        .compression(Compression::Gzip)
        .max_retries(0)
        .request_timeout(Duration::from_secs(3));
    let sink = OtlpSink::spawn(config).unwrap();
    let diagnostics = MemorySink::new();
    let emitter = Emitter::builder()
        .resource("service", "ingest")
        .events(sink.clone())
        .logs(Level::Debug, (diagnostics.clone(), sink.clone()))
        .build();
    let request = Propagator::default().with_trace_context().extract(
        &emitter.context(),
        [],
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );
    request
        .bind(async {
            tracing::debug!(name: "ingest.plan", batches = 1u64);
            observe::event!("ingest.finished", outcome = "ok", rows = 1_000u64);
            assert!(sink.flush().await);
        })
        .await;
    let records = tokio::time::timeout(Duration::from_secs(3), collector)
        .await
        .unwrap()
        .unwrap();
    sink.shutdown().await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].name, "ingest.plan");
    assert_eq!(records[0].severity, "DEBUG");
    assert_eq!(records[1].name, "ingest.finished");
    assert_eq!(records[1].severity, "");
    assert_eq!(records[1].trace_id.len(), 16);
    assert_eq!(diagnostics.take().len(), 1);
    assert_eq!((sink.stats().delivered, sink.stats().dropped), (2, 0));
    for record in records {
        println!("{record:?}");
    }
}
