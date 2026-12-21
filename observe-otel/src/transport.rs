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

use std::io::Write as _;
use std::time::Duration;

use flate2::write::GzEncoder;
use observe::Emitter;
use observe::Timestamp;
use reqwest::Client;
use reqwest::Url;
use reqwest::header::CONTENT_ENCODING as CONTENT_ENCODING_HEADER;
use reqwest::header::CONTENT_TYPE as CONTENT_TYPE_HEADER;
use reqwest::header::HeaderMap;
use reqwest::header::RETRY_AFTER;

use crate::config::CONTENT_ENCODING_GZIP;
use crate::config::CONTENT_TYPE_PROTOBUF;
use crate::config::Compression;
use crate::config::redact_url;
use crate::encode::BatchAck;
use crate::encode::parse_otlp_response;
use crate::encode::sanitize_diagnostic_snippet;

const MAX_ACK_BODY_BYTES: usize = 16 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 512;
const INITIAL_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(2);
const GZIP_BLOCKING_THRESHOLD_BYTES: usize = 4 * 1024;
pub(crate) const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);

pub(crate) struct LogsEndpoint {
    pub url: String,
    pub redacted_url: String,
    pub has_query: bool,
    pub headers: HeaderMap,
    pub compression: Compression,
    pub request_timeout: Duration,
    pub apply_builder_timeout: bool,
}

impl LogsEndpoint {
    pub(crate) fn new(
        url: String,
        headers: HeaderMap,
        compression: Compression,
        request_timeout: Duration,
        apply_builder_timeout: bool,
    ) -> Self {
        let redacted_url = redact_url(&url);
        let has_query = Url::parse(&url).is_ok_and(|u| u.query().is_some());
        Self {
            url,
            redacted_url,
            has_query,
            headers,
            compression,
            request_timeout,
            apply_builder_timeout,
        }
    }
}

pub(crate) struct TransportContext<'a> {
    pub client: &'a Client,
    pub endpoint: &'a LogsEndpoint,
    pub max_retries: usize,
    pub shutdown_drain_timeout: Duration,
}

pub(crate) fn is_otlp_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 502 | 503 | 504)
}

pub(crate) fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(Duration::from_secs(secs).min(MAX_RETRY_AFTER));
    }
    let date = httpdate::parse_http_date(raw).ok()?;
    let delay = date
        .duration_since(std::time::SystemTime::now())
        .unwrap_or(Duration::ZERO);
    Some(delay.min(MAX_RETRY_AFTER))
}

enum SendFailure {
    Permanent(String),
    Transient {
        reason: String,
        retry_after: Option<Duration>,
    },
}

fn prepare_payload(
    batch: Vec<u8>,
    compression: Compression,
) -> Result<(Vec<u8>, Option<&'static str>), String> {
    match compression {
        Compression::None => Ok((batch, None)),
        Compression::Gzip => {
            let mut encoder = GzEncoder::new(
                Vec::with_capacity((batch.len() / 3).max(256)),
                flate2::Compression::fast(),
            );
            encoder
                .write_all(&batch)
                .map_err(|err| format!("failed to gzip-compress OTLP batch: {err}"))?;
            let compressed = encoder
                .finish()
                .map_err(|err| format!("failed to finish gzip OTLP batch: {err}"))?;
            Ok((compressed, Some(CONTENT_ENCODING_GZIP)))
        }
    }
}

fn compute_retry_delay(
    attempt: usize,
    retry_after: Option<Duration>,
    expected_rows: usize,
) -> Duration {
    if let Some(delay) = retry_after {
        return delay;
    }
    let factor = 1u64
        .checked_shl((attempt.min(4) * 2) as u32)
        .unwrap_or(u64::MAX);
    let cap_ms = MAX_RETRY_BACKOFF.as_millis() as u64;
    let base_ms = (INITIAL_RETRY_BACKOFF.as_millis() as u64)
        .saturating_mul(factor)
        .min(cap_ms);
    let jitter_bound = (base_ms / 4).max(1);
    let jitter_seed = (expected_rows as u64).wrapping_mul(0x9e3779b97f4a7c15)
        ^ (attempt as u64)
        ^ (Timestamp::now().as_nanosecond() as u64);
    let jitter_ms = jitter_seed % jitter_bound;
    // Subtract jitter when `base_ms` hits `MAX_RETRY_BACKOFF` so capped retries remain dispersed
    // across `[75%..100%]` of the ceiling rather than collapsing onto a deterministic spike.
    let total_ms = if base_ms.saturating_add(jitter_ms) > cap_ms {
        cap_ms.saturating_sub(jitter_ms)
    } else {
        base_ms.saturating_add(jitter_ms)
    };
    Duration::from_millis(total_ms)
}

async fn wait_backoff(
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
    delay: Duration,
) -> bool {
    if *shutdown_rx.borrow() {
        return false;
    }
    if delay.is_zero() {
        return true;
    }
    let timed_out = tokio::time::timeout(delay, shutdown_rx.wait_for(|closed| *closed))
        .await
        .is_err();
    timed_out && !*shutdown_rx.borrow()
}

async fn read_bounded_body(
    response: &mut reqwest::Response,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool), reqwest::Error> {
    let mut body = Vec::new();
    let mut truncated = false;
    while let Some(chunk) = response.chunk().await? {
        let remaining = max_bytes.saturating_sub(body.len());
        if remaining == 0 {
            truncated = true;
            break;
        }
        if chunk.len() > remaining {
            body.extend_from_slice(&chunk[..remaining]);
            truncated = true;
            break;
        }
        body.extend_from_slice(&chunk);
    }
    Ok((body, truncated))
}

fn has_protobuf_content_type(headers: &HeaderMap) -> bool {
    let Some(raw) = headers
        .get(CONTENT_TYPE_HEADER)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let media_type = raw.split(';').next().unwrap_or("").trim();
    media_type.eq_ignore_ascii_case(CONTENT_TYPE_PROTOBUF)
        || media_type.eq_ignore_ascii_case("application/protobuf")
}

fn deadline_after(duration: Duration) -> tokio::time::Instant {
    const MAX_TOKIO_TIMEOUT: Duration = Duration::from_secs(365 * 86_400);
    let capped = duration.min(MAX_TOKIO_TIMEOUT);
    tokio::time::Instant::now()
        .checked_add(capped)
        .unwrap_or_else(tokio::time::Instant::now)
}

async fn send_attempt(
    endpoint: &LogsEndpoint,
    req: reqwest::RequestBuilder,
    expected_records: usize,
    deadline: tokio::time::Instant,
    timeout_label: Duration,
) -> Result<BatchAck, SendFailure> {
    let mut response = match tokio::time::timeout_at(deadline, req.send()).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            return Err(SendFailure::Transient {
                reason: err.without_url().to_string(),
                retry_after: None,
            });
        }
        Err(_) => {
            return Err(SendFailure::Transient {
                reason: format!("OTLP request timed out after {timeout_label:?}"),
                retry_after: None,
            });
        }
    };
    let status = response.status().as_u16();
    let retry_after = parse_retry_after(response.headers());
    let is_retryable = is_otlp_retryable_status(status);
    let limit = if status == 200 {
        MAX_ACK_BODY_BYTES
    } else {
        MAX_ERROR_BODY_BYTES
    };
    let (body, truncated) =
        match tokio::time::timeout_at(deadline, read_bounded_body(&mut response, limit)).await {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                let reason = format!(
                    "failed to read OTLP response ({status}): {}",
                    err.without_url()
                );
                return Err(if is_retryable {
                    SendFailure::Transient {
                        reason,
                        retry_after,
                    }
                } else {
                    SendFailure::Permanent(reason)
                });
            }
            Err(_) => {
                // Once response headers are received, preserve permanent status classification
                // (for example HTTP 400) even when the response body stalls past the deadline.
                let reason = format!(
                    "timed out reading OTLP response body ({status}) after {timeout_label:?}"
                );
                return Err(if is_retryable {
                    SendFailure::Transient {
                        reason,
                        retry_after,
                    }
                } else {
                    SendFailure::Permanent(reason)
                });
            }
        };
    if is_retryable {
        let reason = if endpoint.has_query {
            format!("unexpected status {status}")
        } else {
            let snippet = sanitize_diagnostic_snippet(&String::from_utf8_lossy(&body), 256);
            format!("unexpected status {status}: {snippet}")
        };
        return Err(SendFailure::Transient {
            reason,
            retry_after,
        });
    }
    if status == 200 {
        if !has_protobuf_content_type(response.headers()) {
            let got = response
                .headers()
                .get(CONTENT_TYPE_HEADER)
                .and_then(|v| v.to_str().ok())
                .map_or_else(
                    || "<missing>".to_owned(),
                    |s| sanitize_diagnostic_snippet(s, 128),
                );
            return Err(SendFailure::Permanent(format!(
                "unexpected OTLP 200 response Content-Type '{got}' (expected '{CONTENT_TYPE_PROTOBUF}')"
            )));
        }
        if truncated {
            return Err(SendFailure::Permanent(format!(
                "OTLP response body exceeded {MAX_ACK_BODY_BYTES} bytes"
            )));
        }
    }
    parse_otlp_response(status, &body, expected_records, endpoint.has_query)
        .map_err(SendFailure::Permanent)
}

pub(crate) enum SendOutcome {
    Delivered(BatchAck),
    Failed(String),
    ShutdownCancelled(Option<String>),
}

async fn prepare_payload_async(
    batch: Vec<u8>,
    compression: Compression,
    request_timeout: Duration,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
    drain_limit: Duration,
    remaining_shutdown_budget: &mut impl FnMut() -> Option<Duration>,
) -> Result<(Vec<u8>, Option<&'static str>), Option<String>> {
    if compression == Compression::Gzip && batch.len() >= GZIP_BLOCKING_THRESHOLD_BYTES {
        let mut handle = tokio::task::spawn_blocking(move || {
            let _noop = Emitter::noop().attach();
            prepare_payload(batch, compression)
        });
        let joined = if let Some(rem) = remaining_shutdown_budget() {
            if rem.is_zero() {
                handle.abort();
                return Err(None);
            }
            match tokio::time::timeout(rem, &mut handle).await {
                Ok(res) => res,
                Err(_) => {
                    handle.abort();
                    return Err(None);
                }
            }
        } else {
            let mut req_timeout = std::pin::pin!(tokio::time::sleep(request_timeout));
            let mut shutdown_fut = std::pin::pin!(async {
                let _ = shutdown_rx.wait_for(|closed| *closed).await;
                let rem = remaining_shutdown_budget().unwrap_or(drain_limit);
                if !rem.is_zero() {
                    tokio::time::sleep(rem).await;
                }
            });
            enum RaceOutcome<T> {
                Done(T),
                RequestTimedOut,
                ShutdownExpired,
            }
            let raced = std::future::poll_fn(|cx| {
                use std::future::Future as _;
                use std::pin::Pin;
                use std::task::Poll;

                if let Poll::Ready(res) = Pin::new(&mut handle).poll(cx) {
                    return Poll::Ready(RaceOutcome::Done(res));
                }
                if shutdown_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(RaceOutcome::ShutdownExpired);
                }
                if req_timeout.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(RaceOutcome::RequestTimedOut);
                }
                Poll::Pending
            })
            .await;
            match raced {
                RaceOutcome::Done(res) => res,
                RaceOutcome::ShutdownExpired => {
                    handle.abort();
                    return Err(None);
                }
                RaceOutcome::RequestTimedOut => {
                    handle.abort();
                    return Err(Some(format!(
                        "OTLP gzip compression timed out after {request_timeout:?}"
                    )));
                }
            }
        };
        match joined {
            Ok(Ok(prepared)) => Ok(prepared),
            Ok(Err(err)) => Err(Some(err)),
            Err(err) => Err(Some(format!("gzip compression task failed: {err}"))),
        }
    } else {
        prepare_payload(batch, compression).map_err(Some)
    }
}

/// Compresses and delivers one OTLP Protobuf logs batch with bounded retries and shutdown-deadline
/// cancellation.
pub(crate) async fn send_batch(
    ctx: TransportContext<'_>,
    batch: Vec<u8>,
    expected_records: usize,
    allow_retry: bool,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
    mut remaining_shutdown_budget: impl FnMut() -> Option<Duration>,
) -> SendOutcome {
    let endpoint = ctx.endpoint;
    if remaining_shutdown_budget().is_some_and(|rem| rem.is_zero()) {
        return SendOutcome::ShutdownCancelled(None);
    }

    let (payload, content_encoding) = match prepare_payload_async(
        batch,
        endpoint.compression,
        endpoint.request_timeout,
        shutdown_rx,
        ctx.shutdown_drain_timeout,
        &mut remaining_shutdown_budget,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(Some(err)) => return SendOutcome::Failed(err),
        Err(None) => return SendOutcome::ShutdownCancelled(None),
    };

    // Re-sample the absolute shutdown deadline AFTER payload compression so compression time
    // counts against `shutdown_drain_timeout` and never starts a request past the deadline.
    let shutdown_timeout = match remaining_shutdown_budget() {
        Some(rem) if rem.is_zero() => return SendOutcome::ShutdownCancelled(None),
        Some(rem) => Some(rem.min(endpoint.request_timeout)),
        None => None,
    };

    let mut builder = ctx.client.post(endpoint.url.clone());
    if !endpoint.headers.is_empty() {
        builder = builder.headers(endpoint.headers.clone());
    }
    builder = builder.header(CONTENT_TYPE_HEADER, CONTENT_TYPE_PROTOBUF);
    if let Some(encoding) = content_encoding {
        builder = builder.header(CONTENT_ENCODING_HEADER, encoding);
    }
    // Never install a per-request `reqwest` timeout on a custom `Client` unless the caller
    // explicitly configured `request_timeout` (calling `RequestBuilder::timeout` replaces any
    // shorter timeout configured on the custom `Client`); enforce shutdown and fallback deadlines
    // externally via `tokio::time::timeout_at` instead.
    if endpoint.apply_builder_timeout {
        builder = builder.timeout(shutdown_timeout.unwrap_or(endpoint.request_timeout));
    }
    let mut req_builder = Some(builder.body(payload));

    let max_attempts = if allow_retry && shutdown_timeout.is_none() {
        ctx.max_retries.saturating_add(1)
    } else {
        1
    };
    for attempt in 0..max_attempts {
        let req = if attempt + 1 == max_attempts {
            let Some(last_req) = req_builder.take() else {
                return SendOutcome::ShutdownCancelled(None);
            };
            last_req
        } else {
            let Some(cloned) = req_builder
                .as_ref()
                .and_then(reqwest::RequestBuilder::try_clone)
            else {
                return SendOutcome::Failed(format!(
                    "failed to clone buffered OTLP request for {}",
                    endpoint.redacted_url
                ));
            };
            cloned
        };

        let drain_limit = ctx.shutdown_drain_timeout;
        let attempt_res = if let Some(timeout) = shutdown_timeout {
            let effective = remaining_shutdown_budget()
                .map_or(timeout, |rem| rem.min(endpoint.request_timeout));
            if effective.is_zero() {
                return SendOutcome::ShutdownCancelled(None);
            }
            let res = send_attempt(
                endpoint,
                req,
                expected_records,
                deadline_after(effective),
                effective,
            )
            .await;
            if res.is_err() && remaining_shutdown_budget().is_some_and(|rem| rem.is_zero()) {
                return SendOutcome::ShutdownCancelled(Some(format!(
                    "failed to export OTLP logs to {}: in-flight OTLP request aborted after shutdown deadline ({drain_limit:?})",
                    endpoint.redacted_url
                )));
            }
            res
        } else {
            let req_limit = endpoint.request_timeout;
            let mut attempt_fut = std::pin::pin!(send_attempt(
                endpoint,
                req,
                expected_records,
                deadline_after(req_limit),
                req_limit,
            ));
            let mut shutdown_fut = std::pin::pin!(async {
                let _ = shutdown_rx.wait_for(|closed| *closed).await;
                let rem = remaining_shutdown_budget().unwrap_or(drain_limit);
                if !rem.is_zero() {
                    tokio::time::sleep(rem).await;
                }
            });
            let raced = std::future::poll_fn(|cx| {
                use std::future::Future as _;
                use std::task::Poll;

                if let Poll::Ready(res) = attempt_fut.as_mut().poll(cx) {
                    return Poll::Ready(Some(res));
                }
                if shutdown_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                Poll::Pending
            })
            .await;
            let Some(res) = raced else {
                return SendOutcome::ShutdownCancelled(Some(format!(
                    "failed to export OTLP logs to {}: in-flight OTLP request aborted after shutdown deadline ({drain_limit:?})",
                    endpoint.redacted_url
                )));
            };
            res
        };

        match attempt_res {
            Ok(ack) => return SendOutcome::Delivered(ack),
            Err(SendFailure::Permanent(reason)) => {
                let msg = format!(
                    "failed to export OTLP logs to {}: {reason}",
                    endpoint.redacted_url
                );
                if remaining_shutdown_budget().is_some_and(|rem| rem.is_zero()) {
                    return SendOutcome::ShutdownCancelled(Some(msg));
                }
                return SendOutcome::Failed(msg);
            }
            Err(SendFailure::Transient {
                reason,
                retry_after,
            }) => {
                if attempt + 1 >= max_attempts {
                    let msg = format!(
                        "failed to export OTLP logs to {} after {max_attempts} attempt(s): {reason}",
                        endpoint.redacted_url
                    );
                    if remaining_shutdown_budget().is_some_and(|rem| rem.is_zero()) {
                        return SendOutcome::ShutdownCancelled(Some(msg));
                    }
                    return SendOutcome::Failed(msg);
                }
                let delay = compute_retry_delay(attempt, retry_after, expected_records);
                if !wait_backoff(shutdown_rx, delay).await {
                    return SendOutcome::ShutdownCancelled(None);
                }
            }
        }
    }
    SendOutcome::ShutdownCancelled(None)
}

#[cfg(test)]
mod tests {
    use reqwest::header::HeaderValue;

    use super::*;

    #[test]
    fn test_retry_status_and_retry_after_parsing() {
        for status in [408, 429, 502, 503, 504] {
            assert!(is_otlp_retryable_status(status));
        }
        for status in [400, 401, 500] {
            assert!(!is_otlp_retryable_status(status));
        }
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("10"));
        assert_eq!(parse_retry_after(&headers), Some(Duration::from_secs(10)));
        headers.insert(RETRY_AFTER, HeaderValue::from_static("999"));
        assert_eq!(parse_retry_after(&headers), Some(MAX_RETRY_AFTER));
        headers.insert(
            RETRY_AFTER,
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        );
        assert_eq!(parse_retry_after(&headers), Some(Duration::ZERO));
    }
}
