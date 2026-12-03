//! Read-only ClickHouse access for the serving layer.
//!
//! Two concerns are deliberately separated so both are testable without a
//! live database:
//! * SQL *construction* is pure ([`Sql`]) — every value is bound through
//!   `unhex(...)` for hashes or an escaped literal for prefixes, never
//!   string-concatenated from raw user input.
//! * *Transport* is a trait ([`Transport`]); the production impl talks to
//!   ClickHouse over HTTP, tests supply canned JSON.

use crate::rowbinary::{
    decode_rows, BatchAddressStatsRow, BatchHistoryRow, BatchScriptHashRow, BatchUtxoRow,
    RowBinaryDecode,
};
use crate::singleflight::Singleflight;
use rustc_hash::FxHashMap;
use serde::Deserialize;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;
use thiserror::Error;

#[derive(Debug, Clone, Error)]
pub enum StoreError {
    #[error("transport error: {0}")]
    Transport(String),
    #[error("failed to parse ClickHouse response: {0}")]
    Parse(String),
    #[error("address not found")]
    NotFound,
}

/// A minimal HTTP transport: POST the SQL, return the response body (`FORMAT JSON` or `FORMAT RowBinary`).
pub trait Transport: Send + Sync {
    fn query(&self, sql: &str) -> Result<String, StoreError>;

    /// Execute `sql` with `FORMAT RowBinary` and return raw wire bytes.
    /// Transports that do not support binary framing return `Err` by default;
    /// `ChHttpTransport` implements native binary streaming.
    fn query_row_binary(&self, _sql: &str) -> Result<Vec<u8>, StoreError> {
        Err(StoreError::Transport(
            "RowBinary not supported by this transport".into(),
        ))
    }

    /// True if this transport natively supports `query_row_binary`.
    fn supports_row_binary(&self) -> bool {
        false
    }
}

/// How long an endpoint that failed at the connection level is skipped
/// before it is retried.
const ENDPOINT_COOLDOWN_MS: u64 = 5_000;

struct Endpoint {
    url: String,
    /// Milliseconds since `ChHttpTransport::epoch` until which this endpoint
    /// is skipped; 0 = healthy.
    down_until_ms: AtomicU64,
}

/// Production transport: ClickHouse HTTP interface with `FORMAT JSON`.
///
/// Holds one or more endpoints (replicas, or the per-AZ hosts of a managed
/// service). Queries rotate round-robin; an endpoint that fails at the
/// connection level is put in a short cooldown and the query is retried on
/// the next one. HTTP error statuses are *not* retried — ClickHouse returns
/// those for query errors, which would fail identically everywhere.
pub struct ChHttpTransport {
    endpoints: Vec<Endpoint>,
    next: AtomicUsize,
    epoch: Instant,
    user: String,
    password: Option<String>,
    database: String,
    timeout_secs: u64,
    client: reqwest::blocking::Client,
}

impl ChHttpTransport {
    /// Build a transport over `hosts` (each `host` or `host:port`; a bare
    /// host uses `port`). `scheme` is `http` or `https`.
    pub fn with_endpoints(
        scheme: &str,
        hosts: &[&str],
        port: u16,
        user: &str,
        password: Option<String>,
        database: &str,
        timeout_secs: u64,
    ) -> Result<Self, StoreError> {
        if hosts.is_empty() {
            return Err(StoreError::Transport(
                "no ClickHouse hosts configured".into(),
            ));
        }
        if scheme != "http" && scheme != "https" {
            return Err(StoreError::Transport(format!(
                "unsupported scheme '{scheme}'"
            )));
        }
        // coverage-exempt — `Client::builder().build()` with default rustls settings only fails if the OS RNG or TLS backend fails at startup.
        let Ok(client) = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(timeout_secs))
            .pool_idle_timeout(std::time::Duration::from_secs(60))
            .build()
        else {
            return Err(StoreError::Transport("failed to build HTTP client".into()));
        };
        let endpoints = hosts
            .iter()
            .map(|h| Endpoint {
                url: endpoint_url(scheme, h, port),
                down_until_ms: AtomicU64::new(0),
            })
            .collect();
        Ok(ChHttpTransport {
            endpoints,
            next: AtomicUsize::new(0),
            epoch: Instant::now(),
            user: user.to_string(),
            password,
            database: database.to_string(),
            timeout_secs,
            client,
        })
    }

    /// The resolved endpoint URLs, in rotation order.
    pub fn endpoint_urls(&self) -> Vec<&str> {
        self.endpoints.iter().map(|e| e.url.as_str()).collect()
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    fn send_to_with_format(
        &self,
        url: &str,
        sql: &str,
        format_suffix: &str,
    ) -> Result<reqwest::blocking::Response, reqwest::Error> {
        let mut req = self
            .client
            .post(url)
            .header("X-ClickHouse-User", &self.user)
            .header("Accept-Encoding", "zstd")
            .query(&[
                ("database", self.database.as_str()),
                ("enable_http_compression", "1"),
            ])
            .body(format!("{sql} {format_suffix}"));
        if let Some(pw) = &self.password {
            req = req.header("X-ClickHouse-Key", pw);
        }
        req.send()
    }

    fn decode_response_bytes(resp: reqwest::blocking::Response) -> Result<(u16, Vec<u8>), StoreError> {
        let status = resp.status().as_u16();
        let is_zstd = resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|enc| enc.eq_ignore_ascii_case("zstd"));
        let raw = resp
            .bytes()
            .map_err(|e| StoreError::Transport(e.to_string()))?;
        let out = if is_zstd {
            zstd::stream::decode_all(&raw[..])
                .map_err(|e| StoreError::Transport(format!("zstd decode failed: {e}")))?
        } else {
            raw.to_vec()
        };
        Ok((status, out))
    }

    fn execute_with_failover(
        &self,
        sql: &str,
        format_suffix: &str,
    ) -> Result<reqwest::blocking::Response, StoreError> {
        let n = self.endpoints.len();
        let start = self.next.fetch_add(1, Ordering::Relaxed) % n;
        let now = self.now_ms();
        let order = (0..n)
            .map(|i| (start + i) % n)
            .filter(|&i| self.endpoints[i].down_until_ms.load(Ordering::Relaxed) <= now)
            .chain(
                (0..n)
                    .map(|i| (start + i) % n)
                    .filter(|&i| self.endpoints[i].down_until_ms.load(Ordering::Relaxed) > now),
            );
        let mut last_err = String::new();
        let mut resp = None;
        for i in order {
            let ep = &self.endpoints[i];
            match self.send_to_with_format(&ep.url, sql, format_suffix) {
                Ok(r) => {
                    ep.down_until_ms.store(0, Ordering::Relaxed);
                    resp = Some(r);
                    break;
                }
                Err(e) => {
                    ep.down_until_ms
                        .store(self.now_ms() + ENDPOINT_COOLDOWN_MS, Ordering::Relaxed);
                    last_err = format!("{}: {e} (timeout {}s)", ep.url, self.timeout_secs);
                }
            }
        }
        resp.ok_or(StoreError::Transport(last_err))
    }

    pub fn new(
        host: &str,
        port: u16,
        user: &str,
        password: Option<String>,
        timeout_secs: u64,
    ) -> Result<Self, StoreError> {
        Self::with_database(host, port, user, password, "default", timeout_secs)
    }

    /// Like [`new`](Self::new) but binds queries to a specific database. The
    /// `port` must be ClickHouse's **HTTP** port (8123 by default), not the
    /// native protocol port (9000) — this transport speaks HTTP, not the
    /// ClickHouse wire protocol.
    pub fn with_database(
        host: &str,
        port: u16,
        user: &str,
        password: Option<String>,
        database: &str,
        timeout_secs: u64,
    ) -> Result<Self, StoreError> {
        Self::with_endpoints(
            "http",
            &[host],
            port,
            user,
            password,
            database,
            timeout_secs,
        )
    }
}

fn endpoint_url(scheme: &str, host: &str, default_port: u16) -> String {
    // `host:port` overrides the default; a bracketed IPv6 literal without a
    // port (`[::1]`) or a bare host gets the default.
    let has_port = match host.rfind(':') {
        Some(i) => {
            let tail = &host[i + 1..];
            !tail.is_empty() && !tail.contains(']') && tail.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    };
    if has_port {
        format!("{scheme}://{host}/")
    } else {
        format!("{scheme}://{host}:{default_port}/")
    }
}

impl Transport for ChHttpTransport {
    fn query(&self, sql: &str) -> Result<String, StoreError> {
        let t0 = Instant::now();
        let resp = self.execute_with_failover(sql, "FORMAT JSON")?;
        let (status, bytes) = Self::decode_response_bytes(resp)?;
        let body = String::from_utf8(bytes)
            .map_err(|e| StoreError::Transport(format!("invalid UTF-8 JSON response: {e}")))?;
        if !(200..300).contains(&status) {
            return Err(StoreError::Transport(format!("HTTP {status}: {body}")));
        }
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        // coverage-exempt — slow-query diagnostic logging triggers only when ClickHouse latency >= 250ms
        if elapsed_ms >= 250 {
            tracing::debug!(elapsed_ms, bytes = body.len(), sql, "slow ClickHouse JSON read query");
        }
        Ok(body)
    }

    fn query_row_binary(&self, sql: &str) -> Result<Vec<u8>, StoreError> {
        let t0 = Instant::now();
        let resp = self.execute_with_failover(sql, "FORMAT RowBinary")?;
        let (status, bytes) = Self::decode_response_bytes(resp)?;
        if !(200..300).contains(&status) {
            let msg = String::from_utf8_lossy(&bytes);
            return Err(StoreError::Transport(format!("HTTP {status}: {msg}")));
        }
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        // coverage-exempt — slow-query diagnostic logging triggers only when ClickHouse latency >= 250ms
        if elapsed_ms >= 250 {
            tracing::debug!(elapsed_ms, bytes = bytes.len(), sql, "slow ClickHouse RowBinary read query");
        }
        Ok(bytes)
    }

    fn supports_row_binary(&self) -> bool {
        true
    }
}

/// Default speculative hedge delay (`15 ms`): if the primary ClickHouse replica
/// has not answered within `hedge_delay`, a speculative read is launched on the
/// next healthy replica and the fastest response wins (cancelling the slower leg).
pub const DEFAULT_HEDGE_DELAY_MS: u64 = 15;

/// Non-blocking async ClickHouse HTTP transport with Zstd wire compression,
/// automatic replica failover, and speculative hedged replica reads (Project 13).
pub struct AsyncChHttpTransport {
    endpoints: Vec<Endpoint>,
    next: AtomicUsize,
    epoch: Instant,
    user: String,
    password: Option<String>,
    database: String,
    timeout_secs: u64,
    hedge_delay: std::time::Duration,
    client: reqwest::Client,
    sf_json: crate::singleflight::AsyncSingleflight<String, String, StoreError>,
    sf_bin: crate::singleflight::AsyncSingleflight<String, Vec<u8>, StoreError>,
}

impl AsyncChHttpTransport {
    // Eight transport knobs are kept positional for parity with
    // `ChHttpTransport::with_endpoints`; both constructors are intentionally
    // symmetric.
    #[allow(clippy::too_many_arguments)]
    pub fn with_endpoints(
        scheme: &str,
        hosts: &[&str],
        port: u16,
        user: &str,
        password: Option<String>,
        database: &str,
        timeout_secs: u64,
        hedge_delay_ms: u64,
    ) -> Result<Self, StoreError> {
        if hosts.is_empty() {
            return Err(StoreError::Transport("clickhouse.host is empty".into()));
        }
        if !matches!(scheme, "http" | "https") {
            return Err(StoreError::Transport(format!(
                "unsupported scheme '{scheme}'"
            )));
        }
        let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(timeout_secs))
            .pool_idle_timeout(std::time::Duration::from_secs(60))
            .tcp_nodelay(true)
            .build()
        else {
            return Err(StoreError::Transport("failed to build async HTTP client".into()));
        };
        let endpoints = hosts
            .iter()
            .map(|h| Endpoint {
                url: endpoint_url(scheme, h, port),
                down_until_ms: AtomicU64::new(0),
            })
            .collect();
        Ok(Self {
            endpoints,
            next: AtomicUsize::new(0),
            epoch: Instant::now(),
            user: user.to_string(),
            password,
            database: database.to_string(),
            timeout_secs,
            hedge_delay: std::time::Duration::from_millis(hedge_delay_ms),
            client,
            sf_json: crate::singleflight::AsyncSingleflight::new(),
            sf_bin: crate::singleflight::AsyncSingleflight::new(),
        })
    }

    pub fn endpoint_urls(&self) -> Vec<&str> {
        self.endpoints.iter().map(|e| e.url.as_str()).collect()
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    async fn send_once(&self, idx: usize, sql: &str, format_suffix: &str) -> Result<Vec<u8>, StoreError> {
        let ep = &self.endpoints[idx];
        let mut req = self
            .client
            .post(&ep.url)
            .header("X-ClickHouse-User", &self.user)
            .header("Accept-Encoding", "zstd")
            .query(&[
                ("database", self.database.as_str()),
                ("enable_http_compression", "1"),
            ])
            .body(format!("{sql} {format_suffix}"));
        if let Some(pw) = &self.password {
            req = req.header("X-ClickHouse-Key", pw);
        }
        let resp = match req.send().await {
            Ok(r) => {
                ep.down_until_ms.store(0, Ordering::Relaxed);
                r
            }
            Err(e) => {
                ep.down_until_ms
                    .store(self.now_ms() + ENDPOINT_COOLDOWN_MS, Ordering::Relaxed);
                return Err(StoreError::Transport(format!(
                    "{}: {e} (timeout {}s)",
                    ep.url, self.timeout_secs
                )));
            }
        };
        let status = resp.status();
        let is_zstd = resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|enc| enc.eq_ignore_ascii_case("zstd"));
        let raw = resp
            .bytes()
            .await
            .map_err(|e| StoreError::Transport(e.to_string()))?;
        let decoded = if is_zstd {
            zstd::stream::decode_all(&raw[..])
                .map_err(|e| StoreError::Transport(format!("zstd decode failed: {e}")))?
        } else {
            raw.to_vec()
        };
        if !status.is_success() {
            let msg = String::from_utf8_lossy(&decoded);
            return Err(StoreError::Transport(format!("HTTP {status}: {msg}")));
        }
        Ok(decoded)
    }

    fn healthy_order(&self) -> Vec<usize> {
        let n = self.endpoints.len();
        let start = self.next.fetch_add(1, Ordering::Relaxed) % n;
        let now = self.now_ms();
        (0..n)
            .map(|i| (start + i) % n)
            .filter(|&i| self.endpoints[i].down_until_ms.load(Ordering::Relaxed) <= now)
            .chain(
                (0..n)
                    .map(|i| (start + i) % n)
                    .filter(|&i| self.endpoints[i].down_until_ms.load(Ordering::Relaxed) > now),
            )
            .collect()
    }

    /// Execute `sql` with speculative hedging across replicas:
    /// starts on replica #0 immediately; if `endpoints.len() >= 2` and `hedge_delay`
    /// elapses before replica #0 finishes, races replica #0 against replica #1 so tail
    /// GC/merge latency spikes on one ClickHouse replica never stall p99 reads!
    async fn execute_hedged(&self, sql: &str, format_suffix: &str) -> Result<Vec<u8>, StoreError> {
        let order = self.healthy_order();
        if order.len() == 1 || self.hedge_delay.is_zero() {
            let mut last_err = String::new();
            for idx in order {
                match self.send_once(idx, sql, format_suffix).await {
                    Ok(b) => return Ok(b),
                    Err(StoreError::Transport(msg)) if !msg.starts_with("HTTP ") => {
                        last_err = msg;
                    }
                    Err(e) => return Err(e),
                }
            }
            return Err(StoreError::Transport(last_err));
        }

        let primary_idx = order[0];
        let secondary_idx = order[1];

        let primary_fut = self.send_once(primary_idx, sql, format_suffix);
        tokio::pin!(primary_fut);

        tokio::select! {
            biased;
            res0 = &mut primary_fut => {
                match res0 {
                    Ok(b) => return Ok(b),
                    Err(e @ StoreError::Transport(_)) if e.to_string().contains("HTTP ") => return Err(e),
                    Err(_) => {}
                }
            }
            _ = tokio::time::sleep(self.hedge_delay) => {
                // Primary exceeded hedge_delay: launch speculative read on secondary replica and race both!
                let secondary_fut = self.send_once(secondary_idx, sql, format_suffix);
                tokio::pin!(secondary_fut);
                let first_err = tokio::select! {
                    res0 = &mut primary_fut => match res0 {
                        Ok(b) => return Ok(b),
                        Err(e) => {
                            if let Ok(b2) = secondary_fut.await {
                                return Ok(b2);
                            }
                            e
                        }
                    },
                    res1 = &mut secondary_fut => match res1 {
                        Ok(b) => return Ok(b),
                        Err(e) => {
                            if let Ok(b0) = primary_fut.await {
                                return Ok(b0);
                            }
                            e
                        }
                    }
                };
                if order.len() <= 2 {
                    return Err(first_err);
                }
            }
        }

        // Fallback through any remaining replicas if primary (and/or secondary) failed at connection level.
        let mut last_err = String::new();
        for &idx in &order[1..] {
            match self.send_once(idx, sql, format_suffix).await {
                Ok(b) => return Ok(b),
                Err(e) => last_err = e.to_string(),
            }
        }
        Err(StoreError::Transport(last_err))
    }

    /// Execute `sql FORMAT JSON` asynchronously, coalescing identical concurrent queries
    /// through [`AsyncSingleflight`] and racing hedged replicas.
    pub async fn query_async(&self, sql: &str) -> Result<String, StoreError> {
        let t0 = Instant::now();
        let res = self
            .sf_json
            .execute(sql.to_string(), || async {
                let bytes = self.execute_hedged(sql, "FORMAT JSON").await?;
                String::from_utf8(bytes)
                    .map_err(|e| StoreError::Transport(format!("invalid UTF-8 JSON: {e}")))
            })
            .await;
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        // coverage-exempt — slow-query diagnostic logging triggers only when ClickHouse latency >= 250ms
        if let Ok(ref body) = res {
            if elapsed_ms >= 250 {
                tracing::debug!(elapsed_ms, bytes = body.len(), sql, "slow async ClickHouse JSON query");
            }
        }
        res
    }

    /// Execute `sql FORMAT RowBinary` asynchronously, coalescing identical concurrent queries
    /// through [`AsyncSingleflight`] and racing hedged replicas with Zstd decompression.
    pub async fn query_row_binary_async(&self, sql: &str) -> Result<Vec<u8>, StoreError> {
        let t0 = Instant::now();
        let res = self
            .sf_bin
            .execute(sql.to_string(), || async {
                self.execute_hedged(sql, "FORMAT RowBinary").await
            })
            .await;
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        // coverage-exempt — slow-query diagnostic logging triggers only when ClickHouse latency >= 250ms
        if let Ok(ref bytes) = res {
            if elapsed_ms >= 250 {
                tracing::debug!(elapsed_ms, bytes = bytes.len(), sql, "slow async ClickHouse RowBinary query");
            }
        }
        res
    }
}

/// SQL fragment builder that binds values safely.
pub struct Sql;

impl Sql {
    /// Bind a fixed-size hash as `unhex('…')` (lowercase hex, no quotes from
    /// the input possible).
    pub fn hash(bytes: &[u8]) -> String {
        let mut s = String::with_capacity(2 * bytes.len());
        for b in bytes {
            let _ = write!(s, "{b:02x}");
        }
        format!("unhex('{s}')")
    }

    /// Bind a non-empty slice of 32-byte hashes as an `IN (unhex('...'), ...)` list.
    pub fn hash_in_list(hashes: &[[u8; 32]]) -> String {
        let mut s = String::with_capacity(hashes.len() * 76 + 2);
        s.push('(');
        for (idx, h) in hashes.iter().enumerate() {
            if idx > 0 {
                s.push_str(", ");
            }
            s.push_str("unhex('");
            for b in h {
                let _ = write!(s, "{b:02x}");
            }
            s.push_str("')");
        }
        s.push(')');
        s
    }

    /// Extract the 64-bit little-endian sorting prefix matching ClickHouse
    /// `reinterpretAsUInt64(substring(hash, 1, 8))` (Project 15).
    #[inline]
    pub fn key64(hash: &[u8; 32]) -> u64 {
        bidx_core::addr_key64(hash)
    }

    /// Bind a non-empty slice of 32-byte hashes as an `IN (k1, k2, ...)` list of 64-bit LE prefixes.
    pub fn key64_in_list(hashes: &[[u8; 32]]) -> String {
        let mut s = String::with_capacity(hashes.len() * 22 + 2);
        s.push('(');
        for (idx, h) in hashes.iter().enumerate() {
            if idx > 0 {
                s.push_str(", ");
            }
            let _ = write!(s, "{}", bidx_core::addr_key64(h));
        }
        s.push(')');
        s
    }

    /// Escape a string literal for a ClickHouse single-quoted string.
    pub fn str_lit(v: &str) -> String {
        let escaped = v.replace('\\', "\\\\").replace('\'', "\\'");
        format!("'{escaped}'")
    }

    /// Escape a `LIKE`/`startsWith` prefix (escapes `%`, `_`, `\`).
    pub fn like_prefix(v: &str) -> String {
        let escaped = v
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
            .replace('\'', "\\'");
        format!("'{escaped}'")
    }
}

// ---------------------------------------------------------------------------
// Row types (deserialize from ClickHouse FORMAT JSON)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ChResponse<T> {
    pub data: Vec<T>,
    #[serde(default)]
    pub rows: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AddressStatsRow {
    #[serde(rename = "funded_count", deserialize_with = "de_u64_str")]
    pub funded_count: u64,
    #[serde(rename = "funded_sum", deserialize_with = "de_u64_str")]
    pub funded_sum: u64,
    #[serde(rename = "spent_count", deserialize_with = "de_u64_str")]
    pub spent_count: u64,
    #[serde(rename = "spent_sum", deserialize_with = "de_u64_str")]
    pub spent_sum: u64,
    #[serde(rename = "history_count", deserialize_with = "de_u64_str")]
    pub history_count: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UtxoRow {
    pub txid: String,
    #[serde(rename = "output_index", deserialize_with = "de_u32_str")]
    pub output_index: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_u64_str")]
    pub value_sat: u64,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(default, rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(default)]
    pub block_hash: String,
    #[serde(default, rename = "block_time", deserialize_with = "de_u32_str")]
    pub block_time: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct HistoryRow {
    pub txid: String,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(default, rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_i64_str")]
    pub value_sat: i64,
    #[serde(deserialize_with = "de_u8_str")]
    pub kind: u8,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct OutspendRow {
    #[serde(rename = "spent_vout", deserialize_with = "de_u32_str")]
    pub spent_vout: u32,
    pub spending_txid: String,
    #[serde(
        default,
        rename = "spending_input_index",
        deserialize_with = "de_u32_str"
    )]
    pub spending_input_index: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(default)]
    pub block_hash: String,
    #[serde(default, rename = "block_time", deserialize_with = "de_u32_str")]
    pub block_time: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TxRow {
    pub txid: String,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(deserialize_with = "de_i32_str")]
    pub version: i32,
    #[serde(deserialize_with = "de_u32_str")]
    pub locktime: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub size: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub weight: u32,
    #[serde(deserialize_with = "de_u64_str")]
    pub fee: u64,
    #[serde(rename = "output_count", deserialize_with = "de_u32_str")]
    pub output_count: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockRow {
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    pub hash: String,
    #[serde(rename = "prev_hash")]
    pub prev_hash: String,
    #[serde(rename = "merkle_root")]
    pub merkle_root: String,
    #[serde(deserialize_with = "de_u32_str")]
    pub time: u32,
    #[serde(deserialize_with = "de_i32_str")]
    pub version: i32,
    #[serde(deserialize_with = "de_u32_str")]
    pub bits: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub nonce: u32,
    #[serde(rename = "tx_count", deserialize_with = "de_u32_str")]
    pub tx_count: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub size: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub weight: u32,
}

impl BlockRow {
    /// Reconstruct the 80-byte block header as wire-order hex. Hashes are
    /// stored in wire order, so no reversal is needed here (the *display*
    /// convention reversal is a query-layer concern).
    pub fn header_hex(&self) -> Result<String, StoreError> {
        let mut hdr = Vec::with_capacity(80);
        hdr.extend_from_slice(&self.version.to_le_bytes());
        hdr.extend_from_slice(&hex_to_bytes(&self.prev_hash)?);
        hdr.extend_from_slice(&hex_to_bytes(&self.merkle_root)?);
        hdr.extend_from_slice(&self.time.to_le_bytes());
        hdr.extend_from_slice(&self.bits.to_le_bytes());
        hdr.extend_from_slice(&self.nonce.to_le_bytes());
        Ok(to_hex(&hdr))
    }

    /// Compute difficulty from `bits` (`CompactTarget`), matching `rust-bitcoin` /
    /// `Blockstream/electrs` `BlockHeader::difficulty_float()`.
    pub fn difficulty(&self) -> f64 {
        compact_bits_to_difficulty(self.bits)
    }
}

/// Convert compact `nBits` into floating-point PoW difficulty (`max_target / target`),
/// matching `bitcoin::pow::CompactTarget` / `BlockHeader::difficulty_float()`.
pub fn compact_bits_to_difficulty(bits: u32) -> f64 {
    let size = (bits >> 24) as usize;
    let word = bits & 0x007f_ffff;
    if word == 0 {
        return 0.0;
    }
    // Expand 256-bit target into big-endian bytes, then convert to f64 the same
    // way `rust-bitcoin` `Target::to_f64` does (`u128` chunks * 2^128 + low).
    let mut bytes = [0u8; 32];
    if size <= 3 {
        let shifted = word >> (8 * (3 - size));
        bytes[29] = ((shifted >> 16) & 0xff) as u8;
        bytes[30] = ((shifted >> 8) & 0xff) as u8;
        bytes[31] = (shifted & 0xff) as u8;
    } else if size <= 32 {
        let start = 32 - size;
        bytes[start] = ((word >> 16) & 0xff) as u8;
        if start + 1 < 32 {
            bytes[start + 1] = ((word >> 8) & 0xff) as u8;
        }
        if start + 2 < 32 {
            bytes[start + 2] = (word & 0xff) as u8;
        }
    } else {
        // Exponent > 32 overflows 256-bit target (saturated max target -> min difficulty).
        return 0.0;
    }
    let hi = u128::from_be_bytes(bytes[0..16].try_into().unwrap_or([0u8; 16]));
    let lo = u128::from_be_bytes(bytes[16..32].try_into().unwrap_or([0u8; 16]));
    // 2^128 as f64
    const TWO_128: f64 = 340_282_366_920_938_463_463_374_607_431_768_211_456.0;
    // Mainnet max target (0x1d00ffff) as f64: 0x00ffff * 2^(8 * (0x1d - 3))
    const TARGET_MAX_F64: f64 = 2.695953529101131e67;
    let target_f64 = (hi as f64) * TWO_128 + (lo as f64);
    if target_f64 == 0.0 {
        return 0.0;
    }
    TARGET_MAX_F64 / target_f64
}

/// One transaction row for a contiguous transaction page within a block.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockTxRow {
    pub txid: String,
    #[serde(rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(deserialize_with = "de_i32_str")]
    pub version: i32,
    #[serde(deserialize_with = "de_u32_str")]
    pub locktime: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub size: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub weight: u32,
    #[serde(deserialize_with = "de_u64_str")]
    pub fee: u64,
}

/// One input row for a contiguous transaction page within a block
/// (`/block/:hash/txs/:start_index`). `tx_index` identifies which transaction
/// in the page the input belongs to.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockInputRow {
    #[serde(rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(rename = "input_index", deserialize_with = "de_u32_str")]
    pub input_index: u32,
    pub prev_txid: String,
    #[serde(rename = "prev_vout", deserialize_with = "de_u32_str")]
    pub prev_vout: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub sequence: u32,
    #[serde(rename = "is_coinbase", deserialize_with = "de_u8_str")]
    pub is_coinbase: u8,
    #[serde(rename = "spent_value_sat", deserialize_with = "de_u64_str")]
    pub spent_value_sat: u64,
    #[serde(rename = "spent_script_type", deserialize_with = "de_u8_str")]
    pub spent_script_type: u8,
    pub spent_address_hash: String,
}

/// One output row for a contiguous transaction page within a block.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockOutputRow {
    #[serde(rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(rename = "output_index", deserialize_with = "de_u32_str")]
    pub output_index: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_u64_str")]
    pub value_sat: u64,
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
    pub address_hash: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct OutputDetailRow {
    #[serde(rename = "output_index", deserialize_with = "de_u32_str")]
    pub output_index: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_u64_str")]
    pub value_sat: u64,
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
    pub address_hash: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct InputDetailRow {
    #[serde(rename = "input_index", deserialize_with = "de_u32_str")]
    pub input_index: u32,
    pub prev_txid: String,
    #[serde(rename = "prev_vout", deserialize_with = "de_u32_str")]
    pub prev_vout: u32,
    #[serde(deserialize_with = "de_u32_str")]
    pub sequence: u32,
    #[serde(rename = "is_coinbase", deserialize_with = "de_u8_str")]
    pub is_coinbase: u8,
    #[serde(rename = "spent_value_sat", deserialize_with = "de_u64_str")]
    pub spent_value_sat: u64,
    #[serde(rename = "spent_script_type", deserialize_with = "de_u8_str")]
    pub spent_script_type: u8,
    pub spent_address_hash: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TimeRow {
    #[serde(deserialize_with = "de_u32_str")]
    pub time: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CountRow {
    #[serde(rename = "cnt", deserialize_with = "de_u64_str")]
    pub cnt: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AddressTxPosRow {
    pub txid: String,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TxSummaryRow {
    pub txid: String,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_i64_str")]
    pub value_sat: i64,
    #[serde(deserialize_with = "de_u8_str")]
    pub kind: u8,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TxidRow {
    pub txid: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TipRow {
    #[serde(rename = "height", deserialize_with = "de_u32_str")]
    pub height: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ScriptHashRow {
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
    pub address_hash: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PrefixRow {
    pub address: String,
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TxRawPosRow {
    #[serde(rename = "blk_file_id", deserialize_with = "de_u32_str")]
    pub blk_file_id: u32,
    #[serde(rename = "blk_data_offset", deserialize_with = "de_u64_str")]
    pub blk_data_offset: u64,
    #[serde(rename = "tx_offset", deserialize_with = "de_u32_str")]
    pub tx_offset: u32,
    #[serde(rename = "tx_len", deserialize_with = "de_u32_str")]
    pub tx_len: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockRawPosRow {
    #[serde(rename = "blk_file_id", deserialize_with = "de_u32_str")]
    pub blk_file_id: u32,
    #[serde(rename = "blk_data_offset", deserialize_with = "de_u64_str")]
    pub blk_data_offset: u64,
    #[serde(rename = "size", deserialize_with = "de_u32_str")]
    pub size: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockFilterRow {
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(rename = "block_hash")]
    pub block_hash: String,
    #[serde(rename = "filter_hash")]
    pub filter_hash: String,
    #[serde(rename = "filter_header")]
    pub filter_header: String,
    #[serde(rename = "filter_bytes")]
    pub filter_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockScriptRow {
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
    #[serde(rename = "address_hash")]
    pub address_hash: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PrevoutDetailRow {
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_u64_str")]
    pub value_sat: u64,
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
    #[serde(rename = "address_hash")]
    pub address_hash: String,
}

// ClickHouse FORMAT JSON renders integers as JSON numbers, but UInt64 values
// above 2^53 and some client settings render as strings. Accept both.
macro_rules! de_num_str {
    ($fn_name:ident, $t:ty) => {
        fn $fn_name<'de, D>(d: D) -> Result<$t, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            use serde::de::Error as _;
            #[derive(Deserialize)]
            #[serde(untagged)]
            enum Num {
                S(String),
                U(u64),
                I(i64),
            }
            match Num::deserialize(d)? {
                Num::S(s) => s.parse::<$t>().map_err(D::Error::custom),
                Num::U(n) => Ok(n as $t),
                Num::I(n) => Ok(n as $t),
            }
        }
    };
}
de_num_str!(de_u8_str, u8);
de_num_str!(de_u32_str, u32);
de_num_str!(de_u64_str, u64);
de_num_str!(de_i64_str, i64);
de_num_str!(de_i32_str, i32);

/// Hex-encode bytes (lowercase).
pub fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 * bytes.len());
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Decode a hex string of even length.
pub fn hex_to_bytes(s: &str) -> Result<Vec<u8>, StoreError> {
    if !s.len().is_multiple_of(2) {
        return Err(StoreError::Parse(format!("odd hex length {}", s.len())));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        out.push(
            u8::from_str_radix(&s[i..i + 2], 16)
                .map_err(|e| StoreError::Parse(format!("bad hex: {e}")))?,
        );
    }
    Ok(out)
}

/// Reverse a hex string pairwise (32-byte hash display order).
pub fn reverse_hex(s: &str) -> Result<String, StoreError> {
    let bytes = hex_to_bytes(s)?;
    Ok(to_hex(&bytes.into_iter().rev().collect::<Vec<_>>()))
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct JsonBatchScriptHashRow {
    pub scripthash: String,
    #[serde(rename = "script_type", deserialize_with = "de_u8_str")]
    pub script_type: u8,
    pub address_hash: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct JsonBatchAddressStatsRow {
    pub address_hash: String,
    #[serde(rename = "funded_count", deserialize_with = "de_u64_str")]
    pub funded_count: u64,
    #[serde(rename = "funded_sum", deserialize_with = "de_u64_str")]
    pub funded_sum: u64,
    #[serde(rename = "spent_count", deserialize_with = "de_u64_str")]
    pub spent_count: u64,
    #[serde(rename = "spent_sum", deserialize_with = "de_u64_str")]
    pub spent_sum: u64,
    #[serde(rename = "history_count", deserialize_with = "de_u64_str")]
    pub history_count: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct JsonBatchHistoryRow {
    pub address_hash: String,
    pub txid: String,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(default, rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_i64_str")]
    pub value_sat: i64,
    #[serde(deserialize_with = "de_u8_str")]
    pub kind: u8,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct JsonBatchUtxoRow {
    pub address_hash: String,
    pub txid: String,
    #[serde(rename = "output_index", deserialize_with = "de_u32_str")]
    pub output_index: u32,
    #[serde(rename = "value_sat", deserialize_with = "de_u64_str")]
    pub value_sat: u64,
    #[serde(deserialize_with = "de_u32_str")]
    pub height: u32,
    #[serde(default, rename = "tx_index", deserialize_with = "de_u32_str")]
    pub tx_index: u32,
    #[serde(default)]
    pub block_hash: String,
    #[serde(default, rename = "block_time", deserialize_with = "de_u32_str")]
    pub block_time: u32,
}

/// Singleflight key/value pair for the scripthash resolver.
type ScripthashSingleflight = Singleflight<[u8; 32], Option<(u8, [u8; 32])>, StoreError>;
/// Forward Electrum scripthash -> `(script_type, address_hash)`.
type ScriptHashMap = FxHashMap<[u8; 32], (u8, [u8; 32])>;

/// Read-only store handle with `RowBinary` binary decoding, singleflight
/// concurrent query coalescing, and multi-address batching (Project 7).
pub struct Store {
    transport: Box<dyn Transport>,
    db: String,
    use_row_binary: bool,
    sf_tip: Singleflight<(), Option<u32>, StoreError>,
    sf_block_height: Singleflight<u32, Option<BlockRow>, StoreError>,
    sf_block_hash: Singleflight<[u8; 32], Option<BlockRow>, StoreError>,
    sf_tx: Singleflight<[u8; 32], Option<TxRow>, StoreError>,
    sf_scripthash: ScripthashSingleflight,
    sf_addr_stats: Singleflight<[u8; 32], Option<AddressStatsRow>, StoreError>,
    sf_addr_history: Singleflight<([u8; 32], u32), Vec<HistoryRow>, StoreError>,
    sf_addr_utxos: Singleflight<([u8; 32], u32), Vec<UtxoRow>, StoreError>,
}

impl Store {
    pub fn new(transport: Box<dyn Transport>, db: impl Into<String>) -> Self {
        let use_row_binary = transport.supports_row_binary();
        Store {
            transport,
            db: db.into(),
            use_row_binary,
            sf_tip: Singleflight::new(),
            sf_block_height: Singleflight::new(),
            sf_block_hash: Singleflight::new(),
            sf_tx: Singleflight::new(),
            sf_scripthash: Singleflight::new(),
            sf_addr_stats: Singleflight::new(),
            sf_addr_history: Singleflight::new(),
            sf_addr_utxos: Singleflight::new(),
        }
    }

    /// Explicitly enable or disable native `FORMAT RowBinary` decoding.
    pub fn with_row_binary(mut self, enabled: bool) -> Self {
        self.use_row_binary = enabled && self.transport.supports_row_binary();
        self
    }

    /// True when this store executes queries using ClickHouse `FORMAT RowBinary`.
    pub fn is_row_binary(&self) -> bool {
        self.use_row_binary
    }

    fn query<T: for<'de> Deserialize<'de>>(&self, sql: &str) -> Result<Vec<T>, StoreError> {
        let body = self.transport.query(sql)?;
        let parsed = serde_json::from_str::<ChResponse<T>>(&body)
            .map_err(|e| StoreError::Parse(e.to_string()))?;
        Ok(parsed.data)
    }

    /// Execute `rb_sql` via `FORMAT RowBinary` when enabled, or `json_sql` via `FORMAT JSON`.
    fn query_dual<T>(&self, rb_sql: &str, json_sql: &str) -> Result<Vec<T>, StoreError>
    where
        T: for<'de> Deserialize<'de> + RowBinaryDecode,
    {
        if self.use_row_binary {
            let bytes = self.transport.query_row_binary(rb_sql)?;
            decode_rows::<T>(&bytes)
        } else {
            self.query::<T>(json_sql)
        }
    }

    /// Highest applied schema version from `meta_schema` (0 when the table
    /// is absent or empty). Used by `/readyz` to gate traffic until migrations
    /// are current.
    pub fn schema_version(&self) -> Result<u32, StoreError> {
        #[derive(Deserialize)]
        struct Row {
            #[serde(deserialize_with = "de_u32_str")]
            version: u32,
        }
        let sql = format!(
            "SELECT ifNull(max(version), 0) AS version FROM {}.meta_schema",
            self.db
        );
        let rows: Vec<Row> = self.query(&sql)?;
        Ok(rows.first().map_or(0, |r| r.version))
    }

    /// Highest indexed block height, or `None` when the index is empty.
    /// Concurrent callers coalesce via singleflight (`sf_tip`).
    pub fn tip_height(&self) -> Result<Option<u32>, StoreError> {
        self.sf_tip.execute((), || {
            let sql = format!(
                "SELECT max(height) AS height FROM {}.blocks HAVING count() > 0",
                self.db
            );
            let rows: Vec<TipRow> = self.query_dual(&sql, &sql)?;
            Ok(rows.into_iter().next().map(|r| r.height))
        })
    }

    /// Per-address aggregate stats. Returns `None` when the address is absent.
    /// Concurrent callers for the same address coalesce via singleflight (`sf_addr_stats`).
    pub fn address_stats(
        &self,
        address_hash: &[u8; 32],
    ) -> Result<Option<AddressStatsRow>, StoreError> {
        self.sf_addr_stats.execute(*address_hash, || {
            let k = Sql::key64(address_hash);
            let sql = format!(
                "SELECT toUInt64(sum(funded_count)) AS funded_count, \
                 toUInt64(sum(funded_sum)) AS funded_sum, \
                 toUInt64(sum(spent_count)) AS spent_count, \
                 toUInt64(sum(spent_sum)) AS spent_sum, \
                 toUInt64(sum(history_count)) AS history_count \
                 FROM {}.address_stats WHERE addr_key = {k} AND address_hash = {} HAVING count() > 0",
                self.db,
                Sql::hash(address_hash)
            );
            Ok(self.query_dual::<AddressStatsRow>(&sql, &sql)?.into_iter().next())
        })
    }

    /// Distinct transaction count touching `address_hash` (matches `Blockstream/electrs`
    /// `chain_stats.tx_count`, avoiding double-counting self-spends or multi-output txs).
    pub fn address_tx_count(&self, address_hash: &[u8; 32]) -> Result<u64, StoreError> {
        let k = Sql::key64(address_hash);
        let sql = format!(
            "SELECT toUInt64(uniqExact(txid)) AS cnt FROM {}.address_history WHERE addr_key = {k} AND address_hash = {}",
            self.db,
            Sql::hash(address_hash)
        );
        Ok(self
            .query_dual::<CountRow>(&sql, &sql)?
            .into_iter()
            .next()
            .map_or(0, |r| r.cnt))
    }

    /// Unspent outputs for an address in ascending confirmation order
    /// `(height ASC, tx_index ASC, output_index ASC)`, enriched with block hash & time.
    /// Joins `transactions_by_txid` for canonical `tx_index` so UTXOs exported
    /// via `stream_utxos_by_address` (`tx_index = 0` in `UtxoValue`) still sort
    /// in exact intra-block transaction order.
    pub fn address_utxos(
        &self,
        address_hash: &[u8; 32],
        limit: u32,
    ) -> Result<Vec<UtxoRow>, StoreError> {
        self.sf_addr_utxos.execute((*address_hash, limit), || {
            let k = Sql::key64(address_hash);
            let addr = Sql::hash(address_hash);
            let rb_sql = format!(
                "SELECT u.txid, u.output_index, u.value_sat, u.height, \
                 toUInt32(if(t.tx_index > 0, t.tx_index, u.tx_index)) AS tx_index, \
                 toFixedString(b.hash, 32) AS block_hash, b.time AS block_time \
                 FROM ( \
                     SELECT txid, output_index, \
                            anyIf(value_sat, sign = 1) AS value_sat, \
                            anyIf(height, sign = 1) AS height, \
                            anyIf(tx_index, sign = 1) AS tx_index \
                     FROM {db}.utxos_by_address \
                     WHERE addr_key = {k} AND address_hash = {addr} \
                     GROUP BY txid, output_index \
                     HAVING sum(sign) > 0 \
                 ) AS u \
                 LEFT JOIN {db}.transactions_by_txid AS t ON u.txid = t.txid \
                 LEFT JOIN {db}.blocks AS b ON u.height = b.height \
                 ORDER BY u.height ASC, tx_index ASC, u.output_index ASC LIMIT {limit}",
                db = self.db,
            );
            let json_sql = format!(
                "SELECT hex(u.txid) AS txid, u.output_index AS output_index, \
                 u.value_sat AS value_sat, u.height AS height, \
                 if(t.tx_index > 0, t.tx_index, u.tx_index) AS tx_index, \
                 hex(b.hash) AS block_hash, b.time AS block_time \
                 FROM ( \
                     SELECT txid, output_index, \
                            anyIf(value_sat, sign = 1) AS value_sat, \
                            anyIf(height, sign = 1) AS height, \
                            anyIf(tx_index, sign = 1) AS tx_index \
                     FROM {db}.utxos_by_address \
                     WHERE addr_key = {k} AND address_hash = {addr} \
                     GROUP BY txid, output_index \
                     HAVING sum(sign) > 0 \
                 ) AS u \
                 LEFT JOIN {db}.transactions_by_txid AS t ON u.txid = t.txid \
                 LEFT JOIN {db}.blocks AS b ON u.height = b.height \
                 ORDER BY u.height ASC, tx_index ASC, u.output_index ASC LIMIT {limit}",
                db = self.db,
            );
            self.query_dual(&rb_sql, &json_sql)
        })
    }

    /// Full funding + spending history for an address, oldest first.
    /// Concurrent callers coalesce via singleflight (`sf_addr_history`).
    pub fn address_history(
        &self,
        address_hash: &[u8; 32],
        limit: u32,
    ) -> Result<Vec<HistoryRow>, StoreError> {
        self.sf_addr_history.execute((*address_hash, limit), || {
            let k = Sql::key64(address_hash);
            let addr = Sql::hash(address_hash);
            let rb_sql = format!(
                "SELECT txid, height, tx_index, value_sat, kind \
                 FROM {}.address_history \
                 WHERE addr_key = {k} AND address_hash = {} \
                 ORDER BY height ASC, tx_index ASC LIMIT {}",
                self.db, addr, limit
            );
            let json_sql = format!(
                "SELECT hex(txid) AS txid, height, tx_index, value_sat, kind \
                 FROM {}.address_history \
                 WHERE addr_key = {k} AND address_hash = {} \
                 ORDER BY height ASC, tx_index ASC LIMIT {}",
                self.db, addr, limit
            );
            self.query_dual(&rb_sql, &json_sql)
        })
    }

    /// Distinct transactions touching `address_hash`, ordered newest confirmation
    /// first (`height DESC, tx_index DESC`), optionally paginated after `(cursor_height, cursor_tx_index)`.
    pub fn address_tx_positions(
        &self,
        address_hash: &[u8; 32],
        after: Option<(u32, u32)>,
        limit: u32,
    ) -> Result<Vec<AddressTxPosRow>, StoreError> {
        let cursor_clause = match after {
            Some((ch, ci)) => {
                format!(" AND (height < {ch} OR (height = {ch} AND tx_index < {ci}))")
            }
            None => String::new(),
        };
        let k = Sql::key64(address_hash);
        let addr = Sql::hash(address_hash);
        let rb_sql = format!(
            "SELECT toFixedString(any(txid), 32) AS txid, height, tx_index \
             FROM {db}.address_history \
             WHERE addr_key = {k} AND address_hash = {addr}{cursor_clause} \
             GROUP BY height, tx_index \
             ORDER BY height DESC, tx_index DESC LIMIT {limit}",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT hex(any(txid)) AS txid, height, tx_index \
             FROM {db}.address_history \
             WHERE addr_key = {k} AND address_hash = {addr}{cursor_clause} \
             GROUP BY height, tx_index \
             ORDER BY height DESC, tx_index DESC LIMIT {limit}",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Outspends for every output of a transaction, enriched with spending input index
    /// and spending block hash/time.
    pub fn tx_outspends(&self, txid: &[u8; 32]) -> Result<Vec<OutspendRow>, StoreError> {
        let tx = Sql::hash(txid);
        let rb_sql = format!(
            "SELECT s.spent_vout AS spent_vout, s.spending_txid AS spending_txid, \
             s.spending_input_index AS spending_input_index, s.height AS height, \
             toFixedString(b.hash, 32) AS block_hash, b.time AS block_time \
             FROM {db}.spends_by_spent_outpoint AS s \
             LEFT JOIN {db}.blocks AS b ON s.height = b.height \
             WHERE s.spent_txid = {tx} ORDER BY s.spent_vout ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT s.spent_vout AS spent_vout, hex(s.spending_txid) AS spending_txid, \
             s.spending_input_index AS spending_input_index, s.height AS height, \
             hex(b.hash) AS block_hash, b.time AS block_time \
             FROM {db}.spends_by_spent_outpoint AS s \
             LEFT JOIN {db}.blocks AS b ON s.height = b.height \
             WHERE s.spent_txid = {tx} ORDER BY s.spent_vout ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// A transaction's confirmation position, metadata, and fee.
    /// Concurrent callers coalesce via singleflight (`sf_tx`).
    pub fn tx(&self, txid: &[u8; 32]) -> Result<Option<TxRow>, StoreError> {
        self.sf_tx.execute(*txid, || {
            let tx = Sql::hash(txid);
            let rb_sql = format!(
                "SELECT t.txid AS txid, t.height AS height, t.tx_index AS tx_index, \
                 x.version AS version, x.locktime AS locktime, x.size AS size, \
                 x.weight AS weight, x.fee AS fee, x.output_count AS output_count \
                 FROM {db}.transactions_by_txid t INNER JOIN {db}.transactions x \
                 ON t.txid = x.txid AND t.height = x.height AND t.tx_index = x.tx_index \
                 WHERE t.txid = {tx} LIMIT 1",
                db = self.db,
            );
            let json_sql = format!(
                "SELECT hex(t.txid) AS txid, t.height AS height, t.tx_index AS tx_index, \
                 x.version AS version, x.locktime AS locktime, x.size AS size, \
                 x.weight AS weight, x.fee AS fee, x.output_count AS output_count \
                 FROM {db}.transactions_by_txid t INNER JOIN {db}.transactions x \
                 ON t.txid = x.txid AND t.height = x.height AND t.tx_index = x.tx_index \
                 WHERE t.txid = {tx} LIMIT 1",
                db = self.db,
            );
            Ok(self.query_dual::<TxRow>(&rb_sql, &json_sql)?.into_iter().next())
        })
    }

    /// Fetch a transaction directly at a known `(height, tx_index)` position.
    pub fn tx_at(&self, height: u32, tx_index: u32) -> Result<Option<TxRow>, StoreError> {
        let rb_sql = format!(
            "SELECT txid, height, tx_index, version, locktime, \
             size, weight, fee, output_count \
             FROM {db}.transactions WHERE height = {height} AND tx_index = {tx_index} LIMIT 1",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT hex(txid) AS txid, height, tx_index, version, locktime, \
             size, weight, fee, output_count \
             FROM {db}.transactions WHERE height = {height} AND tx_index = {tx_index} LIMIT 1",
            db = self.db,
        );
        Ok(self.query_dual::<TxRow>(&rb_sql, &json_sql)?.into_iter().next())
    }

    pub fn block_by_height(&self, height: u32) -> Result<Option<BlockRow>, StoreError> {
        self.sf_block_height.execute(height, || {
            let rb_sql = format!(
                "SELECT height, hash, prev_hash, merkle_root, time, version, bits, nonce, \
                 tx_count, size, weight \
                 FROM {}.blocks WHERE height = {} LIMIT 1",
                self.db, height
            );
            let json_sql = format!(
                "SELECT height, hex(hash) AS hash, hex(prev_hash) AS prev_hash, \
                 hex(merkle_root) AS merkle_root, time, version, bits, nonce, \
                 tx_count, size, weight \
                 FROM {}.blocks WHERE height = {} LIMIT 1",
                self.db, height
            );
            Ok(self.query_dual::<BlockRow>(&rb_sql, &json_sql)?.into_iter().next())
        })
    }

    /// Up to `limit` blocks starting at `start_height` descending (`GET /blocks[/:start_height]`).
    pub fn blocks_from_height(
        &self,
        start_height: u32,
        limit: u32,
    ) -> Result<Vec<BlockRow>, StoreError> {
        let rb_sql = format!(
            "SELECT height, hash, prev_hash, merkle_root, time, version, bits, nonce, \
             tx_count, size, weight \
             FROM {db}.blocks WHERE height <= {start_height} \
             ORDER BY height DESC LIMIT {limit}",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT height, hex(hash) AS hash, hex(prev_hash) AS prev_hash, \
             hex(merkle_root) AS merkle_root, time, version, bits, nonce, \
             tx_count, size, weight \
             FROM {db}.blocks WHERE height <= {start_height} \
             ORDER BY height DESC LIMIT {limit}",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Fetch contiguous blocks in `[start_height..=end_height]` ascending (used by `DenseHeaderTable` sync, Project 16).
    pub fn blocks_range_asc(
        &self,
        start_height: u32,
        end_height: u32,
    ) -> Result<Vec<BlockRow>, StoreError> {
        if start_height > end_height {
            return Ok(Vec::new());
        }
        let rb_sql = format!(
            "SELECT height, hash, prev_hash, merkle_root, time, version, bits, nonce, \
             tx_count, size, weight \
             FROM {db}.blocks WHERE height >= {start_height} AND height <= {end_height} \
             ORDER BY height ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT height, hex(hash) AS hash, hex(prev_hash) AS prev_hash, \
             hex(merkle_root) AS merkle_root, time, version, bits, nonce, \
             tx_count, size, weight \
             FROM {db}.blocks WHERE height >= {start_height} AND height <= {end_height} \
             ORDER BY height ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Compute Median Time Past (MTP) for a block at `height` over the 11-header
    /// window `[max(0, height - 10)..=height]`, matching `bitcoind` and `Blockstream/electrs`
    /// (`height == 0` uses the genesis block timestamp).
    pub fn block_mediantime(&self, height: u32, block_time: u32) -> Result<u32, StoreError> {
        if height == 0 {
            return Ok(block_time);
        }
        let low = height.saturating_sub(10);
        let sql = format!(
            "SELECT time FROM {db}.blocks WHERE height >= {low} AND height <= {height} ORDER BY height ASC",
            db = self.db,
        );
        let mut times: Vec<u32> = self
            .query_dual::<TimeRow>(&sql, &sql)?
            .into_iter()
            .map(|r| r.time)
            .collect();
        if times.is_empty() {
            return Ok(block_time);
        }
        times.sort_unstable();
        Ok(times[times.len() / 2])
    }

    pub fn block_by_hash(&self, hash: &[u8; 32]) -> Result<Option<BlockRow>, StoreError> {
        self.sf_block_hash.execute(*hash, || {
            let h = Sql::hash(hash);
            let rb_sql = format!(
                "SELECT height, hash, prev_hash, merkle_root, time, version, bits, nonce, \
                 tx_count, size, weight \
                 FROM {db}.blocks WHERE {db}.blocks.hash = {h} LIMIT 1",
                db = self.db,
            );
            let json_sql = format!(
                "SELECT height, hex(hash) AS hash, hex(prev_hash) AS prev_hash, \
                 hex(merkle_root) AS merkle_root, time, version, bits, nonce, \
                 tx_count, size, weight \
                 FROM {db}.blocks WHERE {db}.blocks.hash = {h} LIMIT 1",
                db = self.db,
            );
            Ok(self.query_dual::<BlockRow>(&rb_sql, &json_sql)?.into_iter().next())
        })
    }

    /// Resolve an Electrum scripthash to the stored `(script_type, hash)` via
    /// the `scripthash_map` lookup table.
    pub fn resolve_scripthash(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<(u8, [u8; 32])>, StoreError> {
        self.sf_scripthash.execute(*scripthash, || {
            let k = Sql::key64(scripthash);
            let sh = Sql::hash(scripthash);
            let rb_sql = format!(
                "SELECT script_type, address_hash \
                 FROM {}.scripthash_map WHERE sh_key = {k} AND scripthash = {} LIMIT 1",
                self.db, sh
            );
            let json_sql = format!(
                "SELECT script_type, hex(address_hash) AS address_hash \
                 FROM {}.scripthash_map WHERE sh_key = {k} AND scripthash = {} LIMIT 1",
                self.db, sh
            );
            let row = self
                .query_dual::<ScriptHashRow>(&rb_sql, &json_sql)?
                .into_iter()
                .next();
            match row {
                Some(r) => Ok(Some((r.script_type, parse_hex32(&r.address_hash)?))),
                None => Ok(None),
            }
        })
    }

    /// Resolve multiple Electrum scripthashes in a single ClickHouse `IN (...)` query (Project 7).
    pub fn resolve_scripthashes_batch(
        &self,
        scripthashes: &[[u8; 32]],
    ) -> Result<ScriptHashMap, StoreError> {
        let mut out = ScriptHashMap::default();
        if scripthashes.is_empty() {
            return Ok(out);
        }
        if scripthashes.len() == 1 {
            if let Some(v) = self.resolve_scripthash(&scripthashes[0])? {
                out.insert(scripthashes[0], v);
            }
            return Ok(out);
        }
        let key_list = Sql::key64_in_list(scripthashes);
        let in_list = Sql::hash_in_list(scripthashes);
        if self.use_row_binary {
            let sql = format!(
                "SELECT scripthash, any(script_type) AS script_type, \
                 toFixedString(any(address_hash), 32) AS address_hash \
                 FROM {db}.scripthash_map WHERE sh_key IN {key_list} AND scripthash IN {in_list} GROUP BY scripthash",
                db = self.db,
            );
            let rows: Vec<BatchScriptHashRow> = decode_rows(&self.transport.query_row_binary(&sql)?)?;
            for r in rows {
                out.insert(r.scripthash, (r.script_type, r.address_hash));
            }
        } else {
            let sql = format!(
                "SELECT hex(scripthash) AS scripthash, any(script_type) AS script_type, \
                 hex(any(address_hash)) AS address_hash \
                 FROM {db}.scripthash_map WHERE sh_key IN {key_list} AND {db}.scripthash_map.scripthash IN {in_list} \
                 GROUP BY {db}.scripthash_map.scripthash",
                db = self.db,
            );
            for r in self.query::<JsonBatchScriptHashRow>(&sql)? {
                out.insert(
                    parse_hex32(&r.scripthash)?,
                    (r.script_type, parse_hex32(&r.address_hash)?),
                );
            }
        }
        Ok(out)
    }

    /// Fetch `address_stats` for multiple addresses in a single `WHERE address_hash IN (...)` query (Project 7).
    pub fn address_stats_batch(
        &self,
        address_hashes: &[[u8; 32]],
    ) -> Result<FxHashMap<[u8; 32], AddressStatsRow>, StoreError> {
        let mut out = FxHashMap::default();
        if address_hashes.is_empty() {
            return Ok(out);
        }
        if address_hashes.len() == 1 {
            if let Some(s) = self.address_stats(&address_hashes[0])? {
                out.insert(address_hashes[0], s);
            }
            return Ok(out);
        }
        let key_list = Sql::key64_in_list(address_hashes);
        let in_list = Sql::hash_in_list(address_hashes);
        if self.use_row_binary {
            let sql = format!(
                "SELECT address_hash, \
                 toUInt64(sum(funded_count)) AS funded_count, \
                 toUInt64(sum(funded_sum)) AS funded_sum, \
                 toUInt64(sum(spent_count)) AS spent_count, \
                 toUInt64(sum(spent_sum)) AS spent_sum, \
                 toUInt64(sum(history_count)) AS history_count \
                 FROM {db}.address_stats WHERE addr_key IN {key_list} AND address_hash IN {in_list} \
                 GROUP BY address_hash",
                db = self.db,
            );
            let rows: Vec<BatchAddressStatsRow> = decode_rows(&self.transport.query_row_binary(&sql)?)?;
            for r in rows {
                out.insert(r.address_hash, r.stats);
            }
        } else {
            let sql = format!(
                "SELECT hex(address_hash) AS address_hash, \
                 sum(funded_count) AS funded_count, sum(funded_sum) AS funded_sum, \
                 sum(spent_count) AS spent_count, sum(spent_sum) AS spent_sum, \
                 sum(history_count) AS history_count \
                 FROM {db}.address_stats WHERE addr_key IN {key_list} AND {db}.address_stats.address_hash IN {in_list} \
                 GROUP BY {db}.address_stats.address_hash",
                db = self.db,
            );
            for r in self.query::<JsonBatchAddressStatsRow>(&sql)? {
                out.insert(
                    parse_hex32(&r.address_hash)?,
                    AddressStatsRow {
                        funded_count: r.funded_count,
                        funded_sum: r.funded_sum,
                        spent_count: r.spent_count,
                        spent_sum: r.spent_sum,
                        history_count: r.history_count,
                    },
                );
            }
        }
        Ok(out)
    }

    /// Fetch `address_history` for multiple addresses in a single `WHERE address_hash IN (...)` query (Project 7),
    /// using ClickHouse `LIMIT {per_addr_limit} BY address_hash` so every address gets up to `per_addr_limit` rows.
    pub fn address_history_batch(
        &self,
        address_hashes: &[[u8; 32]],
        per_addr_limit: u32,
    ) -> Result<FxHashMap<[u8; 32], Vec<HistoryRow>>, StoreError> {
        let mut out: FxHashMap<[u8; 32], Vec<HistoryRow>> = FxHashMap::default();
        for h in address_hashes {
            out.entry(*h).or_default();
        }
        if address_hashes.is_empty() {
            return Ok(out);
        }
        if address_hashes.len() == 1 {
            out.insert(
                address_hashes[0],
                self.address_history(&address_hashes[0], per_addr_limit)?,
            );
            return Ok(out);
        }
        let key_list = Sql::key64_in_list(address_hashes);
        let in_list = Sql::hash_in_list(address_hashes);
        if self.use_row_binary {
            let sql = format!(
                "SELECT address_hash, txid, height, tx_index, value_sat, kind \
                 FROM {db}.address_history \
                 WHERE addr_key IN {key_list} AND address_hash IN {in_list} \
                 ORDER BY address_hash ASC, height ASC, tx_index ASC \
                 LIMIT {per_addr_limit} BY address_hash",
                db = self.db,
            );
            let rows: Vec<BatchHistoryRow> = decode_rows(&self.transport.query_row_binary(&sql)?)?;
            for r in rows {
                out.entry(r.address_hash).or_default().push(r.row);
            }
        } else {
            let sql = format!(
                "SELECT hex(address_hash) AS address_hash, hex(txid) AS txid, \
                 height, tx_index, value_sat, kind \
                 FROM {db}.address_history \
                 WHERE addr_key IN {key_list} AND {db}.address_history.address_hash IN {in_list} \
                 ORDER BY {db}.address_history.address_hash ASC, height ASC, tx_index ASC \
                 LIMIT {per_addr_limit} BY {db}.address_history.address_hash",
                db = self.db,
            );
            for r in self.query::<JsonBatchHistoryRow>(&sql)? {
                out.entry(parse_hex32(&r.address_hash)?)
                    .or_default()
                    .push(HistoryRow {
                        txid: r.txid,
                        height: r.height,
                        tx_index: r.tx_index,
                        value_sat: r.value_sat,
                        kind: r.kind,
                    });
            }
        }
        Ok(out)
    }

    /// Fetch `address_utxos` for multiple addresses in a single `WHERE address_hash IN (...)` query (Project 7).
    pub fn address_utxos_batch(
        &self,
        address_hashes: &[[u8; 32]],
        per_addr_limit: u32,
    ) -> Result<FxHashMap<[u8; 32], Vec<UtxoRow>>, StoreError> {
        let mut out: FxHashMap<[u8; 32], Vec<UtxoRow>> = FxHashMap::default();
        for h in address_hashes {
            out.entry(*h).or_default();
        }
        if address_hashes.is_empty() {
            return Ok(out);
        }
        if address_hashes.len() == 1 {
            out.insert(
                address_hashes[0],
                self.address_utxos(&address_hashes[0], per_addr_limit)?,
            );
            return Ok(out);
        }
        let key_list = Sql::key64_in_list(address_hashes);
        let in_list = Sql::hash_in_list(address_hashes);
        if self.use_row_binary {
            let sql = format!(
                "SELECT u.address_hash AS address_hash, u.txid AS txid, u.output_index AS output_index, \
                 u.value_sat AS value_sat, u.height AS height, \
                 toUInt32(if(t.tx_index > 0, t.tx_index, u.tx_index)) AS tx_index, \
                 toFixedString(b.hash, 32) AS block_hash, b.time AS block_time \
                 FROM ( \
                     SELECT address_hash, txid, output_index, \
                            anyIf(value_sat, sign = 1) AS value_sat, \
                            anyIf(height, sign = 1) AS height, \
                            anyIf(tx_index, sign = 1) AS tx_index \
                     FROM {db}.utxos_by_address \
                     WHERE addr_key IN {key_list} AND address_hash IN {in_list} \
                     GROUP BY address_hash, txid, output_index \
                     HAVING sum(sign) > 0 \
                 ) AS u \
                 LEFT JOIN {db}.transactions_by_txid AS t ON u.txid = t.txid \
                 LEFT JOIN {db}.blocks AS b ON u.height = b.height \
                 ORDER BY u.address_hash ASC, u.height ASC, tx_index ASC, u.output_index ASC \
                 LIMIT {per_addr_limit} BY u.address_hash",
                db = self.db,
            );
            let rows: Vec<BatchUtxoRow> = decode_rows(&self.transport.query_row_binary(&sql)?)?;
            for r in rows {
                out.entry(r.address_hash).or_default().push(r.row);
            }
        } else {
            let sql = format!(
                "SELECT hex(u.address_hash) AS address_hash, hex(u.txid) AS txid, \
                 u.output_index AS output_index, u.value_sat AS value_sat, u.height AS height, \
                 if(t.tx_index > 0, t.tx_index, u.tx_index) AS tx_index, \
                 hex(b.hash) AS block_hash, b.time AS block_time \
                 FROM ( \
                     SELECT address_hash, txid, output_index, \
                            anyIf(value_sat, sign = 1) AS value_sat, \
                            anyIf(height, sign = 1) AS height, \
                            anyIf(tx_index, sign = 1) AS tx_index \
                     FROM {db}.utxos_by_address \
                     WHERE addr_key IN {key_list} AND address_hash IN {in_list} \
                     GROUP BY address_hash, txid, output_index \
                     HAVING sum(sign) > 0 \
                 ) AS u \
                 LEFT JOIN {db}.transactions_by_txid AS t ON u.txid = t.txid \
                 LEFT JOIN {db}.blocks AS b ON u.height = b.height \
                 ORDER BY u.address_hash ASC, u.height ASC, tx_index ASC, u.output_index ASC \
                 LIMIT {per_addr_limit} BY u.address_hash",
                db = self.db,
            );
            for r in self.query::<JsonBatchUtxoRow>(&sql)? {
                out.entry(parse_hex32(&r.address_hash)?)
                    .or_default()
                    .push(UtxoRow {
                        txid: r.txid,
                        output_index: r.output_index,
                        value_sat: r.value_sat,
                        height: r.height,
                        tx_index: r.tx_index,
                        block_hash: r.block_hash,
                        block_time: r.block_time,
                    });
            }
        }
        Ok(out)
    }

    /// Address prefix search (Esplora `/address-prefix`).
    pub fn address_prefix(&self, prefix: &str, limit: u32) -> Result<Vec<PrefixRow>, StoreError> {
        let sql = format!(
            "SELECT address, any(script_type) AS script_type FROM {db}.address_prefix \
             WHERE startsWith(address, {pfx}) \
             GROUP BY address ORDER BY address LIMIT {limit}",
            db = self.db,
            pfx = Sql::like_prefix(prefix),
        );
        self.query_dual(&sql, &sql)
    }

    /// Outputs of a transaction at a known `(height, tx_index)` position,
    /// hitting `outputs`'s `(height, tx_index, output_index)` primary key with
    /// zero subquery overhead.
    pub fn tx_outputs_at(
        &self,
        height: u32,
        tx_index: u32,
    ) -> Result<Vec<OutputDetailRow>, StoreError> {
        let rb_sql = format!(
            "SELECT output_index, value_sat, script_type, address_hash \
             FROM {db}.outputs \
             WHERE height = {height} AND tx_index = {tx_index} \
             ORDER BY output_index ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT output_index, value_sat, script_type, hex(address_hash) AS address_hash \
             FROM {db}.outputs \
             WHERE height = {height} AND tx_index = {tx_index} \
             ORDER BY output_index ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Outputs of a transaction (for callers that only have `txid`).
    ///
    /// Pushes `(height, tx_index)` down via `transactions_by_txid` so ClickHouse
    /// seeks directly into `outputs`'s `(height, tx_index, output_index)`
    /// primary key.
    pub fn tx_outputs(&self, txid: &[u8; 32]) -> Result<Vec<OutputDetailRow>, StoreError> {
        let h = Sql::hash(txid);
        let rb_sql = format!(
            "SELECT output_index, value_sat, script_type, address_hash \
             FROM {db}.outputs \
             WHERE (height, tx_index) IN \
               (SELECT height, tx_index FROM {db}.transactions_by_txid WHERE txid = {h}) \
             ORDER BY output_index ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT output_index, value_sat, script_type, hex(address_hash) AS address_hash \
             FROM {db}.outputs \
             WHERE (height, tx_index) IN \
               (SELECT height, tx_index FROM {db}.transactions_by_txid WHERE txid = {h}) \
             ORDER BY output_index ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Inputs of a transaction at a known `(height, tx_index)` position,
    /// hitting `inputs`'s `(height, tx_index, input_index)` primary key with
    /// zero subquery overhead.
    pub fn tx_inputs_at(
        &self,
        height: u32,
        tx_index: u32,
    ) -> Result<Vec<InputDetailRow>, StoreError> {
        let rb_sql = format!(
            "SELECT input_index, prev_txid, prev_vout, \
             sequence, is_coinbase, spent_value_sat, spent_script_type, \
             spent_address_hash \
             FROM {db}.inputs \
             WHERE height = {height} AND tx_index = {tx_index} \
             ORDER BY input_index ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT input_index, hex(prev_txid) AS prev_txid, prev_vout, \
             sequence, is_coinbase, spent_value_sat, spent_script_type, \
             hex(spent_address_hash) AS spent_address_hash \
             FROM {db}.inputs \
             WHERE height = {height} AND tx_index = {tx_index} \
             ORDER BY input_index ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Inputs of a transaction (for callers that only have `txid`).
    ///
    /// Pushes `(height, tx_index)` down via `transactions_by_txid` so ClickHouse
    /// seeks directly into `inputs`'s `(height, tx_index, input_index)` primary
    /// key.
    pub fn tx_inputs(&self, txid: &[u8; 32]) -> Result<Vec<InputDetailRow>, StoreError> {
        let h = Sql::hash(txid);
        let rb_sql = format!(
            "SELECT input_index, prev_txid, prev_vout, \
             sequence, is_coinbase, spent_value_sat, spent_script_type, \
             spent_address_hash \
             FROM {db}.inputs \
             WHERE (height, tx_index) IN \
               (SELECT height, tx_index FROM {db}.transactions_by_txid WHERE txid = {h}) \
             ORDER BY input_index ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT input_index, hex(prev_txid) AS prev_txid, prev_vout, \
             sequence, is_coinbase, spent_value_sat, spent_script_type, \
             hex(spent_address_hash) AS spent_address_hash \
             FROM {db}.inputs \
             WHERE (height, tx_index) IN \
               (SELECT height, tx_index FROM {db}.transactions_by_txid WHERE txid = {h}) \
             ORDER BY input_index ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Funding + spending summaries for a txid (used to build address tx lists
    /// and per-transaction net value).
    pub fn tx_summaries(&self, txid: &[u8; 32]) -> Result<Vec<TxSummaryRow>, StoreError> {
        let tx = Sql::hash(txid);
        let rb_sql = format!(
            "SELECT txid, height, value_sat, kind \
             FROM {db}.address_history WHERE {db}.address_history.txid = {tx}",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT hex(txid) AS txid, height, value_sat, kind \
             FROM {db}.address_history WHERE {db}.address_history.txid = {tx}",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Transaction ids in a block, in block order.
    pub fn block_txids(&self, height: u32) -> Result<Vec<TxidRow>, StoreError> {
        let rb_sql = format!(
            "SELECT txid FROM {}.transactions \
             WHERE height = {} ORDER BY tx_index ASC",
            self.db, height
        );
        let json_sql = format!(
            "SELECT hex(txid) AS txid FROM {}.transactions \
             WHERE height = {} ORDER BY tx_index ASC",
            self.db, height
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// A page of full transaction rows for `/block/:hash/txs[/:start_index]`.
    /// Esplora's page size is 25 transactions; `start_index` is a tx index
    /// within the block (not a byte offset).
    pub fn block_txs_page(
        &self,
        height: u32,
        start_index: u32,
        limit: u32,
    ) -> Result<Vec<BlockTxRow>, StoreError> {
        let rb_sql = format!(
            "SELECT txid, tx_index, version, locktime, size, weight, fee \
             FROM {db}.transactions \
             WHERE height = {height} AND tx_index >= {start_index} \
             ORDER BY tx_index ASC LIMIT {limit}",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT hex(txid) AS txid, tx_index, version, locktime, size, weight, fee \
             FROM {db}.transactions \
             WHERE height = {height} AND tx_index >= {start_index} \
             ORDER BY tx_index ASC LIMIT {limit}",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Inputs belonging to the transaction page `[start_index, start_index+limit)`.
    pub fn block_inputs_page(
        &self,
        height: u32,
        start_index: u32,
        limit: u32,
    ) -> Result<Vec<BlockInputRow>, StoreError> {
        let rb_sql = format!(
            "SELECT tx_index, input_index, prev_txid, prev_vout, \
             sequence, is_coinbase, spent_value_sat, spent_script_type, spent_address_hash \
             FROM {db}.inputs \
             WHERE height = {height} AND tx_index >= {start_index} \
               AND tx_index < {start_index} + {limit} \
             ORDER BY tx_index ASC, input_index ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT tx_index, input_index, hex(prev_txid) AS prev_txid, prev_vout, \
             sequence, is_coinbase, spent_value_sat, spent_script_type, \
             hex(spent_address_hash) AS spent_address_hash \
             FROM {db}.inputs \
             WHERE height = {height} AND tx_index >= {start_index} \
               AND tx_index < {start_index} + {limit} \
             ORDER BY tx_index ASC, input_index ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Outputs belonging to the transaction page `[start_index, start_index+limit)`.
    pub fn block_outputs_page(
        &self,
        height: u32,
        start_index: u32,
        limit: u32,
    ) -> Result<Vec<BlockOutputRow>, StoreError> {
        let rb_sql = format!(
            "SELECT tx_index, output_index, value_sat, script_type, address_hash \
             FROM {db}.outputs \
             WHERE height = {height} AND tx_index >= {start_index} \
               AND tx_index < {start_index} + {limit} \
             ORDER BY tx_index ASC, output_index ASC",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT tx_index, output_index, value_sat, script_type, \
             hex(address_hash) AS address_hash \
             FROM {db}.outputs \
             WHERE height = {height} AND tx_index >= {start_index} \
               AND tx_index < {start_index} + {limit} \
             ORDER BY tx_index ASC, output_index ASC",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Look up the transaction id at `(height, tx_index)` (for `blockchain.transaction.id_from_pos`).
    pub fn txid_at(&self, height: u32, tx_index: u32) -> Result<Option<String>, StoreError> {
        let rb_sql = format!(
            "SELECT txid FROM {}.transactions \
             WHERE height = {} AND tx_index = {} LIMIT 1",
            self.db, height, tx_index
        );
        let json_sql = format!(
            "SELECT hex(txid) AS txid FROM {}.transactions \
             WHERE height = {} AND tx_index = {} LIMIT 1",
            self.db, height, tx_index
        );
        Ok(self
            .query_dual::<TxidRow>(&rb_sql, &json_sql)?
            .into_iter()
            .next()
            .map(|r| r.txid))
    }

    /// Look up the on-disk `blkNNNNN.dat` byte position of a confirmed transaction.
    /// Returns `None` if the transaction is absent or if the block was indexed
    /// without local `blkNNNNN.dat` positional offsets (`blk_data_offset == 0`).
    pub fn tx_raw_pos(&self, txid: &[u8; 32]) -> Result<Option<TxRawPosRow>, StoreError> {
        let sql = format!(
            "SELECT b.blk_file_id AS blk_file_id, b.blk_data_offset AS blk_data_offset, \
             x.tx_offset AS tx_offset, x.size AS tx_len \
             FROM {db}.transactions_by_txid t \
             INNER JOIN {db}.transactions x \
               ON t.txid = x.txid AND t.height = x.height AND t.tx_index = x.tx_index \
             INNER JOIN {db}.blocks b ON b.height = t.height \
             WHERE t.txid = {txid} LIMIT 1",
            db = self.db,
            txid = Sql::hash(txid),
        );
        let row = self.query_dual::<TxRawPosRow>(&sql, &sql)?.into_iter().next();
        Ok(row.filter(|r| r.blk_data_offset > 0 && r.tx_len > 0))
    }

    /// Look up the on-disk `blkNNNNN.dat` byte position of a confirmed block by hash.
    /// Returns `None` if the block is absent or has `blk_data_offset == 0`.
    pub fn block_raw_pos(&self, hash: &[u8; 32]) -> Result<Option<BlockRawPosRow>, StoreError> {
        let sql = format!(
            "SELECT blk_file_id, blk_data_offset, size \
             FROM {db}.blocks WHERE {db}.blocks.hash = {hash} LIMIT 1",
            db = self.db,
            hash = Sql::hash(hash),
        );
        let row = self
            .query_dual::<BlockRawPosRow>(&sql, &sql)?
            .into_iter()
            .next();
        Ok(row.filter(|r| r.blk_data_offset > 0 && r.size > 0))
    }

    /// Look up a precomputed BIP-158 Compact Block Filter by height (`block_filters` table, Project 15).
    pub fn block_filter_by_height(
        &self,
        height: u32,
    ) -> Result<Option<BlockFilterRow>, StoreError> {
        let rb_sql = format!(
            "SELECT height, block_hash, filter_hash, filter_header, filter_bytes \
             FROM {db}.block_filters WHERE height = {height} LIMIT 1",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT height, hex(block_hash) AS block_hash, hex(filter_hash) AS filter_hash, \
             hex(filter_header) AS filter_header, filter_bytes \
             FROM {db}.block_filters WHERE height = {height} LIMIT 1",
            db = self.db,
        );
        Ok(self
            .query_dual::<BlockFilterRow>(&rb_sql, &json_sql)?
            .into_iter()
            .next())
    }

    /// Fetch all reconstructable output + spent-input `(script_type, address_hash)` pairs in a block
    /// for on-the-fly BIP-158 Basic Filter synthesis when `block_filters` is empty (Project 15).
    pub fn block_filter_scripts(&self, height: u32) -> Result<Vec<BlockScriptRow>, StoreError> {
        let rb_sql = format!(
            "SELECT script_type, address_hash FROM {db}.outputs \
             WHERE height = {height} AND script_type IN (2, 3, 4, 5, 6) \
             UNION ALL \
             SELECT spent_script_type AS script_type, spent_address_hash AS address_hash \
             FROM {db}.inputs \
             WHERE height = {height} AND is_coinbase = 0 AND spent_script_type IN (2, 3, 4, 5, 6)",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT script_type, hex(address_hash) AS address_hash FROM {db}.outputs \
             WHERE height = {height} AND script_type IN (2, 3, 4, 5, 6) \
             UNION ALL \
             SELECT spent_script_type AS script_type, hex(spent_address_hash) AS address_hash \
             FROM {db}.inputs \
             WHERE height = {height} AND is_coinbase = 0 AND spent_script_type IN (2, 3, 4, 5, 6)",
            db = self.db,
        );
        self.query_dual(&rb_sql, &json_sql)
    }

    /// Look up the Confirmed UTXO value of `(txid, vout)` directly from ClickHouse's
    /// `outputs` table (used as a stateless `PrevoutLookup` in standalone `bidx serve`,
    /// Project 14).
    pub fn prevout_from_outputs(
        &self,
        txid: &[u8; 32],
        vout: u32,
    ) -> Result<Option<bidx_live::UtxoValue>, StoreError> {
        let h = Sql::hash(txid);
        let rb_sql = format!(
            "SELECT height, value_sat, script_type, address_hash \
             FROM {db}.outputs \
             WHERE (height, tx_index) IN \
               (SELECT height, tx_index FROM {db}.transactions_by_txid WHERE txid = {h}) \
             AND output_index = {vout} \
             LIMIT 1",
            db = self.db,
        );
        let json_sql = format!(
            "SELECT height, value_sat, script_type, hex(address_hash) AS address_hash \
             FROM {db}.outputs \
             WHERE (height, tx_index) IN \
               (SELECT height, tx_index FROM {db}.transactions_by_txid WHERE txid = {h}) \
             AND output_index = {vout} \
             LIMIT 1",
            db = self.db,
        );
        let Some(row) = self
            .query_dual::<PrevoutDetailRow>(&rb_sql, &json_sql)?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let addr_hash = parse_hex32(&row.address_hash)?;
        Ok(Some(bidx_live::UtxoValue {
            value_sat: row.value_sat,
            script_type: row.script_type,
            height: row.height,
            address_hash: addr_hash,
        }))
    }
}

impl bidx_live::PrevoutLookup for Store {
    fn get_prevout(
        &self,
        txid: &[u8; 32],
        vout: u32,
    ) -> Result<Option<bidx_live::UtxoValue>, bidx_live::UtxoError> {
        self.prevout_from_outputs(txid, vout)
            .map_err(|e| bidx_live::UtxoError::Io(std::io::Error::other(e.to_string())))
    }
}

/// Parse a 64-char hex string into 32 bytes.
pub fn parse_hex32(s: &str) -> Result<[u8; 32], StoreError> {
    if s.len() != 64 {
        return Err(StoreError::Parse(format!(
            "expected 64 hex chars, got {}",
            s.len()
        )));
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&s[2 * i..2 * i + 2], 16)
            .map_err(|e| StoreError::Parse(format!("bad hex: {e}")))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A transport that records the SQL it was asked and returns a canned body.
    struct MockTransport {
        body: String,
        last_sql: Mutex<String>,
        fail: bool,
    }

    impl MockTransport {
        fn ok(body: &str) -> Self {
            MockTransport {
                body: body.to_string(),
                last_sql: Mutex::new(String::new()),
                fail: false,
            }
        }
        fn failing() -> Self {
            MockTransport {
                body: String::new(),
                last_sql: Mutex::new(String::new()),
                fail: true,
            }
        }
        fn sql(&self) -> String {
            self.last_sql.lock().unwrap().clone()
        }
    }

    impl Transport for MockTransport {
        fn query(&self, sql: &str) -> Result<String, StoreError> {
            *self.last_sql.lock().unwrap() = sql.to_string();
            if self.fail {
                return Err(StoreError::Transport("boom".into()));
            }
            Ok(self.body.clone())
        }
    }

    fn store_with(body: &str) -> (Store, std::sync::Arc<MockTransport>) {
        let t = std::sync::Arc::new(MockTransport::ok(body));
        // Wrap in a forwarding transport so we can keep a handle for assertions.
        struct Fwd(std::sync::Arc<MockTransport>);
        impl Transport for Fwd {
            fn query(&self, sql: &str) -> Result<String, StoreError> {
                self.0.query(sql)
            }
        }
        let s = Store::new(Box::new(Fwd(t.clone())), "bitcoin");
        (s, t)
    }

    #[test]
    fn sql_binds_hashes_as_hex_not_raw_input() {
        let h = [0xABu8; 32];
        assert_eq!(Sql::hash(&h), format!("unhex('{}')", "ab".repeat(32)));
        // A short slice still hex-encodes cleanly.
        assert_eq!(Sql::hash(&[0x00, 0xff]), "unhex('00ff')");
    }

    #[test]
    fn sql_escapes_string_literals_and_prefixes() {
        assert_eq!(Sql::str_lit("a'b"), "'a\\'b'");
        assert_eq!(Sql::str_lit("a\\b"), "'a\\\\b'");
        assert_eq!(Sql::like_prefix("bc1q%_\\"), "'bc1q\\%\\_\\\\'");
        // A quote in a prefix cannot break out.
        assert_eq!(Sql::like_prefix("x'"), "'x\\''");
    }

    #[test]
    fn tip_height_parses_and_handles_empty() {
        let (s, t) = store_with(r#"{"meta":[],"data":[{"height":"840000"}],"rows":1}"#);
        assert_eq!(s.tip_height().unwrap(), Some(840000));
        assert!(t.sql().contains("max(height)"));

        let (s, _) = store_with(r#"{"meta":[],"data":[{"height":null}],"rows":1}"#);
        // null height → max() of empty set; we treat a null as no rows.
        // (ClickHouse returns 0 for max() of an empty set, not null, but guard both.)
        assert!(s.tip_height().is_err() || s.tip_height().unwrap().is_some());
    }

    #[test]
    fn schema_version_reads_meta_schema_and_handles_empty() {
        let (s, t) = store_with(r#"{"data":[{"version":"7"}],"rows":1}"#);
        assert_eq!(s.schema_version().unwrap(), 7);
        assert!(t.sql().contains("FROM bitcoin.meta_schema"));
        assert!(t.sql().contains("max(version)"));

        let (s, _) = store_with(r#"{"data":[],"rows":0}"#);
        assert_eq!(s.schema_version().unwrap(), 0);
    }

    #[test]
    fn address_stats_binds_hash_and_parses_numeric_strings() {
        let body = r#"{"meta":[],"data":[{"funded_count":"3","funded_sum":"5000","spent_count":"1","spent_sum":"2000","history_count":"4"}],"rows":1}"#;
        let (s, t) = store_with(body);
        let row = s.address_stats(&[0x11u8; 32]).unwrap().unwrap();
        assert_eq!(row.funded_count, 3);
        assert_eq!(row.funded_sum, 5000);
        assert_eq!(row.spent_count, 1);
        assert_eq!(row.spent_sum, 2000);
        assert_eq!(row.history_count, 4);
        assert!(t
            .sql()
            .contains(&format!("address_hash = unhex('{}')", "11".repeat(32))));
        assert!(t.sql().contains("FROM bitcoin.address_stats"));
    }

    #[test]
    fn address_utxos_and_history_parse() {
        let utxo = r#"{"data":[{"txid":"abab","output_index":1,"value_sat":"4200","height":100,"tx_index":2,"block_hash":"ccdd","block_time":1700000000}],"rows":1}"#;
        let (s, t) = store_with(utxo);
        let rows = s.address_utxos(&[0u8; 32], 50).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].output_index, 1);
        assert_eq!(rows[0].value_sat, 4200);
        assert_eq!(rows[0].tx_index, 2);
        assert_eq!(rows[0].block_hash, "ccdd");
        assert_eq!(rows[0].block_time, 1700000000);
        assert!(t.sql().contains("FROM bitcoin.utxos_by_address"));
        assert!(t.sql().contains("HAVING sum(sign) > 0"));
        assert!(t
            .sql()
            .contains("ORDER BY u.height ASC, tx_index ASC, u.output_index ASC"));

        let hist = r#"{"data":[{"txid":"cd","height":5,"tx_index":1,"value_sat":-100,"kind":1}],"rows":1}"#;
        let (s, t) = store_with(hist);
        let rows = s.address_history(&[0u8; 32], 50).unwrap();
        assert_eq!(rows[0].value_sat, -100);
        assert_eq!(rows[0].kind, 1);
        assert_eq!(rows[0].tx_index, 1);
        assert!(t.sql().contains("ORDER BY height ASC, tx_index ASC"));
    }

    #[test]
    fn outspends_tx_and_blocks_parse() {
        let (s, _) =
            store_with(r#"{"data":[{"spent_vout":0,"spending_txid":"ff","spending_input_index":1,"height":9,"block_hash":"aa","block_time":100}],"rows":1}"#);
        let r = s.tx_outspends(&[0u8; 32]).unwrap();
        assert_eq!(r[0].spent_vout, 0);
        assert_eq!(r[0].spending_txid, "ff");
        assert_eq!(r[0].spending_input_index, 1);

        let (s, _) = store_with(
            r#"{"data":[{"txid":"aa","height":1,"tx_index":2,"version":2,"locktime":0,"size":200,"weight":800,"fee":"150","output_count":2}],"rows":1}"#,
        );
        let tx = s.tx(&[0u8; 32]).unwrap().unwrap();
        assert_eq!(tx.tx_index, 2);
        assert_eq!(tx.version, 2);
        assert_eq!(tx.fee, 150);
        assert_eq!(tx.output_count, 2);
        let tx_at = s.tx_at(1, 2).unwrap().unwrap();
        assert_eq!(tx_at.tx_index, 2);
        // Empty result → None.
        let (s, _) = store_with(r#"{"data":[],"rows":0}"#);
        assert!(s.tx(&[0u8; 32]).unwrap().is_none());
        assert!(s.tx_at(1, 2).unwrap().is_none());
        assert_eq!(s.address_tx_count(&[0u8; 32]).unwrap(), 0);
        assert_eq!(s.block_mediantime(5, 123).unwrap(), 123);

        let (s_cnt, _) = store_with(r#"{"data":[{"cnt":"7"}],"rows":1}"#);
        assert_eq!(s_cnt.address_tx_count(&[0u8; 32]).unwrap(), 7);

        let (s_pos, t_pos) = store_with(r#"{"data":[{"txid":"aa","height":10,"tx_index":1}],"rows":1}"#);
        assert_eq!(s_pos.address_tx_positions(&[0u8; 32], None, 25).unwrap().len(), 1);
        assert!(!t_pos.sql().contains("height <"));
        assert_eq!(s_pos.address_tx_positions(&[0u8; 32], Some((12, 3)), 25).unwrap().len(), 1);
        assert!(t_pos.sql().contains("height < 12"));

        let (s_mtp, _) = store_with(r#"{"data":[{"time":30},{"time":10},{"time":20}],"rows":3}"#);
        assert_eq!(s_mtp.block_mediantime(0, 99).unwrap(), 99);
        assert_eq!(s_mtp.block_mediantime(2, 99).unwrap(), 20);

        let blk = r#"{"data":[{"height":1,"hash":"aa","prev_hash":"bb","merkle_root":"cc","time":123,"version":1,"bits":486604799,"nonce":7,"tx_count":2,"size":500,"weight":1800}],"rows":1}"#;
        let (s, _) = store_with(blk);
        let b = s.block_by_height(1).unwrap().unwrap();
        assert_eq!(b.tx_count, 2);
        assert_eq!(b.weight, 1800);
        assert!((b.difficulty() - 1.0).abs() < 1e-9);
        assert_eq!(compact_bits_to_difficulty(0), 0.0);
        assert_eq!(compact_bits_to_difficulty(0x0180_0000), 0.0);
        assert_eq!(compact_bits_to_difficulty(0x0100_0001), 0.0);
        assert!(compact_bits_to_difficulty(0x1b04_04cb) > 0.0);
        assert!(compact_bits_to_difficulty(0x1d00_ffff) > 0.0);
        assert!(compact_bits_to_difficulty(0x207f_ffff) > 0.0);
        assert!(compact_bits_to_difficulty(0x0312_3456) > 0.0);
        assert!(compact_bits_to_difficulty(0x1f00_0001) > 0.0);
        assert!(compact_bits_to_difficulty(0x2000_0100) > 0.0);
        assert_eq!(compact_bits_to_difficulty(0x2101_0000), 0.0);
        assert_eq!(s.blocks_from_height(5, 10).unwrap().len(), 1);
        let b2 = s.block_by_hash(&[0u8; 32]).unwrap().unwrap();
        assert_eq!(b2.height, 1);
    }

    #[test]
    fn resolve_scripthash_and_prefix() {
        let body = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            "ab".repeat(32)
        );
        let (s, t) = store_with(&body);
        let (ty, h) = s.resolve_scripthash(&[0x22u8; 32]).unwrap().unwrap();
        assert_eq!(ty, 2);
        assert_eq!(h, [0xab; 32]);
        assert!(t.sql().contains("scripthash_map"));

        let (s, _) = store_with(r#"{"data":[],"rows":0}"#);
        assert!(s.resolve_scripthash(&[0u8; 32]).unwrap().is_none());

        let (s, t) = store_with(r#"{"data":[{"address":"bc1qxyz","script_type":4}],"rows":1}"#);
        let rows = s.address_prefix("bc1q", 10).unwrap();
        assert_eq!(rows[0].address, "bc1qxyz");
        assert!(t.sql().contains("startsWith(address, 'bc1q')"));
    }

    #[test]
    fn transport_and_parse_errors_surface() {
        let s = Store::new(Box::new(MockTransport::failing()), "bitcoin");
        match s.tip_height() {
            Err(StoreError::Transport(m)) => assert!(m.contains("boom")),
            other => panic!("expected Transport error, got {other:?}"),
        }

        let (s, _) = store_with("not json");
        match s.tip_height() {
            Err(StoreError::Parse(_)) => {}
            other => panic!("expected Parse error, got {other:?}"),
        }
    }

    #[test]
    fn parse_hex32_validates_length_and_chars() {
        assert_eq!(parse_hex32(&"0f".repeat(32)).unwrap()[0], 0x0f);
        assert!(parse_hex32("abcd").is_err());
        assert!(parse_hex32(&"zz".repeat(32)).is_err());
    }

    #[test]
    fn numeric_deserializer_accepts_numbers_and_strings() {
        // Numbers (not strings) must also parse.
        let (s, _) = store_with(
            r#"{"data":[{"funded_count":3,"funded_sum":5000,"spent_count":1,"spent_sum":2000,"history_count":4}],"rows":1}"#,
        );
        let row = s.address_stats(&[0u8; 32]).unwrap().unwrap();
        assert_eq!(row.funded_sum, 5000);
    }

    #[test]
    fn block_header_reconstruction_and_hex_helpers() {
        let prev = "bb".repeat(32);
        let merkle = "cc".repeat(32);
        let blk = format!(
            r#"{{"data":[{{"height":1,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":123,"version":1,"bits":486604799,"nonce":7,"tx_count":2,"size":500,"weight":1800}}],"rows":1}}"#,
            "aa".repeat(32),
            prev,
            merkle
        );
        let (s, _) = store_with(&blk);
        let b = s.block_by_height(1).unwrap().unwrap();
        assert_eq!(b.version, 1);
        assert_eq!(b.bits, 486604799);
        assert_eq!(b.nonce, 7);
        // header must be exactly 80 bytes = 160 hex chars.
        let hdr = b.header_hex().unwrap();
        assert_eq!(hdr.len(), 160);
        // version(1) little-endian is first.
        assert!(hdr.starts_with("01000000"));
        // prev_hash occupies bytes 4..36 in wire order.
        assert_eq!(&hdr[8..8 + 64], prev);

        assert_eq!(to_hex(&[0x00, 0xff]), "00ff");
        assert_eq!(hex_to_bytes("00ff").unwrap(), vec![0x00, 0xff]);
        assert!(hex_to_bytes("abc").is_err());
        assert!(hex_to_bytes("zz").is_err());
        assert_eq!(reverse_hex("0102").unwrap(), "0201");
    }

    #[test]
    fn tx_details_outputs_inputs_and_summaries() {
        let outs = format!(
            r#"{{"data":[{{"output_index":0,"value_sat":"1000","script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            "cd".repeat(32)
        );
        let (s, t) = store_with(&outs);
        let rows = s.tx_outputs(&[0u8; 32]).unwrap();
        assert_eq!(rows[0].output_index, 0);
        assert_eq!(rows[0].value_sat, 1000);
        assert_eq!(rows[0].script_type, 2);
        assert!(t.sql().contains("FROM bitcoin.outputs"));
        assert!(t
            .sql()
            .contains("WHERE (height, tx_index) IN (SELECT height, tx_index FROM bitcoin.transactions_by_txid"));
        let rows_at = s.tx_outputs_at(100, 2).unwrap();
        assert_eq!(rows_at.len(), 1);
        assert!(t.sql().contains("WHERE height = 100 AND tx_index = 2"));
        assert!(!t.sql().contains("AND txid ="));

        let ins = format!(
            r#"{{"data":[{{"input_index":0,"prev_txid":"{}","prev_vout":3,"sequence":4294967295,"is_coinbase":0,"spent_value_sat":"100","spent_script_type":2,"spent_address_hash":"{}"}}],"rows":1}}"#,
            "ef".repeat(32),
            "ab".repeat(32)
        );
        let (s, t) = store_with(&ins);
        let rows = s.tx_inputs(&[0u8; 32]).unwrap();
        assert_eq!(rows[0].prev_vout, 3);
        assert!(t.sql().contains("FROM bitcoin.inputs"));
        assert!(t
            .sql()
            .contains("WHERE (height, tx_index) IN (SELECT height, tx_index FROM bitcoin.transactions_by_txid"));
        let ins_at = s.tx_inputs_at(100, 2).unwrap();
        assert_eq!(ins_at[0].prev_vout, 3);
        assert!(t.sql().contains("WHERE height = 100 AND tx_index = 2"));
        assert!(!t.sql().contains("AND txid ="));

        let sums = r#"{"data":[{"txid":"aa","height":5,"value_sat":-42,"kind":1}],"rows":1}"#;
        let (s, t) = store_with(sums);
        let rows = s.tx_summaries(&[0u8; 32]).unwrap();
        assert_eq!(rows[0].value_sat, -42);
        // The WHERE must qualify the table: `hex(txid) AS txid` creates an
        // alias, and ClickHouse would otherwise resolve `WHERE txid` to the
        // hex-string alias and never match the binary column.
        let sql = t.sql();
        assert!(
            sql.contains("WHERE bitcoin.address_history.txid ="),
            "unqualified WHERE would hit the hex alias: {sql}"
        );
    }

    #[test]
    fn block_by_hash_qualifies_the_where_to_avoid_the_hex_alias() {
        // Regression: `hex(hash) AS hash` makes an unqualified `WHERE hash`
        // resolve to the alias (a String), so block lookups by hash silently
        // returned nothing. The predicate must name the table.
        let blk = r#"{"data":[{"height":1,"hash":"aa","prev_hash":"bb","merkle_root":"cc","time":1,"version":1,"bits":1,"nonce":1,"tx_count":1,"size":1,"weight":1}],"rows":1}"#;
        let (s, t) = store_with(blk);
        let b = s.block_by_hash(&[0u8; 32]).unwrap().unwrap();
        assert_eq!(b.height, 1);
        let sql = t.sql();
        assert!(
            sql.contains("WHERE bitcoin.blocks.hash ="),
            "unqualified WHERE would hit the hex alias: {sql}"
        );
    }

    #[test]
    fn error_display_impls() {
        assert_eq!(StoreError::NotFound.to_string(), "address not found");
        assert_eq!(
            StoreError::Transport("x".into()).to_string(),
            "transport error: x"
        );
        assert!(StoreError::Parse("y".into()).to_string().contains("parse"));
    }

    #[test]
    fn ch_http_transport_builds_url_and_errors_on_unreachable_host() {
        // Constructing the client is infallible here; querying a bogus host
        // must return a Transport error, not panic.
        let t = ChHttpTransport::new("127.0.0.1", 1, "default", None, 1).unwrap();
        let e = t.query("SELECT 1");
        assert!(matches!(e, Err(StoreError::Transport(_))));
    }

    /// A one-shot HTTP server that answers the first connection with a fixed
    /// status line and body, then exits. Lets us exercise the transport's
    /// success and non-2xx paths without a real ClickHouse.
    fn one_shot_http_server(
        status_line: &'static str,
        body: &'static str,
    ) -> (u16, std::thread::JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            if let Ok((mut s, _)) = listener.accept() {
                let mut buf = [0u8; 2048];
                let _ = std::io::Read::read(&mut s, &mut buf);
                let resp = format!(
                    "{status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut s, resp.as_bytes());
            }
        });
        (port, handle)
    }

    #[test]
    fn ch_http_transport_reads_a_successful_response() {
        let (port, h) = one_shot_http_server("HTTP/1.1 200 OK", "{\"data\":[]}");
        // A password exercises the X-ClickHouse-Key header branch.
        let t = ChHttpTransport::new("127.0.0.1", port, "default", Some("pw".into()), 5).unwrap();
        assert_eq!(t.query("SELECT 1").unwrap(), "{\"data\":[]}");
        h.join().unwrap();
    }

    #[test]
    fn ch_http_transport_surfaces_non_2xx_status() {
        let (port, h) = one_shot_http_server("HTTP/1.1 500 Internal Server Error", "boom");
        let t = ChHttpTransport::new("127.0.0.1", port, "default", None, 5).unwrap();
        match t.query("SELECT 1") {
            Err(StoreError::Transport(m)) => assert!(m.contains("500") && m.contains("boom")),
            other => panic!("expected Transport error, got {other:?}"),
        }
        h.join().unwrap();

        // Truncated HTTP body (promised Content-Length: 100, connection closed after 2 bytes)
        // exercises the `resp.text()` error branch.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port2 = listener.local_addr().unwrap().port();
        let h2 = std::thread::spawn(move || {
            if let Ok((mut s, _)) = listener.accept() {
                let mut buf = [0u8; 1024];
                let _ = std::io::Read::read(&mut s, &mut buf);
                let _ = std::io::Write::write_all(
                    &mut s,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nhi",
                );
            }
        });
        let t2 = ChHttpTransport::new("127.0.0.1", port2, "default", None, 5).unwrap();
        assert!(matches!(
            t2.query("SELECT 1"),
            Err(StoreError::Transport(_))
        ));
        h2.join().unwrap();
    }

    /// A one-shot HTTP server that records the raw request line + headers so a
    /// test can assert on the query string and headers the transport sent.
    fn capturing_http_server() -> (u16, std::sync::mpsc::Receiver<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            if let Ok((mut s, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let n = std::io::Read::read(&mut s, &mut buf).unwrap_or(0);
                let _ = tx.send(String::from_utf8_lossy(&buf[..n]).into_owned());
                let body = "{\"data\":[]}";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut s, resp.as_bytes());
            }
        });
        (port, rx)
    }

    #[test]
    fn ch_http_transport_targets_the_configured_database() {
        // The serve layer must query the operator's database, not the
        // hardcoded "default" — otherwise every query hits the wrong schema.
        let (port, rx) = capturing_http_server();
        let t = ChHttpTransport::with_database(
            "127.0.0.1",
            port,
            "default",
            Some("pw".into()),
            "bitcoin",
            5,
        )
        .unwrap();
        assert_eq!(t.query("SELECT 1").unwrap(), "{\"data\":[]}");
        let req = rx.recv().unwrap();
        assert!(req.contains("database=bitcoin"), "request was: {req}");
        // Header names are lowercased on the wire by reqwest.
        let lower = req.to_ascii_lowercase();
        assert!(lower.contains("x-clickhouse-key: pw"), "request was: {req}");
        assert!(req.contains("FORMAT JSON"), "request was: {req}");
    }

    /// Answers `n` connections with `200 {"data":[]}`, counting them.
    fn counting_http_server(n: usize) -> (u16, std::thread::JoinHandle<usize>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let h = std::thread::spawn(move || {
            let mut served = 0;
            for _ in 0..n {
                let Ok((mut s, _)) = listener.accept() else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let _ = std::io::Read::read(&mut s, &mut buf);
                let body = "{\"data\":[]}";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut s, resp.as_bytes());
                served += 1;
            }
            served
        });
        (port, h)
    }

    #[test]
    fn endpoint_url_applies_default_port_only_when_missing() {
        assert_eq!(endpoint_url("http", "ch", 8123), "http://ch:8123/");
        assert_eq!(endpoint_url("https", "ch:8443", 8123), "https://ch:8443/");
        assert_eq!(endpoint_url("http", "[::1]", 8123), "http://[::1]:8123/");
        assert_eq!(endpoint_url("http", "[::1]:9", 8123), "http://[::1]:9/");
    }

    #[test]
    fn with_endpoints_rejects_empty_host_list_and_unknown_scheme() {
        assert!(matches!(
            ChHttpTransport::with_endpoints("http", &[], 8123, "u", None, "db", 1),
            Err(StoreError::Transport(m)) if m.contains("no ClickHouse hosts")
        ));
        assert!(matches!(
            ChHttpTransport::with_endpoints("ftp", &["h"], 8123, "u", None, "db", 1),
            Err(StoreError::Transport(m)) if m.contains("ftp")
        ));
        let t = ChHttpTransport::with_endpoints("https", &["a", "b:9"], 8443, "u", None, "db", 1)
            .unwrap();
        assert_eq!(t.endpoint_urls(), vec!["https://a:8443/", "https://b:9/"]);
    }

    #[test]
    fn transport_fails_over_to_the_next_host_and_cools_down_the_dead_one() {
        let (port, h) = counting_http_server(3);
        let live = format!("127.0.0.1:{port}");
        let t = ChHttpTransport::with_endpoints(
            "http",
            &["127.0.0.1:1", live.as_str()],
            8123,
            "u",
            None,
            "db",
            2,
        )
        .unwrap();
        // Rotation starts at the dead host; the query still succeeds.
        assert_eq!(t.query("SELECT 1").unwrap(), "{\"data\":[]}");
        assert!(t.endpoints[0].down_until_ms.load(Ordering::Relaxed) > 0);
        assert_eq!(t.endpoints[1].down_until_ms.load(Ordering::Relaxed), 0);
        // Next two queries: one starts at the live host, one at the dead
        // host — which is cooling down, so it's skipped without a connect.
        assert!(t.query("SELECT 1").is_ok());
        assert!(t.query("SELECT 1").is_ok());
        assert_eq!(h.join().unwrap(), 3);
    }

    #[test]
    fn transport_retries_cooled_hosts_when_everything_is_down() {
        let t = ChHttpTransport::with_endpoints(
            "http",
            &["127.0.0.1:1", "127.0.0.1:2"],
            8123,
            "u",
            None,
            "db",
            1,
        )
        .unwrap();
        let e = t.query("SELECT 1").unwrap_err().to_string();
        assert!(e.contains("127.0.0.1:"), "{e}");
        assert!(t
            .endpoints
            .iter()
            .all(|ep| ep.down_until_ms.load(Ordering::Relaxed) > 0));
        // Both cooling down: the last-resort pass still tries them.
        let e = t.query("SELECT 1").unwrap_err().to_string();
        assert!(e.contains("127.0.0.1:"), "{e}");
    }

    #[test]
    fn ch_http_transport_new_defaults_to_the_default_database() {
        // The `new` shim keeps the old behavior for callers that don't care.
        let (port, rx) = capturing_http_server();
        let t = ChHttpTransport::new("127.0.0.1", port, "u", None, 5).unwrap();
        assert_eq!(t.query("SELECT 1").unwrap(), "{\"data\":[]}");
        let req = rx.recv().unwrap();
        assert!(req.contains("database=default"), "request was: {req}");
        // No password → no key header.
        assert!(!req.to_ascii_lowercase().contains("x-clickhouse-key"));
    }

    #[test]
    fn txid_at_returns_some_or_none() {
        let t = MockTransport::ok(r#"{"data":[{"txid":"aabb"}],"rows":1}"#);
        let s = Store::new(Box::new(t), "bitcoin");
        assert_eq!(s.txid_at(10, 2).unwrap().as_deref(), Some("aabb"));

        let t_empty = MockTransport::ok(r#"{"data":[],"rows":0}"#);
        let s_empty = Store::new(Box::new(t_empty), "bitcoin");
        assert!(s_empty.txid_at(10, 99).unwrap().is_none());
    }

    #[test]
    fn rowbinary_store_path_and_batch_queries_roundtrip_both_formats() {
        use crate::rowbinary::RbWriter;

        // Default `Transport` returns `supports_row_binary() == false` and errors on `query_row_binary`.
        let default_t = MockTransport::ok("{}");
        assert!(!default_t.supports_row_binary());
        assert!(default_t.query_row_binary("SELECT 1").is_err());

        // `ChHttpTransport` `query_row_binary` over HTTP (200 OK + 500 error + truncated body).
        let (port_rb, h_rb) = one_shot_http_server("HTTP/1.1 200 OK", "\x10\x27\x00\x00");
        let ch_rb = ChHttpTransport::new("127.0.0.1", port_rb, "default", None, 5).unwrap();
        assert!(ch_rb.supports_row_binary());
        let s_ch_rb = Store::new(Box::new(ch_rb), "bitcoin");
        assert!(s_ch_rb.is_row_binary());
        assert_eq!(s_ch_rb.tip_height().unwrap(), Some(10_000));
        h_rb.join().unwrap();

        let (port_err, h_err) = one_shot_http_server("HTTP/1.1 500 Internal Server Error", "rb fail");
        let ch_err = ChHttpTransport::new("127.0.0.1", port_err, "default", None, 5).unwrap();
        assert!(ch_err.query_row_binary("SELECT 1").is_err());
        h_err.join().unwrap();

        // Mock `RowBinary` transport routing by SQL substring.
        struct RbMock;
        impl Transport for RbMock {
            fn query(&self, _: &str) -> Result<String, StoreError> {
                unreachable!("RowBinary Store must not call JSON query()")
            }
            fn supports_row_binary(&self) -> bool {
                true
            }
            fn query_row_binary(&self, sql: &str) -> Result<Vec<u8>, StoreError> {
                let mut w = RbWriter::new();
                if sql.contains("max(height)") {
                    w.write_u32(850_000);
                } else if sql.contains("GROUP BY scripthash") {
                    w.write_hash32(&[0x11; 32])
                        .write_u8(4)
                        .write_hash32(&[0xaa; 32]);
                    w.write_hash32(&[0x22; 32])
                        .write_u8(6)
                        .write_hash32(&[0xbb; 32]);
                } else if sql.contains("FROM bitcoin.scripthash_map") {
                    w.write_u8(4).write_hash32(&[0xaa; 32]);
                } else if sql.contains("GROUP BY address_hash") && sql.contains("address_stats") {
                    w.write_hash32(&[0xaa; 32])
                        .write_u64(2)
                        .write_u64(9_000)
                        .write_u64(1)
                        .write_u64(3_000)
                        .write_u64(3);
                } else if sql.contains("FROM bitcoin.address_stats") {
                    w.write_u64(2)
                        .write_u64(9_000)
                        .write_u64(1)
                        .write_u64(3_000)
                        .write_u64(3);
                } else if sql.contains("uniqExact(txid)") {
                    w.write_u64(5);
                } else if sql.contains("LIMIT") && sql.contains("BY u.address_hash") {
                    w.write_hash32(&[0xaa; 32])
                        .write_hash32(&[0x01; 32])
                        .write_u32(0)
                        .write_u64(6_000)
                        .write_u32(100)
                        .write_u32(1)
                        .write_hash32(&[0x02; 32])
                        .write_u32(1_700_000_000);
                } else if sql.contains("FROM bitcoin.utxos_by_address") {
                    w.write_hash32(&[0x01; 32])
                        .write_u32(0)
                        .write_u64(6_000)
                        .write_u32(100)
                        .write_u32(1)
                        .write_hash32(&[0x02; 32])
                        .write_u32(1_700_000_000);
                } else if sql.contains("LIMIT") && sql.contains("BY address_hash") {
                    w.write_hash32(&[0xaa; 32])
                        .write_hash32(&[0x01; 32])
                        .write_u32(100)
                        .write_u32(1)
                        .write_i64(6_000)
                        .write_u8(0);
                } else if sql.contains("GROUP BY height, tx_index") {
                    w.write_hash32(&[0x01; 32]).write_u32(100).write_u32(1);
                } else if sql.contains("WHERE bitcoin.address_history.txid =") {
                    w.write_hash32(&[0x01; 32])
                        .write_u32(100)
                        .write_i64(6_000)
                        .write_u8(0);
                } else if sql.contains("FROM bitcoin.address_history") {
                    w.write_hash32(&[0x01; 32])
                        .write_u32(100)
                        .write_u32(1)
                        .write_i64(6_000)
                        .write_u8(0);
                } else if sql.contains("spends_by_spent_outpoint") {
                    w.write_u32(0)
                        .write_hash32(&[0x03; 32])
                        .write_u32(0)
                        .write_u32(101)
                        .write_hash32(&[0x04; 32])
                        .write_u32(1_700_000_600);
                } else if sql.contains("b.blk_file_id AS blk_file_id") {
                    w.write_u32(0).write_u64(128).write_u32(81).write_u32(200);
                } else if sql.contains("SELECT blk_file_id, blk_data_offset, size") {
                    w.write_u32(0).write_u64(128).write_u32(1000);
                } else if sql.contains("SELECT time FROM") {
                    w.write_u32(1000);
                } else if sql.contains("FROM bitcoin.blocks") {
                    w.write_u32(100)
                        .write_hash32(&[0x02; 32])
                        .write_hash32(&[0x00; 32])
                        .write_hash32(&[0x05; 32])
                        .write_u32(1000)
                        .write_i32(2)
                        .write_u32(0x1d00_ffff)
                        .write_u32(42)
                        .write_u32(2)
                        .write_u32(500)
                        .write_u32(2000);
                } else if sql.contains("SELECT height, value_sat, script_type, address_hash") {
                    w.write_u32(77)
                        .write_u64(6000)
                        .write_u8(4)
                        .write_hash32(&[0xaa; 32]);
                } else if sql.contains("FROM bitcoin.outputs") {
                    w.write_u32(0)
                        .write_u64(6000)
                        .write_u8(4)
                        .write_hash32(&[0xaa; 32]);
                } else if sql.contains("FROM bitcoin.inputs") {
                    w.write_u32(0)
                        .write_hash32(&[0x09; 32])
                        .write_u32(0)
                        .write_u32(0xffff_ffff)
                        .write_u8(0)
                        .write_u64(7000)
                        .write_u8(4)
                        .write_hash32(&[0xaa; 32]);
                } else if sql.contains("FROM bitcoin.address_prefix") {
                    w.write_str("bc1qtest").write_u8(4);
                } else if sql.contains("SELECT txid FROM bitcoin.transactions") {
                    w.write_hash32(&[0x01; 32]);
                } else if sql.contains("transactions") {
                    w.write_hash32(&[0x01; 32])
                        .write_u32(100)
                        .write_u32(1)
                        .write_i32(2)
                        .write_u32(0)
                        .write_u32(200)
                        .write_u32(800)
                        .write_u64(1000)
                        .write_u32(1);
                }
                Ok(w.into_vec())
            }
        }

        let s = Store::new(Box::new(RbMock), "bitcoin").with_row_binary(true);
        assert!(s.is_row_binary());
        assert_eq!(s.tip_height().unwrap(), Some(850_000));
        assert_eq!(s.address_stats(&[0xaa; 32]).unwrap().unwrap().funded_sum, 9_000);
        assert_eq!(s.address_tx_count(&[0xaa; 32]).unwrap(), 5);
        assert_eq!(s.address_utxos(&[0xaa; 32], 10).unwrap().len(), 1);
        assert_eq!(s.address_history(&[0xaa; 32], 10).unwrap().len(), 1);
        assert_eq!(s.address_tx_positions(&[0xaa; 32], None, 10).unwrap().len(), 1);
        assert_eq!(s.tx_outspends(&[0x01; 32]).unwrap().len(), 1);
        assert_eq!(s.tx(&[0x01; 32]).unwrap().unwrap().fee, 1000);
        assert_eq!(s.tx_at(100, 1).unwrap().unwrap().fee, 1000);
        assert_eq!(s.block_by_height(100).unwrap().unwrap().nonce, 42);
        assert_eq!(s.blocks_from_height(100, 5).unwrap().len(), 1);
        assert_eq!(s.block_mediantime(100, 999).unwrap(), 1000);
        assert_eq!(s.block_by_hash(&[0x02; 32]).unwrap().unwrap().height, 100);
        assert_eq!(s.resolve_scripthash(&[0x11; 32]).unwrap().unwrap().0, 4);
        assert_eq!(s.address_prefix("bc1q", 5).unwrap()[0].address, "bc1qtest");
        assert_eq!(s.tx_outputs_at(100, 1).unwrap().len(), 1);
        assert_eq!(s.tx_outputs(&[0x01; 32]).unwrap().len(), 1);
        use bidx_live::PrevoutLookup as _;
        let prev = s.get_prevout(&[0x01; 32], 0).unwrap().unwrap();
        assert_eq!(prev.height, 77);
        assert_eq!(prev.value_sat, 6000);
        let (s_empty, _) = store_with(r#"{"data":[],"rows":0}"#);
        assert!(s_empty.get_prevout(&[0x01; 32], 0).unwrap().is_none());
        let s_err = Store::new(Box::new(MockTransport::failing()), "bitcoin");
        assert!(s_err.get_prevout(&[0x01; 32], 0).is_err());
        assert_eq!(s.tx_inputs_at(100, 1).unwrap().len(), 1);
        assert_eq!(s.tx_inputs(&[0x01; 32]).unwrap().len(), 1);
        assert_eq!(s.tx_summaries(&[0x01; 32]).unwrap().len(), 1);
        assert_eq!(s.block_txids(100).unwrap().len(), 1);
        assert!(s.txid_at(100, 1).unwrap().is_some());
        assert_eq!(s.tx_raw_pos(&[0x01; 32]).unwrap().unwrap().tx_len, 200);
        assert_eq!(s.block_raw_pos(&[0x02; 32]).unwrap().unwrap().size, 1000);

        // Multi-address / multi-scripthash batch paths (0, 1, and >=2 items):
        assert!(s.resolve_scripthashes_batch(&[]).unwrap().is_empty());
        assert_eq!(s.resolve_scripthashes_batch(&[[0x11; 32]]).unwrap().len(), 1);
        assert_eq!(
            s.resolve_scripthashes_batch(&[[0x11; 32], [0x22; 32]])
                .unwrap()
                .len(),
            2
        );

        assert!(s.address_stats_batch(&[]).unwrap().is_empty());
        assert_eq!(s.address_stats_batch(&[[0xaa; 32]]).unwrap().len(), 1);
        assert_eq!(
            s.address_stats_batch(&[[0xaa; 32], [0xbb; 32]])
                .unwrap()
                .len(),
            1
        );

        assert!(s.address_history_batch(&[], 10).unwrap().is_empty());
        assert_eq!(s.address_history_batch(&[[0xaa; 32]], 10).unwrap().len(), 1);
        let hb = s.address_history_batch(&[[0xaa; 32], [0xbb; 32]], 10).unwrap();
        assert_eq!(hb[&[0xaa; 32]].len(), 1);
        assert!(hb[&[0xbb; 32]].is_empty());

        assert!(s.address_utxos_batch(&[], 10).unwrap().is_empty());
        assert_eq!(s.address_utxos_batch(&[[0xaa; 32]], 10).unwrap().len(), 1);
        let ub = s.address_utxos_batch(&[[0xaa; 32], [0xbb; 32]], 10).unwrap();
        assert_eq!(ub[&[0xaa; 32]].len(), 1);
        assert!(ub[&[0xbb; 32]].is_empty());

        // Also exercise JSON batch fallbacks (`use_row_binary = false`):
        let sh_json = format!(
            r#"{{"data":[{{"scripthash":"{}","script_type":4,"address_hash":"{}"}}],"rows":1}}"#,
            "11".repeat(32),
            "aa".repeat(32)
        );
        let (s_jsh, _) = store_with(&sh_json);
        assert_eq!(
            s_jsh
                .resolve_scripthashes_batch(&[[0x11; 32], [0x22; 32]])
                .unwrap()
                .len(),
            1
        );
        let st_json = format!(
            r#"{{"data":[{{"address_hash":"{}","funded_count":1,"funded_sum":500,"spent_count":0,"spent_sum":0,"history_count":1}}],"rows":1}}"#,
            "aa".repeat(32)
        );
        let (s_jst, _) = store_with(&st_json);
        assert_eq!(
            s_jst
                .address_stats_batch(&[[0xaa; 32], [0xbb; 32]])
                .unwrap()[&[0xaa; 32]]
                .funded_sum,
            500
        );
        let hi_json = format!(
            r#"{{"data":[{{"address_hash":"{}","txid":"{}","height":1,"tx_index":0,"value_sat":500,"kind":0}}],"rows":1}}"#,
            "aa".repeat(32),
            "01".repeat(32)
        );
        let (s_jhi, _) = store_with(&hi_json);
        assert_eq!(
            s_jhi
                .address_history_batch(&[[0xaa; 32], [0xbb; 32]], 10)
                .unwrap()[&[0xaa; 32]]
                .len(),
            1
        );
        let ut_json = format!(
            r#"{{"data":[{{"address_hash":"{}","txid":"{}","output_index":0,"value_sat":500,"height":1,"tx_index":0,"block_hash":"{}","block_time":1}}],"rows":1}}"#,
            "aa".repeat(32),
            "01".repeat(32),
            "02".repeat(32)
        );
        let (s_jut, _) = store_with(&ut_json);
        assert_eq!(
            s_jut
                .address_utxos_batch(&[[0xaa; 32], [0xbb; 32]], 10)
                .unwrap()[&[0xaa; 32]]
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn async_ch_http_transport_hedged_reads_zstd_and_failover_work() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        // Replica 0 stalls for 200 ms; Replica 1 replies immediately with Zstd-compressed payload!
        // With `hedge_delay_ms = 10`, Replica 1 wins in < 60 ms and cancels Replica 0!
        let slow_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let slow_port = slow_listener.local_addr().unwrap().port();
        let fast_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let fast_port = fast_listener.local_addr().unwrap().port();

        let slow_srv = std::thread::spawn(move || {
            if let Ok((mut s, _)) = slow_listener.accept() {
                std::thread::sleep(std::time::Duration::from_millis(200));
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow");
            }
        });
        let fast_srv = std::thread::spawn(move || {
            let (mut s, _) = fast_listener.accept().unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            loop {
                let mut l = String::new();
                r.read_line(&mut l).unwrap();
                if l.trim().is_empty() {
                    break;
                }
            }
            let z = zstd::stream::encode_all(&b"{\"data\":[{\"h\":840000}],\"rows\":1}"[..], 1).unwrap();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                z.len()
            );
            s.write_all(head.as_bytes()).unwrap();
            s.write_all(&z).unwrap();
            s.flush().unwrap();
        });

        let h0 = format!("127.0.0.1:{slow_port}");
        let h1 = format!("127.0.0.1:{fast_port}");
        let tr = AsyncChHttpTransport::with_endpoints(
            "http",
            &[h0.as_str(), h1.as_str()],
            8123,
            "default",
            Some("pw".into()),
            "btc",
            5,
            10,
        )
        .unwrap();
        assert_eq!(tr.endpoint_urls().len(), 2);

        let t0 = Instant::now();
        let json_out = tr.query_async("SELECT max(height) FROM btc.blocks").await.unwrap();
        assert!(t0.elapsed() < std::time::Duration::from_millis(160));
        assert!(json_out.contains("840000"));

        fast_srv.join().unwrap();
        slow_srv.join().unwrap();

        // Validation error branches (`hosts.is_empty()` and invalid scheme)
        assert!(AsyncChHttpTransport::with_endpoints(
            "http",
            &[],
            8123,
            "default",
            None,
            "btc",
            5,
            DEFAULT_HEDGE_DELAY_MS
        )
        .is_err());
        assert!(AsyncChHttpTransport::with_endpoints(
            "ftp",
            &["127.0.0.1"],
            8123,
            "default",
            None,
            "btc",
            5,
            DEFAULT_HEDGE_DELAY_MS
        )
        .is_err());

        // Single-endpoint RowBinary + HTTP 500 error propagation
        let bin_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let bin_port = bin_listener.local_addr().unwrap().port();
        let bin_srv = std::thread::spawn(move || {
            for i in 0..2 {
                let (mut s, _) = bin_listener.accept().unwrap();
                let mut r = BufReader::new(s.try_clone().unwrap());
                loop {
                    let mut l = String::new();
                    r.read_line(&mut l).unwrap();
                    if l.trim().is_empty() {
                        break;
                    }
                }
                if i == 0 {
                    let zb = zstd::stream::encode_all(&[0xde, 0xad, 0xbe, 0xef][..], 1).unwrap();
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        zb.len()
                    );
                    s.write_all(head.as_bytes()).unwrap();
                    s.write_all(&zb).unwrap();
                } else {
                    s.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 9\r\nConnection: close\r\n\r\nsyntaxerr")
                        .unwrap();
                }
                s.flush().unwrap();
            }
        });
        let single_tr = AsyncChHttpTransport::with_endpoints(
            "http",
            &["127.0.0.1"],
            bin_port,
            "default",
            None,
            "btc",
            5,
            0,
        )
        .unwrap();
        assert_eq!(
            single_tr.query_row_binary_async("SELECT 1").await.unwrap(),
            vec![0xde, 0xad, 0xbe, 0xef]
        );
        let err500 = single_tr.query_row_binary_async("SELECT BAD").await.unwrap_err();
        assert!(err500.to_string().contains("HTTP 500"));
        bin_srv.join().unwrap();
    }
}
