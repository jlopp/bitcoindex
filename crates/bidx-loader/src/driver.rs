//! Native Rust ClickHouse HTTP/HTTPS driver (`RowBinary`, `Parquet`, SQL DDL & scalar queries).
//!
//! Eliminates the runtime dependency on an external `clickhouse-client` C++ binary
//! by communicating directly with ClickHouse's HTTP/HTTPS interface (`8123` / `8443`)
//! over pooled keep-alive `reqwest::blocking::Client` connections.
//!
//! Port auto-mapping:
//! * ClickHouse's native TCP ports `9000` (plain) and `9440` (TLS) are automatically
//!   mapped to their standard HTTP counterparts `8123` and `8443` unless an explicit
//!   `http_port` override is provided. Any other port (for example an embedded test
//!   server on an ephemeral port or a custom HTTP port) is used verbatim.

use crate::{ChConfig, LoadError};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Pluggable ClickHouse query & binary streaming transport.
///
/// The default production backend is [`NativeHttpDriver`]; [`CliDriver`]
/// preserves optional compatibility with `clickhouse-client` scripts/binaries.
pub trait ChTransport: Send + Sync {
    /// Execute a single DDL / DML statement with no body.
    fn execute(&self, sql: &str) -> Result<(), LoadError>;

    /// Execute a batch of DDL / DML statements sequentially.
    fn execute_batch(&self, statements: &[String]) -> Result<(), LoadError> {
        for stmt in statements {
            self.execute(stmt)?;
        }
        Ok(())
    }

    /// Execute a `SELECT` query and return the trimmed text output.
    fn query_scalar(&self, sql: &str) -> Result<String, LoadError>;

    /// Execute a `SELECT ... FORMAT RowBinary` (or TSV) query and return a streaming reader.
    fn query_stream(&self, sql: &str) -> Result<Box<dyn Read + Send>, LoadError>;

    /// Stream an `INSERT INTO ... FORMAT RowBinary` (or `FORMAT Parquet`) payload.
    fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError>;

    /// Owned-buffer variant used by pipelined writers so an 8 MiB RowBinary
    /// batch can be handed to a background compressor without a memcpy.
    /// The default implementation preserves the borrowed-path semantics.
    fn insert_bytes_owned(&self, sql: &str, payload: Vec<u8>) -> Result<(), LoadError> {
        self.insert_bytes(sql, &payload)
    }

    /// True for transports that take ownership of insert buffers and complete
    /// the write asynchronously (e.g. [`AsyncFlushTransport`]). Synchronous
    /// transports keep the borrowed `&[u8]` path, which lets callers retain
    /// their buffer capacity.
    fn pipelined(&self) -> bool {
        false
    }

    /// Obtain a reusable insert buffer. Pipelined transports recycle buffers
    /// returned by their worker; the default allocates a fresh one.
    fn take_insert_buffer(&self, capacity: usize) -> Vec<u8> {
        Vec::with_capacity(capacity)
    }

    /// Wait until all previously enqueued inserts have completed, surfacing
    /// the first background failure. No-op for synchronous transports.
    fn sync(&self) -> Result<(), LoadError> {
        Ok(())
    }

    /// Stream a file from disk (`INSERT INTO ... FORMAT Parquet`).
    fn insert_file(&self, sql: &str, path: &Path) -> Result<(), LoadError>;
}

/// Resolve the effective HTTP/HTTPS port for a [`ChConfig`].
///
/// Maps standard ClickHouse native protocol ports (`9000 -> 8123`, `9440 -> 8443`)
/// when `http_port` is not explicitly set, while preserving any custom or
/// already-HTTP port (`8123`, `8443`, ephemeral test ports).
pub fn resolve_http_port(port: u16, secure: bool, explicit_http_port: Option<u16>) -> u16 {
    if let Some(hp) = explicit_http_port {
        return hp;
    }
    match (port, secure) {
        (9000, false) => 8123,
        (9440, true) | (9000, true) => 8443,
        (other, _) => other,
    }
}

/// Percent-encode a query parameter value (`query=...` / `database=...`) per RFC 3986.
pub fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 16);
    for &b in input.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
        }
    }
    out
}

/// Minimum `RowBinary` payload byte length (`4 KiB`) before applying HTTP Zstd wire compression.
pub const ZSTD_INSERT_MIN_BYTES: usize = 4096;

/// Log-backed transport used by tests (and benches) to prove that owned
/// buffers handed to a transport preserve their full content.
#[cfg(test)]
pub(crate) struct MemInsertTransport {
    pub inserts: std::sync::Mutex<Vec<(String, Vec<u8>)>>,
    pub fail: bool,
}

#[cfg(test)]
impl MemInsertTransport {
    pub(crate) fn new(fail: bool) -> Self {
        Self {
            inserts: std::sync::Mutex::new(Vec::new()),
            fail,
        }
    }

    pub(crate) fn recorded(&self) -> Vec<(String, Vec<u8>)> {
        self.inserts.lock().unwrap().clone()
    }
}

#[cfg(test)]
impl ChTransport for MemInsertTransport {
    fn execute(&self, _sql: &str) -> Result<(), LoadError> {
        Ok(())
    }
    fn query_scalar(&self, _sql: &str) -> Result<String, LoadError> {
        Ok(String::new())
    }
    fn query_stream(&self, _sql: &str) -> Result<Box<dyn Read + Send>, LoadError> {
        Ok(Box::new(std::io::empty()))
    }
    fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
        self.insert_bytes_owned(sql, payload.to_vec())
    }
    fn insert_bytes_owned(&self, sql: &str, payload: Vec<u8>) -> Result<(), LoadError> {
        if self.fail {
            return Err(LoadError::Client("mem transport fail".into()));
        }
        self.inserts.lock().unwrap().push((sql.to_string(), payload));
        Ok(())
    }
    fn insert_file(&self, _sql: &str, _path: &Path) -> Result<(), LoadError> {
        Ok(())
    }
}

/// Pooled native HTTP/HTTPS ClickHouse transport (with optional Zstd HTTP wire compression).
#[derive(Clone)]
pub struct NativeHttpDriver {
    base_url: String,
    user: String,
    password: Option<String>,
    zstd_compression: bool,
    client: reqwest::blocking::Client,
}

impl NativeHttpDriver {
    /// Build a pooled HTTP/HTTPS ClickHouse driver from `cfg` with Zstd HTTP compression enabled.
    pub fn new(cfg: &ChConfig) -> Result<Self, LoadError> {
        Self::new_with_compression(cfg, true)
    }

    /// Build a pooled HTTP/HTTPS ClickHouse driver with explicit Zstd wire compression toggle.
    pub fn new_with_compression(cfg: &ChConfig, zstd_compression: bool) -> Result<Self, LoadError> {
        let scheme = if cfg.secure { "https" } else { "http" };
        let port = resolve_http_port(cfg.port, cfg.secure, cfg.http_port);
        let host = cfg.host.trim();
        let base_url = if host.contains(':') && !host.starts_with('[') {
            format!("{scheme}://{host}/")
        } else {
            format!("{scheme}://{host}:{port}/")
        };
        // coverage-exempt — `Client::builder().build()` with default rustls only fails if OS RNG fails.
        let Ok(client) = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(3600))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
        else {
            return Err(LoadError::Client("failed to initialize HTTP client".into()));
        };
        Ok(NativeHttpDriver {
            base_url,
            user: cfg.user.clone(),
            password: cfg.password.clone(),
            zstd_compression,
            client,
        })
    }

    /// Base endpoint URL (`http(s)://host:port/`).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn url_with_query(&self, sql: &str, extra_params: &[(&str, &str)]) -> String {
        let mut url = format!("{}?query={}", self.base_url, url_encode(sql));
        for (k, v) in extra_params {
            url.push('&');
            url.push_str(k);
            url.push('=');
            url.push_str(&url_encode(v));
        }
        url
    }

    fn apply_auth(&self, req: reqwest::blocking::RequestBuilder) -> reqwest::blocking::RequestBuilder {
        let req = req.header("X-ClickHouse-User", &self.user);
        match &self.password {
            Some(pw) => req.header("X-ClickHouse-Key", pw),
            None => req,
        }
    }

    fn check_response(
        resp: reqwest::blocking::Response,
        context: &str,
    ) -> Result<reqwest::blocking::Response, LoadError> {
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().unwrap_or_default();
            return Err(LoadError::Client(format!(
                "{context} (HTTP {}): {}",
                status.as_u16(),
                body.trim()
            )));
        }
        Ok(resp)
    }
}

impl ChTransport for NativeHttpDriver {
    fn execute(&self, sql: &str) -> Result<(), LoadError> {
        let url = format!("{}?wait_end_of_query=1", self.base_url);
        let req = self.apply_auth(self.client.post(&url)).body(sql.to_string());
        let resp = req
            .send()
            .map_err(|e| LoadError::Client(format!("HTTP query transport failed: {e}")))?;
        Self::check_response(resp, "ClickHouse query failed")?;
        Ok(())
    }

    fn query_scalar(&self, sql: &str) -> Result<String, LoadError> {
        let req = self.apply_auth(self.client.post(&self.base_url)).body(sql.to_string());
        let resp = req
            .send()
            .map_err(|e| LoadError::Client(format!("HTTP scalar query failed: {e}")))?;
        let resp = Self::check_response(resp, "ClickHouse scalar query failed")?;
        let text = resp
            .text()
            .map_err(|e| LoadError::Client(format!("reading scalar response failed: {e}")))?;
        Ok(text.trim().to_string())
    }

    fn query_stream(&self, sql: &str) -> Result<Box<dyn Read + Send>, LoadError> {
        let url = if self.zstd_compression {
            format!("{}?enable_http_compression=1", self.base_url)
        } else {
            self.base_url.clone()
        };
        let req = self.apply_auth(self.client.post(&url));
        let req = if self.zstd_compression {
            req.header("Accept-Encoding", "zstd")
        } else {
            req
        };
        let resp = req
            .body(sql.to_string())
            .send()
            .map_err(|e| LoadError::Client(format!("HTTP streaming query failed: {e}")))?;
        let is_zstd = resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|enc| enc.eq_ignore_ascii_case("zstd"));
        let resp = Self::check_response(resp, "ClickHouse streaming query failed")?;
        if is_zstd {
            let dec = zstd::stream::read::Decoder::new(resp)
                .map_err(|e| LoadError::Client(format!("zstd stream decoder init failed: {e}")))?;
            Ok(Box::new(dec))
        } else {
            Ok(Box::new(resp))
        }
    }

    fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
        if payload.is_empty() {
            return Ok(());
        }
        let compress_body = self.zstd_compression && payload.len() >= ZSTD_INSERT_MIN_BYTES;
        let url = if compress_body {
            self.url_with_query(
                sql,
                &[
                    ("wait_end_of_query", "1"),
                    ("async_insert", "0"),
                    ("enable_http_compression", "1"),
                ],
            )
        } else {
            self.url_with_query(
                sql,
                &[("wait_end_of_query", "1"), ("async_insert", "0")],
            )
        };
        let mut req = self.apply_auth(self.client.post(&url));
        if compress_body {
            let compressed = zstd::stream::encode_all(payload, 1)
                .map_err(|e| LoadError::Client(format!("zstd insert compression failed: {e}")))?;
            req = req
                .header("Content-Encoding", "zstd")
                .body(compressed);
        } else {
            req = req.body(payload.to_vec());
        }
        let resp = req
            .send()
            .map_err(|e| LoadError::Client(format!("HTTP RowBinary insert failed: {e}")))?;
        Self::check_response(resp, "ClickHouse insert failed")?;
        Ok(())
    }

    fn insert_file(&self, sql: &str, path: &Path) -> Result<(), LoadError> {
        let file = std::fs::File::open(path)?;
        let url = self.url_with_query(sql, &[("wait_end_of_query", "1")]);
        let req = self
            .apply_auth(self.client.post(&url))
            .body(reqwest::blocking::Body::new(file));
        let resp = req.send().map_err(|e| {
            LoadError::Client(format!("upload of {} failed: {e}", path.display()))
        })?;
        Self::check_response(resp, &format!("upload of {} failed", path.display()))?;
        Ok(())
    }
}

struct AsyncFlushJob {
    sql: String,
    payload: Vec<u8>,
}

enum AsyncFlushMsg {
    Insert(AsyncFlushJob),
    /// FIFO barrier: the worker acknowledges after every earlier insert has
    /// completed, making `sync()` reusable without joining the thread.
    Barrier(std::sync::mpsc::SyncSender<()>),
}

struct AsyncFlushInner {
    /// Bounded so a slow ClickHouse backpressures the parse thread instead of
    /// accumulating unbounded 8 MiB RowBinary buffers.
    tx: std::sync::Mutex<Option<std::sync::mpsc::SyncSender<AsyncFlushMsg>>>,
    recycle_rx: std::sync::Mutex<std::sync::mpsc::Receiver<Vec<u8>>>,
    worker: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    error: std::sync::Mutex<Option<String>>,
    sync_lock: std::sync::Mutex<()>,
}

impl AsyncFlushInner {
    fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        m.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn record_error(&self, err: &LoadError) {
        let mut slot = Self::lock(&self.error);
        if slot.is_none() {
            *slot = Some(err.to_string());
        }
    }

    fn take_or_clone_error(&self) -> Option<LoadError> {
        Self::lock(&self.error)
            .as_ref()
            .map(|m| LoadError::Client(m.clone()))
    }
}

/// [`ChTransport`] decorator that moves Zstd compression and HTTP flushes onto
/// a dedicated background thread.
///
/// The DirectRowBinary parse hot path calls `insert_bytes_owned` with the
/// per-table buffer it just filled. The buffer is handed (not copied) to the
/// worker; the worker compresses + sends through the wrapped transport and
/// returns the allocation for reuse. `sync()` drains the queue via a FIFO
/// barrier, preserving the ordering required by `finish()` and by callers
/// that need the payload durable before proceeding.
pub struct AsyncFlushTransport {
    inner: Arc<dyn ChTransport>,
    state: Arc<AsyncFlushInner>,
}

impl AsyncFlushTransport {
    /// Default queue depth. Two in-flight 8 MiB buffers keep one compressing
    /// while another is on the wire without letting RAM run away.
    pub const DEFAULT_QUEUE_DEPTH: usize = 2;

    pub fn new(inner: Arc<dyn ChTransport>) -> Self {
        Self::with_queue_depth(inner, Self::DEFAULT_QUEUE_DEPTH)
    }

    pub fn with_queue_depth(inner: Arc<dyn ChTransport>, depth: usize) -> Self {
        let depth = depth.max(1);
        let (tx, rx) = std::sync::mpsc::sync_channel::<AsyncFlushMsg>(depth);
        let (recycle_tx, recycle_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(depth + 1);
        let worker_inner = Arc::clone(&inner);
        let state = Arc::new(AsyncFlushInner {
            tx: std::sync::Mutex::new(Some(tx)),
            recycle_rx: std::sync::Mutex::new(recycle_rx),
            worker: std::sync::Mutex::new(None),
            error: std::sync::Mutex::new(None),
            sync_lock: std::sync::Mutex::new(()),
        });
        let worker_state = Arc::clone(&state);
        let worker = std::thread::spawn(move || {
            let mut failed = false;
            while let Ok(msg) = rx.recv() {
                match msg {
                    AsyncFlushMsg::Insert(job) => {
                        if failed {
                            continue;
                        }
                        let cap = job.payload.capacity();
                        if let Err(err) =
                            worker_inner.insert_bytes_owned(&job.sql, job.payload)
                        {
                            worker_state.record_error(&err);
                            failed = true;
                            continue;
                        }
                        let mut recycled = worker_inner.take_insert_buffer(cap);
                        if recycled.capacity() == 0 {
                            recycled = Vec::with_capacity(cap);
                        }
                        if recycle_tx.try_send(recycled).is_err() {
                            // Receiver full/dropped: drop the spare allocation.
                        }
                    }
                    AsyncFlushMsg::Barrier(ack) => {
                        let _ = ack.send(());
                    }
                }
            }
            // On failure the worker keeps draining/ACKing barriers so
            // `sync()` never hangs; the stored error is surfaced by
            // `flush_queue`.
        });
        *AsyncFlushInner::lock(&state.worker) = Some(worker);
        AsyncFlushTransport { inner, state }
    }

    fn send_msg(&self, mut msg: AsyncFlushMsg) -> Result<(), LoadError> {
        loop {
            let send_res = {
                let guard = AsyncFlushInner::lock(&self.state.tx);
                match guard.as_ref() {
                    Some(tx) => tx.try_send(msg),
                    None => {
                        return Err(LoadError::Client(
                            "background ClickHouse insert worker stopped".into(),
                        ))
                    }
                }
            };
            match send_res {
                Ok(()) => return Ok(()),
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                    return Err(self.state.take_or_clone_error().unwrap_or_else(|| {
                        LoadError::Client("background ClickHouse insert worker stopped".into())
                    }));
                }
                Err(std::sync::mpsc::TrySendError::Full(returned)) => {
                    msg = returned;
                    if let Some(err) = self.state.take_or_clone_error() {
                        return Err(err);
                    }
                    let worker_done = AsyncFlushInner::lock(&self.state.worker)
                        .as_ref()
                        .is_some_and(|h| h.is_finished());
                    if worker_done {
                        return Err(self.state.take_or_clone_error().unwrap_or_else(|| {
                            LoadError::Client(
                                "background ClickHouse insert worker stopped".into(),
                            )
                        }));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
        }
    }

    fn flush_queue(&self) -> Result<(), LoadError> {
        let _guard = AsyncFlushInner::lock(&self.state.sync_lock);
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let sent = self.send_msg(AsyncFlushMsg::Barrier(ack_tx));
        if let Err(err) = sent {
            return Err(err);
        }
        if ack_rx.recv().is_err() {
            if let Some(err) = self.state.take_or_clone_error() {
                return Err(err);
            }
            return Err(LoadError::Client(
                "background ClickHouse insert worker stopped before draining".into(),
            ));
        }
        if let Some(err) = self.state.take_or_clone_error() {
            return Err(err);
        }
        Ok(())
    }
}

impl Drop for AsyncFlushTransport {
    fn drop(&mut self) {
        // Best-effort drain. Callers should use `sync()`/`finish()` to observe
        // errors; Drop must not panic.
        let _ = self.flush_queue();
        // Dropping the sender lets the worker finish the remaining queue and exit.
        drop(AsyncFlushInner::lock(&self.state.tx).take());
        if let Some(handle) = AsyncFlushInner::lock(&self.state.worker).take() {
            let _ = handle.join();
        }
        self.inner.sync().ok();
    }
}

impl ChTransport for AsyncFlushTransport {
    fn execute(&self, sql: &str) -> Result<(), LoadError> {
        self.flush_queue()?;
        self.inner.execute(sql)
    }

    fn execute_batch(&self, statements: &[String]) -> Result<(), LoadError> {
        self.flush_queue()?;
        self.inner.execute_batch(statements)
    }

    fn query_scalar(&self, sql: &str) -> Result<String, LoadError> {
        self.flush_queue()?;
        self.inner.query_scalar(sql)
    }

    fn query_stream(&self, sql: &str) -> Result<Box<dyn Read + Send>, LoadError> {
        self.flush_queue()?;
        self.inner.query_stream(sql)
    }

    fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
        if payload.is_empty() {
            return Ok(());
        }
        let mut owned = self.take_insert_buffer(payload.len());
        owned.extend_from_slice(payload);
        self.insert_bytes_owned(sql, owned)
    }

    fn pipelined(&self) -> bool {
        true
    }

    fn insert_bytes_owned(&self, sql: &str, payload: Vec<u8>) -> Result<(), LoadError> {
        if payload.is_empty() {
            return Ok(());
        }
        if let Some(err) = self.state.take_or_clone_error() {
            return Err(err);
        }
        self.send_msg(AsyncFlushMsg::Insert(AsyncFlushJob {
            sql: sql.to_string(),
            payload,
        }))
    }

    fn take_insert_buffer(&self, capacity: usize) -> Vec<u8> {
        if let Some(mut buf) = AsyncFlushInner::lock(&self.state.recycle_rx).try_recv().ok() {
            buf.clear();
            if buf.capacity() < capacity {
                buf.reserve(capacity - buf.len());
            }
            return buf;
        }
        self.inner.take_insert_buffer(capacity)
    }

    fn sync(&self) -> Result<(), LoadError> {
        self.flush_queue()?;
        self.inner.sync()
    }

    fn insert_file(&self, sql: &str, path: &Path) -> Result<(), LoadError> {
        self.flush_queue()?;
        self.inner.insert_file(sql, path)
    }
}

/// Subprocess `clickhouse-client` transport kept for explicit `ChLoader::with_client` callers.
pub struct CliDriver {
    pub client: std::path::PathBuf,
    pub args: Vec<String>,
}

impl CliDriver {
    pub fn new(cfg: &ChConfig, client: std::path::PathBuf) -> Self {
        CliDriver {
            client,
            args: cfg.client_args(),
        }
    }
}

impl ChTransport for CliDriver {
    fn execute(&self, sql: &str) -> Result<(), LoadError> {
        let out = std::process::Command::new(&self.client)
            .args(&self.args)
            .arg(format!("--query={sql}"))
            .output()?;
        if !out.status.success() {
            return Err(LoadError::Client(
                String::from_utf8_lossy(&out.stderr).into_owned(),
            ));
        }
        Ok(())
    }

    fn execute_batch(&self, statements: &[String]) -> Result<(), LoadError> {
        if statements.is_empty() {
            return Ok(());
        }
        let sql = statements.join(";\n");
        let out = std::process::Command::new(&self.client)
            .args(&self.args)
            .arg("--multiquery")
            .arg(format!("--query={sql}"))
            .output()?;
        if !out.status.success() {
            return Err(LoadError::Client(
                String::from_utf8_lossy(&out.stderr).into_owned(),
            ));
        }
        Ok(())
    }

    fn query_scalar(&self, sql: &str) -> Result<String, LoadError> {
        let out = std::process::Command::new(&self.client)
            .args(&self.args)
            .arg(format!("--query={sql}"))
            .output()?;
        if !out.status.success() {
            return Err(LoadError::Client(
                String::from_utf8_lossy(&out.stderr).into_owned(),
            ));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    fn query_stream(&self, sql: &str) -> Result<Box<dyn Read + Send>, LoadError> {
        use std::process::{Command, Stdio};
        let mut child = Command::new(&self.client)
            .args(&self.args)
            .arg(format!("--query={sql}"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        // coverage-exempt — `child` is spawned with `Stdio::piped()` for stdout.
        let Some(stdout) = child.stdout.take() else {
            return Err(LoadError::Client("could not open stdout".into()));
        };
        Ok(Box::new(ChildStdoutReader {
            child: Some(child),
            stdout,
        }))
    }

    fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
        use std::io::Write;
        use std::process::{Command, Stdio};
        if payload.is_empty() {
            return Ok(());
        }
        let mut child = Command::new(&self.client)
            .args(&self.args)
            .arg(format!("--query={sql}"))
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        // coverage-exempt — `child` is spawned with `Stdio::piped()` for stdin.
        let Some(mut stdin) = child.stdin.take() else {
            return Err(LoadError::Client("could not open stdin".into()));
        };
        let write_res = stdin
            .write_all(payload)
            .map_err(|e| LoadError::Client(format!("write to clickhouse-client failed: {e}")));
        drop(stdin);
        let out = child.wait_with_output()?;
        write_res?;
        if !out.status.success() {
            return Err(LoadError::Client(
                String::from_utf8_lossy(&out.stderr).into_owned(),
            ));
        }
        Ok(())
    }

    fn insert_file(&self, sql: &str, path: &Path) -> Result<(), LoadError> {
        let input = std::fs::File::open(path)?;
        let out = std::process::Command::new(&self.client)
            .args(&self.args)
            .arg(format!("--query={sql}"))
            .stdin(input)
            .output()?;
        if !out.status.success() {
            return Err(LoadError::Client(format!(
                "upload of {} failed: {}",
                path.display(),
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        Ok(())
    }
}

struct ChildStdoutReader {
    child: Option<std::process::Child>,
    stdout: std::process::ChildStdout,
}

impl Read for ChildStdoutReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.stdout.read(buf)?;
        if n == 0 {
            if let Some(child) = self.child.take() {
                let out = child.wait_with_output()?;
                if !out.status.success() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        String::from_utf8_lossy(&out.stderr).into_owned(),
                    ));
                }
            }
        }
        Ok(n)
    }
}

impl Drop for ChildStdoutReader {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Shared reference-counted transport handle.
pub type SharedTransport = Arc<dyn ChTransport>;

/// Non-blocking async ClickHouse HTTP/HTTPS driver with Zstd wire compression (Project 13).
///
/// Uses `reqwest::Client` (backed by `tokio` + `hyper` + `rustls`) so concurrent tasks
/// execute ClickHouse DDL, scalar queries, and Zstd-compressed `RowBinary` inserts and
/// downloads without parking OS threads.
#[derive(Clone)]
pub struct AsyncHttpDriver {
    base_url: String,
    user: String,
    password: Option<String>,
    zstd_compression: bool,
    client: reqwest::Client,
}

impl AsyncHttpDriver {
    pub fn new(cfg: &ChConfig) -> Result<Self, LoadError> {
        Self::new_with_compression(cfg, true)
    }

    pub fn new_with_compression(cfg: &ChConfig, zstd_compression: bool) -> Result<Self, LoadError> {
        let scheme = if cfg.secure { "https" } else { "http" };
        let port = resolve_http_port(cfg.port, cfg.secure, cfg.http_port);
        let host = cfg.host.trim();
        let base_url = if host.contains(':') && !host.starts_with('[') {
            format!("{scheme}://{host}/")
        } else {
            format!("{scheme}://{host}:{port}/")
        };
        let Ok(client) = reqwest::Client::builder()
            .timeout(Duration::from_secs(3600))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
        else {
            return Err(LoadError::Client("failed to initialize async HTTP client".into()));
        };
        Ok(Self {
            base_url,
            user: cfg.user.clone(),
            password: cfg.password.clone(),
            zstd_compression,
            client,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn url_with_query(&self, sql: &str, extra_params: &[(&str, &str)]) -> String {
        let mut url = format!("{}?query={}", self.base_url, url_encode(sql));
        for (k, v) in extra_params {
            url.push('&');
            url.push_str(k);
            url.push('=');
            url.push_str(&url_encode(v));
        }
        url
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let req = req.header("X-ClickHouse-User", &self.user);
        match &self.password {
            Some(pw) => req.header("X-ClickHouse-Key", pw),
            None => req,
        }
    }

    async fn check_response(
        resp: reqwest::Response,
        context: &str,
    ) -> Result<reqwest::Response, LoadError> {
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(LoadError::Client(format!(
                "{context} (HTTP {}): {}",
                status.as_u16(),
                body.trim()
            )));
        }
        Ok(resp)
    }

    pub async fn execute(&self, sql: &str) -> Result<(), LoadError> {
        let url = format!("{}?wait_end_of_query=1", self.base_url);
        let resp = self
            .apply_auth(self.client.post(&url))
            .body(sql.to_string())
            .send()
            .await
            .map_err(|e| LoadError::Client(format!("async HTTP query failed: {e}")))?;
        Self::check_response(resp, "ClickHouse async query failed").await?;
        Ok(())
    }

    pub async fn query_scalar(&self, sql: &str) -> Result<String, LoadError> {
        let resp = self
            .apply_auth(self.client.post(&self.base_url))
            .body(sql.to_string())
            .send()
            .await
            .map_err(|e| LoadError::Client(format!("async HTTP scalar query failed: {e}")))?;
        let resp = Self::check_response(resp, "ClickHouse async scalar query failed").await?;
        let text = resp
            .text()
            .await
            .map_err(|e| LoadError::Client(format!("reading async scalar response failed: {e}")))?;
        Ok(text.trim().to_string())
    }

    /// Execute a `SELECT ... FORMAT RowBinary` query asynchronously, negotiating Zstd
    /// wire compression when enabled and transparently decompressing the returned bytes.
    pub async fn query_bytes(&self, sql: &str) -> Result<Vec<u8>, LoadError> {
        let url = if self.zstd_compression {
            format!("{}?enable_http_compression=1", self.base_url)
        } else {
            self.base_url.clone()
        };
        let req = self.apply_auth(self.client.post(&url));
        let req = if self.zstd_compression {
            req.header("Accept-Encoding", "zstd")
        } else {
            req
        };
        let resp = req
            .body(sql.to_string())
            .send()
            .await
            .map_err(|e| LoadError::Client(format!("async HTTP binary query failed: {e}")))?;
        let is_zstd = resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|enc| enc.eq_ignore_ascii_case("zstd"));
        let resp = Self::check_response(resp, "ClickHouse async binary query failed").await?;
        let raw = resp
            .bytes()
            .await
            .map_err(|e| LoadError::Client(format!("reading async binary response failed: {e}")))?;
        if is_zstd {
            zstd::stream::decode_all(&raw[..])
                .map_err(|e| LoadError::Client(format!("zstd response decode failed: {e}")))
        } else {
            Ok(raw.to_vec())
        }
    }

    /// Stream an `INSERT INTO ... FORMAT RowBinary` payload asynchronously, automatically
    /// applying Zstd level-1 wire compression (`Content-Encoding: zstd`) for payloads >= 4 KiB.
    pub async fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
        if payload.is_empty() {
            return Ok(());
        }
        let compress_body = self.zstd_compression && payload.len() >= ZSTD_INSERT_MIN_BYTES;
        let url = if compress_body {
            self.url_with_query(
                sql,
                &[
                    ("wait_end_of_query", "1"),
                    ("async_insert", "0"),
                    ("enable_http_compression", "1"),
                ],
            )
        } else {
            self.url_with_query(
                sql,
                &[("wait_end_of_query", "1"), ("async_insert", "0")],
            )
        };
        let mut req = self.apply_auth(self.client.post(&url));
        if compress_body {
            let compressed = zstd::stream::encode_all(payload, 1)
                .map_err(|e| LoadError::Client(format!("zstd insert compression failed: {e}")))?;
            req = req
                .header("Content-Encoding", "zstd")
                .body(compressed);
        } else {
            req = req.body(payload.to_vec());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| LoadError::Client(format!("async HTTP RowBinary insert failed: {e}")))?;
        Self::check_response(resp, "ClickHouse async insert failed").await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    /// Spawn a tiny local HTTP ClickHouse mock server that handles `N` requests.
    fn spawn_http_mock<F>(count: usize, mut handler: F) -> (u16, std::thread::JoinHandle<()>)
    where
        F: FnMut(String, Vec<(String, String)>, Vec<u8>) -> (u16, Vec<u8>) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            for _ in 0..count {
                let (mut stream, _) = listener.accept().unwrap();
                let cloned = stream.try_clone().unwrap();
                let mut reader = BufReader::new(cloned);
                let mut req_line = String::new();
                reader.read_line(&mut req_line).unwrap();
                let mut headers = Vec::new();
                let mut content_len = 0usize;
                let mut chunked = false;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let vt = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = vt.parse().unwrap_or(0);
                        }
                        if kl == "transfer-encoding" && vt.contains("chunked") {
                            chunked = true;
                        }
                        headers.push((kl, vt));
                    }
                }
                let mut body = Vec::new();
                if chunked {
                    loop {
                        let mut sz_line = String::new();
                        reader.read_line(&mut sz_line).unwrap();
                        let sz = usize::from_str_radix(sz_line.trim(), 16).unwrap_or(0);
                        if sz == 0 {
                            let mut end = String::new();
                            let _ = reader.read_line(&mut end);
                            break;
                        }
                        let mut chunk = vec![0u8; sz];
                        reader.read_exact(&mut chunk).unwrap();
                        body.extend_from_slice(&chunk);
                        let mut crlf = [0u8; 2];
                        reader.read_exact(&mut crlf).unwrap();
                    }
                } else if content_len > 0 {
                    body.resize(content_len, 0);
                    reader.read_exact(&mut body).unwrap();
                }

                let (status, resp_body) = handler(req_line, headers, body);
                let reason = if status == 200 { "OK" } else { "Internal Server Error" };
                let head = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    resp_body.len()
                );
                stream.write_all(head.as_bytes()).unwrap();
                stream.write_all(&resp_body).unwrap();
                stream.flush().unwrap();
            }
        });
        (port, handle)
    }

    #[test]
    fn resolve_http_port_maps_native_defaults_and_honors_overrides() {
        assert_eq!(resolve_http_port(9000, false, None), 8123);
        assert_eq!(resolve_http_port(9440, true, None), 8443);
        assert_eq!(resolve_http_port(9000, true, None), 8443);
        assert_eq!(resolve_http_port(8123, false, None), 8123);
        assert_eq!(resolve_http_port(18123, false, None), 18123);
        assert_eq!(resolve_http_port(9000, false, Some(9999)), 9999);
    }

    #[test]
    fn url_encode_escapes_sql_punctuation_and_preserves_unreserved() {
        assert_eq!(
            url_encode("INSERT INTO db.tbl (a, b) FORMAT RowBinary"),
            "INSERT%20INTO%20db.tbl%20%28a%2C%20b%29%20FORMAT%20RowBinary"
        );
        assert_eq!(url_encode("Az09-_.~"), "Az09-_.~");
    }

    #[test]
    fn native_http_driver_executes_queries_streams_and_uploads() {
        let (port, handle) = spawn_http_mock(6, |req_line, headers, body| {
            assert!(headers.iter().any(|(k, v)| k == "x-clickhouse-user" && v == "alice"));
            assert!(headers.iter().any(|(k, v)| k == "x-clickhouse-key" && v == "s3cr3t"));
            if req_line.contains("FORMAT%20RowBinary") {
                assert_eq!(body, vec![9, 8, 7]);
                (200, Vec::new())
            } else if req_line.contains("FORMAT%20Parquet") {
                assert_eq!(body, b"PAR1fake".to_vec());
                (200, Vec::new())
            } else if req_line.contains("wait_end_of_query=1") {
                // execute / execute_batch
                (200, Vec::new())
            } else if String::from_utf8_lossy(&body).contains("SELECT 42") {
                (200, b"42\n".to_vec())
            } else {
                assert!(String::from_utf8_lossy(&body).contains("SELECT stream"));
                (200, vec![1, 2, 3, 4])
            }
        });

        let mut cfg = ChConfig {
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            user: "alice".into(),
            password: Some("s3cr3t".into()),
            database: "bitcoin".into(),
            secure: false,
        };
        let drv = NativeHttpDriver::new(&cfg).unwrap();
        assert_eq!(drv.base_url(), format!("http://127.0.0.1:{port}/"));

        // Host with inline port + HTTPS formatting check.
        cfg.host = format!("127.0.0.1:{port}");
        cfg.secure = true;
        cfg.password = None;
        let https_drv = NativeHttpDriver::new(&cfg).unwrap();
        assert_eq!(https_drv.base_url(), format!("https://127.0.0.1:{port}/"));

        drv.execute_batch(&["CREATE DATABASE IF NOT EXISTS bitcoin".into(), "SELECT 1".into()])
            .unwrap();
        assert_eq!(drv.query_scalar("SELECT 42").unwrap(), "42");

        let mut stream = drv.query_stream("SELECT stream").unwrap();
        let mut out = Vec::new();
        stream.read_to_end(&mut out).unwrap();
        assert_eq!(out, vec![1, 2, 3, 4]);

        // Empty insert_bytes is a fast no-op without hitting the network.
        drv.insert_bytes("INSERT INTO bitcoin.blocks FORMAT RowBinary", &[])
            .unwrap();
        drv.insert_bytes("INSERT INTO bitcoin.blocks FORMAT RowBinary", &[9, 8, 7])
            .unwrap();

        let tmp = std::env::temp_dir().join(format!("bidx-drv-par-{}", std::process::id()));
        std::fs::write(&tmp, b"PAR1fake").unwrap();
        drv.insert_file("INSERT INTO bitcoin.blocks FORMAT Parquet", &tmp)
            .unwrap();
        let _ = std::fs::remove_file(&tmp);

        handle.join().unwrap();
    }

    #[test]
    fn native_http_driver_surfaces_http_errors_and_connection_refused() {
        let (port, handle) = spawn_http_mock(5, |_req, _hdrs, _body| {
            (500, b"Code: 62. DB::Exception: Syntax error".to_vec())
        });
        let cfg = ChConfig {
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            user: "default".into(),
            password: None,
            database: "bitcoin".into(),
            secure: false,
        };
        let drv = NativeHttpDriver::new(&cfg).unwrap();
        assert!(drv.execute("BAD").unwrap_err().to_string().contains("HTTP 500"));
        assert!(drv.query_scalar("BAD").unwrap_err().to_string().contains("HTTP 500"));
        assert!(drv
            .query_stream("BAD")
            .err()
            .expect("expected 500")
            .to_string()
            .contains("HTTP 500"));
        assert!(drv
            .insert_bytes("INSERT BAD", &[1])
            .unwrap_err()
            .to_string()
            .contains("HTTP 500"));

        let tmp = std::env::temp_dir().join(format!("bidx-drv-err-{}", std::process::id()));
        std::fs::write(&tmp, b"x").unwrap();
        assert!(drv
            .insert_file("INSERT BAD", &tmp)
            .unwrap_err()
            .to_string()
            .contains("HTTP 500"));
        let _ = std::fs::remove_file(&tmp);
        handle.join().unwrap();

        // Missing file for insert_file returns Io error before network.
        assert!(matches!(
            drv.insert_file("INSERT", Path::new("/nonexistent/parquet.file")),
            Err(LoadError::Io(_))
        ));

        // Unreachable port surfaces transport errors across all methods.
        let dead_cfg = ChConfig {
            host: "127.0.0.1".into(),
            port: 1,
            http_port: None,
            user: "default".into(),
            password: None,
            database: "bitcoin".into(),
            secure: false,
        };
        let dead = NativeHttpDriver::new(&dead_cfg).unwrap();
        assert!(dead.execute("SELECT 1").is_err());
        assert!(dead.query_scalar("SELECT 1").is_err());
        assert!(dead.query_stream("SELECT 1").is_err());
        assert!(dead.insert_bytes("INSERT", &[1]).is_err());
        let tmp2 = std::env::temp_dir().join(format!("bidx-drv-dead-{}", std::process::id()));
        std::fs::write(&tmp2, b"x").unwrap();
        assert!(dead.insert_file("INSERT", &tmp2).is_err());
        let _ = std::fs::remove_file(&tmp2);
    }

    #[test]
    fn cli_driver_streams_and_reaps_cleanly() {
        let _g = crate::tests::fork_guard();
        let ok_script = std::env::temp_dir().join(format!("bidx-clidrv-ok-{}", std::process::id()));
        let fail_script =
            std::env::temp_dir().join(format!("bidx-clidrv-fail-{}", std::process::id()));
        {
            use std::os::unix::fs::PermissionsExt;
            for (p, body) in [
                (&ok_script, "#!/bin/sh\ncat >/dev/null 2>&1 || true\nprintf 'hello'\nexit 0\n"),
                (&fail_script, "#!/bin/sh\necho 'cli boom' >&2\nexit 1\n"),
            ] {
                let tmp = p.with_extension("tmp");
                std::fs::write(&tmp, body).unwrap();
                let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
                perms.set_mode(0o755);
                std::fs::set_permissions(&tmp, perms).unwrap();
                std::fs::rename(&tmp, p).unwrap();
            }
        }
        let cfg = ChConfig::default();
        let ok = CliDriver::new(&cfg, ok_script.clone());
        ok.execute_batch(&[]).unwrap();
        ok.insert_bytes("INSERT", &[]).unwrap();
        ok.insert_bytes("INSERT", &[1, 2, 3]).unwrap();

        // Read to EOF exercises child wait success.
        let mut r = ok.query_stream("SELECT").unwrap();
        let mut s = String::new();
        r.read_to_string(&mut s).unwrap();
        assert_eq!(s, "hello");

        // Early drop exercises `Drop for ChildStdoutReader` kill+wait.
        let r_early = ok.query_stream("SELECT").unwrap();
        drop(r_early);

        let bad = CliDriver::new(&cfg, fail_script.clone());
        assert!(bad.insert_bytes("INSERT", &[1]).is_err());
        let mut r_bad = bad.query_stream("SELECT").unwrap();
        let mut buf = Vec::new();
        assert!(r_bad.read_to_end(&mut buf).is_err());

        let _ = std::fs::remove_file(&ok_script);
        let _ = std::fs::remove_file(&fail_script);
    }

    #[tokio::test]
    async fn zstd_wire_compression_and_async_http_driver_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = std::thread::spawn(move || {
            for idx in 0..5 {
                let (mut stream, _) = listener.accept().unwrap();
                let cloned = stream.try_clone().unwrap();
                let mut reader = BufReader::new(cloned);
                let mut req_line = String::new();
                reader.read_line(&mut req_line).unwrap();
                let mut content_len = 0usize;
                let mut content_enc = String::new();
                let mut accept_enc = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let vt = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = vt.parse().unwrap_or(0);
                        } else if kl == "content-encoding" {
                            content_enc = vt;
                        } else if kl == "accept-encoding" {
                            accept_enc = vt;
                        }
                    }
                }
                let mut body = vec![0u8; content_len];
                if content_len > 0 {
                    reader.read_exact(&mut body).unwrap();
                }

                match idx {
                    0 => {
                        // Blocking Zstd insert (>= 4 KiB)
                        assert_eq!(content_enc, "zstd");
                        assert!(req_line.contains("enable_http_compression=1"));
                        let decompressed = zstd::stream::decode_all(&body[..]).unwrap();
                        assert_eq!(decompressed, vec![0x42u8; 8192]);
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .unwrap();
                    }
                    1 => {
                        // Blocking Zstd query_stream
                        assert_eq!(accept_enc, "zstd");
                        let zbody = zstd::stream::encode_all(&b"zstd_stream_payload"[..], 1).unwrap();
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            zbody.len()
                        );
                        stream.write_all(head.as_bytes()).unwrap();
                        stream.write_all(&zbody).unwrap();
                    }
                    2 => {
                        // Async execute
                        assert_eq!(&body, b"CREATE DATABASE IF NOT EXISTS btc");
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .unwrap();
                    }
                    3 => {
                        // Async query_scalar
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\n840000\n")
                            .unwrap();
                    }
                    4 => {
                        // Async Zstd insert + Zstd query_bytes
                        assert_eq!(content_enc, "zstd");
                        let dec = zstd::stream::decode_all(&body[..]).unwrap();
                        assert_eq!(dec.len(), 6000);
                        let zresp = zstd::stream::encode_all(&b"async_rowbinary_ok"[..], 1).unwrap();
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            zresp.len()
                        );
                        stream.write_all(head.as_bytes()).unwrap();
                        stream.write_all(&zresp).unwrap();
                    }
                    _ => unreachable!(),
                }
                stream.flush().unwrap();
            }
        });

        let cfg = ChConfig {
            host: "127.0.0.1".into(),
            port,
            http_port: Some(port),
            user: "default".into(),
            password: Some("secret".into()),
            database: "btc".into(),
            secure: false,
        };

        // Blocking Zstd roundtrip (`run_blocking` via `spawn_blocking` since we're inside tokio::test)
        let cfg_b = cfg.clone();
        tokio::task::spawn_blocking(move || {
            let bdrv = NativeHttpDriver::new(&cfg_b).unwrap();
            bdrv.insert_bytes("INSERT INTO btc.blocks FORMAT RowBinary", &vec![0x42u8; 8192])
                .unwrap();
            let mut r = bdrv.query_stream("SELECT * FROM btc.blocks FORMAT RowBinary").unwrap();
            let mut out = Vec::new();
            r.read_to_end(&mut out).unwrap();
            assert_eq!(out, b"zstd_stream_payload");
        })
        .await
        .unwrap();

        // Async driver roundtrip
        let adrv = AsyncHttpDriver::new(&cfg).unwrap();
        assert!(adrv.base_url().contains(&port.to_string()));
        adrv.execute("CREATE DATABASE IF NOT EXISTS btc").await.unwrap();
        assert_eq!(adrv.query_scalar("SELECT max(height)").await.unwrap(), "840000");
        adrv.insert_bytes("INSERT INTO btc.txs FORMAT RowBinary", &[])
            .await
            .unwrap();

        // Server req #4 handles a Zstd compressed query or insert; let's send insert_bytes on a separate 1-shot mock for query_bytes too.
        // Actually req #4 above expects `content_enc == "zstd"`, so call `insert_bytes` with 6000 bytes!
        adrv.insert_bytes("INSERT INTO btc.txs FORMAT RowBinary", &vec![0x99u8; 6000])
            .await
            .unwrap();
        server.join().unwrap();

        // Also exercise `AsyncHttpDriver::query_bytes` (zstd + uncompressed + HTTP 500 error)
        let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let port2 = listener2.local_addr().unwrap().port();
        let srv2 = std::thread::spawn(move || {
            for idx in 0..3 {
                let (mut stream, _) = listener2.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                }
                match idx {
                    0 => {
                        let zb = zstd::stream::encode_all(&[1u8, 2, 3, 4][..], 1).unwrap();
                        let h = format!(
                            "HTTP/1.1 200 OK\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            zb.len()
                        );
                        stream.write_all(h.as_bytes()).unwrap();
                        stream.write_all(&zb).unwrap();
                    }
                    1 => {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nraw")
                            .unwrap();
                    }
                    2 => {
                        stream
                            .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\noops")
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                stream.flush().unwrap();
            }
        });
        let cfg2 = ChConfig {
            host: format!("127.0.0.1:{port2}"),
            port: port2,
            http_port: Some(port2),
            user: "default".into(),
            password: None,
            database: "btc".into(),
            secure: false,
        };
        let adrv2 = AsyncHttpDriver::new(&cfg2).unwrap();
        assert_eq!(adrv2.query_bytes("SELECT 1").await.unwrap(), vec![1, 2, 3, 4]);
        let adrv2_plain = AsyncHttpDriver::new_with_compression(&cfg2, false).unwrap();
        assert_eq!(adrv2_plain.query_bytes("SELECT 1").await.unwrap(), b"raw");
        assert!(adrv2_plain.query_bytes("SELECT bad").await.is_err());
        srv2.join().unwrap();
    }

    #[test]
    fn async_flush_transport_pipelines_owned_inserts_and_surfaces_errors() {
        let mem = Arc::new(MemInsertTransport::new(false));
        let async_drv = AsyncFlushTransport::with_queue_depth(mem.clone(), 2);
        assert!(async_drv.pipelined());

        // Borrowed and owned paths; the owned path hands over the allocation.
        async_drv
            .insert_bytes("INSERT INTO t FORMAT RowBinary", &[1, 2, 3])
            .unwrap();
        let mut owned = async_drv.take_insert_buffer(8);
        owned.extend_from_slice(&[4, 5, 6, 7]);
        async_drv
            .insert_bytes_owned("INSERT INTO t FORMAT RowBinary", owned)
            .unwrap();
        // Empty payloads are no-ops.
        async_drv
            .insert_bytes("INSERT INTO t FORMAT RowBinary", &[])
            .unwrap();
        async_drv
            .insert_bytes_owned("INSERT INTO t FORMAT RowBinary", Vec::new())
            .unwrap();
        async_drv.sync().unwrap();
        let rows = mem.recorded();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, vec![1, 2, 3]);
        assert_eq!(rows[1].1, vec![4, 5, 6, 7]);

        // Query/DDL methods flush the queue before delegating.
        async_drv.execute("CREATE TABLE t (x UInt8) ENGINE=Memory").unwrap();
        async_drv
            .execute_batch(&["CREATE TABLE a (x UInt8) ENGINE=Memory".into()])
            .unwrap();
        assert_eq!(async_drv.query_scalar("SELECT 1").unwrap(), "");
        let mut stream = async_drv.query_stream("SELECT 1").unwrap();
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut stream, &mut out).unwrap();
        assert!(out.is_empty());
        let tmp = std::env::temp_dir().join(format!("bidx-async-drv-{}", std::process::id()));
        std::fs::write(&tmp, b"x").unwrap();
        async_drv
            .insert_file("INSERT INTO t FORMAT RowBinary", &tmp)
            .unwrap();
        let _ = std::fs::remove_file(&tmp);
        // Drop drains and joins the worker.
        drop(async_drv);

        // A failing worker records the error and never hangs `sync()`.
        let bad = Arc::new(MemInsertTransport::new(true));
        let async_bad = AsyncFlushTransport::new(bad);
        async_bad
            .insert_bytes("INSERT INTO t FORMAT RowBinary", &[9; 16])
            .unwrap();
        let err = async_bad.sync().unwrap_err();
        assert!(err.to_string().contains("mem transport fail"), "{err}");
        // Subsequent calls surface the same stored error.
        assert!(async_bad
            .insert_bytes("INSERT INTO t FORMAT RowBinary", &[8; 16])
            .is_err());
        assert!(async_bad.execute("SELECT 1").is_err());
        drop(async_bad);
    }
}
