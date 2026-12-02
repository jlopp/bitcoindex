//! Stateful multi-transport Electrum 1.4 server (TCP, TLS, WebSocket) and
//! real-time push subscription broker (Project 2).
//!
//! Transports supported:
//! * **Plain TCP**: newline-delimited JSON-RPC 2.0 (`\n` framing).
//! * **TLS (`rustls`)**: newline-delimited JSON-RPC 2.0 over TLS 1.2/1.3,
//!   loading PEM cert/key files when configured or automatically generating an
//!   ephemeral ECDSA P-256 self-signed X.509v3 certificate via `ring`.
//! * **WebSocket (RFC 6455)**: full HTTP/1.1 Upgrade handshake (`Sec-WebSocket-Key`
//!   -> `Sec-WebSocket-Accept` with `258EAFA5-E914-47DA-95CA-C5AB0DC85B11`) and
//!   masked/unmasked Text, Ping, Pong, and Close frame codecs (`126` 16-bit and
//!   `127` 64-bit extended payload lengths).
//!
//! Push subscriptions:
//! * `blockchain.headers.subscribe` -> pushes `{"jsonrpc":"2.0","method":"blockchain.headers.subscribe","params":[{"height":H,"hex":"..."}]}`
//!   whenever a new block arrives or a reorg changes the tip.
//! * `blockchain.scripthash.subscribe` -> tracks per-session `(scripthash -> last_status)`
//!   and pushes `{"jsonrpc":"2.0","method":"blockchain.scripthash.subscribe","params":[scripthash_hex, status_or_null]}`
//!   ONLY when the computed status hash actually changes (on mempool admission,
//!   RBF replacement, eviction, block confirmation, or reorg).

use crate::electrum::Electrum;
use crate::service::Service;
use crate::shutdown::Shutdown;
use base64::Engine as _;
use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use parking_lot::Mutex;
use ring::rand::SystemRandom;
use ring::signature::{EcdsaKeyPair, KeyPair, ECDSA_P256_SHA256_ASN1_SIGNING};
use rustc_hash::{FxHashMap, FxHashSet};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// RFC 6455 WebSocket handshake GUID.
const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Bounded outbound message queue depth per connected client session.
/// Slow/wedged clients that overflow this queue are disconnected immediately
/// rather than stalling push fanout or leaking memory.
const CLIENT_OUTBOX_CAP: usize = 256;

/// Maximum JSON-RPC line / WebSocket frame size accepted from a client (`1 MiB`).
const MAX_FRAME_BYTES: usize = 1 << 20;

/// Socket read poll quantum so sessions notice shutdown or outbound pushes promptly.
const SESSION_POLL_TIMEOUT: Duration = Duration::from_millis(50);

struct ClientEntry {
    tx: Sender<Arc<str>>,
    async_tx: Option<tokio::sync::mpsc::Sender<Arc<str>>>,
    headers_subscribed: bool,
    /// `forward_scripthash -> (display_hex, last_pushed_status)`
    scripthashes: FxHashMap<[u8; 32], (String, Option<String>)>,
}

/// Thread-safe broker managing stateful Electrum client sessions and pushing
/// `blockchain.headers.subscribe` + `blockchain.scripthash.subscribe` notifications.
pub struct SubscriptionBroker {
    next_id: AtomicU64,
    active_clients: AtomicUsize,
    max_clients: usize,
    max_subs_per_client: usize,
    clients: Mutex<FxHashMap<u64, ClientEntry>>,
    /// Reverse index: `forward_scripthash -> set of client_ids` for O(touched) fanout!
    by_scripthash: Mutex<FxHashMap<[u8; 32], FxHashSet<u64>>>,
}

impl ClientEntry {
    fn try_push(&self, msg: Arc<str>) -> bool {
        if let Some(atx) = &self.async_tx {
            atx.try_send(msg).is_ok()
        } else {
            !matches!(
                self.tx.try_send(msg),
                Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_))
            )
        }
    }
}

impl Default for SubscriptionBroker {
    fn default() -> Self {
        Self::new(1_024, 10_000)
    }
}

impl SubscriptionBroker {
    pub fn new(max_clients: usize, max_subs_per_client: usize) -> Self {
        SubscriptionBroker {
            next_id: AtomicU64::new(1),
            active_clients: AtomicUsize::new(0),
            max_clients: max_clients.max(1),
            max_subs_per_client: max_subs_per_client.max(1),
            clients: Mutex::new(FxHashMap::default()),
            by_scripthash: Mutex::new(FxHashMap::default()),
        }
    }

    /// Number of currently connected Electrum client sessions.
    pub fn client_count(&self) -> usize {
        self.active_clients.load(Ordering::Relaxed)
    }

    /// Register a new client session if under `max_clients`, returning `(client_id, outbox_rx)`.
    pub fn register_client(&self) -> Option<(u64, Receiver<Arc<str>>)> {
        let prev = self.active_clients.fetch_add(1, Ordering::SeqCst);
        if prev >= self.max_clients {
            self.active_clients.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = bounded(CLIENT_OUTBOX_CAP);
        self.clients.lock().insert(
            id,
            ClientEntry {
                tx,
                async_tx: None,
                headers_subscribed: false,
                scripthashes: FxHashMap::default(),
            },
        );
        Some((id, rx))
    }

    /// Register an async epoll/kqueue client session (`tokio::sync::mpsc::Receiver`).
    pub fn register_client_async(&self) -> Option<(u64, tokio::sync::mpsc::Receiver<Arc<str>>)> {
        let prev = self.active_clients.fetch_add(1, Ordering::SeqCst);
        if prev >= self.max_clients {
            self.active_clients.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (dummy_tx, _dummy_rx) = bounded(1);
        let (atx, arx) = tokio::sync::mpsc::channel(CLIENT_OUTBOX_CAP);
        self.clients.lock().insert(
            id,
            ClientEntry {
                tx: dummy_tx,
                async_tx: Some(atx),
                headers_subscribed: false,
                scripthashes: FxHashMap::default(),
            },
        );
        Some((id, arx))
    }

    /// Remove a client session and clean up all reverse-index entries.
    pub fn unregister_client(&self, client_id: u64) {
        let removed = self.clients.lock().remove(&client_id);
        if let Some(entry) = removed {
            self.active_clients.fetch_sub(1, Ordering::SeqCst);
            let mut by_sh = self.by_scripthash.lock();
            for sh in entry.scripthashes.keys() {
                if let Some(set) = by_sh.get_mut(sh) {
                    set.remove(&client_id);
                    if set.is_empty() {
                        by_sh.remove(sh);
                    }
                }
            }
        }
    }

    /// Mark `client_id` as subscribed to `blockchain.headers.subscribe`.
    pub fn subscribe_headers(&self, client_id: u64) {
        if let Some(entry) = self.clients.lock().get_mut(&client_id) {
            entry.headers_subscribed = true;
        }
    }

    /// Subscribe `client_id` to `scripthash` (forward `SHA256(scriptPubKey)`),
    /// recording `initial_status` so redundant notifications are suppressed.
    /// Returns `false` if the client exceeded `max_subs_per_client`.
    pub fn subscribe_scripthash(
        &self,
        client_id: u64,
        scripthash: [u8; 32],
        display_hex: String,
        initial_status: Option<String>,
    ) -> bool {
        {
            let mut clients = self.clients.lock();
            let Some(entry) = clients.get_mut(&client_id) else {
                return false;
            };
            if !entry.scripthashes.contains_key(&scripthash)
                && entry.scripthashes.len() >= self.max_subs_per_client
            {
                return false;
            }
            entry
                .scripthashes
                .insert(scripthash, (display_hex, initial_status));
        }
        self.by_scripthash
            .lock()
            .entry(scripthash)
            .or_default()
            .insert(client_id);
        true
    }

    /// Unsubscribe `client_id` from `scripthash`. Returns `true` if previously subscribed.
    pub fn unsubscribe_scripthash(&self, client_id: u64, scripthash: &[u8; 32]) -> bool {
        let existed = self
            .clients
            .lock()
            .get_mut(&client_id)
            .and_then(|e| e.scripthashes.remove(scripthash))
            .is_some();
        if existed {
            let mut by_sh = self.by_scripthash.lock();
            if let Some(set) = by_sh.get_mut(scripthash) {
                set.remove(&client_id);
                if set.is_empty() {
                    by_sh.remove(scripthash);
                }
            }
        }
        existed
    }

    /// Broadcast a new tip header (`height`, 80-byte `header_hex`) to all
    /// `blockchain.headers.subscribe` subscribers. Returns number of clients notified.
    pub fn notify_new_tip(&self, height: u32, header_hex: &str) -> usize {
        let payload: Arc<str> = json!({
            "jsonrpc": "2.0",
            "method": "blockchain.headers.subscribe",
            "params": [{ "height": height, "hex": header_hex }],
        })
        .to_string()
        .into();

        let mut overflowed = Vec::new();
        let mut sent = 0usize;
        {
            let clients = self.clients.lock();
            for (&cid, entry) in clients.iter() {
                if entry.headers_subscribed {
                    if entry.try_push(payload.clone()) {
                        sent += 1;
                    } else {
                        overflowed.push(cid);
                    }
                }
            }
        }
        for cid in overflowed {
            self.unregister_client(cid);
        }
        sent
    }

    /// Recompute Electrum status hashes for `touched` forward scripthashes (outside
    /// any broker lock!) and push `blockchain.scripthash.subscribe` notifications
    /// to subscribed clients whose status changed. Returns number of notifications sent.
    pub fn notify_scripthashes<'a, I>(&self, svc: &Service, touched: I) -> usize
    where
        I: IntoIterator<Item = &'a [u8; 32]>,
    {
        // Filter to ONLY scripthashes that actually have >=1 active subscriber!
        let subscribed_targets: Vec<[u8; 32]> = {
            let by_sh = self.by_scripthash.lock();
            if by_sh.is_empty() {
                return 0;
            }
            touched
                .into_iter()
                .filter(|sh| by_sh.contains_key(*sh))
                .copied()
                .collect()
        };
        if subscribed_targets.is_empty() {
            return 0;
        }

        // Compute current status hash for all subscribed targets in a single batched pass!
        let el = Electrum::new(&svc.store, &svc.cfg)
            .with_mempool(svc.mempool.as_deref())
            .with_node(svc.node.as_deref())
            .with_utxo(svc.utxo.as_deref())
            .with_raw_chain(svc.raw_chain.as_deref())
            .with_headers(svc.headers.as_deref())
            .with_txid_cache(svc.txid_cache.as_deref());

        let computed = match el.batch_statuses(&subscribed_targets) {
            Ok(v) => v,
            Err(_) => return 0,
        };

        let mut sent = 0usize;
        let mut overflowed = Vec::new();
        for (sh, new_status) in computed {
            let subscriber_ids: Vec<u64> = {
                let by_sh = self.by_scripthash.lock();
                by_sh
                    .get(&sh)
                    .map(|s| s.iter().copied().collect())
                    .unwrap_or_default()
            };
            if subscriber_ids.is_empty() {
                continue;
            }
            let mut clients = self.clients.lock();
            for cid in subscriber_ids {
                if let Some(entry) = clients.get_mut(&cid) {
                    if let Some((disp_hex, prev_status)) = entry.scripthashes.get_mut(&sh) {
                        if *prev_status != new_status {
                            *prev_status = new_status.clone();
                            let status_json = match &new_status {
                                Some(s) => Value::String(s.clone()),
                                None => Value::Null,
                            };
                            let msg: Arc<str> = json!({
                                "jsonrpc": "2.0",
                                "method": "blockchain.scripthash.subscribe",
                                "params": [disp_hex, status_json],
                            })
                            .to_string()
                            .into();
                            if entry.try_push(msg) {
                                sent += 1;
                            } else {
                                overflowed.push(cid);
                            }
                        }
                    }
                }
            }
        }
        for cid in overflowed {
            self.unregister_client(cid);
        }
        sent
    }
}

/// Dispatch one JSON-RPC request (single object or batch array) for a stateful
/// session, automatically registering/unregistering subscriptions on `broker`.
pub fn process_session_message(
    raw_json: &str,
    client_id: u64,
    svc: &Service,
    broker: &SubscriptionBroker,
) -> Option<String> {
    let parsed: Value = match serde_json::from_str(raw_json) {
        Ok(v) => v,
        Err(e) => {
            return Some(
                json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                })
                .to_string(),
            );
        }
    };

    if let Some(batch) = parsed.as_array() {
        if batch.is_empty() {
            return Some(
                json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32600, "message": "empty batch" }
                })
                .to_string(),
            );
        }
        let el = Electrum::new(&svc.store, &svc.cfg)
            .with_mempool(svc.mempool.as_deref())
            .with_node(svc.node.as_deref())
            .with_utxo(svc.utxo.as_deref())
            .with_raw_chain(svc.raw_chain.as_deref())
            .with_headers(svc.headers.as_deref())
            .with_txid_cache(svc.txid_cache.as_deref());
        let outcomes = el.handle_batch_items(batch);
        let mut responses = Vec::with_capacity(outcomes.len());
        for (id_opt, res) in outcomes {
            let final_res = match res {
                Ok((method, sh_wire, disp_hex, mut val)) => {
                    if method == "blockchain.headers.subscribe" {
                        broker.subscribe_headers(client_id);
                    } else if method == "blockchain.scripthash.subscribe" {
                        let init_status = val.as_str().map(|s| s.to_string());
                        if !broker.subscribe_scripthash(client_id, sh_wire, disp_hex, init_status) {
                            let err = crate::electrum::RpcError::invalid_params(
                                "subscription limit exceeded",
                            );
                            if let Some(id) = id_opt {
                                responses.push(json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": { "code": err.code, "message": err.message }
                                }));
                            }
                            continue;
                        }
                    } else if method == "blockchain.scripthash.unsubscribe" {
                        val = json!(broker.unsubscribe_scripthash(client_id, &sh_wire));
                    }
                    Ok(val)
                }
                Err((_id, e)) => Err(e),
            };
            if let Some(id) = id_opt {
                responses.push(match final_res {
                    Ok(v) => json!({ "jsonrpc": "2.0", "id": id, "result": v }),
                    Err(e) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": e.code, "message": e.message }
                    }),
                });
            }
        }
        if responses.is_empty() {
            return None;
        }
        return Some(Value::Array(responses).to_string());
    }

    dispatch_single(&parsed, client_id, svc, broker).map(|v| v.to_string())
}

fn dispatch_single(
    req: &Value,
    client_id: u64,
    svc: &Service,
    broker: &SubscriptionBroker,
) -> Option<Value> {
    let has_id = req.get("id").is_some();
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = req.get("method").and_then(|m| m.as_str()) else {
        return Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32600, "message": "invalid request: missing method" }
        }));
    };
    let empty = Value::Null;
    let params = req.get("params").unwrap_or(&empty);
    let el = Electrum::new(&svc.store, &svc.cfg)
        .with_mempool(svc.mempool.as_deref())
        .with_node(svc.node.as_deref())
        .with_utxo(svc.utxo.as_deref())
        .with_raw_chain(svc.raw_chain.as_deref())
        .with_headers(svc.headers.as_deref())
        .with_txid_cache(svc.txid_cache.as_deref());

    let result = match method {
        "blockchain.headers.subscribe" => match el.headers_subscribe() {
            Ok(val) => {
                broker.subscribe_headers(client_id);
                Ok(val)
            }
            Err(e) => Err(e),
        },
        "blockchain.scripthash.subscribe" => match Electrum::parse_scripthash_param(params) {
            Ok((sh_wire, disp_hex)) => match el.subscribe(params) {
                Ok(val) => {
                    let init_status = val.as_str().map(|s| s.to_string());
                    if !broker.subscribe_scripthash(client_id, sh_wire, disp_hex, init_status) {
                        Err(crate::electrum::RpcError::invalid_params(
                            "subscription limit exceeded",
                        ))
                    } else {
                        Ok(val)
                    }
                }
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        },
        "blockchain.scripthash.unsubscribe" => match Electrum::parse_scripthash_param(params) {
            Ok((sh_wire, _)) => Ok(json!(broker.unsubscribe_scripthash(client_id, &sh_wire))),
            Err(e) => Err(e),
        },
        "blockchain.transaction.broadcast" => match el.transaction_broadcast_with_update(params) {
            Ok((val, upd_opt)) => {
                if let Some(upd) = &upd_opt {
                    svc.apply_mempool_update(upd);
                }
                Ok(val)
            }
            Err(e) => Err(e),
        },
        other => el.handle(other, params),
    };

    if !has_id {
        // JSON-RPC 2.0 notification (no `id` field) -> no response sent.
        return None;
    }

    Some(match result {
        Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
        Err(e) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": e.code, "message": e.message }
        }),
    })
}

// ============================================================================
// Plain TCP & TLS line-framed sessions
// ============================================================================

fn is_timeout(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    )
}

/// Run a newline-delimited Electrum JSON-RPC session over plain `TcpStream`.
pub fn run_tcp_session(
    stream: TcpStream,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) {
    let Some((client_id, outbox)) = broker.register_client() else {
        return;
    };
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(SESSION_POLL_TIMEOUT));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let Ok(write_half) = stream.try_clone() else {
        broker.unregister_client(client_id); // coverage-exempt — `try_clone` on an open socket only fails on OS fd exhaustion
        return;
    };
    let mut reader = BufReader::new(stream);
    let mut writer = BufWriter::new(write_half);
    let mut line_buf = Vec::with_capacity(512);

    while !stop.is_stopping() {
        // Drain any pending push notifications first.
        if flush_outbox_lines(&outbox, &mut writer).is_err() {
            break;
        }

        match read_line_nonblocking(&mut reader, &mut line_buf) {
            Ok(Some(line)) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Some(resp) = process_session_message(trimmed, client_id, &svc, &broker) {
                    if writer.write_all(resp.as_bytes()).is_err()
                        || writer.write_all(b"\n").is_err()
                        || writer.flush().is_err()
                    {
                        break;
                    }
                }
            }
            Ok(None) => {
                // Timeout tick; loop around to drain `outbox` and check `stop`.
            }
            Err(_) => break,
        }
    }
    broker.unregister_client(client_id);
}

fn flush_outbox_lines<W: Write>(outbox: &Receiver<Arc<str>>, writer: &mut W) -> std::io::Result<()> {
    let mut wrote = false;
    while let Ok(msg) = outbox.try_recv() {
        writer.write_all(msg.as_bytes())?;
        writer.write_all(b"\n")?;
        wrote = true;
    }
    if wrote {
        writer.flush()?;
    }
    Ok(())
}

/// Read bytes into `acc` up to `\n`. Returns:
/// * `Ok(Some(String))` when a full `\n`-terminated line is complete.
/// * `Ok(None)` when the underlying socket timed out (`WouldBlock`/`TimedOut`),
///   preserving any partial prefix in `acc` for the next poll!
/// * `Err(...)` on EOF (`0` bytes read when `acc` is empty or mid-line) or oversize line.
fn read_line_nonblocking<R: BufRead>(
    reader: &mut R,
    acc: &mut Vec<u8>,
) -> std::io::Result<Option<String>> {
    loop {
        match reader.fill_buf() {
            Ok([]) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "eof",
                ));
            }
            Ok(buf) => {
                if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
                    if acc.len() + nl_pos + 1 > MAX_FRAME_BYTES {
                        reader.consume(nl_pos + 1);
                        acc.clear();
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "line too long",
                        ));
                    }
                    acc.extend_from_slice(&buf[..nl_pos]);
                    reader.consume(nl_pos + 1);
                    let s = String::from_utf8_lossy(acc).into_owned();
                    acc.clear();
                    return Ok(Some(s));
                }
                if acc.len() + buf.len() > MAX_FRAME_BYTES {
                    acc.clear();
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "line too long",
                    ));
                }
                let n = buf.len();
                acc.extend_from_slice(buf);
                reader.consume(n);
            }
            Err(e) if is_timeout(&e) => return Ok(None),
            Err(e) => return Err(e),
        }
    }
}

// ============================================================================
// TLS (`rustls` + ephemeral self-signed X.509v3 generator)
// ============================================================================

/// Build a `rustls::ServerConfig` either from PEM files on disk or from an
/// ephemeral self-signed ECDSA P-256 certificate generated in memory.
pub fn build_tls_server_config(
    cert_path: Option<&str>,
    key_path: Option<&str>,
) -> Result<Arc<rustls::ServerConfig>, String> {
    let (certs, key) = match (cert_path, key_path) {
        (Some(cp), Some(kp)) => load_pem_cert_and_key(cp, kp)?,
        (None, None) => generate_self_signed_p256_cert()?,
        _ => {
            return Err("both tls_cert and tls_key must be provided together".into());
        }
    };
    rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("tls protocol config error: {e}"))?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map(Arc::new)
    .map_err(|e| format!("invalid tls cert/key: {e}"))
}

fn load_pem_cert_and_key(
    cert_path: &str,
    key_path: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let cert_pem =
        std::fs::read_to_string(cert_path).map_err(|e| format!("read tls_cert {cert_path}: {e}"))?;
    let key_pem =
        std::fs::read_to_string(key_path).map_err(|e| format!("read tls_key {key_path}: {e}"))?;

    let certs = parse_pem_blocks(&cert_pem, "CERTIFICATE")
        .into_iter()
        .map(CertificateDer::from)
        .collect::<Vec<_>>();
    if certs.is_empty() {
        return Err(format!("no PEM CERTIFICATE blocks found in {cert_path}"));
    }

    let key = if let Some(der) = parse_pem_blocks(&key_pem, "PRIVATE KEY").into_iter().next() {
        PrivateKeyDer::Pkcs8(der.into())
    } else if let Some(der) = parse_pem_blocks(&key_pem, "EC PRIVATE KEY").into_iter().next() {
        PrivateKeyDer::Sec1(der.into())
    } else if let Some(der) = parse_pem_blocks(&key_pem, "RSA PRIVATE KEY").into_iter().next() {
        PrivateKeyDer::Pkcs1(der.into())
    } else {
        return Err(format!("no PEM PRIVATE KEY found in {key_path}"));
    };

    Ok((certs, key))
}

/// Minimal dependency-free PEM block extractor (`-----BEGIN <label>-----` .. `-----END <label>-----`).
pub fn parse_pem_blocks(pem: &str, label: &str) -> Vec<Vec<u8>> {
    let begin_marker = format!("-----BEGIN {label}-----");
    let end_marker = format!("-----END {label}-----");
    let mut blocks = Vec::new();
    let mut rest = pem;
    while let Some(b_idx) = rest.find(&begin_marker) {
        let after_begin = &rest[b_idx + begin_marker.len()..];
        let Some(e_idx) = after_begin.find(&end_marker) else {
            break;
        };
        let b64_clean: String = after_begin[..e_idx]
            .chars()
            .filter(|c| !c.is_ascii_whitespace())
            .collect();
        if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(&b64_clean) {
            blocks.push(decoded);
        }
        rest = &after_begin[e_idx + end_marker.len()..];
    }
    blocks
}

/// Generate an ephemeral self-signed X.509v3 ECDSA P-256 certificate + PKCS#8
/// private key in pure Rust using `ring` (zero external `rcgen`/`openssl` deps).
pub fn generate_self_signed_p256_cert(
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .map_err(|_| "failed to generate P-256 keypair".to_string())?;
    let key_pair =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng)
            .map_err(|_| "failed to parse generated PKCS#8".to_string())?;
    let pub_key_bytes = key_pair.public_key().as_ref();

    // Construct DER TBSCertificate:
    // Version: v3 ([0] EXPLICIT INTEGER 2)
    let version = der_explicit(0, &der_integer(&[0x02]));
    // SerialNumber: random 16-byte positive integer
    let mut serial_raw = [0u8; 16];
    let _ = ring::rand::SecureRandom::fill(&rng, &mut serial_raw);
    serial_raw[0] &= 0x7f;
    serial_raw[0] |= 0x01;
    let serial = der_integer(&serial_raw);
    // Signature algorithm: ecdsa-with-SHA256 (OID 1.2.840.10045.4.3.2)
    let alg_ecdsa_sha256 = der_seq(&[der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02])]);
    // Issuer & Subject: CN=bidx-electrum (OID 2.5.4.3)
    let cn_atv = der_seq(&[der_oid(&[0x55, 0x04, 0x03]), der_utf8_string("bidx-electrum")]);
    let name = der_seq(&[der_set(&[cn_atv])]);
    // Validity: GeneralizedTime 20240101000000Z .. 20491231235959Z
    let validity = der_seq(&[
        der_generalized_time("20240101000000Z"),
        der_generalized_time("20491231235959Z"),
    ]);
    // SubjectPublicKeyInfo: id-ecPublicKey (1.2.840.10045.2.1) + prime256v1 (1.2.840.10045.3.1.7)
    let spki_alg = der_seq(&[
        der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]),
        der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]),
    ]);
    let spki = der_seq(&[spki_alg, der_bit_string(pub_key_bytes)]);
    // X.509v3 Extensions: SubjectAltName (OID 2.5.29.17) -> DNS "localhost", IP 127.0.0.1
    let san_value = der_seq(&[
        der_context_primitive(2, b"localhost"),
        der_context_primitive(7, &[127, 0, 0, 1]),
    ]);
    let san_ext = der_seq(&[der_oid(&[0x55, 0x1d, 0x11]), der_octet_string(&san_value)]);
    let extensions = der_explicit(3, &der_seq(&[san_ext]));

    let tbs_cert = der_seq(&[
        version,
        serial,
        alg_ecdsa_sha256.clone(),
        name.clone(),
        validity,
        name,
        spki,
        extensions,
    ]);

    let sig = key_pair
        .sign(&rng, &tbs_cert)
        .map_err(|_| "failed to sign TBSCertificate".to_string())?;
    let cert_der = der_seq(&[tbs_cert, alg_ecdsa_sha256, der_bit_string(sig.as_ref())]);

    let certs = vec![CertificateDer::from(cert_der)];
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8.as_ref().to_vec()));
    Ok((certs, key))
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + content.len());
    out.push(tag);
    let len = content.len();
    if len < 128 {
        out.push(len as u8);
    } else if len < 256 {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push(((len >> 8) & 0xff) as u8);
        out.push((len & 0xff) as u8);
    }
    out.extend_from_slice(content);
    out
}

fn der_seq(items: &[Vec<u8>]) -> Vec<u8> {
    let total: usize = items.iter().map(|i| i.len()).sum();
    let mut body = Vec::with_capacity(total);
    for item in items {
        body.extend_from_slice(item);
    }
    der_tlv(0x30, &body)
}

fn der_set(items: &[Vec<u8>]) -> Vec<u8> {
    let total: usize = items.iter().map(|i| i.len()).sum();
    let mut body = Vec::with_capacity(total);
    for item in items {
        body.extend_from_slice(item);
    }
    der_tlv(0x31, &body)
}

fn der_integer(bytes: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(bytes.len() + 1);
    if bytes.first().copied().unwrap_or(0) & 0x80 != 0 {
        v.push(0x00);
    }
    v.extend_from_slice(bytes);
    der_tlv(0x02, &v)
}

fn der_bit_string(bytes: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(bytes.len() + 1);
    v.push(0x00); // 0 unused bits
    v.extend_from_slice(bytes);
    der_tlv(0x03, &v)
}

fn der_octet_string(bytes: &[u8]) -> Vec<u8> {
    der_tlv(0x04, bytes)
}

fn der_oid(oid_bytes: &[u8]) -> Vec<u8> {
    der_tlv(0x06, oid_bytes)
}

fn der_utf8_string(s: &str) -> Vec<u8> {
    der_tlv(0x0c, s.as_bytes())
}

fn der_generalized_time(s: &str) -> Vec<u8> {
    der_tlv(0x18, s.as_bytes())
}

fn der_explicit(tag_num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0xa0 | tag_num, inner)
}

fn der_context_primitive(tag_num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0x80 | tag_num, inner)
}

/// Run a newline-delimited Electrum JSON-RPC session over TLS (`rustls`).
pub fn run_tls_session(
    mut stream: TcpStream,
    tls_cfg: Arc<rustls::ServerConfig>,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) {
    let Some((client_id, outbox)) = broker.register_client() else {
        return;
    };
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let Ok(mut conn) = rustls::ServerConnection::new(tls_cfg) else {
        broker.unregister_client(client_id); // coverage-exempt — `ServerConnection::new` with valid `ServerConfig` cannot fail
        return;
    };
    // Complete TLS handshake with blocking 5s timeout before switching to poll quantum.
    while conn.is_handshaking() {
        if conn.complete_io(&mut stream).is_err() {
            broker.unregister_client(client_id);
            return;
        }
    }

    let _ = stream.set_read_timeout(Some(SESSION_POLL_TIMEOUT));
    let mut tls_stream = rustls::Stream::new(&mut conn, &mut stream);
    let mut read_tmp = [0u8; 4096];
    let mut acc = Vec::with_capacity(512);

    while !stop.is_stopping() {
        if flush_outbox_lines(&outbox, &mut tls_stream).is_err() {
            break;
        }

        match tls_stream.read(&mut read_tmp) {
            Ok(0) => break,
            Ok(n) => {
                if acc.len() + n > MAX_FRAME_BYTES {
                    break;
                }
                acc.extend_from_slice(&read_tmp[..n]);
                let mut fatal = false;
                while let Some(nl_pos) = acc.iter().position(|&b| b == b'\n') {
                    let line = String::from_utf8_lossy(&acc[..nl_pos]).into_owned();
                    acc.drain(..=nl_pos);
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Some(resp) = process_session_message(trimmed, client_id, &svc, &broker) {
                        if tls_stream.write_all(resp.as_bytes()).is_err()
                            || tls_stream.write_all(b"\n").is_err()
                            || tls_stream.flush().is_err()
                        {
                            fatal = true;
                            break;
                        }
                    }
                }
                if fatal {
                    break;
                }
            }
            Err(e) if is_timeout(&e) => {}
            Err(_) => break,
        }
    }
    broker.unregister_client(client_id);
}

// ============================================================================
// WebSocket (RFC 6455) Upgrade + Framing
// ============================================================================

/// Compute `Sec-WebSocket-Accept = Base64(SHA1(key + WS_GUID))` per RFC 6455 §4.2.2.
/// Implemented with a pure-Rust inline SHA-1 (25 lines) so no extra crate is needed!
pub fn websocket_accept_key(client_key: &str) -> String {
    let mut msg = Vec::with_capacity(client_key.trim().len() + WS_GUID.len());
    msg.extend_from_slice(client_key.trim().as_bytes());
    msg.extend_from_slice(WS_GUID.as_bytes());
    let digest = sha1_digest(&msg);
    base64::engine::general_purpose::STANDARD.encode(digest)
}

/// Pure-Rust FIPS 180-4 SHA-1 used exclusively for RFC 6455 `Sec-WebSocket-Accept`.
pub fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xefcd_ab89;
    let mut h2: u32 = 0x98ba_dcfe;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xc3d2_e1f0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 72) & !63);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0x00);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5a82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc_u32),
                _ => (b ^ c ^ d, 0xca62_c1d6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsFrame {
    Text(String),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

/// Encode a server->client unmasked RFC 6455 WebSocket frame (`opcode`: `0x1` Text,
/// `0x8` Close, `0x9` Ping, `0xA` Pong).
pub fn encode_ws_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = Vec::with_capacity(10 + len);
    out.push(0x80 | (opcode & 0x0f)); // FIN = 1
    if len < 126 {
        out.push(len as u8);
    } else if len <= 65_535 {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

/// Try to decode one complete RFC 6455 WebSocket frame from `buf`.
/// Returns:
/// * `Ok(Some((frame, consumed_bytes)))` when a full frame is available.
/// * `Ok(None)` when more bytes are needed.
/// * `Err(...)` when the frame exceeds `MAX_FRAME_BYTES` or has invalid UTF-8.
pub fn try_decode_ws_frame(buf: &[u8]) -> std::io::Result<Option<(WsFrame, usize)>> {
    if buf.len() < 2 {
        return Ok(None);
    }
    let opcode = buf[0] & 0x0f;
    let masked = (buf[1] & 0x80) != 0;
    let len7 = (buf[1] & 0x7f) as usize;

    let (payload_len, mut idx) = if len7 < 126 {
        (len7, 2usize)
    } else if len7 == 126 {
        if buf.len() < 4 {
            return Ok(None);
        }
        (u16::from_be_bytes([buf[2], buf[3]]) as usize, 4usize)
    } else {
        if buf.len() < 10 {
            return Ok(None);
        }
        let raw_u64 = u64::from_be_bytes([
            buf[2], buf[3], buf[4], buf[5], buf[6], buf[7], buf[8], buf[9],
        ]);
        if raw_u64 > MAX_FRAME_BYTES as u64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "websocket frame too large",
            ));
        }
        (raw_u64 as usize, 10usize)
    };

    if payload_len > MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "websocket frame too large",
        ));
    }

    let mask_key = if masked {
        if buf.len() < idx + 4 {
            return Ok(None);
        }
        let k = [buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3]];
        idx += 4;
        Some(k)
    } else {
        None
    };

    if buf.len() < idx + payload_len {
        return Ok(None);
    }

    let mut payload = buf[idx..idx + payload_len].to_vec();
    if let Some(mask) = mask_key {
        for (i, b) in payload.iter_mut().enumerate() {
            *b ^= mask[i & 3];
        }
    }
    let consumed = idx + payload_len;

    let frame = match opcode {
        0x1 | 0x2 => {
            let text = String::from_utf8(payload).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid utf8 in ws text")
            })?;
            WsFrame::Text(text)
        }
        0x8 => WsFrame::Close,
        0x9 => WsFrame::Ping(payload),
        0xA => WsFrame::Pong(payload),
        _ => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unsupported ws opcode",
            ));
        }
    };
    Ok(Some((frame, consumed)))
}

fn perform_ws_handshake<R: BufRead, W: Write>(reader: &mut R, writer: &mut W) -> std::io::Result<()> {
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 || !line.starts_with("GET ") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "bad ws request line",
        ));
    }
    let mut ws_key: Option<String> = None;
    loop {
        line.clear();
        let m = reader.read_line(&mut line)?;
        if m == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("sec-websocket-key") {
                ws_key = Some(v.trim().to_string());
            }
        }
    }
    let Some(key) = ws_key else {
        let _ = writer.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
        let _ = writer.flush();
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "missing Sec-WebSocket-Key",
        ));
    };
    let accept = websocket_accept_key(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    writer.write_all(resp.as_bytes())?;
    writer.flush()
}

/// Run an RFC 6455 WebSocket Electrum JSON-RPC session over `TcpStream`.
pub fn run_ws_session(
    stream: TcpStream,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) {
    let Some((client_id, outbox)) = broker.register_client() else {
        return;
    };
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let Ok(write_half) = stream.try_clone() else {
        broker.unregister_client(client_id); // coverage-exempt — `try_clone` only fails on OS fd exhaustion
        return;
    };
    let mut reader = BufReader::new(stream);
    let mut writer = BufWriter::new(write_half);

    if perform_ws_handshake(&mut reader, &mut writer).is_err() {
        broker.unregister_client(client_id);
        return;
    }

    // Extract buffered remainder (if client pipelined frames right after Upgrade!)
    let mut frame_buf: Vec<u8> = reader.buffer().to_vec();
    let mut raw_stream = reader.into_inner();
    let _ = raw_stream.set_read_timeout(Some(SESSION_POLL_TIMEOUT));
    let mut tmp = [0u8; 4096];

    while !stop.is_stopping() {
        // Flush queued push notifications as WebSocket Text frames (`0x1`).
        let mut flushed_any = false;
        let mut write_failed = false;
        while let Ok(msg) = outbox.try_recv() {
            let f = encode_ws_frame(0x1, msg.as_bytes());
            if writer.write_all(&f).is_err() {
                write_failed = true;
                break;
            }
            flushed_any = true;
        }
        if write_failed || (flushed_any && writer.flush().is_err()) {
            break;
        }

        // Process any complete frames already in `frame_buf`.
        let mut closed = false;
        loop {
            match try_decode_ws_frame(&frame_buf) {
                Ok(Some((frame, consumed))) => {
                    frame_buf.drain(..consumed);
                    match frame {
                        WsFrame::Text(txt) => {
                            let trimmed = txt.trim();
                            if !trimmed.is_empty() {
                                if let Some(resp) =
                                    process_session_message(trimmed, client_id, &svc, &broker)
                                {
                                    let out_f = encode_ws_frame(0x1, resp.as_bytes());
                                    if writer.write_all(&out_f).is_err()
                                        || writer.flush().is_err()
                                    {
                                        closed = true;
                                        break;
                                    }
                                }
                            }
                        }
                        WsFrame::Ping(p) => {
                            let pong = encode_ws_frame(0xA, &p);
                            if writer.write_all(&pong).is_err() || writer.flush().is_err() {
                                closed = true;
                                break;
                            }
                        }
                        WsFrame::Pong(_) => {}
                        WsFrame::Close => {
                            let _ = writer.write_all(&encode_ws_frame(0x8, &[]));
                            let _ = writer.flush();
                            closed = true;
                            break;
                        }
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    closed = true;
                    break;
                }
            }
        }
        if closed {
            break;
        }

        match raw_stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                if frame_buf.len() + n > MAX_FRAME_BYTES * 2 {
                    break;
                }
                frame_buf.extend_from_slice(&tmp[..n]);
            }
            Err(e) if is_timeout(&e) => {}
            Err(_) => break,
        }
    }
    broker.unregister_client(client_id);
}

// ============================================================================
// Multi-Transport Listener Spawner
// ============================================================================

#[derive(Clone)]
enum TransportMode {
    PlainTcp,
    Tls(Arc<rustls::ServerConfig>),
    WebSocket,
}

/// Running handle to the Electrum TCP/TLS/WS listener threads.
pub struct ElectrumServerHandle {
    pub tcp_local_addr: Option<std::net::SocketAddr>,
    pub tls_local_addr: Option<std::net::SocketAddr>,
    pub ws_local_addr: Option<std::net::SocketAddr>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl ElectrumServerHandle {
    pub fn join(self) {
        for h in self.threads {
            let _ = h.join();
        }
    }
}

/// Bind and spawn configured Electrum TCP, TLS, and WebSocket listeners,
/// registering every bound socket with `stop` so `Shutdown::trigger()` wakes
/// all `accept()` loops cleanly.
pub fn spawn_electrum_listeners(
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) -> Result<ElectrumServerHandle, String> {
    let ecfg = &svc.cfg.electrum_server;
    let mut threads = Vec::new();
    let mut tcp_local_addr = None;
    let mut tls_local_addr = None;
    let mut ws_local_addr = None;

    if let Some(addr) = &ecfg.tcp_addr {
        let listener =
            TcpListener::bind(addr).map_err(|e| format!("bind electrum tcp {addr}: {e}"))?;
        let local = listener
            .local_addr()
            .map_err(|e| format!("local_addr: {e}"))?;
        stop.register(local);
        tcp_local_addr = Some(local);
        tracing::info!("electrum TCP listening on {local}");
        threads.push(spawn_accept_loop(
            listener,
            TransportMode::PlainTcp,
            svc.clone(),
            broker.clone(),
            stop.clone(),
        ));
    }

    if let Some(addr) = &ecfg.tls_addr {
        let tls_cfg =
            build_tls_server_config(ecfg.tls_cert.as_deref(), ecfg.tls_key.as_deref())?;
        let listener =
            TcpListener::bind(addr).map_err(|e| format!("bind electrum tls {addr}: {e}"))?;
        let local = listener
            .local_addr()
            .map_err(|e| format!("local_addr: {e}"))?;
        stop.register(local);
        tls_local_addr = Some(local);
        tracing::info!("electrum TLS listening on {local}");
        threads.push(spawn_accept_loop(
            listener,
            TransportMode::Tls(tls_cfg),
            svc.clone(),
            broker.clone(),
            stop.clone(),
        ));
    }

    if let Some(addr) = &ecfg.ws_addr {
        let listener =
            TcpListener::bind(addr).map_err(|e| format!("bind electrum ws {addr}: {e}"))?;
        let local = listener
            .local_addr()
            .map_err(|e| format!("local_addr: {e}"))?;
        stop.register(local);
        ws_local_addr = Some(local);
        tracing::info!("electrum WebSocket listening on {local}");
        threads.push(spawn_accept_loop(
            listener,
            TransportMode::WebSocket,
            svc,
            broker,
            stop,
        ));
    }

    Ok(ElectrumServerHandle {
        tcp_local_addr,
        tls_local_addr,
        ws_local_addr,
        threads,
    })
}

async fn run_line_session_async<S>(
    stream: S,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use tokio::io::AsyncWriteExt;
    let Some((client_id, mut outbox)) = broker.register_client_async() else {
        return;
    };
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::new(read_half);
    let mut line = String::new();

    async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
        reader: &mut R,
        line: &mut String,
    ) -> std::io::Result<usize> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt};
        reader.take((MAX_FRAME_BYTES + 1) as u64).read_line(line).await
    }

    loop {
        line.clear();
        tokio::select! {
            biased;
            _ = stop.stopped() => break,
            Some(msg) = outbox.recv() => {
                if write_half.write_all(msg.as_bytes()).await.is_err()
                    || write_half.write_all(b"\n").await.is_err()
                {
                    break;
                }
                while let Ok(more) = outbox.try_recv() {
                    if write_half.write_all(more.as_bytes()).await.is_err()
                        || write_half.write_all(b"\n").await.is_err()
                    {
                        broker.unregister_client(client_id);
                        return;
                    }
                }
                if write_half.flush().await.is_err() {
                    break;
                }
            }
            res = read_bounded_line(&mut reader, &mut line) => {
                match res {
                    Ok(0) => break,
                    Ok(n) => {
                        if !line.ends_with('\n') && n > MAX_FRAME_BYTES {
                            break;
                        }
                        let trimmed = line.trim().to_string();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let svc_c = Arc::clone(&svc);
                        let broker_c = Arc::clone(&broker);
                        let Ok(resp_opt) = tokio::task::spawn_blocking(move || {
                            process_session_message(&trimmed, client_id, &svc_c, &broker_c)
                        }).await else {
                            break;
                        };
                        if let Some(resp) = resp_opt {
                            if write_half.write_all(resp.as_bytes()).await.is_err()
                                || write_half.write_all(b"\n").await.is_err()
                                || write_half.flush().await.is_err()
                            {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    }
    broker.unregister_client(client_id);
}

async fn run_tls_session_async(
    stream: tokio::net::TcpStream,
    tls_cfg: Arc<rustls::ServerConfig>,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) {
    let _ = stream.set_nodelay(true);
    let acceptor = tokio_rustls::TlsAcceptor::from(tls_cfg);
    let Ok(Ok(tls_stream)) = tokio::time::timeout(Duration::from_secs(5), acceptor.accept(stream)).await else {
        return;
    };
    run_line_session_async(tls_stream, svc, broker, stop).await;
}

async fn perform_ws_handshake_async<R, W>(reader: &mut R, writer: &mut W) -> std::io::Result<()>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    let mut line = String::new();
    let n = reader.take(8192).read_line(&mut line).await?;
    if n == 0 || !line.starts_with("GET ") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "bad ws request line",
        ));
    }
    let mut ws_key: Option<String> = None;
    loop {
        line.clear();
        let m = reader.take(8192).read_line(&mut line).await?;
        if m == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("sec-websocket-key") {
                ws_key = Some(v.trim().to_string());
            }
        }
    }
    let Some(key) = ws_key else {
        let _ = writer
            .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            .await;
        let _ = writer.flush().await;
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "missing Sec-WebSocket-Key",
        ));
    };
    let accept = websocket_accept_key(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    writer.write_all(resp.as_bytes()).await?;
    writer.flush().await
}

async fn run_ws_session_async(
    stream: tokio::net::TcpStream,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Some((client_id, mut outbox)) = broker.register_client_async() else {
        return;
    };
    let _ = stream.set_nodelay(true);
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = tokio::io::BufReader::new(read_half);

    let hs = tokio::time::timeout(
        Duration::from_secs(5),
        perform_ws_handshake_async(&mut reader, &mut write_half),
    )
    .await;
    if !matches!(hs, Ok(Ok(()))) {
        broker.unregister_client(client_id);
        return;
    }

    let mut frame_buf: Vec<u8> = reader.buffer().to_vec();
    let mut raw_read = reader.into_inner();
    let mut tmp = [0u8; 4096];

    loop {
        // Drain any already-buffered frames first (handles pipelined Upgrade+Frame).
        let mut closed = false;
        loop {
            match try_decode_ws_frame(&frame_buf) {
                Ok(Some((frame, consumed))) => {
                    frame_buf.drain(..consumed);
                    match frame {
                        WsFrame::Text(txt) => {
                            let trimmed = txt.trim().to_string();
                            if !trimmed.is_empty() {
                                let svc_c = Arc::clone(&svc);
                                let broker_c = Arc::clone(&broker);
                                let Ok(resp_opt) = tokio::task::spawn_blocking(move || {
                                    process_session_message(&trimmed, client_id, &svc_c, &broker_c)
                                })
                                .await
                                else {
                                    closed = true;
                                    break;
                                };
                                if let Some(resp) = resp_opt {
                                    let out_f = encode_ws_frame(0x1, resp.as_bytes());
                                    if write_half.write_all(&out_f).await.is_err()
                                        || write_half.flush().await.is_err()
                                    {
                                        closed = true;
                                        break;
                                    }
                                }
                            }
                        }
                        WsFrame::Ping(p) => {
                            let pong = encode_ws_frame(0xA, &p);
                            if write_half.write_all(&pong).await.is_err()
                                || write_half.flush().await.is_err()
                            {
                                closed = true;
                                break;
                            }
                        }
                        WsFrame::Pong(_) => {}
                        WsFrame::Close => {
                            let _ = write_half.write_all(&encode_ws_frame(0x8, &[])).await;
                            let _ = write_half.flush().await;
                            closed = true;
                            break;
                        }
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    closed = true;
                    break;
                }
            }
        }
        if closed {
            break;
        }

        tokio::select! {
            biased;
            _ = stop.stopped() => break,
            Some(msg) = outbox.recv() => {
                let f = encode_ws_frame(0x1, msg.as_bytes());
                if write_half.write_all(&f).await.is_err() {
                    break;
                }
                while let Ok(more) = outbox.try_recv() {
                    let mf = encode_ws_frame(0x1, more.as_bytes());
                    if write_half.write_all(&mf).await.is_err() {
                        broker.unregister_client(client_id);
                        return;
                    }
                }
                if write_half.flush().await.is_err() {
                    break;
                }
            }
            res = raw_read.read(&mut tmp) => {
                match res {
                    Ok(0) => break,
                    Ok(n) => {
                        if frame_buf.len() + n > MAX_FRAME_BYTES * 2 {
                            break;
                        }
                        frame_buf.extend_from_slice(&tmp[..n]);
                    }
                    Err(_) => break,
                }
            }
        }
    }
    broker.unregister_client(client_id);
}

fn spawn_accept_loop(
    std_listener: TcpListener,
    mode: TransportMode,
    svc: Arc<Service>,
    broker: Arc<SubscriptionBroker>,
    stop: Arc<Shutdown>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let Ok(rt) = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("bidx-electrum")
            .build()
        else {
            return;
        };
        rt.block_on(async move {
            let _ = std_listener.set_nonblocking(true);
            let Ok(listener) = tokio::net::TcpListener::from_std(std_listener) else {
                return;
            };
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                if stop.is_stopping() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = stop.stopped() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                if stop.is_stopping() {
                                    break;
                                }
                                let svc_c = Arc::clone(&svc);
                                let broker_c = Arc::clone(&broker);
                                let stop_c = Arc::clone(&stop);
                                let mode_c = mode.clone();
                                tasks.spawn(async move {
                                    match mode_c {
                                        TransportMode::PlainTcp => {
                                            let _ = stream.set_nodelay(true);
                                            run_line_session_async(stream, svc_c, broker_c, stop_c).await;
                                        }
                                        TransportMode::Tls(tcfg) => {
                                            run_tls_session_async(stream, tcfg, svc_c, broker_c, stop_c).await;
                                        }
                                        TransportMode::WebSocket => {
                                            run_ws_session_async(stream, svc_c, broker_c, stop_c).await;
                                        }
                                    }
                                });
                            }
                            Err(_) => {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                    Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                }
            }
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                while tasks.join_next().await.is_some() {}
            })
            .await;
            tasks.abort_all();
        });
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::health::Health;
    use crate::metrics::Metrics;
    use crate::store;
    use crate::testutil::{hex64, store as mock_store, wire};
    use sha2::Digest as _;

    fn make_service() -> Arc<Service> {
        let disp_block = hex64(0xaa);
        let block = format!(
            r#"{{"data":[{{"height":800000,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":1,"size":100,"weight":400}}],"rows":1}}"#,
            wire(&disp_block),
            wire(&hex64(0)),
            wire(&hex64(0))
        );
        let mut addr_hash = [0u8; 32];
        addr_hash[..20].copy_from_slice(&[0x11u8; 20]);
        let map = format!(
            r#"{{"data":[{{"script_type":4,"address_hash":"{}"}}],"rows":1}}"#,
            store::to_hex(&addr_hash)
        );
        let (s, _) = mock_store(
            &[
                ("max(height)", r#"{"data":[{"height":800000}],"rows":1}"#),
                ("FROM bitcoin.blocks", &block),
                ("FROM bitcoin.scripthash_map", &map),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let mut cfg = Config::default();
        cfg.electrum_server.tcp_addr = Some("127.0.0.1:0".into());
        cfg.electrum_server.tls_addr = Some("127.0.0.1:0".into());
        cfg.electrum_server.ws_addr = Some("127.0.0.1:0".into());
        Arc::new(Service::new(
            Arc::new(s),
            Arc::new(cfg),
            Arc::new(Metrics::new()),
            Arc::new(Health::new()),
        ))
    }

    #[test]
    fn rfc6455_websocket_accept_vector_matches_spec() {
        // Exact test vector from RFC 6455 Section 4.2.2!
        assert_eq!(
            websocket_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn ws_frame_encode_decode_all_size_classes_and_masking() {
        // Small (<126), medium (126..=65535), large (>65535) unmasked + masked frames.
        for sz in [0usize, 10, 125, 126, 300, 65_536] {
            let text = "a".repeat(sz);
            let encoded = encode_ws_frame(0x1, text.as_bytes());
            // Partial prefixes return `Ok(None)`.
            assert_eq!(try_decode_ws_frame(&encoded[..1]).unwrap(), None);
            if encoded.len() > 3 {
                assert_eq!(try_decode_ws_frame(&encoded[..3]).unwrap(), None);
            }
            let (frame, used) = try_decode_ws_frame(&encoded).unwrap().unwrap();
            assert_eq!(used, encoded.len());
            assert_eq!(frame, WsFrame::Text(text));
        }

        // Masked client -> server frame.
        let payload = b"{\"id\":1,\"method\":\"server.ping\"}";
        let mask = [0x12, 0x34, 0x56, 0x78];
        let mut raw = vec![0x81, 0x80 | (payload.len() as u8)];
        raw.extend_from_slice(&mask);
        // Incomplete mask check.
        assert_eq!(try_decode_ws_frame(&raw[..4]).unwrap(), None);
        for (i, &b) in payload.iter().enumerate() {
            raw.push(b ^ mask[i & 3]);
        }
        // Incomplete payload check.
        assert_eq!(try_decode_ws_frame(&raw[..raw.len() - 1]).unwrap(), None);
        let (decoded, used) = try_decode_ws_frame(&raw).unwrap().unwrap();
        assert_eq!(used, raw.len());
        assert_eq!(
            decoded,
            WsFrame::Text(std::str::from_utf8(payload).unwrap().into())
        );

        // Ping, Pong, Close, bad UTF-8, unsupported opcode, and oversized 64-bit length.
        let ping = encode_ws_frame(0x9, b"hi");
        assert_eq!(
            try_decode_ws_frame(&ping).unwrap().unwrap().0,
            WsFrame::Ping(b"hi".to_vec())
        );
        let pong = encode_ws_frame(0xA, b"yo");
        assert_eq!(
            try_decode_ws_frame(&pong).unwrap().unwrap().0,
            WsFrame::Pong(b"yo".to_vec())
        );
        let close = encode_ws_frame(0x8, &[]);
        assert_eq!(
            try_decode_ws_frame(&close).unwrap().unwrap().0,
            WsFrame::Close
        );

        let bad_utf8 = encode_ws_frame(0x1, &[0xff, 0xfe]);
        assert!(try_decode_ws_frame(&bad_utf8).is_err());

        let bad_op = encode_ws_frame(0x3, b"x");
        assert!(try_decode_ws_frame(&bad_op).is_err());

        // Incomplete 64-bit header + oversized 64-bit length.
        let mut huge = vec![0x82, 127];
        huge.extend_from_slice(&(10_000_000u64).to_be_bytes());
        assert_eq!(try_decode_ws_frame(&huge[..6]).unwrap(), None);
        assert!(try_decode_ws_frame(&huge).is_err());
    }

    #[test]
    fn broker_limits_subscriptions_and_pushes_deltas_only() {
        let mp = Arc::new(bidx_live::Mempool::new());
        let svc = make_service().as_ref().clone_for_test(Some(mp.clone()));
        let broker = SubscriptionBroker::new(1, 1);

        let (cid1, rx1) = broker.register_client().unwrap();
        assert_eq!(broker.client_count(), 1);
        // Second client rejected when max_clients == 1.
        assert!(broker.register_client().is_none());

        // Subscribe headers + scripthash via JSON-RPC processor.
        let r_hdr = process_session_message(
            r#"{"jsonrpc":"2.0","id":1,"method":"blockchain.headers.subscribe","params":[]}"#,
            cid1,
            &svc,
            &broker,
        )
        .unwrap();
        assert!(r_hdr.contains("800000"));

        // Compute P2WPKH scripthash for address_hash 0x11..11 (first 20 bytes).
        let mut spk = vec![0x00, 0x14];
        spk.extend_from_slice(&[0x11u8; 20]);
        let sh_fwd: [u8; 32] = sha2::Sha256::digest(&spk).into();
        let mut sh_disp_bytes = sh_fwd;
        sh_disp_bytes.reverse();
        let sh_disp = store::to_hex(&sh_disp_bytes);

        let sub_req = format!(
            r#"{{"jsonrpc":"2.0","id":2,"method":"blockchain.scripthash.subscribe","params":["{sh_disp}"]}}"#
        );
        let r_sub = process_session_message(&sub_req, cid1, &svc, &broker).unwrap();
        assert!(r_sub.contains("\"result\":null"));

        // Exceeding `max_subs_per_client = 1` with a second distinct scripthash returns error.
        let other_sh = hex64(0x22);
        let sub_req2 = format!(
            r#"{{"jsonrpc":"2.0","id":3,"method":"blockchain.scripthash.subscribe","params":["{other_sh}"]}}"#
        );
        let r_sub2 = process_session_message(&sub_req2, cid1, &svc, &broker).unwrap();
        assert!(r_sub2.contains("subscription limit exceeded"));

        // Calling `notify_scripthashes` when nothing changed emits 0 notifications!
        assert_eq!(broker.notify_scripthashes(&svc, [&sh_fwd]), 0);
        assert!(rx1.try_recv().is_err());

        // Admit an unconfirmed mempool transaction paying to `spk` -> status changes -> 1 push!
        let mut raw_tx = Vec::new();
        raw_tx.extend_from_slice(&2i32.to_le_bytes());
        raw_tx.push(1); // 1 input
        raw_tx.extend_from_slice(&[0x77u8; 32]);
        raw_tx.extend_from_slice(&0u32.to_le_bytes());
        raw_tx.push(0);
        raw_tx.extend_from_slice(&0xffff_fffdu32.to_le_bytes());
        raw_tx.push(1); // 1 output
        raw_tx.extend_from_slice(&50_000u64.to_le_bytes());
        raw_tx.push(spk.len() as u8);
        raw_tx.extend_from_slice(&spk);
        raw_tx.extend_from_slice(&0u32.to_le_bytes());

        struct EmptyUtxo;
        impl bidx_live::PrevoutLookup for EmptyUtxo {
            fn get_prevout(
                &self,
                _: &[u8; 32],
                _: u32,
            ) -> Result<Option<bidx_store::UtxoValue>, bidx_store::UtxoError> {
                Ok(None)
            }
        }
        let upd = mp.insert_raw_tx(&raw_tx, &EmptyUtxo).unwrap();
        assert!(upd.touched_scripthashes.contains(&sh_fwd));

        assert_eq!(
            broker.notify_scripthashes(&svc, upd.touched_scripthashes.iter()),
            1
        );
        let pushed = rx1.try_recv().unwrap();
        assert!(pushed.contains("blockchain.scripthash.subscribe"));
        assert!(pushed.contains(&sh_disp));

        // Calling again with same state sends 0 duplicate notifications.
        assert_eq!(
            broker.notify_scripthashes(&svc, upd.touched_scripthashes.iter()),
            0
        );

        // Tip header push.
        assert_eq!(broker.notify_new_tip(800_001, "00".repeat(80).as_str()), 1);
        let tip_push = rx1.try_recv().unwrap();
        assert!(tip_push.contains("800001"));

        // Unsubscribe scripthash + batch + notification (no id) + parse error.
        let unsub_req = format!(
            r#"{{"jsonrpc":"2.0","id":4,"method":"blockchain.scripthash.unsubscribe","params":["{sh_disp}"]}}"#
        );
        let r_unsub = process_session_message(&unsub_req, cid1, &svc, &broker).unwrap();
        assert!(r_unsub.contains("true"));

        // JSON-RPC notification (no id) produces `None`.
        assert!(process_session_message(
            r#"{"jsonrpc":"2.0","method":"server.ping","params":[]}"#,
            cid1,
            &svc,
            &broker
        )
        .is_none());

        // Batch request & empty batch & malformed JSON & missing method.
        assert!(process_session_message("not json", cid1, &svc, &broker)
            .unwrap()
            .contains("-32700"));
        assert!(process_session_message("[]", cid1, &svc, &broker)
            .unwrap()
            .contains("-32600"));
        assert!(process_session_message("{}", cid1, &svc, &broker)
            .unwrap()
            .contains("-32600"));
        let batch_resp = process_session_message(
            r#"[{"jsonrpc":"2.0","id":1,"method":"server.ping"},{"jsonrpc":"2.0","method":"server.ping"}]"#,
            cid1,
            &svc,
            &broker,
        )
        .unwrap();
        assert!(batch_resp.starts_with('['));
        // Batch of ONLY notifications returns None.
        assert!(process_session_message(
            r#"[{"jsonrpc":"2.0","method":"server.ping"}]"#,
            cid1,
            &svc,
            &broker
        )
        .is_none());

        // Invalid params on subscribe/unsubscribe.
        assert!(process_session_message(
            r#"{"jsonrpc":"2.0","id":9,"method":"blockchain.scripthash.subscribe","params":["bad"]}"#,
            cid1,
            &svc,
            &broker
        )
        .unwrap()
        .contains("-32602"));
        assert!(process_session_message(
            r#"{"jsonrpc":"2.0","id":9,"method":"blockchain.scripthash.unsubscribe","params":["bad"]}"#,
            cid1,
            &svc,
            &broker
        )
        .unwrap()
        .contains("-32602"));

        broker.unregister_client(cid1);
        assert_eq!(broker.client_count(), 0);
        // Notify when no subscribers exist returns 0 fast.
        assert_eq!(broker.notify_scripthashes(&svc, [&sh_fwd]), 0);
    }

    #[test]
    fn broker_evicts_overflowing_slow_client_on_tip_and_scripthash_push() {
        let mp = Arc::new(bidx_live::Mempool::new());
        let svc = make_service().as_ref().clone_for_test(Some(mp.clone()));
        let broker = SubscriptionBroker::new(10, 10);
        let (cid, _rx) = broker.register_client().unwrap();
        broker.subscribe_headers(cid);
        for i in 0..(CLIENT_OUTBOX_CAP + 5) {
            broker.notify_new_tip(i as u32, "aa");
        }
        assert_eq!(
            broker.client_count(),
            0,
            "overflowed client must be evicted"
        );

        // Also test overflow during scripthash push + unknown client_id branches.
        assert!(!broker.subscribe_scripthash(9999, [0u8; 32], "00".repeat(32), None));
        let (cid2, _rx2) = broker.register_client().unwrap();
        let mut spk = vec![0x00, 0x14];
        spk.extend_from_slice(&[0x11u8; 20]);
        let sh_fwd: [u8; 32] = sha2::Sha256::digest(&spk).into();
        let mut rev = sh_fwd;
        rev.reverse();
        broker.subscribe_headers(cid2);
        broker.subscribe_scripthash(cid2, sh_fwd, store::to_hex(&rev), Some("old".into()));
        // Fill outbox completely using tip notifications, then trigger scripthash change!
        for i in 0..CLIENT_OUTBOX_CAP {
            broker.notify_new_tip(i as u32, "bb");
        }
        assert_eq!(broker.notify_scripthashes(&svc, [&sh_fwd]), 0);
        assert_eq!(broker.client_count(), 0);
    }

    #[test]
    fn end_to_end_tcp_tls_and_websocket_listeners_and_pushes() {
        let svc = make_service();
        let broker = Arc::new(SubscriptionBroker::new(64, 100));
        let stop = Arc::new(Shutdown::new());

        let handle = spawn_electrum_listeners(svc.clone(), broker.clone(), stop.clone()).unwrap();
        let tcp_addr = handle.tcp_local_addr.unwrap();
        let tls_addr = handle.tls_local_addr.unwrap();
        let ws_addr = handle.ws_local_addr.unwrap();

        // 1. Plain TCP client: subscribe headers, receive response + live push!
        let mut tcp = TcpStream::connect(tcp_addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        tcp.write_all(
            b"\n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"blockchain.headers.subscribe\",\"params\":[]}\n",
        )
        .unwrap();
        let mut tcp_reader = BufReader::new(tcp.try_clone().unwrap());
        let mut line = String::new();
        tcp_reader.read_line(&mut line).unwrap();
        assert!(line.contains("800000"), "got: {line}");

        broker.notify_new_tip(800_001, &"ab".repeat(80));
        line.clear();
        tcp_reader.read_line(&mut line).unwrap();
        assert!(line.contains("800001"), "got push: {line}");
        drop(tcp_reader);
        drop(tcp);

        // 2. TLS client using `rustls::ClientConnection` with custom cert verifier (accepting our ephemeral self-signed P-256 cert).
        #[derive(Debug)]
        struct AcceptSelfSigned;
        impl rustls::client::danger::ServerCertVerifier for AcceptSelfSigned {
            fn verify_server_cert(
                &self,
                _end_entity: &CertificateDer<'_>,
                _intermediates: &[CertificateDer<'_>],
                _server_name: &rustls::pki_types::ServerName<'_>,
                _ocsp_response: &[u8],
                _now: rustls::pki_types::UnixTime,
            ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }
            fn verify_tls12_signature(
                &self,
                message: &[u8],
                cert: &CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
                rustls::crypto::verify_tls12_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }
            fn verify_tls13_signature(
                &self,
                message: &[u8],
                cert: &CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
                rustls::crypto::verify_tls13_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }
            fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
                rustls::crypto::ring::default_provider()
                    .signature_verification_algorithms
                    .supported_schemes()
            }
        }

        let client_tls_cfg = Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptSelfSigned))
            .with_no_client_auth(),
        );
        let server_name = "localhost".try_into().unwrap();
        let mut client_conn = rustls::ClientConnection::new(client_tls_cfg, server_name).unwrap();
        let mut tls_sock = TcpStream::connect(tls_addr).unwrap();
        tls_sock
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        {
            let mut tls_client = rustls::Stream::new(&mut client_conn, &mut tls_sock);
            tls_client
                .write_all(
                    b"\n{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"blockchain.headers.subscribe\"}\n",
                )
                .unwrap();
            tls_client.flush().unwrap();
            let mut tls_br = BufReader::new(tls_client);
            let mut tls_line = String::new();
            tls_br.read_line(&mut tls_line).unwrap();
            assert!(tls_line.contains("800000"), "tls got: {tls_line}");

            broker.notify_new_tip(800_002, &"cd".repeat(80));
            tls_line.clear();
            tls_br.read_line(&mut tls_line).unwrap();
            assert!(tls_line.contains("800002"), "tls push: {tls_line}");
        }
        drop(tls_sock);

        // Also test non-TLS garbage sent to TLS port fails handshake gracefully.
        if let Ok(mut bad_tls) = TcpStream::connect(tls_addr) {
            let _ = bad_tls.write_all(b"NOT TLS\r\n");
        }

        // 3. WebSocket client: HTTP Upgrade -> Ping/Pong -> JSON-RPC subscribe -> Push -> Close!
        let mut ws = TcpStream::connect(ws_addr).unwrap();
        ws.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let upgrade = "GET / HTTP/1.1\r\n\
                       Host: localhost\r\n\
                       Upgrade: websocket\r\n\
                       Connection: Upgrade\r\n\
                       Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                       Sec-WebSocket-Version: 13\r\n\r\n";
        ws.write_all(upgrade.as_bytes()).unwrap();

        let mut hdr_buf = Vec::new();
        let mut one = [0u8; 1];
        while !hdr_buf.ends_with(b"\r\n\r\n") {
            ws.read_exact(&mut one).unwrap();
            hdr_buf.push(one[0]);
        }
        let hdr_str = String::from_utf8_lossy(&hdr_buf);
        assert!(hdr_str.contains("101 Switching Protocols"), "{hdr_str}");
        assert!(hdr_str.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));

        // Send Ping + Pong + masked Text (`blockchain.headers.subscribe`)
        ws.write_all(&encode_ws_frame(0x9, b"pingpayload")).unwrap();
        ws.write_all(&encode_ws_frame(0xA, b"pongpayload")).unwrap();
        let req_txt = b"{\"jsonrpc\":\"2.0\",\"id\":42,\"method\":\"blockchain.headers.subscribe\"}";
        let mut masked_txt = vec![0x81, 0x80 | (req_txt.len() as u8), 1, 2, 3, 4];
        for (i, &b) in req_txt.iter().enumerate() {
            masked_txt.push(b ^ [1, 2, 3, 4][i & 3]);
        }
        ws.write_all(&masked_txt).unwrap();

        // Read Pong + Text response
        let mut ws_rx = Vec::new();
        let mut got_pong = false;
        let mut got_sub = false;
        while !(got_pong && got_sub) {
            let mut chunk = [0u8; 1024];
            let n = ws.read(&mut chunk).unwrap();
            ws_rx.extend_from_slice(&chunk[..n]);
            while let Some((f, used)) = try_decode_ws_frame(&ws_rx).unwrap() {
                ws_rx.drain(..used);
                match f {
                    WsFrame::Pong(p) => {
                        assert_eq!(p, b"pingpayload");
                        got_pong = true;
                    }
                    WsFrame::Text(t) => {
                        assert!(t.contains("800000"), "{t}");
                        got_sub = true;
                    }
                    _ => {}
                }
            }
        }

        // Trigger tip push -> receive WebSocket Text frame!
        broker.notify_new_tip(800_003, &"ef".repeat(80));
        let mut got_push = false;
        while !got_push {
            let mut chunk = [0u8; 1024];
            let n = ws.read(&mut chunk).unwrap();
            ws_rx.extend_from_slice(&chunk[..n]);
            while let Some((f, used)) = try_decode_ws_frame(&ws_rx).unwrap() {
                ws_rx.drain(..used);
                if let WsFrame::Text(t) = f {
                    assert!(t.contains("800003"), "{t}");
                    got_push = true;
                }
            }
        }

        // Send Close frame
        ws.write_all(&encode_ws_frame(0x8, &[])).unwrap();
        drop(ws);

        // Bad WS handshake (missing Sec-WebSocket-Key & non-GET)
        if let Ok(mut bad_ws) = TcpStream::connect(ws_addr) {
            let _ = bad_ws.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        }
        if let Ok(mut bad_ws2) = TcpStream::connect(ws_addr) {
            let _ = bad_ws2.write_all(b"POST / HTTP/1.1\r\n\r\n");
        }

        stop.trigger();
        handle.join();
    }

    #[test]
    fn pem_loading_and_der_length_helpers() {
        // Test PEM cert/key file loading + error branches.
        assert!(build_tls_server_config(Some("/only/cert"), None).is_err());
        assert!(build_tls_server_config(Some("/nonexistent/c"), Some("/nonexistent/k")).is_err());

        let (certs, key) = generate_self_signed_p256_cert().unwrap();
        let cert_b64 = base64::engine::general_purpose::STANDARD.encode(certs[0].as_ref());
        let key_bytes = match &key {
            PrivateKeyDer::Pkcs8(k) => k.secret_pkcs8_der(),
            _ => unreachable!(),
        };
        let key_b64 = base64::engine::general_purpose::STANDARD.encode(key_bytes);

        let dir = std::env::temp_dir().join(format!("bidx-tls-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let cert_file = dir.join("cert.pem");
        let key_file = dir.join("key.pem");
        std::fs::write(
            &cert_file,
            format!("-----BEGIN CERTIFICATE-----\n{cert_b64}\n-----END CERTIFICATE-----\n"),
        )
        .unwrap();
        std::fs::write(
            &key_file,
            format!("-----BEGIN PRIVATE KEY-----\n{key_b64}\n-----END PRIVATE KEY-----\n"),
        )
        .unwrap();

        let loaded = build_tls_server_config(
            Some(cert_file.to_str().unwrap()),
            Some(key_file.to_str().unwrap()),
        );
        assert!(loaded.is_ok());

        // Test EC / RSA PEM label branches and empty PEM errors.
        let empty_file = dir.join("empty.pem");
        std::fs::write(&empty_file, "nothing here").unwrap();
        assert!(load_pem_cert_and_key(
            empty_file.to_str().unwrap(),
            key_file.to_str().unwrap()
        )
        .is_err());
        assert!(load_pem_cert_and_key(
            cert_file.to_str().unwrap(),
            empty_file.to_str().unwrap()
        )
        .is_err());

        let ec_file = dir.join("ec.pem");
        std::fs::write(
            &ec_file,
            format!("-----BEGIN EC PRIVATE KEY-----\n{key_b64}\n-----END EC PRIVATE KEY-----\n"),
        )
        .unwrap();
        assert!(load_pem_cert_and_key(cert_file.to_str().unwrap(), ec_file.to_str().unwrap()).is_ok());

        let rsa_file = dir.join("rsa.pem");
        std::fs::write(
            &rsa_file,
            format!("-----BEGIN RSA PRIVATE KEY-----\n{key_b64}\n-----END RSA PRIVATE KEY-----\n"),
        )
        .unwrap();
        assert!(
            load_pem_cert_and_key(cert_file.to_str().unwrap(), rsa_file.to_str().unwrap()).is_ok()
        );

        // Unterminated PEM block returns empty safely.
        assert!(parse_pem_blocks("-----BEGIN CERTIFICATE-----\nabcd", "CERTIFICATE").is_empty());

        // DER >127 and >255 length encodings + high-bit integer padding.
        assert_eq!(der_tlv(0x04, &[0u8; 200])[1], 0x81);
        assert_eq!(der_tlv(0x04, &[0u8; 300])[1], 0x82);
        assert_eq!(der_integer(&[0x80])[2], 0x00);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_line_nonblocking_handles_oversize_and_eof() {
        let mut acc = Vec::new();
        let mut eof = std::io::Cursor::new(Vec::<u8>::new());
        assert!(read_line_nonblocking(&mut eof, &mut acc).is_err());

        let huge_nl = {
            let mut v = vec![b'a'; MAX_FRAME_BYTES + 10];
            v.push(b'\n');
            v
        };
        let mut cur = std::io::Cursor::new(huge_nl);
        assert!(read_line_nonblocking(&mut cur, &mut acc).is_err());

        let huge_no_nl = vec![b'a'; MAX_FRAME_BYTES + 10];
        let mut cur2 = std::io::Cursor::new(huge_no_nl);
        assert!(read_line_nonblocking(&mut cur2, &mut acc).is_err());
    }
}
