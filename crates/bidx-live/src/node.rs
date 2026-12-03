//! Minimal Bitcoin Core RPC client (blocking, cookie or user/pass auth).
//!
//! Only the handful of calls the live tracker needs:
//!   getblockcount, getblockhash, getblockheader, getblock (verbosity 0 -> raw).

use bidx_core::Hash32;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use thiserror::Error;
use tracing::info;

#[derive(Debug, Error)]
pub enum RpcError {
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error("rpc error {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("bad response: {0}")]
    BadResponse(String),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone)]
pub struct RpcConfig {
    /// e.g. "http://127.0.0.1:8332"
    pub url: String,
    /// Path to the node's `.cookie` file. Used when `user`/`password` absent.
    pub cookie_path: Option<PathBuf>,
    pub user: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BlockHeaderInfo {
    pub hash: String,
    pub height: u32,
    pub confirmations: i64,
    #[serde(rename = "previousblockhash")]
    pub previous: Option<String>,
    #[serde(rename = "nextblockhash")]
    pub next: Option<String>,
}

/// Result of Bitcoin Core's `dumptxoutset` RPC.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct DumpTxOutSetResult {
    pub coins_written: u64,
    pub base_hash: String,
    pub base_height: u32,
    pub path: String,
    #[serde(default)]
    pub txoutset_hash: Option<String>,
}

/// Entry in `getchaintips` response.
#[derive(Debug, Clone, Deserialize)]
pub struct ChainTip {
    pub height: u32,
    pub hash: String,
    #[serde(rename = "branchlen")]
    pub branch_len: u32,
    /// One of "invalid", "headers-only", "valid-headers", "valid-fork",
    /// "active". Stale/orphaned blocks live on any branch that is NOT
    /// "active" and NOT "headers-only" (headers-only branches contain no
    /// block data on disk, so cannot appear in blk*.dat).
    pub status: String,
}

/// Subset of `getblockchaininfo` consulted by startup pre-flight checks.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct BlockchainInfo {
    /// Chain identifier: `"main"`, `"test"`, `"testnet4"`, `"signet"`, `"regtest"`.
    pub chain: String,
    pub blocks: u32,
    pub headers: u32,
    #[serde(default)]
    pub pruned: bool,
    #[serde(rename = "pruneheight", default)]
    pub prune_height: Option<u32>,
    #[serde(rename = "initialblockdownload", default)]
    pub initial_block_download: bool,
}

/// Entry in Bitcoin Core's `getzmqnotifications` response.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ZmqNotification {
    #[serde(rename = "type")]
    pub notification_type: String,
    pub address: String,
    #[serde(default)]
    pub hwm: Option<u64>,
}

#[derive(Deserialize)]
struct RpcResp<T> {
    result: Option<T>,
    error: Option<RpcErr>,
}
#[derive(Deserialize)]
struct RpcErr {
    code: i64,
    message: String,
}

/// Transport the client uses to actually deliver a JSON-RPC round trip.
/// Injecting this behind a trait lets tests run hermetically without a live
/// node. Implementations must be cheap to call (blocking is fine).
pub trait RpcTransport: Send + Sync {
    fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError>;

    /// Round trip without the normal RPC timeout.
    ///
    /// Reserved for long-running RPCs such as `dumptxoutset`, whose response
    /// is not sent until Core finishes writing the complete UTXO snapshot.
    /// Test transports may use the default implementation.
    fn roundtrip_no_timeout(
        &self,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, RpcError> {
        self.roundtrip(body)
    }
}

/// HTTP transport to the configured Bitcoin Core endpoint.
pub struct HttpTransport {
    http: reqwest::blocking::Client,
    http_no_timeout: reqwest::blocking::Client,
    url: String,
    auth_header: String,
}

impl HttpTransport {
    fn post(
        &self,
        client: &reqwest::blocking::Client,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, RpcError> {
        let resp = client
            .post(&self.url)
            .header("Authorization", &self.auth_header)
            .json(body)
            .send()?;
        Ok(resp.json()?)
    }
}

impl RpcTransport for HttpTransport {
    fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
        self.post(&self.http, body)
    }

    fn roundtrip_no_timeout(
        &self,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, RpcError> {
        self.post(&self.http_no_timeout, body)
    }
}

pub struct NodeClient {
    transport: Box<dyn RpcTransport>,
}

/// Infer the likely Bitcoin [`bidx_core::Network`] from an RPC URL's port when
/// it matches one of Bitcoin Core's standard network RPC ports (`18332`,
/// `48332`, `38332`, `18443`). Returns `None` for `8332` or custom ports so
/// `bitcoin.conf` `chain=` / `regtest=1` settings can still apply.
fn infer_network_from_rpc_url(url: &str) -> Option<bidx_core::Network> {
    let port_str = url.rsplit_once(':')?.1;
    let port_digits: String = port_str
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    match port_digits.parse::<u16>().ok()? {
        18332 => Some(bidx_core::Network::Testnet3),
        48332 => Some(bidx_core::Network::Testnet4),
        38332 => Some(bidx_core::Network::Signet),
        18443 => Some(bidx_core::Network::Regtest),
        _ => None,
    }
}

/// Resolve `"user:password"` RPC Basic-Auth credentials from `cfg`, falling
/// back to Bitcoin Core `.cookie` discovery (default `~/.bitcoin/.cookie`, then
/// `datadir` in `bitcoin.conf`) and finally `rpcuser`/`rpcpassword` in
/// `bitcoin.conf`.
pub fn resolve_rpc_auth(
    cfg: &RpcConfig,
    default_datadir: Option<&std::path::Path>,
    home_dir: Option<&std::path::Path>,
) -> Result<String, RpcError> {
    if let (Some(u), Some(p)) = (&cfg.user, &cfg.password) {
        return Ok(format!("{u}:{p}"));
    }
    if let Some(cp) = &cfg.cookie_path {
        return Ok(std::fs::read_to_string(cp)?.trim().to_string());
    }
    let net_hint = infer_network_from_rpc_url(&cfg.url);
    if let Some(discovered_cookie) =
        bidx_core::discover_cookie_path(None, None, net_hint, default_datadir, home_dir)
    {
        return Ok(std::fs::read_to_string(discovered_cookie)?
            .trim()
            .to_string());
    }
    if let Some(def_dir) = default_datadir {
        if let Ok(conf) = bidx_core::BitcoinCoreConf::load_or_default(None, Some(def_dir)) {
            let params = conf.resolve(net_hint, def_dir, home_dir);
            if let (Some(u), Some(p)) = (params.rpc_user, params.rpc_password) {
                return Ok(format!("{u}:{p}"));
            }
        }
    }
    Err(RpcError::BadResponse(
        "no rpc credentials: provide user/password, cookie_path, or a readable Bitcoin Core .cookie / bitcoin.conf".into(),
    ))
}

fn elapsed_ms(elapsed: Duration) -> u128 {
    elapsed.as_millis()
}

fn log_dumptxoutset_result(
    path: &str,
    elapsed: Duration,
    result: &Result<DumpTxOutSetResult, RpcError>,
) {
    let elapsed_ms = elapsed_ms(elapsed);
    match result {
        Ok(meta) => info!(
            snapshot_path = %path,
            elapsed_ms,
            base_height = meta.base_height,
            base_hash = %meta.base_hash,
            coins_written = meta.coins_written,
            "Bitcoin Core dumptxoutset completed"
        ),
        Err(err) => info!(
            snapshot_path = %path,
            elapsed_ms,
            error = %err,
            "Bitcoin Core dumptxoutset failed"
        ),
    }
}

impl NodeClient {
    /// Build a client using HTTP transport against `cfg`.
    ///
    /// When neither `user`/`password` nor `cookie_path` are explicitly supplied,
    /// falls back to auto-discovering Bitcoin Core's `.cookie` file (checking
    /// `~/.bitcoin/.cookie` first, then inspecting `datadir` / `rpccookiefile`
    /// in `~/.bitcoin/bitcoin.conf`) or `rpcuser`/`rpcpassword` in `bitcoin.conf`.
    pub fn new(cfg: RpcConfig) -> Result<Self, RpcError> {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let def_datadir = bidx_core::default_bitcoin_datadir();
        Self::new_with_discovery(cfg, def_datadir.as_deref(), home.as_deref())
    }

    /// Like [`NodeClient::new`], with injectable `default_datadir` and `home_dir`
    /// so unit tests stay hermetic regardless of the developer's `~/.bitcoin`.
    pub fn new_with_discovery(
        cfg: RpcConfig,
        default_datadir: Option<&std::path::Path>,
        home_dir: Option<&std::path::Path>,
    ) -> Result<Self, RpcError> {
        let auth = resolve_rpc_auth(&cfg, default_datadir, home_dir)?;
        let auth_header = format!(
            "Basic {}",
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, auth,)
        );
        let http = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(120))
            .build()?;
        // `dumptxoutset` can take many minutes to write a full UTXO snapshot.
        // Keep the normal 120s timeout for every other RPC, but let this one
        // run to completion. Reqwest's builder defaults to a 30s request
        // timeout, so it must be explicitly disabled here.
        let http_no_timeout = reqwest::blocking::Client::builder()
            .timeout(None)
            .build()?;
        Ok(NodeClient {
            transport: Box::new(HttpTransport {
                http,
                http_no_timeout,
                url: cfg.url,
                auth_header,
            }),
        })
    }

    /// Build a client with a custom transport (tests, alternate backends).
    pub fn with_transport(transport: Box<dyn RpcTransport>) -> Self {
        NodeClient { transport }
    }

    fn call_with<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: serde_json::Value,
        roundtrip: impl FnOnce(&dyn RpcTransport, &serde_json::Value) -> Result<serde_json::Value, RpcError>,
    ) -> Result<T, RpcError> {
        let body = serde_json::json!({
            "jsonrpc": "1.0",
            "id": "bidx",
            "method": method,
            "params": params,
        });
        let resp = roundtrip(self.transport.as_ref(), &body)?;
        let parsed: RpcResp<T> = serde_json::from_value(resp)?;
        if let Some(e) = parsed.error {
            return Err(RpcError::Rpc {
                code: e.code,
                message: e.message,
            });
        }
        parsed
            .result
            .ok_or_else(|| RpcError::BadResponse(format!("{method}: null result")))
    }

    fn call<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<T, RpcError> {
        self.call_with(method, params, |transport, body| transport.roundtrip(body))
    }

    fn call_no_timeout<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<T, RpcError> {
        self.call_with(method, params, |transport, body| {
            transport.roundtrip_no_timeout(body)
        })
    }

    /// Write a Bitcoin Core `dumptxoutset` v2 snapshot to `path`.
    ///
    /// `path` must not already exist; Core rejects overwriting a snapshot.
    /// Core v29+ requires an explicit snapshot type, while older versions
    /// reject it, so retry with `latest` only when Core asks for the type.
    /// This call has no HTTP timeout because a full-chain UTXO dump can take
    /// many minutes; all other RPCs keep the normal 120s timeout.
    pub fn dump_tx_outset(&self, path: &Path) -> Result<DumpTxOutSetResult, RpcError> {
        let path = path.to_string_lossy();
        info!(
            snapshot_path = %path,
            "calling Bitcoin Core dumptxoutset (no client timeout)"
        );
        let started = Instant::now();
        match self.call_no_timeout("dumptxoutset", serde_json::json!([path.as_ref()])) {
            Err(RpcError::Rpc {
                code: -8,
                ref message,
            }) if message.contains("Invalid snapshot type") => {
                info!(
                    snapshot_path = %path,
                    elapsed_ms = elapsed_ms(started.elapsed()),
                    "Bitcoin Core dumptxoutset requires an explicit snapshot type; retrying with latest"
                );
                let retry_started = Instant::now();
                let result = self.call_no_timeout(
                    "dumptxoutset",
                    serde_json::json!([path.as_ref(), "latest"]),
                );
                log_dumptxoutset_result(&path, retry_started.elapsed(), &result);
                result
            }
            result => {
                log_dumptxoutset_result(&path, started.elapsed(), &result);
                result
            }
        }
    }

    pub fn get_block_count(&self) -> Result<u32, RpcError> {
        self.call("getblockcount", serde_json::json!([]))
    }

    /// Returns the block hash in internal (wire) byte order.
    pub fn get_block_hash(&self, height: u32) -> Result<Hash32, RpcError> {
        let hex: String = self.call("getblockhash", serde_json::json!([height]))?;
        Hash32::from_hex(&hex).map_err(|e| RpcError::BadResponse(e.to_string()))
    }

    pub fn get_block_header(&self, hash: &Hash32) -> Result<BlockHeaderInfo, RpcError> {
        self.call("getblockheader", serde_json::json!([hash.to_hex()]))
    }

    /// Raw block bytes (witness serialization included), verbosity 0.
    pub fn get_block_raw(&self, hash: &Hash32) -> Result<Vec<u8>, RpcError> {
        let hex: String = self.call("getblock", serde_json::json!([hash.to_hex(), 0]))?;
        hex::decode(hex).map_err(|e| RpcError::BadResponse(e.to_string()))
    }

    /// `getchaintips` — returns all chain tips the node knows about, active
    /// and otherwise. Stale blocks are on the non-active branches; we walk
    /// back `branch_len` hashes per stale branch to compute the orphan set.
    pub fn chain_tips(&self) -> Result<Vec<ChainTip>, RpcError> {
        self.call("getchaintips", serde_json::json!([]))
    }

    /// `getblockchaininfo` — chain network, block/header heights, IBD, and
    /// pruning status.
    pub fn get_blockchain_info(&self) -> Result<BlockchainInfo, RpcError> {
        self.call("getblockchaininfo", serde_json::json!([]))
    }

    /// `getzmqnotifications` — active ZMQ publisher topics and bind addresses
    /// configured on Bitcoin Core (`pubhashblock`, `pubrawblock`, etc.).
    pub fn get_zmq_notifications(&self) -> Result<Vec<ZmqNotification>, RpcError> {
        self.call("getzmqnotifications", serde_json::json!([]))
    }

    /// `getrawmempool` (verbosity `false`) — list of all unconfirmed txids in
    /// Bitcoin Core's mempool, converted to internal wire byte order.
    pub fn get_raw_mempool(&self) -> Result<Vec<Hash32>, RpcError> {
        let hexes: Vec<String> = self.call("getrawmempool", serde_json::json!([false]))?;
        let mut out = Vec::with_capacity(hexes.len());
        for h in hexes {
            out.push(Hash32::from_hex(&h).map_err(|e| RpcError::BadResponse(e.to_string()))?);
        }
        Ok(out)
    }

    /// `getrawtransaction` (verbosity `false`) — raw serialized transaction bytes.
    pub fn get_raw_transaction(&self, txid: &Hash32) -> Result<Vec<u8>, RpcError> {
        let hex: String = self.call(
            "getrawtransaction",
            serde_json::json!([txid.to_hex(), false]),
        )?;
        hex::decode(hex).map_err(|e| RpcError::BadResponse(e.to_string()))
    }

    /// `sendrawtransaction` — broadcast a hex-encoded raw transaction through
    /// Bitcoin Core and return its display-order txid string.
    pub fn send_raw_transaction(&self, raw_tx_hex: &str) -> Result<String, RpcError> {
        self.call("sendrawtransaction", serde_json::json!([raw_tx_hex.trim()]))
    }

    /// `estimatesmartfee` — query Bitcoin Core's rolling fee estimator for
    /// `conf_target` blocks, returning `sat/vB` when an estimate is available
    /// (`feerate` BTC/kvB * `100_000.0`).
    pub fn estimate_smart_fee(&self, conf_target: u32) -> Result<Option<f64>, RpcError> {
        #[derive(Deserialize)]
        struct SmartFee {
            feerate: Option<f64>,
        }
        let res: SmartFee = self.call("estimatesmartfee", serde_json::json!([conf_target]))?;
        Ok(res.feerate.filter(|&r| r > 0.0).map(|btc_kvb| btc_kvb * 100_000.0))
    }

    /// Return the set of block hashes that are NOT on the active chain and
    /// should be skipped during indexing (orphans / stale side branches).
    ///
    /// "headers-only" tips are excluded: they have no block data on disk,
    /// so they cannot appear in blk*.dat and don't need filtering.
    /// "invalid" tips are included (the invalid branch's blocks should be
    /// skipped too).
    pub fn orphan_block_hashes(&self) -> Result<rustc_hash::FxHashSet<Hash32>, RpcError> {
        let mut out = rustc_hash::FxHashSet::default();
        for tip in self.chain_tips()? {
            if tip.status == "active" || tip.status == "headers-only" {
                continue;
            }
            // Walk back along this branch to collect hashes.
            let mut cur_hash: Hash32 = match Hash32::from_hex(&tip.hash) {
                Ok(h) => h,
                Err(e) => return Err(RpcError::BadResponse(format!("getchaintips bad hash: {e}"))),
            };
            for _ in 0..tip.branch_len {
                out.insert(cur_hash);
                let hdr: BlockHeaderInfo = self.get_block_header(&cur_hash)?;
                match hdr.previous.as_deref() {
                    Some(prev) => {
                        cur_hash = Hash32::from_hex(prev)
                            .map_err(|e| RpcError::BadResponse(e.to_string()))?;
                    }
                    None => break,
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Scriptable transport: returns each element of `script` in order, then
    /// keeps replaying the last. Calls are recorded so we can assert which
    /// RPCs the tracker made, in what order.
    struct ScriptTransport {
        script: Vec<serde_json::Value>,
        calls: AtomicUsize,
    }

    impl ScriptTransport {
        fn scripted(resp_list: Vec<serde_json::Value>) -> Self {
            ScriptTransport {
                script: resp_list,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl RpcTransport for ScriptTransport {
        fn roundtrip(&self, _body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
            let i = self.calls.fetch_add(1, Ordering::SeqCst);
            let idx = i.min(self.script.len().saturating_sub(1));
            Ok(self.script[idx].clone())
        }
    }

    fn client_with(script: Vec<serde_json::Value>) -> NodeClient {
        NodeClient::with_transport(Box::new(ScriptTransport::scripted(script)))
    }

    #[test]
    fn get_block_count_rendering_and_rpc_errors() {
        let c = client_with(vec![serde_json::json!({
            "result": 42u32,
            "error": null,
        })]);
        assert_eq!(c.get_block_count().unwrap(), 42);

        // RPC error path.
        let c = client_with(vec![serde_json::json!({
            "result": null,
            "error": { "code": -5, "message": "not found" },
        })]);
        let e = c.get_block_count().err().unwrap();
        match e {
            RpcError::Rpc { code, message } => {
                assert_eq!(code, -5);
                assert_eq!(message, "not found");
            }
            other => panic!("wrong error: {:?}", other),
        }

        // Null both → BadResponse.
        let c = client_with(vec![serde_json::json!({ "result": null, "error": null })]);
        assert!(matches!(c.get_block_count(), Err(RpcError::BadResponse(_))));
    }

    #[test]
    fn get_block_hash_hex_to_internal_order_roundtrip() {
        let c = client_with(vec![serde_json::json!({
            "result": format!("{:064x}", 0x1234u64),
            "error": null,
        })]);
        let h = c.get_block_hash(123).unwrap();
        // Internal wire order: hex display is big-endian, internal storage
        // reversed. 0x1234 big-endian display = "00...001234", so internal
        // bytes are [0x34, 0x12, 0, 0, 0...].
        assert_eq!(h.0[0], 0x34);
        assert_eq!(h.0[1], 0x12);
        assert!(h.0[2..32].iter().all(|&b| b == 0));

        // Invalid hex from the node → BadResponse, not a panic.
        let c = client_with(vec![serde_json::json!({ "result": "zz", "error": null })]);
        assert!(matches!(c.get_block_hash(1), Err(RpcError::BadResponse(_))));
    }

    #[test]
    fn get_block_raw_hex_decode_and_bad_hex() {
        let raw = vec![0xDEu8, 0xAD, 0xBE, 0xEF];
        let c = client_with(vec![serde_json::json!({
            "result": hex::encode(&raw),
            "error": null,
        })]);
        let h = Hash32::ZERO;
        assert_eq!(c.get_block_raw(&h).unwrap(), raw);

        let c = client_with(vec![serde_json::json!({ "result": "xx", "error": null })]);
        assert!(matches!(
            c.get_block_raw(&Hash32::ZERO),
            Err(RpcError::BadResponse(_))
        ));
    }

    #[test]
    fn get_block_header_deserializes_optional_fields() {
        let c = client_with(vec![serde_json::json!({
            "result": {
                "hash": "00000000",
                "height": 800000u32,
                "confirmations": 5,
                "previousblockhash": "prev"
                // no "nextblockhash" → Option::None path exercised
            },
            "error": null,
        })]);
        let h = c.get_block_header(&Hash32::ZERO).unwrap();
        assert_eq!(h.height, 800000);
        assert_eq!(h.hash, "00000000");
        assert_eq!(h.previous.as_deref(), Some("prev"));
        assert!(h.next.is_none());
    }

    /// Round-trips that a malformed JSON itself hits the Json error variant,
    /// proving the transport roundtrip path is wired.
    #[test]
    fn unparseable_transport_response_is_json_error() {
        struct Bad;
        impl RpcTransport for Bad {
            fn roundtrip(&self, _b: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
                Ok(serde_json::json!("this is not an RpcResp object"))
            }
        }
        let c = NodeClient::with_transport(Box::new(Bad));
        let e = c.get_block_count().err().unwrap();
        assert!(matches!(e, RpcError::Json(_)), "{:?}", e);
    }

    /// Transport that answers `getchaintips` with a fixed list and serves
    /// `getblockheader` by looking the requested hash up in a parent map.
    struct TipTransport {
        tips: serde_json::Value,
        /// hash(hex) -> previous hash(hex) or None
        parents: std::collections::HashMap<String, Option<String>>,
    }

    impl RpcTransport for TipTransport {
        fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
            let method = body["method"].as_str().unwrap_or("");
            let result = match method {
                "getchaintips" => self.tips.clone(),
                "getblockheader" => {
                    let want = body["params"][0].as_str().unwrap_or("").to_string();
                    let prev = self.parents.get(&want).cloned().flatten();
                    serde_json::json!({
                        "hash": want,
                        "height": 1,
                        "confirmations": 0,
                        "previousblockhash": prev,
                    })
                }
                _ => serde_json::Value::Null,
            };
            Ok(serde_json::json!({ "result": result, "error": null }))
        }
    }

    #[test]
    fn chain_tips_deserializes_branchlen() {
        let tips = serde_json::json!([{
            "height": 800_000u32,
            "hash": "aa",
            "branchlen": 3u32,
            "status": "valid-fork",
        }]);
        let c = NodeClient::with_transport(Box::new(TipTransport {
            tips,
            parents: Default::default(),
        }));
        let got = c.chain_tips().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].height, 800_000);
        assert_eq!(got[0].branch_len, 3);
        assert_eq!(got[0].status, "valid-fork");
    }

    #[test]
    fn orphan_block_hashes_skips_active_and_headers_only_and_walks_branches() {
        // Active and headers-only tips are ignored; a valid-fork tip is walked
        // back `branchlen` steps via getblockheader.
        let h1 = format!("{:064x}", 0x1111u64);
        let h0 = format!("{:064x}", 0x2222u64);
        let tips = serde_json::json!([
            { "height": 10u32, "hash": format!("{:064x}", 1u64), "branchlen": 0u32, "status": "active" },
            { "height": 9u32,  "hash": format!("{:064x}", 2u64), "branchlen": 0u32, "status": "headers-only" },
            { "height": 8u32,  "hash": h1, "branchlen": 2u32, "status": "valid-fork" },
        ]);
        let mut parents = std::collections::HashMap::new();
        parents.insert(h1.clone(), Some(h0.clone()));
        parents.insert(h0.clone(), None);
        let c = NodeClient::with_transport(Box::new(TipTransport { tips, parents }));
        let set = c.orphan_block_hashes().unwrap();
        // Both H1 and H0 must be present.
        let h1b = Hash32::from_hex(&h1).unwrap();
        let h0b = Hash32::from_hex(&h0).unwrap();
        assert_eq!(set.len(), 2);
        assert!(set.contains(&h1b));
        assert!(set.contains(&h0b));
    }

    #[test]
    fn orphan_block_hashes_rejects_a_bad_tip_hash() {
        let tips = serde_json::json!([
            { "height": 8u32, "hash": "zz-not-hex", "branchlen": 1u32, "status": "valid-fork" },
        ]);
        let c = NodeClient::with_transport(Box::new(TipTransport {
            tips,
            parents: Default::default(),
        }));
        assert!(matches!(
            c.orphan_block_hashes(),
            Err(RpcError::BadResponse(_))
        ));
    }

    #[test]
    fn orphan_block_hashes_breaks_at_genesis_with_no_parent() {
        // A branch whose walk runs off the start of the chain: `getblockheader`
        // reports no `previousblockhash`, so the `None => break` arm fires
        // before `branchlen` is exhausted. The hash walked so far is still
        // recorded, and the call returns Ok rather than erroring.
        let tip = format!("{:064x}", 0x4444u64);
        let tips = serde_json::json!([
            { "height": 5u32, "hash": tip, "branchlen": 3u32, "status": "valid-fork" },
        ]);
        // No parents registered → TipTransport reports `previousblockhash: null`.
        let c = NodeClient::with_transport(Box::new(TipTransport {
            tips,
            parents: Default::default(),
        }));
        let set = c.orphan_block_hashes().unwrap();
        assert_eq!(set.len(), 1, "only the tip is recorded before the break");
        assert!(set.contains(&Hash32::from_hex(&tip).unwrap()));
    }

    #[test]
    fn node_client_new_requires_credentials_and_accepts_both_forms() {
        // No credentials at all (with empty default_datadir) → BadResponse before any network use.
        let empty_dd = std::env::temp_dir().join(format!("bidx-empty-dd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty_dd);
        std::fs::create_dir_all(&empty_dd).unwrap();
        let e = NodeClient::new_with_discovery(
            RpcConfig {
                url: "http://127.0.0.1:1".into(),
                cookie_path: None,
                user: None,
                password: None,
            },
            Some(&empty_dd),
            None,
        )
        .err()
        .unwrap();
        assert!(matches!(e, RpcError::BadResponse(_)), "{e:?}");
        let _ = std::fs::remove_dir_all(&empty_dd);

        // user/password form → Ok (no request is made at construction).
        let c = NodeClient::new(RpcConfig {
            url: "http://127.0.0.1:1".into(),
            cookie_path: None,
            user: Some("u".into()),
            password: Some("p".into()),
        });
        assert!(c.is_ok());

        // cookie-file form → Ok, and a missing cookie file is an Io error.
        let cookie = std::env::temp_dir().join(format!("bidx-cookie-{}", std::process::id()));
        std::fs::write(&cookie, b"__cookie__:secret\n").unwrap();
        let c = NodeClient::new(RpcConfig {
            url: "http://127.0.0.1:1".into(),
            cookie_path: Some(cookie.clone()),
            user: None,
            password: None,
        });
        assert!(c.is_ok());
        let _ = std::fs::remove_file(&cookie);

        let e = NodeClient::new(RpcConfig {
            url: "http://127.0.0.1:1".into(),
            cookie_path: Some(std::env::temp_dir().join("definitely-missing-cookie")),
            user: None,
            password: None,
        })
        .err()
        .unwrap();
        assert!(matches!(e, RpcError::Io(_)), "{e:?}");

        // Auto-discovery from `bitcoin.conf` `datadir` (plus port-inferred network)
        // and fallback to `rpcuser`/`rpcpassword` in `bitcoin.conf`.
        assert_eq!(
            infer_network_from_rpc_url("http://127.0.0.1:18332"),
            Some(bidx_core::Network::Testnet3)
        );
        assert_eq!(
            infer_network_from_rpc_url("http://127.0.0.1:48332/"),
            Some(bidx_core::Network::Testnet4)
        );
        assert_eq!(
            infer_network_from_rpc_url("http://127.0.0.1:38332"),
            Some(bidx_core::Network::Signet)
        );
        assert_eq!(
            infer_network_from_rpc_url("http://127.0.0.1:18443"),
            Some(bidx_core::Network::Regtest)
        );
        assert_eq!(infer_network_from_rpc_url("http://127.0.0.1:8332"), None);
        assert_eq!(infer_network_from_rpc_url("http://localhost"), None);

        let dd = std::env::temp_dir().join(format!("bidx-disc-dd-{}", std::process::id()));
        let alt_data = std::env::temp_dir().join(format!("bidx-disc-alt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dd);
        let _ = std::fs::remove_dir_all(&alt_data);
        std::fs::create_dir_all(&dd).unwrap();
        std::fs::create_dir_all(alt_data.join("regtest")).unwrap();
        std::fs::write(alt_data.join("regtest/.cookie"), "__cookie__:regsecret\n").unwrap();
        std::fs::write(
            dd.join("bitcoin.conf"),
            format!("datadir={}\n", alt_data.display()),
        )
        .unwrap();

        let auth = resolve_rpc_auth(
            &RpcConfig {
                url: "http://127.0.0.1:18443".into(),
                cookie_path: None,
                user: None,
                password: None,
            },
            Some(&dd),
            None,
        )
        .unwrap();
        assert_eq!(auth, "__cookie__:regsecret");

        // Remove the cookie and verify `rpcuser`/`rpcpassword` in `bitcoin.conf` works.
        std::fs::remove_file(alt_data.join("regtest/.cookie")).unwrap();
        std::fs::write(dd.join("bitcoin.conf"), "rpcuser=alice\nrpcpassword=bob\n").unwrap();
        let auth_up = resolve_rpc_auth(
            &RpcConfig {
                url: "http://127.0.0.1:8332".into(),
                cookie_path: None,
                user: None,
                password: None,
            },
            Some(&dd),
            None,
        )
        .unwrap();
        assert_eq!(auth_up, "alice:bob");

        let _ = std::fs::remove_dir_all(&dd);
        let _ = std::fs::remove_dir_all(&alt_data);
    }

    #[test]
    fn orphan_block_hashes_rejects_a_bad_parent_hash() {
        // The tip hash is valid but `getblockheader` reports a non-hex
        // `previousblockhash`; the walk must surface a BadResponse rather than
        // panic or silently truncate the branch.
        let tip = format!("{:064x}", 0x3333u64);
        struct BadParent(String);
        impl RpcTransport for BadParent {
            fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
                let method = body["method"].as_str().unwrap_or("");
                let result = match method {
                    "getchaintips" => serde_json::json!([{
                        "height": 8u32, "hash": self.0, "branchlen": 2u32, "status": "valid-fork",
                    }]),
                    "getblockheader" => serde_json::json!({
                        "hash": self.0,
                        "height": 7,
                        "confirmations": 0,
                        "previousblockhash": "not-hex-either",
                    }),
                    _ => serde_json::Value::Null,
                };
                Ok(serde_json::json!({ "result": result, "error": null }))
            }
        }
        let c = NodeClient::with_transport(Box::new(BadParent(tip)));
        assert!(matches!(
            c.orphan_block_hashes(),
            Err(RpcError::BadResponse(_))
        ));
    }

    /// A one-shot HTTP server that answers a single request with a fixed body,
    /// so `HttpTransport::roundtrip` can be exercised end to end (header,
    /// serialization, send, and JSON parse) without a real bitcoind.
    fn one_shot_server(body: String) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes());
        });
        (format!("http://{addr}"), handle)
    }

    #[test]
    fn http_transport_roundtrips_over_a_real_socket() {
        // Serve a valid JSON-RPC reply; `get_block_count` must parse it via the
        // real HttpTransport (auth header + serde round trip).
        let (url, h) = one_shot_server(r#"{"result":123,"error":null}"#.to_string());
        let c = NodeClient::new(RpcConfig {
            url,
            cookie_path: None,
            user: Some("u".into()),
            password: Some("p".into()),
        })
        .unwrap();
        assert_eq!(c.get_block_count().unwrap(), 123);
        h.join().unwrap();
    }

    #[test]
    fn dump_tx_outset_uses_no_timeout_transport_and_other_rpcs_do_not() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        #[derive(Default)]
        struct SpyTransport {
            timed: Arc<AtomicUsize>,
            untimed: Arc<AtomicUsize>,
        }
        impl RpcTransport for SpyTransport {
            fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
                self.timed.fetch_add(1, Ordering::SeqCst);
                match body["method"].as_str().unwrap() {
                    "getblockcount" => Ok(serde_json::json!({"result": 1, "error": null})),
                    _ => panic!("unexpected timed RPC {}", body["method"]),
                }
            }

            fn roundtrip_no_timeout(
                &self,
                body: &serde_json::Value,
            ) -> Result<serde_json::Value, RpcError> {
                assert_eq!(body["method"], "dumptxoutset");
                self.untimed.fetch_add(1, Ordering::SeqCst);
                Ok(serde_json::json!({
                    "result": {
                        "coins_written": 0,
                        "base_hash": "00".repeat(32),
                        "base_height": 0,
                        "path": body["params"][0],
                        "txoutset_hash": null
                    },
                    "error": null
                }))
            }
        }

        let timed = Arc::new(AtomicUsize::new(0));
        let untimed = Arc::new(AtomicUsize::new(0));
        let c = NodeClient::with_transport(Box::new(SpyTransport {
            timed: Arc::clone(&timed),
            untimed: Arc::clone(&untimed),
        }));

        assert_eq!(c.get_block_count().unwrap(), 1);
        assert_eq!(timed.load(Ordering::SeqCst), 1);
        assert_eq!(untimed.load(Ordering::SeqCst), 0);

        c.dump_tx_outset(Path::new("/tmp/utxo-snapshot.dat"))
            .unwrap();
        assert_eq!(timed.load(Ordering::SeqCst), 1);
        assert_eq!(untimed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn http_transport_surfaces_a_transport_error() {
        // Nothing is listening on this port: the reqwest send must surface as
        // RpcError::Http rather than panicking.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener); // free the port so the connect is refused
        let c = NodeClient::new(RpcConfig {
            url: format!("http://{addr}"),
            cookie_path: None,
            user: Some("u".into()),
            password: Some("p".into()),
        })
        .unwrap();
        assert!(matches!(c.get_block_count(), Err(RpcError::Http(_))));
    }

    #[test]
    fn get_blockchain_info_and_zmq_notifications_roundtrip_and_surface_rpc_errors() {
        let c = client_with(vec![
            serde_json::json!({
                "result": {
                    "chain": "main",
                    "blocks": 840_000u32,
                    "headers": 840_000u32,
                    "pruned": true,
                    "pruneheight": 800_000u32,
                    "initialblockdownload": false
                },
                "error": null
            }),
            serde_json::json!({
                "result": [{
                    "type": "pubhashblock",
                    "address": "tcp://127.0.0.1:28332",
                    "hwm": 1000u64
                }],
                "error": null
            }),
            serde_json::json!({
                "result": null,
                "error": { "code": -32601, "message": "Method not found" }
            }),
        ]);
        let info = c.get_blockchain_info().unwrap();
        assert_eq!(info.chain, "main");
        assert_eq!(info.blocks, 840_000);
        assert_eq!(info.headers, 840_000);
        assert!(info.pruned);
        assert_eq!(info.prune_height, Some(800_000));
        assert!(!info.initial_block_download);

        let zmq = c.get_zmq_notifications().unwrap();
        assert_eq!(
            zmq,
            vec![ZmqNotification {
                notification_type: "pubhashblock".into(),
                address: "tcp://127.0.0.1:28332".into(),
                hwm: Some(1000),
            }]
        );

        let err = c.get_zmq_notifications().unwrap_err();
        assert!(matches!(err, RpcError::Rpc { code: -32601, .. }));
    }

    #[test]
    fn mempool_broadcast_and_smartfee_rpcs_roundtrip_and_validate() {
        let txid_disp = format!("{:064x}", 0xCAFE_u64);
        let c = client_with(vec![
            serde_json::json!({ "result": [txid_disp], "error": null }),
            serde_json::json!({ "result": ["zz-bad-hex"], "error": null }),
            serde_json::json!({ "result": "deadbeef", "error": null }),
            serde_json::json!({ "result": "zz", "error": null }),
            serde_json::json!({ "result": txid_disp, "error": null }),
            serde_json::json!({ "result": { "feerate": 0.00025 }, "error": null }),
            serde_json::json!({ "result": { "errors": ["Insufficient data"] }, "error": null }),
        ]);

        let mp = c.get_raw_mempool().unwrap();
        assert_eq!(mp.len(), 1);
        assert_eq!(mp[0].to_hex(), txid_disp);
        assert!(matches!(
            c.get_raw_mempool(),
            Err(RpcError::BadResponse(_))
        ));

        let raw = c.get_raw_transaction(&mp[0]).unwrap();
        assert_eq!(raw, vec![0xDE, 0xAD, 0xBE, 0xEF]);
        assert!(matches!(
            c.get_raw_transaction(&mp[0]),
            Err(RpcError::BadResponse(_))
        ));

        let sent = c.send_raw_transaction("  deadbeef\n").unwrap();
        assert_eq!(sent, txid_disp);

        let fee = c.estimate_smart_fee(6).unwrap();
        assert!((fee.unwrap() - 25.0).abs() < 1e-6);
        assert_eq!(c.estimate_smart_fee(6).unwrap(), None);
    }
    #[test]
    fn node_client_dump_tx_outset_roundtrip() {
        use std::sync::{Arc, Mutex};

        struct Dump {
            calls: Arc<Mutex<Vec<serde_json::Value>>>,
            fail_first: bool,
            error_code: i64,
            error_message: String,
        }
        impl RpcTransport for Dump {
            fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
                assert_eq!(body["method"], "dumptxoutset");
                let call_index = {
                    let mut calls = self.calls.lock().unwrap();
                    calls.push(body["params"].clone());
                    calls.len()
                };
                if self.fail_first && call_index == 1 {
                    return Ok(serde_json::json!({
                        "result": null,
                        "error": {"code": self.error_code, "message": self.error_message}
                    }));
                }
                Ok(serde_json::json!({
                    "result": {
                        "coins_written": 42,
                        "base_hash": "00".repeat(32),
                        "base_height": 7,
                        "path": "/tmp/utxo-snapshot.dat",
                        "txoutset_hash": "11".repeat(32)
                    },
                    "error": null
                }))
            }
        }

        let new_dump = |fail_first, error_code, error_message: &str| {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let client = NodeClient::with_transport(Box::new(Dump {
                calls: Arc::clone(&calls),
                fail_first,
                error_code,
                error_message: error_message.into(),
            }));
            (client, calls)
        };

        // Legacy Core: one arg succeeds without a retry.
        let (c, calls) = new_dump(false, 0, "");
        let r = c
            .dump_tx_outset(Path::new("/tmp/utxo-snapshot.dat"))
            .unwrap();
        assert_eq!(r.coins_written, 42);
        assert_eq!(r.base_height, 7);
        assert_eq!(r.path, "/tmp/utxo-snapshot.dat");
        assert_eq!(r.txoutset_hash.as_deref(), Some("11".repeat(32).as_str()));
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0], serde_json::json!(["/tmp/utxo-snapshot.dat"]));
        drop(calls);

        // Core v29+: retry with explicit `latest` only after the type error.
        let (c, calls) = new_dump(true, -8, "Invalid snapshot type");
        assert!(c
            .dump_tx_outset(Path::new("/tmp/utxo-snapshot.dat"))
            .is_ok());
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], serde_json::json!(["/tmp/utxo-snapshot.dat"]));
        assert_eq!(
            calls[1],
            serde_json::json!(["/tmp/utxo-snapshot.dat", "latest"])
        );
        drop(calls);

        // Unrelated RPC errors must not trigger a retry.
        let (c, calls) = new_dump(true, -8, "the utxo set was not dumped");
        assert!(matches!(
            c.dump_tx_outset(Path::new("/tmp/utxo-snapshot.dat"))
                .unwrap_err(),
            RpcError::Rpc { code: -8, .. }
        ));
        assert_eq!(calls.lock().unwrap().len(), 1);
    }
}
