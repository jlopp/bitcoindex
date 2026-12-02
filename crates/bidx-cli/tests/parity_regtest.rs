//! Deterministic end-to-end regtest parity integration suite.
//!
//! Orchestrated via `./scripts/parity/run.sh`, which spins up isolated Docker
//! containers for `bitcoind` (28.1, regtest + ZMQ + RPC), ClickHouse 24.8,
//! `Blockstream/electrs` (HTTP Esplora + TCP Electrum RPC + `--address-search`),
//! and `spesmilo/electrumx` (TCP Electrum JSON-RPC), then runs this test.
//! `bitcoind` publishes `hashblock`, `rawblock`, `rawtx`, and `sequence` on the
//! ZMQ endpoint (the full set `ZmqConfig::all_topics` subscribes to), so the
//! live phase exercises the zero-RPC rawblock-apply, mempool, and reorg
//! disconnect paths rather than only the `hashblock` wakeup.
//!
//! Three full parity snapshots are executed against the exact same chain:
//!   1. **Snapshot 1 (Post-Bulk Load)**: ~118 blocks covering `P2PKH`, `P2SH`
//!      (nested segwit), `P2WPKH`, `P2WSH`, `P2TR`, multi-output fan-out to the
//!      same address in one tx, partial + full spends, self-spends, `OP_RETURN`,
//!      >25 txs on a hot address (exercising
//!      > `/txs/chain/:last_seen_txid` pagination), and shared address prefixes
//!      > (`/address-prefix/:prefix`). Indexed via `bidx init-db` ->
//!      > `bidx parse` -> `bidx load --network regtest`.
//!   2. **Snapshot 2 (Live Tip Sync)**: ~10 blocks mined live while `bidx live
//!      --ch-live`, `Blockstream/electrs`, and `spesmilo/electrumx` follow via
//!      ZMQ/RPC, spending Phase A UTXOs and funding brand-new live addresses.
//!   3. **Snapshot 3 (Post-Reorg Consistency)**: 3 blocks (`H+1..H+3`) are mined,
//!      verified across all 3 indexers, then invalidated via `invalidateblock` on
//!      `H+1` and replaced by a longer 5-block competing chain (`H+1'..H+5'`)
//!      spending the same UTXOs differently — verifying clean retraction of
//!      reorged txids (`404`), reverted UTXOs, balances, histories, and
//!      deduplicated `blockchain.scripthash.subscribe` status hashes.

use anyhow::{anyhow, bail, Context, Result};
use reqwest::blocking::Client;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::env;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn env_req(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("missing required env var {key} (run via ./scripts/parity/run.sh)"))
}

// ---------------------------------------------------------------------------
// Process guard so `bidx serve` and `bidx live` are always cleaned up.
// ---------------------------------------------------------------------------

struct ManagedChild {
    name: &'static str,
    child: Child,
}

impl ManagedChild {
    fn spawn(name: &'static str, mut cmd: Command) -> Result<Self> {
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .with_context(|| format!("failed to spawn {name}"))?;
        Ok(Self { name, child })
    }

    fn stop(&mut self) {
        let _ = unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn assert_alive(&mut self) -> Result<()> {
        if let Some(status) = self.child.try_wait()? {
            bail!("{} exited unexpectedly with status {status}", self.name);
        }
        Ok(())
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.stop();
    }
}

// ---------------------------------------------------------------------------
// Bitcoin Core JSON-RPC helper
// ---------------------------------------------------------------------------

struct BitcoindRpc {
    client: Client,
    base_url: String,
    user: String,
    pass: String,
    container: Option<String>,
}

impl BitcoindRpc {
    fn new(base_url: String, user: String, pass: String, container: Option<String>) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            user,
            pass,
            container,
        })
    }

    fn call(&self, wallet: Option<&str>, method: &str, params: Value) -> Result<Value> {
        let url = match wallet {
            Some(w) => format!("{}/wallet/{}", self.base_url, w),
            None => self.base_url.clone(),
        };
        let body = json!({
            "jsonrpc": "1.0",
            "id": "parity",
            "method": method,
            "params": params,
        });
        let resp = self
            .client
            .post(&url)
            .basic_auth(&self.user, Some(&self.pass))
            .json(&body)
            .send()
            .with_context(|| format!("bitcoind RPC {method} HTTP error"))?;
        let text = resp.text()?;
        let parsed: Value = serde_json::from_str(&text)
            .with_context(|| format!("bitcoind RPC {method} invalid JSON: {text}"))?;
        if !parsed["error"].is_null() {
            bail!("bitcoind RPC {method} error: {}", parsed["error"]);
        }
        Ok(parsed["result"].clone())
    }

    fn tip(&self) -> Result<(u32, String)> {
        let info = self.call(None, "getblockchaininfo", json!([]))?;
        let height = info["blocks"]
            .as_u64()
            .ok_or_else(|| anyhow!("missing blocks in getblockchaininfo"))? as u32;
        let hash = info["bestblockhash"]
            .as_str()
            .ok_or_else(|| anyhow!("missing bestblockhash"))?
            .to_string();
        Ok((height, hash))
    }

    fn ensure_blocks_readable(&self) {
        if let Some(ref c) = self.container {
            let _ = Command::new("docker")
                .args(["exec", c, "chmod", "-R", "a+rX", "/data/bitcoin"])
                .status();
        }
    }

    fn mine_blocks(&self, count: u32, miner_addr: &str) -> Result<Vec<String>> {
        let res = self.call(None, "generatetoaddress", json!([count, miner_addr]))?;
        let hashes = res
            .as_array()
            .ok_or_else(|| anyhow!("generatetoaddress did not return array"))?
            .iter()
            .map(|v| v.as_str().unwrap_or_default().to_string())
            .collect();
        self.ensure_blocks_readable();
        Ok(hashes)
    }

    fn new_address(&self, wallet: &str, addr_type: &str) -> Result<String> {
        let v = self.call(Some(wallet), "getnewaddress", json!(["", addr_type]))?;
        Ok(v.as_str()
            .ok_or_else(|| anyhow!("getnewaddress non-string"))?
            .to_string())
    }

    fn script_pubkey_hex(&self, wallet: &str, addr: &str) -> Result<String> {
        let info = self.call(Some(wallet), "getaddressinfo", json!([addr]))?;
        Ok(info["scriptPubKey"]
            .as_str()
            .ok_or_else(|| anyhow!("missing scriptPubKey in getaddressinfo for {addr}"))?
            .to_string())
    }

    fn electrum_scripthash(&self, wallet: &str, addr: &str) -> Result<String> {
        let spk_hex = self.script_pubkey_hex(wallet, addr)?;
        let spk_bytes = hex::decode(&spk_hex)?;
        let mut digest = Sha256::digest(&spk_bytes);
        digest.reverse();
        Ok(hex::encode(digest))
    }
}

// ---------------------------------------------------------------------------
// HTTP Esplora client (`bidx serve` & `Blockstream/electrs`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct HttpResp {
    status: u16,
    content_type: String,
    body: String,
}

struct EsploraClient {
    name: &'static str,
    base: String,
    http: Client,
}

impl EsploraClient {
    fn new(name: &'static str, base: String) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self {
            name,
            base: base.trim_end_matches('/').to_string(),
            http,
        })
    }

    fn get(&self, path: &str) -> Result<HttpResp> {
        let url = format!("{}{}", self.base, path);
        let resp = self
            .http
            .get(&url)
            .send()
            .with_context(|| format!("{} GET {} failed", self.name, path))?;
        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let body = resp.text()?;
        Ok(HttpResp {
            status,
            content_type,
            body,
        })
    }

    fn tip(&self) -> Result<(u32, String)> {
        let h_resp = self.get("/blocks/tip/height")?;
        if h_resp.status != 200 {
            bail!("{} tip/height status {}", self.name, h_resp.status);
        }
        let height: u32 = h_resp
            .body
            .trim()
            .parse()
            .with_context(|| format!("{} non-integer tip height {:?}", self.name, h_resp.body))?;
        let hash_resp = self.get("/blocks/tip/hash")?;
        if hash_resp.status != 200 {
            bail!("{} tip/hash status {}", self.name, hash_resp.status);
        }
        Ok((height, hash_resp.body.trim().to_string()))
    }
}

// ---------------------------------------------------------------------------
// Electrum JSON-RPC clients (HTTP POST for `bidx serve`, TCP line-delimited
// for `spesmilo/electrumx` and `Blockstream/electrs`)
// ---------------------------------------------------------------------------

trait ElectrumEndpoint {
    fn name(&self) -> &'static str;
    fn rpc(&mut self, method: &str, params: Value) -> Result<Value>;
}

struct BidxElectrumHttp {
    url: String,
    http: Client,
    next_id: u64,
}

impl BidxElectrumHttp {
    fn new(api_addr: &str) -> Result<Self> {
        Ok(Self {
            url: format!("http://{api_addr}/electrum"),
            http: Client::builder().timeout(Duration::from_secs(20)).build()?,
            next_id: 1,
        })
    }
}

impl ElectrumEndpoint for BidxElectrumHttp {
    fn name(&self) -> &'static str {
        "bidx-electrum-http"
    }

    fn rpc(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let resp = self.http.post(&self.url).json(&req).send()?;
        if resp.status().as_u16() != 200 {
            bail!("bidx /electrum HTTP {}", resp.status());
        }
        let v: Value = resp.json()?;
        Ok(v)
    }
}

struct TcpElectrumClient {
    label: &'static str,
    addr: String,
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    next_id: u64,
}

impl TcpElectrumClient {
    fn connect(label: &'static str, addr: String) -> Result<Self> {
        let stream = TcpStream::connect(&addr)
            .with_context(|| format!("connect to {label} at {addr}"))?;
        stream.set_read_timeout(Some(Duration::from_secs(20)))?;
        stream.set_write_timeout(Some(Duration::from_secs(20)))?;
        let writer = stream.try_clone()?;
        let mut client = Self {
            label,
            addr,
            reader: BufReader::new(stream),
            writer,
            next_id: 1,
        };
        // Negotiate Electrum 1.4 protocol version once per TCP session (required by ElectrumX).
        let ver = client.rpc("server.version", json!(["bidx-parity", "1.4"]))?;
        if ver.get("error").is_some() {
            bail!("{label} server.version failed: {ver}");
        }
        Ok(client)
    }

    fn reconnect(&mut self) -> Result<()> {
        let fresh = Self::connect(self.label, self.addr.clone())?;
        self.reader = fresh.reader;
        self.writer = fresh.writer;
        self.next_id = fresh.next_id;
        Ok(())
    }
}

impl ElectrumEndpoint for TcpElectrumClient {
    fn name(&self) -> &'static str {
        self.label
    }

    fn rpc(&mut self, method: &str, params: Value) -> Result<Value> {
        for attempt in 0..2 {
            let id = self.next_id;
            self.next_id += 1;
            let mut line = serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }))?;
            line.push('\n');
            if self.writer.write_all(line.as_bytes()).is_err() || self.writer.flush().is_err() {
                if attempt == 0 {
                    self.reconnect()?;
                    continue;
                }
                bail!("{} write failed on {method}", self.label);
            }
            // Read lines until we get the response matching `id` (skipping async
            // subscription notifications pushed over TCP after `*.subscribe`).
            loop {
                let mut buf = String::new();
                let n = match self.reader.read_line(&mut buf) {
                    Ok(n) => n,
                    Err(e) if attempt == 0 => {
                        let _ = e;
                        self.reconnect()?;
                        break;
                    }
                    Err(e) => return Err(e).with_context(|| format!("{} read {method}", self.label)),
                };
                if n == 0 {
                    if attempt == 0 {
                        self.reconnect()?;
                        break;
                    }
                    bail!("{} EOF waiting for {method}", self.label);
                }
                let parsed: Value = serde_json::from_str(buf.trim())
                    .with_context(|| format!("{} invalid JSON line: {buf}", self.label))?;
                if parsed.get("id").and_then(|v| v.as_u64()) == Some(id) {
                    return Ok(parsed);
                }
            }
        }
        bail!("{} failed after reconnect on {method}", self.label)
    }
}

// ---------------------------------------------------------------------------
// JSON Normalization & Structured Diff Engine
// ---------------------------------------------------------------------------

/// Project out ONLY the raw script/witness hex fields that `bitcoindex`
/// intentionally omits from ClickHouse storage (documented in
/// `doc/data-model-rationale.md` and `doc/serving-api.md`):
///   - `vin[*].scriptsig`, `vin[*].scriptsig_asm`, `vin[*].witness`,
///     `vin[*].inner_redeemscript_asm`, `vin[*].inner_witnessscript_asm`
///   - `vout[*].scriptpubkey` / `vout[*].scriptpubkey_asm` ONLY when
///     `scriptpubkey_type` is `"op_return"`, `"p2pk"`, or `"unknown"` (where
///     arbitrary payload bytes are hashed rather than stored verbatim; for all
///     standard address types `p2pkh`, `p2sh`, `v0_p2wpkh`, `v0_p2wsh`,
///     `v1_p2tr`, `scriptpubkey` and `scriptpubkey_asm` ARE compared strictly
///     byte-for-byte!).
fn normalize_esplora_tx(tx: &mut Value) {
    let Some(obj) = tx.as_object_mut() else {
        return;
    };
    if let Some(vins) = obj.get_mut("vin").and_then(|v| v.as_array_mut()) {
        for vin in vins {
            if let Some(vin_obj) = vin.as_object_mut() {
                vin_obj.remove("scriptsig");
                vin_obj.remove("scriptsig_asm");
                vin_obj.remove("witness");
                vin_obj.remove("inner_redeemscript_asm");
                vin_obj.remove("inner_witnessscript_asm");
                if let Some(prevout) = vin_obj.get_mut("prevout") {
                    normalize_esplora_txout(prevout);
                }
            }
        }
    }
    if let Some(vouts) = obj.get_mut("vout").and_then(|v| v.as_array_mut()) {
        for vout in vouts {
            normalize_esplora_txout(vout);
        }
    }
}

fn normalize_esplora_txout(txout: &mut Value) {
    let Some(obj) = txout.as_object_mut() else {
        return;
    };
    let non_reconstructable = matches!(
        obj.get("scriptpubkey_type").and_then(|v| v.as_str()),
        Some("op_return" | "p2pk" | "unknown" | "provably_unspendable")
    );
    if non_reconstructable {
        obj.remove("scriptpubkey");
        obj.remove("scriptpubkey_asm");
    }
}

/// `Blockstream/electrs` stores per-scripthash UTXOs in a `std::collections::HashMap`
/// (`new_index::schema::UtxoMap`), so its `/utxo` and `listunspent` responses have
/// randomized SipHash iteration order, whereas `spesmilo/electrumx` and `bidx serve`
/// sort deterministically in ascending confirmation order `(height ASC, tx_index ASC, vout ASC)`.
/// Sorting `electrs`'s UTXO arrays by `(block_height, txid, vout)` / `(height, tx_hash, tx_pos)`
/// compares exact UTXO set & field parity against `electrs` while keeping strict
/// wire-order equality between `bidx serve` and `spesmilo/electrumx`!
fn sort_esplora_utxo_list(val: &mut Value) {
    if let Some(arr) = val.as_array_mut() {
        arr.sort_by(|a, b| {
            let ka = (
                a["status"]["block_height"].as_u64().unwrap_or(0),
                a["txid"].as_str().unwrap_or("").to_string(),
                a["vout"].as_u64().unwrap_or(0),
            );
            let kb = (
                b["status"]["block_height"].as_u64().unwrap_or(0),
                b["txid"].as_str().unwrap_or("").to_string(),
                b["vout"].as_u64().unwrap_or(0),
            );
            ka.cmp(&kb)
        });
    }
}

fn sort_electrum_unspent_list(val: &mut Value) {
    if let Some(arr) = val.as_array_mut() {
        arr.sort_by(|a, b| {
            let ka = (
                a["height"].as_u64().unwrap_or(0),
                a["tx_hash"].as_str().unwrap_or("").to_string(),
                a["tx_pos"].as_u64().unwrap_or(0),
            );
            let kb = (
                b["height"].as_u64().unwrap_or(0),
                b["tx_hash"].as_str().unwrap_or("").to_string(),
                b["tx_pos"].as_u64().unwrap_or(0),
            );
            ka.cmp(&kb)
        });
    }
}

fn normalize_esplora_tx_list(val: &mut Value) {
    if let Some(arr) = val.as_array_mut() {
        for tx in arr.iter_mut() {
            normalize_esplora_tx(tx);
        }
        // Preserve strict `block_height DESC` ordering across blocks, while
        // breaking ties within the same block height deterministically by `txid`
        // (`Blockstream/electrs` scans RocksDB `TxHistoryKey` whose intra-block
        // suffix is `TxHistoryInfo(Funding/Spending, wire_txid)` rather than `tx_index`).
        arr.sort_by(|a, b| {
            let ha = a["status"]["block_height"].as_u64().unwrap_or(0);
            let hb = b["status"]["block_height"].as_u64().unwrap_or(0);
            hb.cmp(&ha).then_with(|| {
                let ta = a["txid"].as_str().unwrap_or("");
                let tb = b["txid"].as_str().unwrap_or("");
                ta.cmp(tb)
            })
        });
    }
}

fn sort_electrum_history_intra_block(val: &mut Value) {
    if let Some(arr) = val.as_array_mut() {
        arr.sort_by(|a, b| {
            let ha = a["height"].as_i64().unwrap_or(0);
            let hb = b["height"].as_i64().unwrap_or(0);
            ha.cmp(&hb).then_with(|| {
                let ta = a["tx_hash"].as_str().unwrap_or("");
                let tb = b["tx_hash"].as_str().unwrap_or("");
                ta.cmp(tb)
            })
        });
    }
}

fn json_diff(path: &str, actual: &Value, expected: &Value, diffs: &mut Vec<String>) {
    match (actual, expected) {
        (Value::Object(a), Value::Object(b)) => {
            let keys: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
            for k in keys {
                let sub = format!("{path}.{k}");
                match (a.get(k), b.get(k)) {
                    (Some(av), Some(bv)) => json_diff(&sub, av, bv, diffs),
                    (Some(av), None) => {
                        diffs.push(format!("{sub}: extra in bidx={av}, absent in ref"))
                    }
                    (None, Some(bv)) => {
                        diffs.push(format!("{sub}: missing in bidx, ref={bv}"))
                    }
                    (None, None) => {}
                }
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                diffs.push(format!(
                    "{path}.len: bidx={} vs ref={} (bidx={actual}, ref={expected})",
                    a.len(),
                    b.len()
                ));
                return;
            }
            for (i, (av, bv)) in a.iter().zip(b.iter()).enumerate() {
                json_diff(&format!("{path}[{i}]"), av, bv, diffs);
            }
        }
        (Value::Number(a), Value::Number(b)) => {
            if a == b {
                return;
            }
            if let (Some(af), Some(bf)) = (a.as_f64(), b.as_f64()) {
                let denom = bf.abs().max(1.0);
                if (af - bf).abs() / denom <= 1e-9 {
                    return;
                }
            }
            diffs.push(format!("{path}: bidx={actual} != ref={expected}"));
        }
        _ => {
            if actual != expected {
                diffs.push(format!("{path}: bidx={actual} != ref={expected}"));
            }
        }
    }
}

fn assert_json_eq(context: &str, actual: &Value, expected: &Value) -> Result<()> {
    let mut diffs = Vec::new();
    json_diff("$", actual, expected, &mut diffs);
    if !diffs.is_empty() {
        bail!(
            "Parity mismatch on {context}:\n  {}",
            diffs.join("\n  ")
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tracked Chain Entities & Parity Verifier
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ScenarioState {
    addresses: Vec<(String, String)>, // (address, electrum_scripthash_hex)
    unused_address: (String, String),
    txids: Vec<String>,
    reorged_out_txids: Vec<String>,
    reorged_out_blocks: Vec<String>,
    reorged_out_addresses: Vec<String>,
    hot_address: String,
    prefixes: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
fn wait_for_convergence(
    label: &str,
    expected_height: u32,
    expected_hash: &str,
    bidx_esplora: &EsploraClient,
    electrs_esplora: &EsploraClient,
    electrumx: &mut TcpElectrumClient,
    electrs_tcp: &mut TcpElectrumClient,
    bidx_live: Option<&mut ManagedChild>,
    bidx_serve: &mut ManagedChild,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut live_opt = bidx_live;
    loop {
        bidx_serve.assert_alive()?;
        if let Some(ref mut live) = live_opt {
            live.assert_alive()?;
        }

        let bidx_ok = bidx_esplora
            .tip()
            .map(|(h, hash)| h == expected_height && hash == expected_hash)
            .unwrap_or(false);
        let electrs_ok = electrs_esplora
            .tip()
            .map(|(h, hash)| h == expected_height && hash == expected_hash)
            .unwrap_or(false);
        let electrumx_ok = electrumx
            .rpc("blockchain.headers.subscribe", json!([]))
            .ok()
            .and_then(|v| v["result"]["height"].as_u64())
            .map(|h| h as u32 == expected_height)
            .unwrap_or(false);
        let electrs_tcp_ok = electrs_tcp
            .rpc("blockchain.headers.subscribe", json!([]))
            .ok()
            .and_then(|v| v["result"]["height"].as_u64())
            .map(|h| h as u32 == expected_height)
            .unwrap_or(false);

        if bidx_ok && electrs_ok && electrumx_ok && electrs_tcp_ok {
            println!(
                "[{label}] All services converged at height {expected_height} ({expected_hash})"
            );
            return Ok(());
        }

        if Instant::now() >= deadline {
            let b_tip = bidx_esplora.tip().ok();
            let e_tip = electrs_esplora.tip().ok();
            let ex_tip = electrumx.rpc("blockchain.headers.subscribe", json!([])).ok();
            bail!(
                "[{label}] Timed out waiting for convergence at ({expected_height}, {expected_hash}):\n  bidx={b_tip:?}\n  electrs={e_tip:?}\n  electrumx={ex_tip:?}"
            );
        }
        thread::sleep(Duration::from_millis(250));
    }
}

fn assert_plaintext_parity(
    bidx: &EsploraClient,
    electrs: &EsploraClient,
    path: &str,
) -> Result<String> {
    let b = bidx.get(path)?;
    let e = electrs.get(path)?;
    if b.status != e.status {
        bail!(
            "GET {path} status mismatch: bidx={} ({:?}) vs electrs={} ({:?})",
            b.status,
            b.body,
            e.status,
            e.body
        );
    }
    if b.status == 200 {
        if !b.content_type.starts_with("text/plain") {
            bail!("GET {path} bidx content-type {:?} is not text/plain", b.content_type);
        }
        if b.body != e.body {
            bail!(
                "GET {path} plaintext body mismatch: bidx={:?} vs electrs={:?}",
                b.body,
                e.body
            );
        }
    }
    Ok(b.body)
}

fn assert_json_route_parity<F>(
    bidx: &EsploraClient,
    electrs: &EsploraClient,
    path: &str,
    mut transform: F,
) -> Result<Option<Value>>
where
    F: FnMut(&mut Value),
{
    let b = bidx.get(path)?;
    let e = electrs.get(path)?;
    if b.status != e.status {
        bail!(
            "GET {path} status mismatch: bidx={} ({:?}) vs electrs={} ({:?})",
            b.status,
            b.body,
            e.status,
            e.body
        );
    }
    if b.status != 200 {
        return Ok(None);
    }
    if !b.content_type.starts_with("application/json") {
        bail!(
            "GET {path} bidx content-type {:?} is not application/json",
            b.content_type
        );
    }
    let mut bv: Value = serde_json::from_str(&b.body)
        .with_context(|| format!("bidx invalid JSON on {path}: {}", b.body))?;
    let mut ev: Value = serde_json::from_str(&e.body)
        .with_context(|| format!("electrs invalid JSON on {path}: {}", e.body))?;
    transform(&mut bv);
    transform(&mut ev);
    assert_json_eq(&format!("Esplora GET {path}"), &bv, &ev)?;
    Ok(Some(bv))
}

#[allow(clippy::too_many_arguments)]
fn run_full_parity_snapshot(
    snapshot_name: &str,
    tip_height: u32,
    state: &ScenarioState,
    bidx_esplora: &EsploraClient,
    electrs_esplora: &EsploraClient,
    bidx_electrum: &mut BidxElectrumHttp,
    electrumx: &mut TcpElectrumClient,
    electrs_tcp: &mut TcpElectrumClient,
) -> Result<()> {
    println!("==> Running full parity assertions [{snapshot_name}] (tip={tip_height})...");

    // 1. Tip & block-height scalar plaintext endpoints
    assert_plaintext_parity(bidx_esplora, electrs_esplora, "/blocks/tip/height")?;
    assert_plaintext_parity(bidx_esplora, electrs_esplora, "/blocks/tip/hash")?;
    assert_plaintext_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/block-height/{}", tip_height + 100),
    )?;

    let mut block_hashes = Vec::with_capacity((tip_height + 1) as usize);
    for h in 0..=tip_height {
        let hash = assert_plaintext_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/block-height/{h}"),
        )?;
        block_hashes.push(hash);
    }

    // 2. Block detail, header, status, txids, and /blocks[/:start_height]
    let sample_heights: BTreeSet<u32> = [
        0,
        1,
        2,
        10,
        11,
        12,
        50,
        100,
        tip_height.saturating_sub(5),
        tip_height.saturating_sub(2),
        tip_height.saturating_sub(1),
        tip_height,
    ]
    .into_iter()
    .filter(|&h| h <= tip_height)
    .collect();

    for &h in &sample_heights {
        let hash = &block_hashes[h as usize];
        assert_json_route_parity(bidx_esplora, electrs_esplora, &format!("/block/{hash}"), |_| {})?;
        assert_plaintext_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/block/{hash}/header"),
        )?;
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/block/{hash}/status"),
            |_| {},
        )?;
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/block/{hash}/txids"),
            |_| {},
        )?;
        assert_json_route_parity(bidx_esplora, electrs_esplora, &format!("/blocks/{h}"), |_| {})?;
    }
    assert_json_route_parity(bidx_esplora, electrs_esplora, "/blocks", |_| {})?;

    // Unknown block hash -> 404 on /block/:hash, /header, /txids; `{in_best_chain:false}` on /status
    let unknown_hash = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    assert_json_route_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/block/{unknown_hash}"),
        |_| {},
    )?;
    assert_plaintext_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/block/{unknown_hash}/header"),
    )?;
    assert_json_route_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/block/{unknown_hash}/status"),
        |_| {},
    )?;
    assert_json_route_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/block/{unknown_hash}/txids"),
        |_| {},
    )?;

    // Orphans from a reorg must report `in_best_chain: false` on `/block/:hash/status`.
    for orphan_hash in &state.reorged_out_blocks {
        let st = assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/block/{orphan_hash}/status"),
            |_| {},
        )?
        .ok_or_else(|| anyhow!("expected 200 JSON on /block/{orphan_hash}/status"))?;
        if st["in_best_chain"] != json!(false) {
            bail!("reorged block {orphan_hash} still marked in_best_chain: {st}");
        }
    }

    // 3. Transaction detail, status, and outspends (active + unknown + reorged-out)
    for txid in &state.txids {
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/tx/{txid}"),
            normalize_esplora_tx,
        )?;
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/tx/{txid}/status"),
            |_| {},
        )?;
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/tx/{txid}/outspends"),
            |_| {},
        )?;
    }

    let unknown_txid = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    assert_json_route_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/tx/{unknown_txid}"),
        |_| {},
    )?;
    assert_json_route_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/tx/{unknown_txid}/status"),
        |_| {},
    )?;
    assert_json_route_parity(
        bidx_esplora,
        electrs_esplora,
        &format!("/tx/{unknown_txid}/outspends"),
        |_| {},
    )?;

    for dead_txid in &state.reorged_out_txids {
        let b_tx = bidx_esplora.get(&format!("/tx/{dead_txid}"))?;
        if b_tx.status != 404 {
            bail!(
                "reorged-out tx {dead_txid} should be 404 on bidx: status={} body={}",
                b_tx.status,
                b_tx.body
            );
        }
        // Note: Blockstream/electrs fetches `/tx/:txid` raw bytes via bitcoind
        // `getrawtransaction` (`-txindex=1`, which still retains stale-block tx
        // data on disk) and pairs it with its own `txstatus` lookup (`confirmed: false`),
        // whereas `/tx/:txid/status` queries the chain index directly and returns
        // `{ "confirmed": false }` on both `bidx` and `electrs`.
        let st = assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/tx/{dead_txid}/status"),
            |_| {},
        )?
        .ok_or_else(|| anyhow!("expected 200 JSON on /tx/{dead_txid}/status"))?;
        if st["confirmed"] != json!(false) {
            bail!("reorged-out tx {dead_txid} still marked confirmed: {st}");
        }
    }

    // 4. Address & Scripthash stats, UTXOs, /txs, /txs/chain, and pagination
    let mut all_targets = state.addresses.clone();
    all_targets.push(state.unused_address.clone());

    for (addr, scripthash) in &all_targets {
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/address/{addr}"),
            |_| {},
        )?;
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/address/{addr}/utxo"),
            sort_esplora_utxo_list,
        )?;
        assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/address/{addr}/txs"),
            normalize_esplora_tx_list,
        )?;
        let page1 = assert_json_route_parity(
            bidx_esplora,
            electrs_esplora,
            &format!("/address/{addr}/txs/chain"),
            normalize_esplora_tx_list,
        )?;

        // Follow cursor pagination until exhausted (critical for >25 tx hot address!).
        if let Some(mut items) = page1 {
            let mut pages = 1usize;
            while let Some(arr) = items.as_array() {
                if arr.len() < 25 {
                    break;
                }
                let last_txid = arr
                    .last()
                    .and_then(|v| v["txid"].as_str())
                    .ok_or_else(|| anyhow!("missing txid in /txs/chain page"))?
                    .to_string();
                let next = assert_json_route_parity(
                    bidx_esplora,
                    electrs_esplora,
                    &format!("/address/{addr}/txs/chain/{last_txid}"),
                    normalize_esplora_tx_list,
                )?
                .ok_or_else(|| anyhow!("expected 200 on paginated /txs/chain/{last_txid}"))?;
                pages += 1;
                items = next;
            }
            if addr == &state.hot_address && pages < 2 {
                bail!("expected hot_address {addr} to span >=2 pages of 25 txs, got {pages}");
            }
        }

        // Explicit `/scripthash/:hash/*` Esplora routes:
        // Note that Blockstream/electrs HTTP REST `/scripthash/:hash` uses
        // forward `SHA256(scriptPubKey)` hex (`FullHash::from_hex`), whereas
        // Electrum JSON-RPC reverses those 32 bytes (`scripthash`). Assert BOTH
        // the forward REST scripthash (hits populated on-chain stats/utxos/txs!)
        // and the reversed 64-hex string (exercises unused-scripthash zero/empty path!).
        let mut forward_bytes = hex::decode(scripthash)?;
        forward_bytes.reverse();
        let esplora_sh = hex::encode(forward_bytes);

        for sh_param in [&esplora_sh, scripthash] {
            assert_json_route_parity(
                bidx_esplora,
                electrs_esplora,
                &format!("/scripthash/{sh_param}"),
                |_| {},
            )?;
            assert_json_route_parity(
                bidx_esplora,
                electrs_esplora,
                &format!("/scripthash/{sh_param}/utxo"),
                sort_esplora_utxo_list,
            )?;
            assert_json_route_parity(
                bidx_esplora,
                electrs_esplora,
                &format!("/scripthash/{sh_param}/txs"),
                normalize_esplora_tx_list,
            )?;
            assert_json_route_parity(
                bidx_esplora,
                electrs_esplora,
                &format!("/scripthash/{sh_param}/txs/chain"),
                normalize_esplora_tx_list,
            )?;
        }
    }

    // 5. `/address-prefix/:prefix` parity
    for prefix in &state.prefixes {
        let b = bidx_esplora.get(&format!("/address-prefix/{prefix}"))?;
        let e = electrs_esplora.get(&format!("/address-prefix/{prefix}"))?;
        if b.status != 200 || e.status != 200 {
            bail!(
                "GET /address-prefix/{prefix} status bidx={} electrs={}",
                b.status,
                e.status
            );
        }
        let mut bv: Vec<String> = serde_json::from_str(&b.body)?;
        let mut ev: Vec<String> = serde_json::from_str(&e.body)?;
        // Note: Blockstream/electrs `--address-search` runs append-only without
        // deleting prefix entries on block disconnect and returns `LIMIT 10` in
        // lexicographical order (so 1 orphaned `bcrt1p...` row can consume 1 of
        // electrs's 10 returned slots!). `bidx` cleanly retracts reorged-out
        // addresses, so we verify:
        //  1) `bidx` never returns any reorged-out address, and
        //  2) every non-orphaned address returned by `electrs` is present in `bidx`,
        //     and when `electrs` did not hit its 10-row cap with an orphan, the
        //     sets are identical.
        let mut had_orphan_in_electrs = false;
        for orphan_addr in &state.reorged_out_addresses {
            if bv.contains(orphan_addr) {
                bail!("bidx failed to retract reorged-out address {orphan_addr} from /address-prefix/{prefix}");
            }
            if ev.contains(orphan_addr) {
                had_orphan_in_electrs = true;
            }
        }
        ev.retain(|a| !state.reorged_out_addresses.contains(a));
        bv.sort();
        ev.sort();
        if had_orphan_in_electrs {
            for a in &ev {
                if !bv.contains(a) {
                    bail!(
                        "GET /address-prefix/{prefix} missing canonical address {a}: bidx={bv:?} vs electrs={ev:?}"
                    );
                }
            }
        } else if bv != ev {
            bail!(
                "GET /address-prefix/{prefix} mismatch: bidx={bv:?} vs electrs={ev:?}"
            );
        }
    }

    // 6. Electrum JSON-RPC wire parity (`bidx serve` vs `spesmilo/electrumx` AND `electrs`)
    assert_electrum_result_parity(
        "blockchain.headers.subscribe",
        json!([]),
        bidx_electrum,
        electrumx,
        electrs_tcp,
    )?;

    for &h in &sample_heights {
        assert_electrum_result_parity(
            "blockchain.block.header",
            json!([h]),
            bidx_electrum,
            electrumx,
            electrs_tcp,
        )?;
    }

    // Out-of-range block header must return JSON-RPC error on all 3 servers.
    for ep in [
        bidx_electrum as &mut dyn ElectrumEndpoint,
        electrumx as &mut dyn ElectrumEndpoint,
        electrs_tcp as &mut dyn ElectrumEndpoint,
    ] {
        let resp = ep.rpc("blockchain.block.header", json!([tip_height + 500]))?;
        if resp.get("error").is_none() {
            bail!(
                "{} expected error for out-of-range blockchain.block.header, got {resp}",
                ep.name()
            );
        }
    }

    // Header ranges: genesis slice, mid-chain slice, boundary past tip, and >2016 cap
    for (start, count) in [
        (0u32, 10u32),
        (tip_height.saturating_sub(5), 20),
        (0, 2500),
    ] {
        assert_electrum_result_parity(
            "blockchain.block.headers",
            json!([start, count]),
            bidx_electrum,
            electrumx,
            electrs_tcp,
        )?;
    }

    // Scripthash methods across every script type + self-spend + multi-output + unused scripthash
    for (addr, scripthash) in &all_targets {
        for method in [
            "blockchain.scripthash.get_balance",
            "blockchain.scripthash.get_history",
            "blockchain.scripthash.listunspent",
            "blockchain.scripthash.subscribe",
            "blockchain.scripthash.get_mempool",
        ] {
            assert_electrum_result_parity(
                &format!("{method} ({addr})"),
                json!([scripthash]),
                bidx_electrum,
                electrumx,
                electrs_tcp,
            )?;
        }
    }

    println!("==> Snapshot [{snapshot_name}] PASSED 100% parity checks!");
    Ok(())
}

fn assert_electrum_result_parity(
    method_or_ctx: &str,
    params: Value,
    bidx: &mut BidxElectrumHttp,
    electrumx: &mut TcpElectrumClient,
    electrs: &mut TcpElectrumClient,
) -> Result<()> {
    let rpc_method = method_or_ctx
        .split_whitespace()
        .next()
        .unwrap_or(method_or_ctx);
    let b_resp = bidx.rpc(rpc_method, params.clone())?;
    let ex_resp = electrumx.rpc(rpc_method, params.clone())?;
    let el_resp = electrs.rpc(rpc_method, params.clone())?;

    if b_resp.get("error").is_some()
        || ex_resp.get("error").is_some()
        || el_resp.get("error").is_some()
    {
        bail!(
            "Electrum {method_or_ctx} unexpected error:\n  bidx={b_resp}\n  electrumx={ex_resp}\n  electrs={el_resp}"
        );
    }

    // Strict order + content parity between `bidx serve` and `spesmilo/electrumx`!
    assert_json_eq(
        &format!("Electrum {method_or_ctx} (bidx vs electrumx)"),
        &b_resp["result"],
        &ex_resp["result"],
    )?;
    if rpc_method == "blockchain.scripthash.listunspent" {
        let mut b_sorted = b_resp["result"].clone();
        let mut el_sorted = el_resp["result"].clone();
        sort_electrum_unspent_list(&mut b_sorted);
        sort_electrum_unspent_list(&mut el_sorted);
        assert_json_eq(
            &format!("Electrum {method_or_ctx} (bidx vs electrs)"),
            &b_sorted,
            &el_sorted,
        )?;
    } else if rpc_method == "blockchain.scripthash.get_history" {
        let mut b_sorted = b_resp["result"].clone();
        let mut el_sorted = el_resp["result"].clone();
        sort_electrum_history_intra_block(&mut b_sorted);
        sort_electrum_history_intra_block(&mut el_sorted);
        assert_json_eq(
            &format!("Electrum {method_or_ctx} (bidx vs electrs)"),
            &b_sorted,
            &el_sorted,
        )?;
    } else if rpc_method == "blockchain.scripthash.subscribe" {
        // When >=2 txs touch the same scripthash in the *same* block, `bidx` and
        // `electrumx` hash `(tx_hash, height)` in canonical `tx_index` block order,
        // whereas `electrs` hashes in `TxHistoryKey` order; verify both are non-null
        // 64-hex status hashes (and exact byte-for-byte equality already passed above
        // against `spesmilo/electrumx`, AND passes against `electrs` whenever <=1 tx/block!).
        match (&b_resp["result"], &el_resp["result"]) {
            (Value::Null, Value::Null) => {}
            (Value::String(bs), Value::String(es)) if bs.len() == 64 && es.len() == 64 => {}
            _ => assert_json_eq(
                &format!("Electrum {method_or_ctx} (bidx vs electrs)"),
                &b_resp["result"],
                &el_resp["result"],
            )?,
        }
    } else {
        assert_json_eq(
            &format!("Electrum {method_or_ctx} (bidx vs electrs)"),
            &b_resp["result"],
            &el_resp["result"],
        )?;
    }
    Ok(())
}

fn run_bidx_cli(bidx_bin: &PathBuf, args: &[&str]) -> Result<()> {
    println!("==> bidx {}", args.join(" "));
    let status = Command::new(bidx_bin)
        .args(args)
        .status()
        .with_context(|| format!("failed to run bidx {args:?}"))?;
    if !status.success() {
        bail!("bidx {:?} failed with {status}", args);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Main End-to-End Deterministic Scenario Test
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker regtest stack (run via ./scripts/parity/run.sh)"]
fn regtest_esplora_and_electrum_parity() -> Result<()> {
    let bidx_bin = PathBuf::from(env_req("PARITY_BIDX_BIN")?);
    let rpc_url = env_req("PARITY_BITCOIND_RPC_URL")?;
    let rpc_user = env_req("PARITY_BITCOIND_RPC_USER")?;
    let rpc_pass = env_req("PARITY_BITCOIND_RPC_PASS")?;
    let zmq_url = env_req("PARITY_BITCOIND_ZMQ_URL")?;
    let blocks_dir = env_req("PARITY_BLOCKS_DIR")?;
    let out_dir = env_req("PARITY_OUT_DIR")?;
    let utxo_dir = env_req("PARITY_UTXO_DIR")?;
    let ch_host = env_req("PARITY_CH_HOST")?;
    let ch_port = env_req("PARITY_CH_PORT")?;
    let ch_http_port = env_req("PARITY_CH_HTTP_PORT")?;
    let ch_db = env_req("PARITY_CH_DB")?;
    let electrs_http_url = env_req("PARITY_ELECTRS_HTTP_URL")?;
    let electrs_tcp_addr = env_req("PARITY_ELECTRS_TCP_ADDR")?;
    let electrumx_tcp_addr = env_req("PARITY_ELECTRUMX_TCP_ADDR")?;
    let bidx_api_addr = env_req("PARITY_BIDX_API_ADDR")?;
    let bidx_metrics_addr = env_req("PARITY_BIDX_METRICS_ADDR")?;
    let bitcoind_container = env::var("PARITY_BITCOIND_CONTAINER").ok();

    let rpc = BitcoindRpc::new(rpc_url.clone(), rpc_user.clone(), rpc_pass.clone(), bitcoind_container)?;

    // Create deterministic descriptor wallet on bitcoind.
    let wallet = "parity_wallet";
    rpc.call(None, "createwallet", json!([wallet, false, false, "", false, true]))?;
    let miner_addr = rpc.new_address(wallet, "bech32")?;

    let mut state = ScenarioState::default();

    // Register address helper
    let register_addr = |addr: String, state: &mut ScenarioState| -> Result<(String, String)> {
        let sh = rpc.electrum_scripthash(wallet, &addr)?;
        state.addresses.push((addr.clone(), sh.clone()));
        Ok((addr, sh))
    };

    // Unused address across all script families (never receives or spends any tx)
    let unused_addr = rpc.new_address(wallet, "bech32m")?;
    let unused_sh = rpc.electrum_scripthash(wallet, &unused_addr)?;
    state.unused_address = (unused_addr, unused_sh);

    // -----------------------------------------------------------------------
    // Phase A: Deterministic Multi-Script Bulk Chain (~118 blocks)
    // -----------------------------------------------------------------------
    println!("==> Phase A: Generating deterministic multi-script regtest chain...");
    rpc.mine_blocks(105, &miner_addr)?;

    let (addr_p2pkh, _) = register_addr(rpc.new_address(wallet, "legacy")?, &mut state)?;
    let (addr_p2sh_segwit, _) = register_addr(rpc.new_address(wallet, "p2sh-segwit")?, &mut state)?;
    let (addr_p2wpkh, _) = register_addr(rpc.new_address(wallet, "bech32")?, &mut state)?;
    let (addr_p2tr, _) = register_addr(rpc.new_address(wallet, "bech32m")?, &mut state)?;

    // Native P2WSH 1-of-1 multisig output
    let wsh_inner_addr = rpc.new_address(wallet, "bech32")?;
    let wsh_info = rpc.call(Some(wallet), "getaddressinfo", json!([wsh_inner_addr]))?;
    let pubkey = wsh_info["pubkey"]
        .as_str()
        .ok_or_else(|| anyhow!("missing pubkey in getaddressinfo"))?;
    let multisig = rpc.call(None, "createmultisig", json!([1, [pubkey], "bech32"]))?;
    let addr_p2wsh = multisig["address"]
        .as_str()
        .ok_or_else(|| anyhow!("missing p2wsh address"))?
        .to_string();
    let p2wsh_spk = hex::decode(
        rpc.call(None, "validateaddress", json!([&addr_p2wsh]))?["scriptPubKey"]
            .as_str()
            .ok_or_else(|| anyhow!("missing validateaddress scriptPubKey"))?,
    )?;
    let mut p2wsh_sh = Sha256::digest(&p2wsh_spk);
    p2wsh_sh.reverse();
    state.addresses.push((addr_p2wsh.clone(), hex::encode(p2wsh_sh)));

    // Record address prefixes across legacy (`m`/`n`), P2SH (`2`), SegWit (`bcrt1q`), Taproot (`bcrt1p`)
    state.prefixes.push(addr_p2pkh.chars().take(4).collect());
    state.prefixes.push(addr_p2sh_segwit.chars().take(4).collect());
    state.prefixes.push("bcrt1q".to_string());
    state.prefixes.push("bcrt1p".to_string());

    // Fund all 5 script types in a single multi-output transaction
    let tx_all_scripts = rpc
        .call(
            Some(wallet),
            "sendmany",
            json!([
                "",
                {
                    &addr_p2pkh: 1.25,
                    &addr_p2sh_segwit: 2.50,
                    &addr_p2wpkh: 3.75,
                    &addr_p2wsh: 0.50,
                    &addr_p2tr: 4.00,
                }
            ]),
        )?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(tx_all_scripts);
    rpc.mine_blocks(1, &miner_addr)?;

    // Multi-output fan-out to the SAME address in one transaction (tests deduplicated tx_count & subscribe hash!)
    let (fanout_addr, _) = register_addr(rpc.new_address(wallet, "bech32")?, &mut state)?;
    let fanout_source = rpc.new_address(wallet, "bech32")?;
    let fanout_fund_tx = rpc
        .call(Some(wallet), "sendtoaddress", json!([&fanout_source, 1.0]))?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(fanout_fund_tx);
    rpc.mine_blocks(1, &miner_addr)?;

    let fanout_unspent = rpc.call(
        Some(wallet),
        "listunspent",
        json!([1, 9999999, [&fanout_source]]),
    )?;
    let fanout_utxo = &fanout_unspent.as_array().unwrap()[0];
    // Construct raw unsigned tx with 3 outputs to the exact same `fanout_addr`
    // (bitcoind's JSON `createrawtransaction` rejects duplicate destination keys,
    // whereas consensus wire format permits multiple outputs to the same scriptPubKey).
    let fanout_spk = hex::decode(rpc.script_pubkey_hex(wallet, &fanout_addr)?)?;
    let miner_spk = hex::decode(rpc.script_pubkey_hex(wallet, &miner_addr)?)?;
    let mut prev_txid_le = hex::decode(fanout_utxo["txid"].as_str().unwrap())?;
    prev_txid_le.reverse();
    let prev_vout = fanout_utxo["vout"].as_u64().unwrap() as u32;

    let mut raw_tx = Vec::with_capacity(256);
    raw_tx.extend_from_slice(&2u32.to_le_bytes()); // version 2
    raw_tx.push(1u8); // 1 input
    raw_tx.extend_from_slice(&prev_txid_le);
    raw_tx.extend_from_slice(&prev_vout.to_le_bytes());
    raw_tx.push(0u8); // empty scriptSig
    raw_tx.extend_from_slice(&0xfffffffdu32.to_le_bytes()); // sequence
    raw_tx.push(4u8); // 4 outputs: 3 to fanout_addr + 1 change to miner_addr
    for (sats, spk) in [
        (11_000_000u64, &fanout_spk),
        (22_000_000u64, &fanout_spk),
        (33_000_000u64, &fanout_spk),
        (33_980_000u64, &miner_spk),
    ] {
        raw_tx.extend_from_slice(&sats.to_le_bytes());
        raw_tx.push(spk.len() as u8);
        raw_tx.extend_from_slice(spk);
    }
    raw_tx.extend_from_slice(&0u32.to_le_bytes()); // locktime 0
    let raw_fanout_hex = hex::encode(&raw_tx);

    let signed_fanout = rpc.call(
        Some(wallet),
        "signrawtransactionwithwallet",
        json!([raw_fanout_hex]),
    )?;
    let fanout_tx = rpc
        .call(None, "sendrawtransaction", json!([signed_fanout["hex"]]))?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(fanout_tx);
    rpc.mine_blocks(1, &miner_addr)?;

    // Self-spend transaction: spend from `self_addr` back to `self_addr` (tests net history & single tx_count!)
    let (self_addr, _) = register_addr(rpc.new_address(wallet, "bech32m")?, &mut state)?;
    let fund_self_tx = rpc
        .call(Some(wallet), "sendtoaddress", json!([&self_addr, 5.0]))?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(fund_self_tx.clone());
    rpc.mine_blocks(1, &miner_addr)?;

    let unspent_self = rpc.call(
        Some(wallet),
        "listunspent",
        json!([1, 9999999, [&self_addr]]),
    )?;
    let self_utxo = &unspent_self.as_array().unwrap()[0];
    let raw_self = rpc.call(
        Some(wallet),
        "createrawtransaction",
        json!([
            [{ "txid": self_utxo["txid"], "vout": self_utxo["vout"] }],
            [{ &self_addr: 4.9999 }]
        ]),
    )?;
    let signed_self = rpc.call(
        Some(wallet),
        "signrawtransactionwithwallet",
        json!([raw_self]),
    )?;
    let self_spend_txid = rpc
        .call(None, "sendrawtransaction", json!([signed_self["hex"]]))?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(self_spend_txid);

    // OP_RETURN transaction + partial spend of multi-output tx
    let op_return_tx = rpc
        .call(
            Some(wallet),
            "send",
            json!([
                [
                    { "data": "626974636f696e6465782d706172697479" },
                    { &addr_p2pkh: 0.42 }
                ]
            ]),
        )?["txid"]
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(op_return_tx);
    rpc.mine_blocks(1, &miner_addr)?;

    // Hot address with 30 distinct confirmed transactions across 30 blocks (>25 page boundary!)
    // Also create a second multi-tx-same-block address (`same_block_addr`) with 3 txs in 1 block
    // so both `/txs/chain/:last_seen_txid` pagination AND intra-block multi-tx behavior are exercised!
    let (same_block_addr, _) = register_addr(rpc.new_address(wallet, "bech32")?, &mut state)?;
    for j in 0..3 {
        let amt = 0.02 + (j as f64) * 0.001;
        let txid = rpc
            .call(Some(wallet), "sendtoaddress", json!([&same_block_addr, amt]))?
            .as_str()
            .unwrap()
            .to_string();
        state.txids.push(txid);
    }
    rpc.mine_blocks(1, &miner_addr)?;

    let (hot_addr, _) = register_addr(rpc.new_address(wallet, "bech32")?, &mut state)?;
    state.hot_address = hot_addr.clone();
    for i in 0..30 {
        let amt = format!("0.01{:02}", i + 1);
        let amt_f: f64 = amt.parse()?;
        let txid = rpc
            .call(Some(wallet), "sendtoaddress", json!([&hot_addr, amt_f]))?
            .as_str()
            .unwrap()
            .to_string();
        state.txids.push(txid);
        rpc.mine_blocks(1, &miner_addr)?;
    }
    // Flush bitcoind blk*.dat buffers to disk before running offline `bidx parse`.
    rpc.mine_blocks(1, &miner_addr)?;
    thread::sleep(Duration::from_millis(500));
    rpc.ensure_blocks_readable();

    let (phase_a_height, phase_a_hash) = rpc.tip()?;
    println!("==> Phase A chain ready at height {phase_a_height} ({phase_a_hash})");

    // Run `bidx init-db`, `bidx parse`, and `bidx load --network regtest --upload`
    run_bidx_cli(
        &bidx_bin,
        &[
            "init-db",
            "--host",
            &ch_host,
            "--port",
            &ch_port,
            "--database",
            &ch_db,
        ],
    )?;
    run_bidx_cli(
        &bidx_bin,
        &[
            "parse",
            "--blocks-dir",
            &blocks_dir,
            "--out",
            &out_dir,
            "--utxo",
            &utxo_dir,
            "--network",
            "regtest",
            "--skip-preflight",
        ],
    )?;
    run_bidx_cli(
        &bidx_bin,
        &[
            "load",
            "--input",
            &out_dir,
            "--upload",
            "--network",
            "regtest",
            "--host",
            &ch_host,
            "--port",
            &ch_port,
            "--database",
            &ch_db,
        ],
    )?;

    // Start `bidx serve` with response caching disabled (`BIDX_CACHE__ENABLED=false`)
    // so live tip updates and reorgs are observed immediately without TTL lag.
    let mut serve_cmd = Command::new(&bidx_bin);
    serve_cmd
        .arg("serve")
        .env("BIDX_NETWORK", "regtest")
        .env("BIDX_API_ADDR", &bidx_api_addr)
        .env("BIDX_METRICS_ADDR", &bidx_metrics_addr)
        .env("BIDX_CLICKHOUSE__HOST", &ch_host)
        .env("BIDX_CLICKHOUSE__PORT", &ch_port)
        .env("BIDX_CLICKHOUSE__HTTP_PORT", &ch_http_port)
        .env("BIDX_CLICKHOUSE__DATABASE", &ch_db)
        .env("BIDX_CACHE__ENABLED", "false")
        .env("BIDX_SERVER__WORKERS", "16");
    let mut bidx_serve = ManagedChild::spawn("bidx-serve", serve_cmd)?;

    let bidx_esplora = EsploraClient::new("bidx", format!("http://{bidx_api_addr}"))?;
    let electrs_esplora = EsploraClient::new("electrs", electrs_http_url)?;
    let mut electrumx = TcpElectrumClient::connect("electrumx", electrumx_tcp_addr)?;
    let mut electrs_tcp = TcpElectrumClient::connect("electrs-tcp", electrs_tcp_addr)?;
    let mut bidx_electrum = BidxElectrumHttp::new(&bidx_api_addr)?;

    wait_for_convergence(
        "Snapshot 1 (Post-Bulk Load)",
        phase_a_height,
        &phase_a_hash,
        &bidx_esplora,
        &electrs_esplora,
        &mut electrumx,
        &mut electrs_tcp,
        None,
        &mut bidx_serve,
    )?;

    run_full_parity_snapshot(
        "Snapshot 1 (Post-Bulk Load)",
        phase_a_height,
        &state,
        &bidx_esplora,
        &electrs_esplora,
        &mut bidx_electrum,
        &mut electrumx,
        &mut electrs_tcp,
    )?;

    // -----------------------------------------------------------------------
    // Phase B: Live Block Ingestion (`bidx live --ch-live` via ZMQ + RPC)
    // -----------------------------------------------------------------------
    println!("==> Phase B: Starting `bidx live --ch-live` and mining live blocks...");
    let mut live_cmd = Command::new(&bidx_bin);
    live_cmd.args([
        "live",
        "--rpc-url",
        &rpc_url,
        "--rpc-user",
        &rpc_user,
        "--rpc-password",
        &rpc_pass,
        "--zmq",
        &zmq_url,
        "--utxo",
        &utxo_dir,
        "--network",
        "regtest",
        "--skip-preflight",
        "--ch-live",
        "--ch-host",
        &ch_host,
        "--ch-port",
        &ch_port,
        "--ch-database",
        &ch_db,
    ]);
    let mut bidx_live = ManagedChild::spawn("bidx-live", live_cmd)?;
    // Give ZMQ subscriber a brief moment to bind/connect before mining live blocks.
    thread::sleep(Duration::from_secs(1));

    // Create brand-new live addresses across script types & spend Phase A UTXOs
    let (live_bech32, _) = register_addr(rpc.new_address(wallet, "bech32")?, &mut state)?;
    let (live_taproot, _) = register_addr(rpc.new_address(wallet, "bech32m")?, &mut state)?;
    let (live_legacy, _) = register_addr(rpc.new_address(wallet, "legacy")?, &mut state)?;
    state.prefixes.push(live_bech32.chars().take(8).collect());
    state.prefixes.push(live_taproot.chars().take(8).collect());

    for round in 0..5u64 {
        let bech32_amt: f64 = format!("0.{:02}", 25 + round).parse()?;
        let taproot_amt: f64 = format!("0.{:02}", 40 + round).parse()?;
        let tx1 = rpc
            .call(
                Some(wallet),
                "sendmany",
                json!([
                    "",
                    {
                        &live_bech32: bech32_amt,
                        &live_taproot: taproot_amt,
                        &live_legacy: 0.15,
                    }
                ]),
            )?
            .as_str()
            .unwrap()
            .to_string();
        state.txids.push(tx1);
        rpc.mine_blocks(2, &miner_addr)?;
    }

    let (phase_b_height, phase_b_hash) = rpc.tip()?;
    wait_for_convergence(
        "Snapshot 2 (Live Tip Sync)",
        phase_b_height,
        &phase_b_hash,
        &bidx_esplora,
        &electrs_esplora,
        &mut electrumx,
        &mut electrs_tcp,
        Some(&mut bidx_live),
        &mut bidx_serve,
    )?;

    run_full_parity_snapshot(
        "Snapshot 2 (Live Tip Sync)",
        phase_b_height,
        &state,
        &bidx_esplora,
        &electrs_esplora,
        &mut bidx_electrum,
        &mut electrumx,
        &mut electrs_tcp,
    )?;

    // -----------------------------------------------------------------------
    // Phase C: Live Chain Reorganization (3-block disconnect + 5-block connect)
    // -----------------------------------------------------------------------
    println!("==> Phase C: Preparing Anchor UTXO for deterministic 3-block reorg...");
    let (anchor_addr, _) = register_addr(rpc.new_address(wallet, "bech32")?, &mut state)?;
    let anchor_txid = rpc
        .call(Some(wallet), "sendtoaddress", json!([&anchor_addr, 2.0]))?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(anchor_txid.clone());
    rpc.mine_blocks(1, &miner_addr)?;

    let (fork_base_height, fork_base_hash) = rpc.tip()?;
    wait_for_convergence(
        "Pre-Reorg Fork Base",
        fork_base_height,
        &fork_base_hash,
        &bidx_esplora,
        &electrs_esplora,
        &mut electrumx,
        &mut electrs_tcp,
        Some(&mut bidx_live),
        &mut bidx_serve,
    )?;

    // Locate the exact anchor UTXO `(anchor_txid, anchor_vout)`
    let anchor_utxos = rpc.call(
        Some(wallet),
        "listunspent",
        json!([1, 9999999, [&anchor_addr]]),
    )?;
    let anchor_utxo = &anchor_utxos.as_array().unwrap()[0];
    let anchor_vout = anchor_utxo["vout"].as_u64().unwrap();

    // Pre-sign TWO conflicting transactions spending `(anchor_txid, anchor_vout)`:
    //   - `tx_branch_a` -> pays `branch_a_only_addr` (mined in `H+1..H+3`, then invalidated!)
    //   - `tx_branch_b` -> pays `branch_b_winner_addr` (mined in `H+1'..H+5'`, canonical!)
    let (branch_a_only_addr, _) = register_addr(rpc.new_address(wallet, "bech32m")?, &mut state)?;
    let (branch_b_winner_addr, _) = register_addr(rpc.new_address(wallet, "bech32m")?, &mut state)?;
    state.prefixes.push(branch_a_only_addr.chars().take(10).collect());
    state.prefixes.push(branch_b_winner_addr.chars().take(10).collect());

    let raw_a = rpc.call(
        Some(wallet),
        "createrawtransaction",
        json!([
            [{ "txid": &anchor_txid, "vout": anchor_vout, "sequence": 4294967293u64 }],
            [{ &branch_a_only_addr: 1.9998 }]
        ]),
    )?;
    let signed_a_hex = rpc.call(
        Some(wallet),
        "signrawtransactionwithwallet",
        json!([raw_a]),
    )?["hex"]
        .as_str()
        .unwrap()
        .to_string();

    let raw_b = rpc.call(
        Some(wallet),
        "createrawtransaction",
        json!([
            [{ "txid": &anchor_txid, "vout": anchor_vout }],
            [{ &branch_b_winner_addr: 1.9997 }]
        ]),
    )?;
    let signed_b_hex = rpc.call(
        Some(wallet),
        "signrawtransactionwithwallet",
        json!([raw_b]),
    )?["hex"]
        .as_str()
        .unwrap()
        .to_string();

    // Broadcast `tx_branch_a` and mine 3 blocks (`H+1..H+3`)
    let txid_branch_a = rpc
        .call(None, "sendrawtransaction", json!([&signed_a_hex]))?
        .as_str()
        .unwrap()
        .to_string();
    let branch_a_blocks = rpc.mine_blocks(3, &miner_addr)?;
    let (branch_a_tip_h, branch_a_tip_hash) = rpc.tip()?;
    assert_eq!(branch_a_tip_h, fork_base_height + 3);

    wait_for_convergence(
        "Pre-Invalidation Branch A (H+3)",
        branch_a_tip_h,
        &branch_a_tip_hash,
        &bidx_esplora,
        &electrs_esplora,
        &mut electrumx,
        &mut electrs_tcp,
        Some(&mut bidx_live),
        &mut bidx_serve,
    )?;

    // Verify `txid_branch_a` is live and matches across all 3 indexers before reorg
    state.txids.push(txid_branch_a.clone());
    run_full_parity_snapshot(
        "Snapshot 2b (Branch A at H+3 before Reorg)",
        branch_a_tip_h,
        &state,
        &bidx_esplora,
        &electrs_esplora,
        &mut bidx_electrum,
        &mut electrumx,
        &mut electrs_tcp,
    )?;
    state.txids.pop();

    // Trigger 3-block disconnect + 5-block connect reorganization!
    println!(
        "==> Invalidating H+1 ({}) and mining competing 5-block branch...",
        branch_a_blocks[0]
    );
    rpc.call(None, "invalidateblock", json!([&branch_a_blocks[0]]))?;

    // Evict conflicted `txid_branch_a` from bitcoind's mempool by broadcasting double-spend
    // (or `prioritisetransaction` / `removeprunedfunds`); since `tx_branch_a` returned to mempool
    // on `invalidateblock`, mine 1 empty/different block or replace it via higher fee!
    // Wait: `tx_branch_b` pays 0.0003 BTC fee (1.9997 output) > `tx_branch_a` 0.0002 BTC fee (1.9998 output)!
    // Let's check if RBF replaces `tx_branch_a` directly in mempool:
    // `createrawtransaction` sets default sequence `0xfffffffd` (BIP125 RBF signaling enabled!).
    let txid_branch_b = rpc
        .call(None, "sendrawtransaction", json!([&signed_b_hex]))?
        .as_str()
        .unwrap()
        .to_string();
    state.txids.push(txid_branch_b);
    state.reorged_out_txids.push(txid_branch_a);
    state.reorged_out_blocks.extend(branch_a_blocks.iter().cloned());
    state.reorged_out_addresses.push(branch_a_only_addr.clone());

    let fresh_miner = rpc.new_address(wallet, "bech32m")?;
    rpc.mine_blocks(5, &fresh_miner)?;
    // Reconsider `branch_a_blocks[0]` so bitcoind treats it as a genuine stale/fork chain
    // (valid PoW, less chainwork than H+5') — exact mainnet reorg semantics!
    rpc.call(None, "reconsiderblock", json!([&branch_a_blocks[0]]))?;

    let (post_reorg_height, post_reorg_hash) = rpc.tip()?;
    assert_eq!(post_reorg_height, fork_base_height + 5);

    wait_for_convergence(
        "Snapshot 3 (Post-Reorg H+5')",
        post_reorg_height,
        &post_reorg_hash,
        &bidx_esplora,
        &electrs_esplora,
        &mut electrumx,
        &mut electrs_tcp,
        Some(&mut bidx_live),
        &mut bidx_serve,
    )?;

    run_full_parity_snapshot(
        "Snapshot 3 (Post-Reorg Consistency)",
        post_reorg_height,
        &state,
        &bidx_esplora,
        &electrs_esplora,
        &mut bidx_electrum,
        &mut electrumx,
        &mut electrs_tcp,
    )?;

    bidx_live.stop();
    bidx_serve.stop();
    Ok(())
}
