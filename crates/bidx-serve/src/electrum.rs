//! Electrum 1.4 JSON-RPC method handling aligned with `spesmilo/electrumx` and
//! `Blockstream/electrs`.
//!
//! Supports both confirmed ClickHouse chain queries and real-time in-memory
//! mempool queries (`blockchain.scripthash.get_mempool`, `get_balance` unconfirmed
//! delta, `get_history`, `listunspent`, `subscribe`, `mempool.get_fee_histogram`,
//! `blockchain.estimatefee`, `blockchain.transaction.get`, `broadcast`,
//! `get_merkle`, and `id_from_pos`).
//!
//! Scripthashes arrive in Electrum *display* order (reversed sha256) and are
//! resolved through `scripthash_map` (with fallback to live mempool outputs for
//! brand-new addresses that have not yet confirmed on chain). Valid 64-hex
//! scripthashes that have never appeared resolve cleanly to zero balance, empty
//! history / UTXO lists, and `null` subscription status.

use crate::config::Config;
use crate::store::{self, Store, StoreError};
use bidx_live::{Mempool, NodeClient, PrevoutLookup};
use rustc_hash::FxHashSet;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Maximum history / unspent rows fetched per Electrum call.
const ELECTRUM_ROW_CAP: u32 = 10_000;

/// A JSON-RPC error (code + message).
#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
}

impl RpcError {
    pub fn method_not_found(m: &str) -> Self {
        RpcError {
            code: -32601,
            message: format!("method not found: {m}"),
        }
    }
    pub fn invalid_params(m: &str) -> Self {
        RpcError {
            code: -32602,
            message: format!("invalid params: {m}"),
        }
    }
    pub fn internal(m: &str) -> Self {
        RpcError {
            code: -32603,
            message: format!("internal error: {m}"),
        }
    }
}

impl From<StoreError> for RpcError {
    fn from(e: StoreError) -> Self {
        RpcError::internal(&e.to_string())
    }
}

/// The Electrum surface.
pub struct Electrum<'a> {
    pub store: &'a Store,
    pub cfg: &'a Config,
    pub mempool: Option<&'a Mempool>,
    pub node: Option<&'a NodeClient>,
    pub utxo: Option<&'a dyn PrevoutLookup>,
}

impl<'a> Electrum<'a> {
    pub fn new(store: &'a Store, cfg: &'a Config) -> Self {
        Electrum {
            store,
            cfg,
            mempool: None,
            node: None,
            utxo: None,
        }
    }

    pub fn with_mempool(mut self, mempool: Option<&'a Mempool>) -> Self {
        self.mempool = mempool;
        self
    }

    pub fn with_node(mut self, node: Option<&'a NodeClient>) -> Self {
        self.node = node;
        self
    }

    pub fn with_utxo(mut self, utxo: Option<&'a dyn PrevoutLookup>) -> Self {
        self.utxo = utxo;
        self
    }

    /// Dispatch a JSON-RPC call. `params` is the JSON-RPC params value (array
    /// or object); positional params are read by index.
    pub fn handle(&self, method: &str, params: &Value) -> Result<Value, RpcError> {
        match method {
            "server.version" => Ok(json!(["bidx", "1.4"])),
            "server.banner" => Ok(json!("bitcoindex serving layer")),
            "server.features" => self.server_features(),
            "server.peers.subscribe" => Ok(json!([])),
            "server.donation_address" => Ok(json!("")),
            "server.ping" => Ok(Value::Null),
            "blockchain.headers.subscribe" => self.headers_subscribe(),
            "blockchain.block.header" => self.block_header(params),
            "blockchain.block.headers" => self.block_headers(params),
            "blockchain.scripthash.get_balance" => self.get_balance(params),
            "blockchain.scripthash.get_history" => self.get_history(params),
            "blockchain.scripthash.get_mempool" => self.get_mempool(params),
            "blockchain.scripthash.listunspent" => self.list_unspent(params),
            "blockchain.scripthash.subscribe" => self.subscribe(params),
            "blockchain.scripthash.unsubscribe" => self.unsubscribe(params),
            "blockchain.transaction.get" => self.transaction_get(params),
            "blockchain.transaction.broadcast" => self.transaction_broadcast(params),
            "blockchain.transaction.get_merkle" => self.transaction_get_merkle(params),
            "blockchain.transaction.id_from_pos" => self.transaction_id_from_pos(params),
            "blockchain.estimatefee" => self.estimate_fee(params),
            "blockchain.relayfee" => Ok(json!(0.00001)),
            "mempool.get_fee_histogram" => self.fee_histogram(),
            other => Err(RpcError::method_not_found(other)),
        }
    }

    fn server_features(&self) -> Result<Value, RpcError> {
        let genesis_hash = match self.store.block_by_height(0)? {
            Some(b) => store::reverse_hex(&b.hash)?,
            None => genesis_display_hex(self.cfg.network.to_core()).to_string(),
        };
        Ok(json!({
            "genesis_hash": genesis_hash,
            "hash_function": "sha256",
            "protocol_min": "1.4",
            "protocol_max": "1.4",
            "server_version": "bidx",
            "pruning": Value::Null,
        }))
    }

    /// Validate an Electrum scripthash param (display order, 64 hex chars) and
    /// resolve it via `scripthash_map` (falling back to live mempool outputs).
    /// Returns `Ok(None)` when the scripthash is valid 32-byte hex that has
    /// never appeared on chain or in the mempool.
    pub fn resolve(&self, params: &Value) -> Result<Option<(u8, [u8; 32])>, RpcError> {
        let sh = params
            .get(0)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("missing scripthash"))?;
        let lower = sh.to_ascii_lowercase();
        let raw =
            store::parse_hex32(&lower).map_err(|_| RpcError::invalid_params("bad scripthash"))?;
        let mut bytes = raw;
        bytes.reverse();
        if let Some(found) = self.store.resolve_scripthash(&bytes)? {
            return Ok(Some(found));
        }
        if let Some(mp) = self.mempool {
            if let Some(found) = mp.resolve_scripthash(&bytes) {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Parse and reverse a display-order scripthash string into forward wire `SHA256(scriptPubKey)`.
    pub fn parse_scripthash_param(params: &Value) -> Result<([u8; 32], String), RpcError> {
        let sh = params
            .get(0)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("missing scripthash"))?;
        let lower = sh.to_ascii_lowercase();
        let mut bytes =
            store::parse_hex32(&lower).map_err(|_| RpcError::invalid_params("bad scripthash"))?;
        bytes.reverse();
        Ok((bytes, lower))
    }

    pub fn headers_subscribe(&self) -> Result<Value, RpcError> {
        let h = self
            .store
            .tip_height()?
            .ok_or_else(|| RpcError::internal("no blocks indexed"))?;
        let block = self
            .store
            .block_by_height(h)?
            .ok_or_else(|| RpcError::internal("tip block missing"))?;
        Ok(json!({ "height": h, "hex": block.header_hex()? }))
    }

    fn block_header(&self, params: &Value) -> Result<Value, RpcError> {
        let height = params
            .get(0)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| RpcError::invalid_params("missing height"))? as u32;
        let cp_height = params.get(1).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let block = self
            .store
            .block_by_height(height)?
            .ok_or_else(|| RpcError::invalid_params("height out of range"))?;
        let hdr_hex = block.header_hex()?;
        if cp_height == 0 {
            return Ok(json!(hdr_hex));
        }
        if cp_height < height {
            return Err(RpcError::invalid_params("cp_height < height"));
        }
        // Build header merkle proof over `[0..=cp_height]` when `cp_height > 0`.
        let mut leaf_hashes: Vec<[u8; 32]> = Vec::with_capacity((cp_height + 1) as usize);
        for h in 0..=cp_height {
            let b = self
                .store
                .block_by_height(h)?
                .ok_or_else(|| RpcError::invalid_params("cp_height out of range"))?;
            let wire = store::parse_hex32(&b.hash)?;
            leaf_hashes.push(wire);
        }
        let (branch, root) = merkle_branch_and_root(&leaf_hashes, height as usize);
        Ok(json!({
            "header": hdr_hex,
            "root": display_hash(&root),
            "branch": branch,
        }))
    }

    fn block_headers(&self, params: &Value) -> Result<Value, RpcError> {
        let start = params.get(0).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let count = params.get(1).and_then(|v| v.as_u64()).unwrap_or(1) as u32;
        let cp_height = params.get(2).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let count = count.min(2016); // Electrum protocol cap
        let mut hex = String::with_capacity(count as usize * 160);
        let mut got = 0u32;
        for h in start..start.saturating_add(count) {
            let Some(b) = self.store.block_by_height(h)? else {
                break;
            };
            hex.push_str(&b.header_hex()?);
            got += 1;
        }
        if cp_height > 0 && got > 0 {
            let last_h = start + got - 1;
            if cp_height < last_h {
                return Err(RpcError::invalid_params("cp_height < start + count - 1"));
            }
            let mut leaf_hashes: Vec<[u8; 32]> = Vec::with_capacity((cp_height + 1) as usize);
            for h in 0..=cp_height {
                let b = self
                    .store
                    .block_by_height(h)?
                    .ok_or_else(|| RpcError::invalid_params("cp_height out of range"))?;
                leaf_hashes.push(store::parse_hex32(&b.hash)?);
            }
            let (branch, root) = merkle_branch_and_root(&leaf_hashes, last_h as usize);
            return Ok(json!({
                "count": got,
                "max": 2016,
                "hex": hex,
                "root": display_hash(&root),
                "branch": branch,
            }));
        }
        Ok(json!({ "count": got, "max": 2016, "hex": hex }))
    }

    fn get_balance(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!({ "confirmed": 0, "unconfirmed": 0 }));
        };
        let confirmed = match self.store.address_stats(&hash)? {
            Some(s) => s.funded_sum.saturating_sub(s.spent_sum),
            None => 0,
        };
        let unconfirmed = self
            .mempool
            .map(|mp| mp.address_unconfirmed_delta(&hash))
            .unwrap_or(0);
        Ok(json!({ "confirmed": confirmed, "unconfirmed": unconfirmed }))
    }

    fn get_history(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!([]));
        };
        let rows = self.store.address_history(&hash, ELECTRUM_ROW_CAP)?;
        let mut out: Vec<Value> = dedup_history(&rows)
            .into_iter()
            .map(|(disp, height)| json!({ "tx_hash": disp, "height": height }))
            .collect();
        if let Some(mp) = self.mempool {
            for item in mp.electrum_mempool(&hash) {
                out.push(json!({
                    "tx_hash": display_hash(&item.txid),
                    "height": item.height,
                    "fee": item.fee,
                }));
            }
        }
        Ok(json!(out))
    }

    fn get_mempool(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!([]));
        };
        let Some(mp) = self.mempool else {
            return Ok(json!([]));
        };
        let out: Vec<Value> = mp
            .electrum_mempool(&hash)
            .into_iter()
            .map(|item| {
                json!({
                    "tx_hash": display_hash(&item.txid),
                    "height": item.height,
                    "fee": item.fee,
                })
            })
            .collect();
        Ok(json!(out))
    }

    fn list_unspent(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(json!([]));
        };
        let rows = self.store.address_utxos(&hash, ELECTRUM_ROW_CAP)?;
        let mut out: Vec<Value> = Vec::with_capacity(rows.len());
        for u in &rows {
            if let Some(mp) = self.mempool {
                if let Ok(txid_wire) = store::parse_hex32(&u.txid) {
                    if mp.outpoint_spend(&txid_wire, u.output_index).is_some() {
                        continue;
                    }
                }
            }
            out.push(json!({
                "tx_hash": store::reverse_hex(&u.txid).unwrap_or_else(|_| u.txid.clone()),
                "tx_pos": u.output_index,
                "height": u.height,
                "value": u.value_sat,
            }));
        }
        if let Some(mp) = self.mempool {
            for mu in mp.address_unspent_outputs(&hash) {
                out.push(json!({
                    "tx_hash": display_hash(&mu.txid),
                    "tx_pos": mu.vout,
                    "height": 0,
                    "value": mu.value_sat,
                }));
            }
        }
        Ok(json!(out))
    }

    /// `blockchain.scripthash.subscribe` returns the current status hash (or
    /// `null` when the scripthash has no confirmed or mempool history).
    /// Computed per Electrum 1.4: `sha256(concat("{tx_hash}:{height}:" for each
    /// confirmed tx in ascending `(height, tx_index)` order followed by mempool
    /// entries `{tx_hash}:{0|-1}:"))`.
    pub fn subscribe(&self, params: &Value) -> Result<Value, RpcError> {
        let Some((_, hash)) = self.resolve(params)? else {
            return Ok(Value::Null);
        };
        self.status_for_address_hash(&hash)
    }

    pub fn status_for_address_hash(&self, hash: &[u8; 32]) -> Result<Value, RpcError> {
        let rows = self.store.address_history(hash, ELECTRUM_ROW_CAP)?;
        let mp_items = self
            .mempool
            .map(|mp| mp.electrum_mempool(hash))
            .unwrap_or_default();
        Ok(match scripthash_status_with_mempool(&rows, &mp_items) {
            Some(s) => json!(s),
            None => Value::Null,
        })
    }

    fn unsubscribe(&self, params: &Value) -> Result<Value, RpcError> {
        let _ = Self::parse_scripthash_param(params)?;
        Ok(json!(true))
    }

    fn estimate_fee(&self, params: &Value) -> Result<Value, RpcError> {
        let target = params
            .get(0)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| RpcError::invalid_params("missing confirmation target"))?
            as u32;
        if target == 0 {
            return Err(RpcError::invalid_params("target must be >= 1"));
        }
        let Some(mp) = self.mempool else {
            return Ok(json!(-1));
        };
        let sat_vb = mp.estimate_fee_sat_vb(target);
        // Convert `sat/vB` to `BTC/kvB` (`sat/vB * 1000 / 100_000_000 = sat/vB / 100_000`).
        let btc_kvb = ((sat_vb / 100_000.0) * 1e8).round() / 1e8;
        Ok(json!(btc_kvb))
    }

    fn fee_histogram(&self) -> Result<Value, RpcError> {
        let Some(mp) = self.mempool else {
            return Ok(json!([]));
        };
        let hist: Vec<Value> = mp
            .fee_histogram()
            .into_iter()
            .map(|(rate, vsize)| json!([rate, vsize]))
            .collect();
        Ok(json!(hist))
    }

    fn transaction_get(&self, params: &Value) -> Result<Value, RpcError> {
        let txid_disp = params
            .get(0)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("missing tx_hash"))?;
        let verbose = params.get(1).and_then(|v| v.as_bool()).unwrap_or(false);
        let wire = parse_display_txid(txid_disp)?;

        let raw_opt = if let Some(mp) = self.mempool.and_then(|m| m.get_tx(&wire)) {
            Some(mp.raw)
        } else if let Some(node) = self.node {
            match node.get_raw_transaction(&bidx_core::Hash32(wire)) {
                Ok(raw) => Some(raw),
                Err(bidx_live::RpcError::Rpc { code: -5, .. }) => None,
                Err(e) => return Err(RpcError::internal(&e.to_string())),
            }
        } else {
            None
        };

        let Some(raw) = raw_opt else {
            return Err(RpcError::invalid_params("unknown transaction"));
        };
        let raw_hex = store::to_hex(&raw);
        if !verbose {
            return Ok(json!(raw_hex));
        }

        // Verbose response: enrich with confirmation metadata if mined.
        let mut obj = serde_json::Map::new();
        obj.insert("txid".into(), json!(txid_disp.to_ascii_lowercase()));
        obj.insert("hex".into(), json!(raw_hex));
        if let Some(tx_row) = self.store.tx(&wire)? {
            obj.insert("version".into(), json!(tx_row.version));
            obj.insert("locktime".into(), json!(tx_row.locktime));
            obj.insert("size".into(), json!(tx_row.size));
            obj.insert("vsize".into(), json!(tx_row.weight.div_ceil(4)));
            obj.insert("weight".into(), json!(tx_row.weight));
            if let Some(b) = self.store.block_by_height(tx_row.height)? {
                let tip = self.store.tip_height()?.unwrap_or(tx_row.height);
                let confs = tip.saturating_sub(tx_row.height) + 1;
                obj.insert("blockhash".into(), json!(store::reverse_hex(&b.hash)?));
                obj.insert("confirmations".into(), json!(confs));
                obj.insert("time".into(), json!(b.time));
                obj.insert("blocktime".into(), json!(b.time));
            }
        } else if let Some(mtx) = self.mempool.and_then(|m| m.get_tx(&wire)) {
            obj.insert("version".into(), json!(mtx.version));
            obj.insert("locktime".into(), json!(mtx.locktime));
            obj.insert("size".into(), json!(mtx.size));
            obj.insert("vsize".into(), json!(mtx.vsize));
            obj.insert("weight".into(), json!(mtx.weight));
            obj.insert("confirmations".into(), json!(0));
        }
        Ok(Value::Object(obj))
    }

    fn transaction_broadcast(&self, params: &Value) -> Result<Value, RpcError> {
        let raw_hex = params
            .get(0)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("missing raw_tx hex"))?;
        let trimmed = raw_hex.trim();
        if trimmed.is_empty()
            || trimmed.len() % 2 != 0
            || !trimmed.chars().all(|c| c.is_ascii_hexdigit())
        {
            return Err(RpcError::invalid_params("invalid raw_tx hex"));
        }
        let Ok(raw_bytes) = store::hex_to_bytes(trimmed) else {
            return Err(RpcError::invalid_params("invalid raw_tx hex")); // coverage-exempt — guarded by even-len + is_ascii_hexdigit above
        };
        let Some(node) = self.node else {
            return Err(RpcError::internal(
                "broadcast unavailable: no Bitcoin Core RPC configured",
            ));
        };
        match node.send_raw_transaction(trimmed) {
            Ok(txid_disp) => {
                if let (Some(mp), Some(utxo)) = (self.mempool, self.utxo) {
                    let _ = mp.insert_raw_tx(&raw_bytes, utxo);
                }
                Ok(json!(txid_disp))
            }
            Err(bidx_live::RpcError::Rpc { message, .. }) => {
                Err(RpcError::invalid_params(&message))
            }
            Err(e) => Err(RpcError::internal(&e.to_string())),
        }
    }

    fn transaction_get_merkle(&self, params: &Value) -> Result<Value, RpcError> {
        let txid_disp = params
            .get(0)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("missing tx_hash"))?;
        let height = params
            .get(1)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| RpcError::invalid_params("missing height"))? as u32;
        let target_wire = parse_display_txid(txid_disp)?;
        let tx_rows = self.store.block_txids(height)?;
        if tx_rows.is_empty() {
            return Err(RpcError::invalid_params("block height not found"));
        }
        let mut leaves = Vec::with_capacity(tx_rows.len());
        let mut pos_opt = None;
        for (idx, r) in tx_rows.iter().enumerate() {
            let w = store::parse_hex32(&r.txid)?;
            if w == target_wire {
                pos_opt = Some(idx);
            }
            leaves.push(w);
        }
        let Some(pos) = pos_opt else {
            return Err(RpcError::invalid_params("transaction not in block at height"));
        };
        let (branch, _) = merkle_branch_and_root(&leaves, pos);
        Ok(json!({
            "block_height": height,
            "merkle": branch,
            "pos": pos,
        }))
    }

    fn transaction_id_from_pos(&self, params: &Value) -> Result<Value, RpcError> {
        let height = params
            .get(0)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| RpcError::invalid_params("missing height"))? as u32;
        let tx_pos = params
            .get(1)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| RpcError::invalid_params("missing tx_pos"))? as u32;
        let merkle = params.get(2).and_then(|v| v.as_bool()).unwrap_or(false);

        if !merkle {
            let Some(wire_hex) = self.store.txid_at(height, tx_pos)? else {
                return Err(RpcError::invalid_params("transaction position out of range"));
            };
            return Ok(json!(store::reverse_hex(&wire_hex)?));
        }

        let tx_rows = self.store.block_txids(height)?;
        if (tx_pos as usize) >= tx_rows.len() {
            return Err(RpcError::invalid_params("transaction position out of range"));
        }
        let mut leaves = Vec::with_capacity(tx_rows.len());
        for r in &tx_rows {
            leaves.push(store::parse_hex32(&r.txid)?);
        }
        let tx_hash_disp = display_hash(&leaves[tx_pos as usize]);
        let (branch, _) = merkle_branch_and_root(&leaves, tx_pos as usize);
        Ok(json!({
            "tx_hash": tx_hash_disp,
            "merkle": branch,
        }))
    }
}

fn parse_display_txid(txid_disp: &str) -> Result<[u8; 32], RpcError> {
    let lower = txid_disp.to_ascii_lowercase();
    let mut raw =
        store::parse_hex32(&lower).map_err(|_| RpcError::invalid_params("bad tx_hash"))?;
    raw.reverse();
    Ok(raw)
}

fn display_hash(wire: &[u8; 32]) -> String {
    let mut rev = *wire;
    rev.reverse();
    store::to_hex(&rev)
}

fn genesis_display_hex(net: bidx_core::Network) -> &'static str {
    match net {
        bidx_core::Network::Mainnet => {
            "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
        }
        bidx_core::Network::Testnet3 => {
            "000000000933ea01ad0ee984209779baaec3ced90fa3f408719526f8d77f4943"
        }
        bidx_core::Network::Testnet4 => {
            "00000000da84f2bafbbc53dee25a72ae507ff4914b867c565be350b0da8bf043"
        }
        bidx_core::Network::Signet => {
            "00000008819873e925422c1ff0f99f7cc9bbb232af63a077a480a3633bee1ef6"
        }
        bidx_core::Network::Regtest => {
            "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206"
        }
    }
}

/// Compute Bitcoin's double-SHA256 Merkle branch (display-order hex siblings)
/// and Merkle root (wire-order `[u8; 32]`) for leaf `pos` in `leaves`.
pub fn merkle_branch_and_root(leaves: &[[u8; 32]], mut pos: usize) -> (Vec<String>, [u8; 32]) {
    if leaves.is_empty() {
        return (Vec::new(), [0u8; 32]);
    }
    let mut level: Vec<[u8; 32]> = leaves.to_vec();
    let mut branch = Vec::new();
    while level.len() > 1 {
        if level.len() % 2 == 1 {
            let last = *level.last().unwrap_or(&[0u8; 32]);
            level.push(last);
        }
        let sibling_idx = pos ^ 1;
        branch.push(display_hash(&level[sibling_idx]));
        let mut next = Vec::with_capacity(level.len() / 2);
        for pair in level.chunks_exact(2) {
            let mut h1 = Sha256::new();
            h1.update(pair[0]);
            h1.update(pair[1]);
            let d1 = h1.finalize();
            let d2 = Sha256::digest(d1);
            let mut parent = [0u8; 32];
            parent.copy_from_slice(&d2);
            next.push(parent);
        }
        level = next;
        pos /= 2;
    }
    (branch, level[0])
}

/// Deduplicate history rows by `txid`, preserving ascending `(height, tx_index)`
/// confirmation order as returned by `Store::address_history`.
fn dedup_history(rows: &[store::HistoryRow]) -> Vec<(String, u32)> {
    let mut seen = FxHashSet::default();
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let disp = store::reverse_hex(&r.txid).unwrap_or_else(|_| r.txid.clone());
        if seen.insert(disp.clone()) {
            out.push((disp, r.height));
        }
    }
    out
}

/// Compute the Electrum status hash over confirmed history rows + unconfirmed
/// mempool items. Returns `None` when both are empty.
pub fn scripthash_status_with_mempool(
    rows: &[store::HistoryRow],
    mempool_items: &[bidx_live::ElectrumMempoolItem],
) -> Option<String> {
    let deduped = dedup_history(rows);
    if deduped.is_empty() && mempool_items.is_empty() {
        return None;
    }
    let mut hasher = Sha256::new();
    let mut line = String::with_capacity(80);
    for (disp, height) in deduped {
        line.clear();
        use std::fmt::Write as _;
        let _ = write!(&mut line, "{disp}:{height}:");
        hasher.update(line.as_bytes());
    }
    for item in mempool_items {
        line.clear();
        let disp = display_hash(&item.txid);
        use std::fmt::Write as _;
        let _ = write!(&mut line, "{disp}:{}:", item.height);
        hasher.update(line.as_bytes());
    }
    Some(store::to_hex(&hasher.finalize()))
}

#[cfg(test)]
fn scripthash_status(rows: &[store::HistoryRow]) -> Option<String> {
    scripthash_status_with_mempool(rows, &[])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{hex64, store, wire};

    fn cfg() -> &'static Config {
        Box::leak(Box::new(Config::default()))
    }

    fn scripthash_setup() -> (Store, std::sync::Arc<crate::testutil::RouteMock>) {
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        store(
            &[("FROM bitcoin.scripthash_map", &map)],
            r#"{"data":[],"rows":0}"#,
        )
    }

    #[test]
    fn server_methods() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        assert_eq!(
            e.handle("server.version", &json!([])).unwrap(),
            json!(["bidx", "1.4"])
        );
        assert_eq!(
            e.handle("server.banner", &json!([])).unwrap(),
            json!("bitcoindex serving layer")
        );
        assert_eq!(e.handle("server.ping", &json!([])).unwrap(), Value::Null);
        assert_eq!(
            e.handle("blockchain.estimatefee", &json!([2])).unwrap(),
            json!(-1)
        );
        assert_eq!(
            e.handle("blockchain.relayfee", &json!([])).unwrap(),
            json!(0.00001)
        );
        assert_eq!(
            e.handle("mempool.get_fee_histogram", &json!([])).unwrap(),
            json!([])
        );
        assert!(e.handle("bogus.method", &json!([])).is_err());
    }

    #[test]
    fn headers_subscribe_and_block_header() {
        let disp = hex64(0xaa);
        let block = format!(
            r#"{{"data":[{{"height":800000,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0)),
            wire(&hex64(0))
        );
        let (s, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":800000}],"rows":1}"#),
                ("WHERE height = 999999", r#"{"data":[],"rows":0}"#),
                ("FROM bitcoin.blocks", &block),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());

        let r = e
            .handle("blockchain.headers.subscribe", &json!([]))
            .unwrap();
        assert_eq!(r["height"], 800000);
        assert_eq!(r["hex"].as_str().unwrap().len(), 160);

        let r = e
            .handle("blockchain.block.header", &json!([800000]))
            .unwrap();
        assert_eq!(r.as_str().unwrap().len(), 160);

        // Missing height param & out-of-range height.
        assert!(e.handle("blockchain.block.header", &json!([])).is_err());
        assert!(e
            .handle("blockchain.block.header", &json!([999999]))
            .is_err());

        // Empty DB / missing tip block → internal error.
        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        assert!(Electrum::new(&s_empty, cfg())
            .handle("blockchain.headers.subscribe", &json!([]))
            .is_err());
        let (s_missing_tip, _) = store(
            &[("max(height)", r#"{"data":[{"height":1}],"rows":1}"#)],
            r#"{"data":[],"rows":0}"#,
        );
        assert!(Electrum::new(&s_missing_tip, cfg())
            .handle("blockchain.headers.subscribe", &json!([]))
            .is_err());
    }

    #[test]
    fn block_headers_range_and_cap() {
        let mk = |h: u32| {
            format!(
                r#"{{"data":[{{"height":{},"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
                h,
                wire(&hex64(0xaa)),
                wire(&hex64(0)),
                wire(&hex64(0))
            )
        };
        let (s, _) = store(
            &[
                ("WHERE height = 10", &mk(10)),
                ("WHERE height = 11", &mk(11)),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.block.headers", &json!([10, 5]))
            .unwrap();
        assert_eq!(r["count"], 2, "stops at the first missing height");
        assert_eq!(r["hex"].as_str().unwrap().len(), 320);
        assert_eq!(r["max"], 2016);
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        let r = e.handle("blockchain.block.headers", &json!([])).unwrap();
        assert_eq!(r["count"], 0);
    }

    #[test]
    fn get_balance_and_history_and_unspent() {
        let stats = r#"{"data":[{"funded_count":2,"funded_sum":10000,"spent_count":1,"spent_sum":4000,"history_count":3}],"rows":1}"#;
        let hist = format!(
            r#"{{"data":[{{"txid":"{}","height":50,"tx_index":0,"value_sat":6000,"kind":0}},{{"txid":"{}","height":50,"tx_index":0,"value_sat":-1000,"kind":1}},{{"txid":"{}","height":60,"tx_index":1,"value_sat":-1000,"kind":1}}],"rows":3}}"#,
            wire(&hex64(0xaa)),
            wire(&hex64(0xaa)),
            wire(&hex64(0xbb))
        );
        let utxos = format!(
            r#"{{"data":[{{"txid":"{}","output_index":2,"value_sat":"6000","height":50,"tx_index":0,"block_hash":"","block_time":0}}],"rows":1}}"#,
            wire(&hex64(0xaa))
        );
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        let (s, _) = store(
            &[
                ("FROM bitcoin.scripthash_map", &map),
                ("FROM bitcoin.address_stats", stats),
                ("FROM bitcoin.address_history", &hist),
                ("utxos_by_address", &utxos),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        let sh = hex64(0x55);

        let r = e
            .handle("blockchain.scripthash.get_balance", &json!([sh]))
            .unwrap();
        assert_eq!(r["confirmed"], 6000);
        assert_eq!(r["unconfirmed"], 0);

        let r = e
            .handle("blockchain.scripthash.get_history", &json!([sh]))
            .unwrap();
        let arr = r.as_array().unwrap();
        assert_eq!(arr.len(), 2, "duplicate txid in self-spend must be deduplicated");
        assert_eq!(arr[0]["tx_hash"], hex64(0xaa));
        assert_eq!(arr[0]["height"], 50);
        assert_eq!(arr[1]["tx_hash"], hex64(0xbb));
        assert_eq!(arr[1]["height"], 60);

        let r = e
            .handle("blockchain.scripthash.listunspent", &json!([sh]))
            .unwrap();
        assert_eq!(r[0]["tx_hash"], hex64(0xaa));
        assert_eq!(r[0]["tx_pos"], 2);
        assert_eq!(r[0]["value"], 6000);

        let r = e
            .handle("blockchain.scripthash.get_mempool", &json!([sh]))
            .unwrap();
        assert_eq!(r, json!([]));
    }

    #[test]
    fn get_balance_returns_zero_for_address_with_no_stats() {
        let (s, _) = scripthash_setup();
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.scripthash.get_balance", &json!([hex64(0x55)]))
            .unwrap();
        assert_eq!(r["confirmed"], 0);
        assert_eq!(r["unconfirmed"], 0);
    }

    #[test]
    fn unused_scripthash_returns_zero_empty_and_null_not_error() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        let unused = hex64(0x99);
        assert_eq!(
            e.handle("blockchain.scripthash.get_balance", &json!([unused]))
                .unwrap(),
            json!({ "confirmed": 0, "unconfirmed": 0 })
        );
        assert_eq!(
            e.handle("blockchain.scripthash.get_history", &json!([unused]))
                .unwrap(),
            json!([])
        );
        assert_eq!(
            e.handle("blockchain.scripthash.listunspent", &json!([unused]))
                .unwrap(),
            json!([])
        );
        assert_eq!(
            e.handle("blockchain.scripthash.get_mempool", &json!([unused]))
                .unwrap(),
            json!([])
        );
        assert_eq!(
            e.handle("blockchain.scripthash.subscribe", &json!([unused]))
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn subscribe_returns_deduped_status_hash_and_null_when_empty() {
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        // Self-spend: two rows with the same txid in the same block!
        let hist = format!(
            r#"{{"data":[{{"txid":"{}","height":50,"tx_index":0,"value_sat":6000,"kind":0}},{{"txid":"{}","height":50,"tx_index":0,"value_sat":-6000,"kind":1}}],"rows":2}}"#,
            wire(&hex64(0xaa)),
            wire(&hex64(0xaa))
        );
        let (s, _) = store(
            &[
                ("FROM bitcoin.scripthash_map", &map),
                ("FROM bitcoin.address_history", &hist),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.scripthash.subscribe", &json!([hex64(0x55)]))
            .unwrap();
        let mut expected_hasher = Sha256::new();
        expected_hasher.update(format!("{}:50:", hex64(0xaa)).as_bytes());
        let expected = store::to_hex(&expected_hasher.finalize());
        assert_eq!(r, json!(expected));

        // Empty history → null.
        let (s, _) = scripthash_setup();
        let e = Electrum::new(&s, cfg());
        let r = e
            .handle("blockchain.scripthash.subscribe", &json!([hex64(0x55)]))
            .unwrap();
        assert_eq!(r, Value::Null);
    }

    #[test]
    fn status_hash_matches_electrum_algorithm_and_tolerates_raw_txid() {
        let rows = vec![store::HistoryRow {
            txid: store::to_hex(&hex_decode(&wire(&hex64(0xaa)))),
            height: 50,
            tx_index: 0,
            value_sat: 1,
            kind: 0,
        }];
        let status = scripthash_status(&rows).unwrap();
        let mut h = Sha256::new();
        h.update(format!("{}:50:", hex64(0xaa)).as_bytes());
        let expect = store::to_hex(&h.finalize());
        assert_eq!(status, expect);
        assert_eq!(scripthash_status(&[]), None);

        // Fallback branch when stored txid is non-hex.
        let raw_rows = vec![store::HistoryRow {
            txid: "zz".into(),
            height: 1,
            tx_index: 0,
            value_sat: 1,
            kind: 0,
        }];
        assert!(scripthash_status(&raw_rows).is_some());
    }

    #[test]
    fn invalid_scripthash_params_and_store_errors() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Electrum::new(&s, cfg());
        // Missing param.
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!([]))
            .is_err());
        // Non-hex param.
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!(["zz"]))
            .is_err());
        // Wrong length hex (not 32 bytes).
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!(["abcd"]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.get_mempool", &json!(["abcd"]))
            .is_err());

        // Store errors propagate as -32603 internal error.
        struct Failing;
        impl crate::store::Transport for Failing {
            fn query(&self, _: &str) -> Result<String, StoreError> {
                Err(StoreError::Transport("down".into()))
            }
        }
        let s_fail = Store::new(Box::new(Failing), "bitcoin");
        let e_fail = Electrum::new(&s_fail, cfg());
        let sh = hex64(0x55);
        assert_eq!(
            e_fail
                .handle("blockchain.headers.subscribe", &json!([]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.block.header", &json!([0]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.block.headers", &json!([0, 1]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.get_balance", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.get_history", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.listunspent", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
        assert_eq!(
            e_fail
                .handle("blockchain.scripthash.subscribe", &json!([sh]))
                .unwrap_err()
                .code,
            -32603
        );
    }

    #[test]
    fn malformed_stored_header_and_utxo_txid_fallback() {
        let bad_block = r#"{"data":[{"height":0,"hash":"zz","prev_hash":"zz","merkle_root":"zz","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}],"rows":1}"#;
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        let bad_utxos = r#"{"data":[{"txid":"zz","output_index":0,"value_sat":"10","height":1,"tx_index":0,"block_hash":"","block_time":0}],"rows":1}"#;
        let (s, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":0}],"rows":1}"#),
                ("FROM bitcoin.blocks", bad_block),
                ("FROM bitcoin.scripthash_map", &map),
                ("utxos_by_address", bad_utxos),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Electrum::new(&s, cfg());
        assert!(e.handle("blockchain.headers.subscribe", &json!([])).is_err());
        assert!(e.handle("blockchain.block.header", &json!([0])).is_err());
        assert!(e.handle("blockchain.block.headers", &json!([0, 1])).is_err());
        let r = e
            .handle("blockchain.scripthash.listunspent", &json!([hex64(0x55)]))
            .unwrap();
        assert_eq!(r[0]["tx_hash"], "zz");
    }

    #[test]
    fn secondary_query_errors_on_resolved_scripthash() {
        let map = format!(
            r#"{{"data":[{{"script_type":2,"address_hash":"{}"}}],"rows":1}}"#,
            hex64(0x11)
        );
        struct FailAfterResolve {
            map: String,
        }
        impl crate::store::Transport for FailAfterResolve {
            fn query(&self, sql: &str) -> Result<String, StoreError> {
                if sql.contains("scripthash_map") {
                    Ok(self.map.clone())
                } else {
                    Err(StoreError::Transport("secondary down".into()))
                }
            }
        }
        let s = Store::new(Box::new(FailAfterResolve { map }), "bitcoin");
        let e = Electrum::new(&s, cfg());
        let sh = hex64(0x55);
        assert!(e
            .handle("blockchain.scripthash.get_balance", &json!([sh]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.get_history", &json!([sh]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.listunspent", &json!([sh]))
            .is_err());
        assert!(e
            .handle("blockchain.scripthash.subscribe", &json!([sh]))
            .is_err());
    }

    #[test]
    fn error_codes_and_messages() {
        assert_eq!(RpcError::method_not_found("x").code, -32601);
        assert_eq!(RpcError::invalid_params("x").code, -32602);
        assert_eq!(RpcError::internal("x").code, -32603);
        let e: RpcError = StoreError::Transport("boom".into()).into();
        assert_eq!(e.code, -32603);
        assert!(e.message.contains("boom"));
    }

    fn hex_decode(s: &str) -> Vec<u8> {
        store::hex_to_bytes(s).unwrap()
    }
}
