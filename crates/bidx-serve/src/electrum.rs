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
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Maximum history / unspent rows fetched per Electrum call.
pub const ELECTRUM_ROW_CAP: u32 = 10_000;

/// Oldest and newest Electrum protocol versions this server implements.
pub const PROTOCOL_MIN: &str = "1.4";
pub const PROTOCOL_MAX: &str = "1.4";

/// Product token reported in `server.version` / `server.features`.
pub const SERVER_NAME: &str = "bidx";

/// `bidx <package version>` from the build's `CARGO_PKG_VERSION`.
pub fn server_software_version() -> String {
    format!("{SERVER_NAME} {}", env!("CARGO_PKG_VERSION"))
}

/// Batch execution outcome: optional response id plus either the method
/// result or a `(id, error)` pair.
pub type BatchOutcome =
    (Option<Value>, Result<(String, [u8; 32], String, Value), (Value, RpcError)>);

/// `(forward scripthash, subscription status hash)`.
pub type ScriptHashStatus = ([u8; 32], Option<String>);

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
    pub raw_chain: Option<&'a crate::raw_chain::RawChainReader>,
    pub headers: Option<&'a crate::headers_table::DenseHeaderTable>,
    pub txid_cache: Option<&'a crate::headers_table::BlockTxidCache>,
}

impl<'a> Electrum<'a> {
    pub fn new(store: &'a Store, cfg: &'a Config) -> Self {
        Electrum {
            store,
            cfg,
            mempool: None,
            node: None,
            utxo: None,
            raw_chain: None,
            headers: None,
            txid_cache: None,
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

    pub fn with_raw_chain(
        mut self,
        raw_chain: Option<&'a crate::raw_chain::RawChainReader>,
    ) -> Self {
        self.raw_chain = raw_chain;
        self
    }

    pub fn with_headers(
        mut self,
        headers: Option<&'a crate::headers_table::DenseHeaderTable>,
    ) -> Self {
        self.headers = headers;
        self
    }

    pub fn with_txid_cache(
        mut self,
        txid_cache: Option<&'a crate::headers_table::BlockTxidCache>,
    ) -> Self {
        self.txid_cache = txid_cache;
        self
    }

    /// Dispatch a JSON-RPC call. `params` is the JSON-RPC params value (array
    /// or object); positional params are read by index.
    pub fn handle(&self, method: &str, params: &Value) -> Result<Value, RpcError> {
        match method {
            "server.version" => self.server_version(params),
            "server.banner" => Ok(json!(self.server_banner())),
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

    fn server_version(&self, params: &Value) -> Result<Value, RpcError> {
        // Electrum 1.4 clients send `[client_name, protocol_version]` and the
        // server must reply with its own `[software, protocol]` pair. The
        // client-requested protocol is echoed back when it is within our
        // supported range so 1.4 clients keep their negotiated behavior.
        let requested = params
            .get(1)
            .and_then(|v| v.as_str())
            .unwrap_or(PROTOCOL_MAX);
        let negotiated = if requested == PROTOCOL_MIN || requested == PROTOCOL_MAX {
            requested
        } else {
            PROTOCOL_MAX
        };
        Ok(json!([server_software_version(), negotiated]))
    }

    fn server_banner(&self) -> String {
        format!(
            "bitcoindex serving layer ({} {}, protocol {}..={})",
            SERVER_NAME,
            env!("CARGO_PKG_VERSION"),
            PROTOCOL_MIN,
            PROTOCOL_MAX
        )
    }

    fn server_features(&self) -> Result<Value, RpcError> {
        let genesis_hash = if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            match ht.hash_at(0) {
                Some(w) => display_hash(&w),
                None => genesis_display_hex(self.cfg.network.to_core()).to_string(),
            }
        } else {
            match self.store.block_by_height(0)? {
                Some(b) => store::reverse_hex(&b.hash)?,
                None => genesis_display_hex(self.cfg.network.to_core()).to_string(),
            }
        };
        let es: &crate::config::ElectrumServerConfig = &self.cfg.electrum_server;
        let host = es.host.as_deref().unwrap_or("localhost");
        let mut hosts = serde_json::Map::new();
        if let Some(addr) = &es.tcp_addr {
            hosts.insert(
                host.to_string(),
                json!({ "tcp_port": port_of(addr).unwrap_or(50001) }),
            );
        }
        if let Some(addr) = &es.tls_addr {
            hosts.insert(
                host.to_string(),
                json!({
                    "tcp_port": port_of(es.tcp_addr.as_deref().unwrap_or(addr)).unwrap_or(50001),
                    "ssl_port": port_of(addr).unwrap_or(50002),
                }),
            );
        }
        if let Some(addr) = &es.ws_addr {
            hosts.insert(
                format!("{host}-ws"),
                json!({ "ws_port": port_of(addr).unwrap_or(50003) }),
            );
        }
        Ok(json!({
            "genesis_hash": genesis_hash,
            "hash_function": "sha256",
            "protocol_min": PROTOCOL_MIN,
            "protocol_max": PROTOCOL_MAX,
            "server_version": server_software_version(),
            "pruning": Value::Null,
            "hosts": hosts,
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

    /// Execute a JSON-RPC batch (`[req1, req2, ...]`), coalescing multi-scripthash
    /// `get_balance`, `get_history`, `listunspent`, and `subscribe` lookups into
    /// batched ClickHouse `WHERE ... IN (...)` queries (Project 7).
    pub fn handle_batch_items(&self, items: &[Value]) -> Vec<BatchOutcome> {
        // Collect all valid scripthashes referenced by batchable scripthash methods.
        let mut scripthashes = Vec::new();
        let mut seen_sh = FxHashSet::default();
        let mut needs_stats = false;
        let mut needs_history = false;
        let mut needs_utxos = false;

        for item in items {
            let Some(m) = item.get("method").and_then(|v| v.as_str()) else {
                continue;
            };
            let empty = Value::Null;
            let params = item.get("params").unwrap_or(&empty);
            match m {
                "blockchain.scripthash.get_balance" => {
                    if let Ok((sh, _)) = Self::parse_scripthash_param(params) {
                        if seen_sh.insert(sh) {
                            scripthashes.push(sh);
                        }
                        needs_stats = true;
                    }
                }
                "blockchain.scripthash.get_history" | "blockchain.scripthash.subscribe" => {
                    if let Ok((sh, _)) = Self::parse_scripthash_param(params) {
                        if seen_sh.insert(sh) {
                            scripthashes.push(sh);
                        }
                        needs_history = true;
                    }
                }
                "blockchain.scripthash.listunspent" => {
                    if let Ok((sh, _)) = Self::parse_scripthash_param(params) {
                        if seen_sh.insert(sh) {
                            scripthashes.push(sh);
                        }
                        needs_utxos = true;
                    }
                }
                _ => {}
            }
        }

        // Prefetch scripthash -> address_hash resolution and requested data tables in batch!
        let sh_map_res = if scripthashes.len() >= 2 {
            Some(self.store.resolve_scripthashes_batch(&scripthashes))
        } else {
            None
        };

        let mut resolved_sh: FxHashMap<[u8; 32], [u8; 32]> = FxHashMap::default();
        let mut batch_err: Option<RpcError> = None;

        if let Some(res) = sh_map_res {
            match res {
                Ok(m) => {
                    for &sh in &scripthashes {
                        if let Some(&(_, addr)) = m.get(&sh) {
                            resolved_sh.insert(sh, addr);
                        } else if let Some(mp) = self.mempool {
                            if let Some((_, addr)) = mp.resolve_scripthash(&sh) {
                                resolved_sh.insert(sh, addr);
                            }
                        }
                    }
                }
                Err(e) => batch_err = Some(RpcError::from(e)),
            }
        }

        let unique_addrs: Vec<[u8; 32]> = {
            let mut set = FxHashSet::default();
            resolved_sh
                .values()
                .copied()
                .filter(|a| set.insert(*a))
                .collect()
        };

        let mut stats_map: Option<FxHashMap<[u8; 32], store::AddressStatsRow>> = None;
        let mut hist_map: Option<FxHashMap<[u8; 32], Vec<store::HistoryRow>>> = None;
        let mut utxo_map: Option<FxHashMap<[u8; 32], Vec<store::UtxoRow>>> = None;

        if batch_err.is_none() && scripthashes.len() >= 2 && !unique_addrs.is_empty() {
            if needs_stats {
                match self.store.address_stats_batch(&unique_addrs) {
                    Ok(m) => stats_map = Some(m),
                    Err(e) => batch_err = Some(RpcError::from(e)),
                }
            }
            if batch_err.is_none() && needs_history {
                match self
                    .store
                    .address_history_batch(&unique_addrs, ELECTRUM_ROW_CAP)
                {
                    Ok(m) => hist_map = Some(m),
                    Err(e) => batch_err = Some(RpcError::from(e)),
                }
            }
            if batch_err.is_none() && needs_utxos {
                match self
                    .store
                    .address_utxos_batch(&unique_addrs, ELECTRUM_ROW_CAP)
                {
                    Ok(m) => utxo_map = Some(m),
                    Err(e) => batch_err = Some(RpcError::from(e)),
                }
            }
        }

        let mut results = Vec::with_capacity(items.len());
        for item in items {
            let id_opt = item.get("id").cloned();
            let id_val = id_opt.clone().unwrap_or(Value::Null);
            let Some(method) = item.get("method").and_then(|v| v.as_str()) else {
                results.push((
                    Some(id_val.clone()),
                    Err((
                        id_val,
                        RpcError {
                            code: -32600,
                            message: "invalid request: missing method".into(),
                        },
                    )),
                ));
                continue;
            };
            let empty = Value::Null;
            let params = item.get("params").unwrap_or(&empty);

            // Fast-path when we have pre-batched data for >=2 scripthashes:
            if scripthashes.len() >= 2
                && matches!(
                    method,
                    "blockchain.scripthash.get_balance"
                        | "blockchain.scripthash.get_history"
                        | "blockchain.scripthash.listunspent"
                        | "blockchain.scripthash.subscribe"
                )
            {
                if let Some(ref e) = batch_err {
                    results.push((id_opt, Err((id_val, e.clone()))));
                    continue;
                }
                match Self::parse_scripthash_param(params) {
                    Ok((sh_wire, disp_hex)) => {
                        let addr_opt = resolved_sh.get(&sh_wire).copied();
                        let val = match (method, addr_opt) {
                            ("blockchain.scripthash.get_balance", None) => {
                                json!({ "confirmed": 0, "unconfirmed": 0 })
                            }
                            ("blockchain.scripthash.get_balance", Some(addr)) => {
                                let confirmed = stats_map
                                    .as_ref()
                                    .and_then(|m| m.get(&addr))
                                    .map(|s| s.funded_sum.saturating_sub(s.spent_sum))
                                    .unwrap_or(0);
                                let unconfirmed = self
                                    .mempool
                                    .map(|mp| mp.address_unconfirmed_delta(&addr))
                                    .unwrap_or(0);
                                json!({ "confirmed": confirmed, "unconfirmed": unconfirmed })
                            }
                            ("blockchain.scripthash.get_history", None) => json!([]),
                            ("blockchain.scripthash.get_history", Some(addr)) => {
                                let empty_rows = Vec::new();
                                let rows = hist_map
                                    .as_ref()
                                    .and_then(|m| m.get(&addr))
                                    .unwrap_or(&empty_rows);
                                self.format_history(&addr, rows)
                            }
                            ("blockchain.scripthash.subscribe", None) => Value::Null,
                            ("blockchain.scripthash.subscribe", Some(addr)) => {
                                let empty_rows = Vec::new();
                                let rows = hist_map
                                    .as_ref()
                                    .and_then(|m| m.get(&addr))
                                    .unwrap_or(&empty_rows);
                                let mp_items = self
                                    .mempool
                                    .map(|mp| mp.electrum_mempool(&addr))
                                    .unwrap_or_default();
                                match scripthash_status_with_mempool(rows, &mp_items) {
                                    Some(s) => json!(s),
                                    None => Value::Null,
                                }
                            }
                            (_, None) => json!([]),
                            (_, Some(addr)) => {
                                let empty_rows = Vec::new();
                                let rows = utxo_map
                                    .as_ref()
                                    .and_then(|m| m.get(&addr))
                                    .unwrap_or(&empty_rows);
                                self.format_unspent(&addr, rows)
                            }
                        };
                        results.push((
                            id_opt,
                            Ok((method.to_string(), sh_wire, disp_hex, val)),
                        ));
                    }
                    Err(e) => results.push((id_opt, Err((id_val, e)))),
                }
                continue;
            }

            // Fallback to single-item dispatch:
            let sh_meta = Self::parse_scripthash_param(params).unwrap_or(([0u8; 32], String::new()));
            match self.handle(method, params) {
                Ok(val) => results.push((
                    id_opt,
                    Ok((method.to_string(), sh_meta.0, sh_meta.1, val)),
                )),
                Err(e) => results.push((id_opt, Err((id_val, e)))),
            }
        }
        results
    }

    fn format_history(&self, hash: &[u8; 32], rows: &[store::HistoryRow]) -> Value {
        let mut out: Vec<Value> = dedup_history(rows)
            .into_iter()
            .map(|(disp, height)| json!({ "tx_hash": disp, "height": height }))
            .collect();
        if let Some(mp) = self.mempool {
            for item in mp.electrum_mempool(hash) {
                out.push(json!({
                    "tx_hash": display_hash(&item.txid),
                    "height": item.height,
                    "fee": item.fee,
                }));
            }
        }
        json!(out)
    }

    fn format_unspent(&self, hash: &[u8; 32], rows: &[store::UtxoRow]) -> Value {
        let mut out: Vec<Value> = Vec::with_capacity(rows.len());
        for u in rows {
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
            for mu in mp.address_unspent_outputs(hash) {
                out.push(json!({
                    "tx_hash": display_hash(&mu.txid),
                    "tx_pos": mu.vout,
                    "height": 0,
                    "value": mu.value_sat,
                }));
            }
        }
        json!(out)
    }

    /// Resolve status hashes for a slice of forward scripthashes in at most 2 ClickHouse queries!
    pub fn batch_statuses(
        &self,
        scripthashes: &[[u8; 32]],
    ) -> Result<Vec<ScriptHashStatus>, RpcError> {
        if scripthashes.is_empty() {
            return Ok(Vec::new());
        }
        let sh_map = self.store.resolve_scripthashes_batch(scripthashes)?;
        let mut sh_to_addr: FxHashMap<[u8; 32], [u8; 32]> = FxHashMap::default();
        let mut addrs = Vec::new();
        let mut seen = FxHashSet::default();
        for &sh in scripthashes {
            let resolved = sh_map
                .get(&sh)
                .map(|&(_, a)| a)
                .or_else(|| self.mempool.and_then(|mp| mp.resolve_scripthash(&sh).map(|(_, a)| a)));
            if let Some(addr) = resolved {
                sh_to_addr.insert(sh, addr);
                if seen.insert(addr) {
                    addrs.push(addr);
                }
            }
        }
        let hist_map = if addrs.is_empty() {
            FxHashMap::default()
        } else {
            self.store
                .address_history_batch(&addrs, ELECTRUM_ROW_CAP)?
        };
        let empty = Vec::new();
        let mut out = Vec::with_capacity(scripthashes.len());
        for &sh in scripthashes {
            if let Some(&addr) = sh_to_addr.get(&sh) {
                let rows = hist_map.get(&addr).unwrap_or(&empty);
                let mp_items = self
                    .mempool
                    .map(|mp| mp.electrum_mempool(&addr))
                    .unwrap_or_default();
                out.push((sh, scripthash_status_with_mempool(rows, &mp_items)));
            } else {
                out.push((sh, None));
            }
        }
        Ok(out)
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
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            if let Some(h) = ht.tip_height() {
                if let Some(hex) = ht.header_hex(h) {
                    return Ok(json!({ "height": h, "hex": hex }));
                }
            }
        }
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
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            let hdr_hex = ht
                .header_hex(height)
                .ok_or_else(|| RpcError::invalid_params("height out of range"))?;
            if cp_height == 0 {
                return Ok(json!(hdr_hex));
            }
            if cp_height < height {
                return Err(RpcError::invalid_params("cp_height < height"));
            }
            let (branch, root) = ht
                .checkpoint_merkle_proof(height, cp_height)
                .ok_or_else(|| RpcError::invalid_params("cp_height out of range"))?;
            return Ok(json!({
                "header": hdr_hex,
                "root": display_hash(&root),
                "branch": branch,
            }));
        }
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
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            let (got, hex) = ht.headers_hex_range(start, count);
            if cp_height > 0 && got > 0 {
                let last_h = start + got - 1;
                if cp_height < last_h {
                    return Err(RpcError::invalid_params("cp_height < start + count - 1"));
                }
                let (branch, root) = ht
                    .checkpoint_merkle_proof(last_h, cp_height)
                    .ok_or_else(|| RpcError::invalid_params("cp_height out of range"))?;
                return Ok(json!({
                    "count": got,
                    "max": 2016,
                    "hex": hex,
                    "root": display_hash(&root),
                    "branch": branch,
                }));
            }
            return Ok(json!({ "count": got, "max": 2016, "hex": hex }));
        }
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
        Ok(self.format_history(&hash, &rows))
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
        Ok(self.format_unspent(&hash, &rows))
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
        } else {
            let mut from_chain = None;
            if let Some(rc) = self.raw_chain {
                if let Some(pos) = self.store.tx_raw_pos(&wire)? {
                    if let Ok(raw) = rc.read_raw_tx(
                        pos.blk_file_id,
                        pos.blk_data_offset,
                        pos.tx_offset,
                        pos.tx_len,
                    ) {
                        from_chain = Some(raw);
                    }
                }
            }
            if from_chain.is_some() {
                from_chain
            } else if let Some(node) = self.node {
                match node.get_raw_transaction(&bidx_core::Hash32(wire)) {
                    Ok(raw) => Some(raw),
                    Err(bidx_live::RpcError::Rpc { code: -5, .. }) => None,
                    Err(e) => return Err(RpcError::internal(&e.to_string())),
                }
            } else {
                None
            }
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

    /// Broadcast a hex-encoded raw transaction via Bitcoin Core RPC and return
    /// `(json_txid, Option<MempoolUpdate>)` so callers can trigger instant HTTP
    /// cache invalidation and Electrum scripthash push notifications (Project 14).
    pub fn transaction_broadcast_with_update(
        &self,
        params: &Value,
    ) -> Result<(Value, Option<bidx_live::MempoolUpdate>), RpcError> {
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
                let upd = if let Some(mp) = self.mempool {
                    let lookup: &dyn PrevoutLookup = match self.utxo {
                        Some(u) => u,
                        None => self.store,
                    };
                    mp.insert_raw_tx(&raw_bytes, lookup).ok()
                } else {
                    None
                };
                Ok((json!(txid_disp), upd))
            }
            Err(bidx_live::RpcError::Rpc { message, .. }) => {
                Err(RpcError::invalid_params(&message))
            }
            Err(e) => Err(RpcError::internal(&e.to_string())),
        }
    }

    fn transaction_broadcast(&self, params: &Value) -> Result<Value, RpcError> {
        self.transaction_broadcast_with_update(params)
            .map(|(val, _)| val)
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
        if let Some(cache) = self.txid_cache {
            let leaves = cache.get_or_load(height, self.store)?;
            if leaves.is_empty() {
                return Err(RpcError::invalid_params("block height not found"));
            }
            let pos = leaves
                .iter()
                .position(|w| *w == target_wire)
                .ok_or_else(|| RpcError::invalid_params("transaction not in block at height"))?;
            let (branch, _) = merkle_branch_and_root(&leaves, pos);
            return Ok(json!({
                "block_height": height,
                "merkle": branch,
                "pos": pos,
            }));
        }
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
            if let Some(cache) = self.txid_cache {
                if let Some(leaves) = cache.get(height) {
                    let Some(w) = leaves.get(tx_pos as usize) else {
                        return Err(RpcError::invalid_params(
                            "transaction position out of range",
                        ));
                    };
                    return Ok(json!(display_hash(w)));
                }
            }
            let Some(wire_hex) = self.store.txid_at(height, tx_pos)? else {
                return Err(RpcError::invalid_params("transaction position out of range"));
            };
            return Ok(json!(store::reverse_hex(&wire_hex)?));
        }

        if let Some(cache) = self.txid_cache {
            let leaves = cache.get_or_load(height, self.store)?;
            if (tx_pos as usize) >= leaves.len() {
                return Err(RpcError::invalid_params("transaction position out of range"));
            }
            let tx_hash_disp = display_hash(&leaves[tx_pos as usize]);
            let (branch, _) = merkle_branch_and_root(&leaves, tx_pos as usize);
            return Ok(json!({
                "tx_hash": tx_hash_disp,
                "merkle": branch,
            }));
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

/// Extract the numeric port from a `host:port` bind address.
fn port_of(addr: &str) -> Option<u16> {
    addr.rsplit_once(':')?.1.parse().ok()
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
/// Delegates to 8-way AVX2 SIMD `simd_merkle_branch_and_root` (Project 16).
pub fn merkle_branch_and_root(leaves: &[[u8; 32]], pos: usize) -> (Vec<String>, [u8; 32]) {
    crate::headers_table::simd_merkle_branch_and_root(leaves, pos)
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
            e.handle("server.version", &json!(["unit-test", "1.4"])).unwrap(),
            json!([server_software_version(), "1.4"])
        );
        // Unknown protocol request falls back to our maximum.
        assert_eq!(
            e.handle("server.version", &json!(["unit-test", "1.6"])).unwrap(),
            json!([server_software_version(), PROTOCOL_MAX])
        );
        assert_eq!(
            e.handle("server.version", &json!([])).unwrap(),
            json!([server_software_version(), PROTOCOL_MAX])
        );
        assert_eq!(
            e.handle("server.banner", &json!([])).unwrap(),
            json!(e.server_banner())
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

    #[test]
    fn batch_multi_scripthash_coalescing_and_error_paths() {
        use crate::rowbinary::RbWriter;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Display scripthashes (reversed in `parse_scripthash_param`):
        // symmetric 0x11..11, 0x22..22, 0x33..33 (unseen).
        let sh1 = hex64(0x11);
        let sh2 = hex64(0x22);
        let sh3 = hex64(0x33);

        let queries = std::sync::Arc::new(AtomicUsize::new(0));
        let q_clone = queries.clone();

        struct BatchRbMock(std::sync::Arc<AtomicUsize>);
        impl crate::store::Transport for BatchRbMock {
            fn query(&self, _: &str) -> Result<String, StoreError> {
                unreachable!()
            }
            fn supports_row_binary(&self) -> bool {
                true
            }
            fn query_row_binary(&self, sql: &str) -> Result<Vec<u8>, StoreError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                let mut w = RbWriter::new();
                if sql.contains("GROUP BY scripthash") {
                    w.write_hash32(&[0x11; 32])
                        .write_u8(4)
                        .write_hash32(&[0xaa; 32]);
                    w.write_hash32(&[0x22; 32])
                        .write_u8(4)
                        .write_hash32(&[0xbb; 32]);
                } else if sql.contains("address_stats") {
                    if sql.contains("GROUP BY") {
                        w.write_hash32(&[0xaa; 32]);
                    }
                    w.write_u64(1)
                        .write_u64(12_000)
                        .write_u64(0)
                        .write_u64(0)
                        .write_u64(1);
                } else if sql.contains("address_history") {
                    if sql.contains("LIMIT") && sql.contains("BY address_hash") {
                        w.write_hash32(&[0xaa; 32]);
                    }
                    w.write_hash32(&[0x01; 32])
                        .write_u32(10)
                        .write_u32(1)
                        .write_i64(12_000)
                        .write_u8(0);
                } else if sql.contains("utxos_by_address") {
                    if sql.contains("BY u.address_hash") {
                        w.write_hash32(&[0xaa; 32]);
                    }
                    w.write_hash32(&[0x01; 32])
                        .write_u32(0)
                        .write_u64(12_000)
                        .write_u32(10)
                        .write_u32(1)
                        .write_hash32(&[0x02; 32])
                        .write_u32(1000);
                }
                Ok(w.into_vec())
            }
        }

        let s = Store::new(Box::new(BatchRbMock(q_clone)), "bitcoin");
        let e = Electrum::new(&s, cfg());

        let batch = vec![
            json!({"id": 1, "method": "blockchain.scripthash.get_balance", "params": [sh1]}),
            json!({"id": 2, "method": "blockchain.scripthash.get_balance", "params": [sh3]}),
            json!({"id": 3, "method": "blockchain.scripthash.get_history", "params": [sh1]}),
            json!({"id": 4, "method": "blockchain.scripthash.get_history", "params": [sh3]}),
            json!({"id": 5, "method": "blockchain.scripthash.listunspent", "params": [sh1]}),
            json!({"id": 6, "method": "blockchain.scripthash.listunspent", "params": [sh3]}),
            json!({"id": 7, "method": "blockchain.scripthash.subscribe", "params": [sh1]}),
            json!({"id": 8, "method": "blockchain.scripthash.subscribe", "params": [sh2]}),
            json!({"id": 9, "method": "blockchain.scripthash.subscribe", "params": [sh3]}),
            json!({"id": 10, "method": "blockchain.scripthash.get_balance", "params": ["bad_hex"]}),
            json!({"id": 11}), // missing method
            json!({"id": 12, "method": "server.ping", "params": []}),
        ];

        let out = e.handle_batch_items(&batch);
        assert_eq!(out.len(), 12);
        // Only 4 underlying ClickHouse queries ran for 9 scripthash RPCs across 3 addresses!
        // (1 scripthash_map + 1 address_stats + 1 address_history + 1 utxos_by_address)
        assert_eq!(queries.load(Ordering::SeqCst), 4);

        // Verify values:
        assert_eq!(out[0].1.as_ref().unwrap().3["confirmed"], 12_000);
        assert_eq!(out[1].1.as_ref().unwrap().3["confirmed"], 0);
        assert_eq!(out[2].1.as_ref().unwrap().3.as_array().unwrap().len(), 1);
        assert_eq!(out[3].1.as_ref().unwrap().3.as_array().unwrap().len(), 0);
        assert_eq!(out[4].1.as_ref().unwrap().3.as_array().unwrap().len(), 1);
        assert_eq!(out[5].1.as_ref().unwrap().3.as_array().unwrap().len(), 0);
        assert!(out[6].1.as_ref().unwrap().3.is_string());
        assert!(out[7].1.as_ref().unwrap().3.is_null()); // sh2 resolved to 0xbb, empty history -> null
        assert!(out[8].1.as_ref().unwrap().3.is_null()); // sh3 unseen -> null
        assert!(out[9].1.is_err()); // bad_hex
        assert!(out[10].1.is_err()); // missing method
        assert!(out[11].1.as_ref().unwrap().3.is_null()); // server.ping

        // `batch_statuses` empty + non-empty:
        assert!(e.batch_statuses(&[]).unwrap().is_empty());
        let bs = e.batch_statuses(&[[0x11; 32], [0x33; 32]]).unwrap();
        assert_eq!(bs.len(), 2);
        assert!(bs[0].1.is_some());
        assert!(bs[1].1.is_none());

        // Transport failure propagation in batch:
        struct FailBatch;
        impl crate::store::Transport for FailBatch {
            fn query(&self, _: &str) -> Result<String, StoreError> {
                Err(StoreError::Transport("down".into()))
            }
        }
        let s_fail = Store::new(Box::new(FailBatch), "bitcoin");
        let e_fail = Electrum::new(&s_fail, cfg());
        let fail_out = e_fail.handle_batch_items(&[
            json!({"id": 1, "method": "blockchain.scripthash.get_balance", "params": [sh1]}),
            json!({"id": 2, "method": "blockchain.scripthash.get_balance", "params": [sh2]}),
        ]);
        assert!(fail_out[0].1.is_err());
        assert!(fail_out[1].1.is_err());
    }

    fn hex_decode(s: &str) -> Vec<u8> {
        store::hex_to_bytes(s).unwrap()
    }

    #[test]
    fn electrum_serves_headers_checkpoints_and_merkle_proofs_with_zero_clickhouse_queries() {
        use crate::headers_table::{BlockTxidCache, DenseHeaderTable};
        use std::sync::Arc;

        struct PanicTransport;
        impl crate::store::Transport for PanicTransport {
            fn query(&self, sql: &str) -> Result<String, StoreError> {
                panic!("unexpected ClickHouse query: {sql}");
            }
        }

        let s = Store::new(Box::new(PanicTransport), "bitcoin");
        let ht = DenseHeaderTable::new();
        let tc = BlockTxidCache::new(16);

        let mut prev = [0u8; 32];
        for h in 0..4u32 {
            let merkle = bidx_core::dsha256(&h.to_le_bytes()).0;
            let hdr = crate::headers_table::encode_raw_header(
                0x2000_0000,
                &prev,
                &merkle,
                1700000000 + h * 600,
                0x1d00_ffff,
                h,
            );
            let hash = bidx_core::dsha256(&hdr).0;
            ht.push_core_block_row(&bidx_core::BlockRow {
                height: h,
                hash,
                prev_hash: prev,
                merkle_root: merkle,
                time: 1700000000 + h * 600,
                version: 0x2000_0000,
                bits: 0x1d00_ffff,
                nonce: h,
                tx_count: 3,
                size: 500,
                weight: 2000,
                coinbase_value: 50_0000_0000,
                total_fee: 0,
                blk_file_id: 0,
                blk_data_offset: 128,
            });
            prev = hash;
        }
        let txids_h2: Vec<[u8; 32]> = vec![[0x11; 32], [0x22; 32], [0x33; 32]];
        tc.put(2, Arc::from(txids_h2.clone()));

        let el = Electrum::new(&s, cfg())
            .with_headers(Some(&ht))
            .with_txid_cache(Some(&tc));

        // 1. server.features (genesis hash from RAM)
        let feat = el.handle("server.features", &json!([])).unwrap();
        assert_eq!(feat["genesis_hash"].as_str().unwrap().len(), 64);
        assert_eq!(feat["server_version"], server_software_version());
        assert_eq!(feat["protocol_min"], PROTOCOL_MIN);
        assert_eq!(feat["protocol_max"], PROTOCOL_MAX);
        assert!(feat["hosts"].is_object());

        // 2. blockchain.headers.subscribe (tip from RAM)
        let sub = el.headers_subscribe().unwrap();
        assert_eq!(sub["height"], 3);
        assert_eq!(sub["hex"].as_str().unwrap().len(), 160);

        // 3. blockchain.block.header (plain + checkpoint proof + error bounds)
        let hdr1 = el.handle("blockchain.block.header", &json!([1])).unwrap();
        assert_eq!(hdr1.as_str().unwrap().len(), 160);
        let hdr1_cp = el
            .handle("blockchain.block.header", &json!([1, 3]))
            .unwrap();
        assert_eq!(hdr1_cp["branch"].as_array().unwrap().len(), 2);
        assert!(el.handle("blockchain.block.header", &json!([99])).is_err());
        assert!(el
            .handle("blockchain.block.header", &json!([2, 1]))
            .is_err());
        assert!(el
            .handle("blockchain.block.header", &json!([1, 99]))
            .is_err());

        // 4. blockchain.block.headers (plain + checkpoint proof + error bounds)
        let hdrs = el
            .handle("blockchain.block.headers", &json!([1, 2]))
            .unwrap();
        assert_eq!(hdrs["count"], 2);
        assert_eq!(hdrs["hex"].as_str().unwrap().len(), 320);
        let hdrs_cp = el
            .handle("blockchain.block.headers", &json!([1, 2, 3]))
            .unwrap();
        assert_eq!(hdrs_cp["count"], 2);
        assert_eq!(hdrs_cp["branch"].as_array().unwrap().len(), 2);
        assert!(el
            .handle("blockchain.block.headers", &json!([1, 3, 2]))
            .is_err());
        assert!(el
            .handle("blockchain.block.headers", &json!([1, 2, 99]))
            .is_err());

        // 5. blockchain.transaction.get_merkle & id_from_pos (from BlockTxidCache with zero CH!)
        let disp_tx1 = display_hash(&txids_h2[1]);
        let merkle = el
            .handle("blockchain.transaction.get_merkle", &json!([disp_tx1, 2]))
            .unwrap();
        assert_eq!(merkle["pos"], 1);
        assert_eq!(merkle["merkle"].as_array().unwrap().len(), 2);
        assert!(el
            .handle(
                "blockchain.transaction.get_merkle",
                &json!([display_hash(&[0xff; 32]), 2])
            )
            .is_err());

        let id_pos = el
            .handle("blockchain.transaction.id_from_pos", &json!([2, 1, false]))
            .unwrap();
        assert_eq!(id_pos, disp_tx1);
        assert!(el
            .handle("blockchain.transaction.id_from_pos", &json!([2, 9, false]))
            .is_err());

        let id_pos_merkle = el
            .handle("blockchain.transaction.id_from_pos", &json!([2, 1, true]))
            .unwrap();
        assert_eq!(id_pos_merkle["tx_hash"], disp_tx1);
        assert!(el
            .handle("blockchain.transaction.id_from_pos", &json!([2, 9, true]))
            .is_err());
    }
}
