//! Esplora-compatible REST responses aligned with `Blockstream/electrs`.
//!
//! Each handler returns a [`Response`] (status + JSON or plaintext body) so the
//! routing layer in `service.rs` stays thin and these are testable without a
//! socket. Field names, response shapes, and Content-Type match the canonical
//! `Blockstream/electrs` Esplora specification.
//!
//! Address paths accept an address string; scripthash paths accept a 64-char
//! hex scripthash (and `/address/:seg` continues to accept scripthashes as a
//! convenience alias).

use crate::address;
use crate::config::Config;
use crate::metrics::Metrics;
use crate::store::{self, BlockRow, Store, StoreError, TxRow};
use bidx_live::{Mempool, MempoolTx, NodeClient, PrevoutLookup, FEE_TARGETS, MIN_RELAY_FEE_SAT_VB};
use serde_json::{json, Value};

/// Maximum number of transactions returned per `/address/:addr/txs` or
/// `/address/:addr/txs/chain` page in `Blockstream/electrs` (`CHAIN_TXS_PER_PAGE`).
pub const CHAIN_TXS_PER_PAGE: u32 = 25;

/// Number of blocks returned per `/blocks` or `/blocks/:start_height` page
/// in `Blockstream/electrs` (`BLOCKS_LIMIT`).
pub const BLOCKS_PER_PAGE: u32 = 10;

/// Number of transactions returned per `/block/:hash/txs[/:start_index]` page
/// in `Blockstream/electrs` (`BLOCK_TXS_PER_PAGE`).
pub const BLOCK_TXS_PER_PAGE: u32 = 25;

/// Hard cap on a `merkleblock` response's transaction count. Esplora's
/// reference implementation serves the partial merkle tree for any block; a
/// pathologically large block is still bounded by consensus weight, but this
/// cap keeps a single response from allocating unbounded memory.
pub const MAX_MERKLEBLOCK_TXS: u32 = 2_000_000;

/// Payload kind returned by an Esplora handler.
#[derive(Debug, Clone, PartialEq)]
pub enum Payload {
    Json(Value),
    Text(String),
}

/// An HTTP-style response.
#[derive(Debug, Clone, PartialEq)]
pub struct Response {
    pub status: u16,
    pub body: Value,
    /// When `Some`, the HTTP response should be rendered as `text/plain` with
    /// this exact string rather than JSON-serializing `body`.
    pub text: Option<String>,
    /// When `Some`, the HTTP response should be rendered as `application/octet-stream`
    /// with these raw binary bytes.
    pub bytes: Option<Vec<u8>>,
}

impl Response {
    pub fn ok(body: Value) -> Self {
        Response {
            status: 200,
            body,
            text: None,
            bytes: None,
        }
    }
    pub fn ok_text(s: impl Into<String>) -> Self {
        let s = s.into();
        Response {
            status: 200,
            body: Value::String(s.clone()),
            text: Some(s),
            bytes: None,
        }
    }
    pub fn ok_bytes(b: Vec<u8>) -> Self {
        Response {
            status: 200,
            body: Value::Null,
            text: None,
            bytes: Some(b),
        }
    }
    pub fn not_found(msg: &str) -> Self {
        Response {
            status: 404,
            body: json!({ "error": msg }),
            text: None,
            bytes: None,
        }
    }
    pub fn bad_request(msg: &str) -> Self {
        Response {
            status: 400,
            body: json!({ "error": msg }),
            text: None,
            bytes: None,
        }
    }
    pub fn server_error(msg: &str) -> Self {
        Response {
            status: 500,
            body: json!({ "error": msg }),
            text: None,
            bytes: None,
        }
    }
    /// Map a `StoreError` to a 500 (transport/parse) response.
    pub fn from_store_error(e: StoreError) -> Self {
        Response::server_error(&e.to_string())
    }
}

/// Target resolved from an address or scripthash route segment.
enum ResolvedTarget {
    /// Known `(script_type, address_hash)` (either decoded from an address or
    /// found in `scripthash_map`).
    Known {
        address_hash: [u8; 32],
        is_scripthash: bool,
    },
    /// Valid 64-hex scripthash that has never appeared on chain.
    UnusedScripthash,
}

/// The Esplora surface.
pub struct Esplora<'a> {
    pub store: &'a Store,
    pub cfg: &'a Config,
    /// Optional metrics handle: when set, address endpoints that resolve to an
    /// address with no indexed history bump `bidx_address_not_found_total`.
    pub metrics: Option<&'a Metrics>,
    /// Optional live in-memory mempool overlay.
    pub mempool: Option<&'a Mempool>,
    /// Optional Bitcoin Core RPC client (`GET /tx/:txid/hex`, `POST /tx`, etc.).
    pub node: Option<&'a NodeClient>,
    /// Optional confirmed UTXO prevout lookup for optimistic `POST /tx` admission.
    pub utxo: Option<&'a dyn PrevoutLookup>,
    /// Optional zero-RPC positional `blkNNNNN.dat` reader for raw txs and blocks.
    pub raw_chain: Option<&'a crate::raw_chain::RawChainReader>,
    /// Optional in-RAM dense canonical header table (Project 16).
    pub headers: Option<&'a crate::headers_table::DenseHeaderTable>,
    /// Optional in-RAM LRU block `txid` cache (Project 16).
    pub txid_cache: Option<&'a crate::headers_table::BlockTxidCache>,
}

impl<'a> Esplora<'a> {
    pub fn new(store: &'a Store, cfg: &'a Config) -> Self {
        Esplora {
            store,
            cfg,
            metrics: None,
            mempool: None,
            node: None,
            utxo: None,
            raw_chain: None,
            headers: None,
            txid_cache: None,
        }
    }

    /// Like [`new`](Self::new) but records address-not-found events.
    pub fn with_metrics(store: &'a Store, cfg: &'a Config, metrics: &'a Metrics) -> Self {
        Esplora {
            store,
            cfg,
            metrics: Some(metrics),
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

    fn note_address_not_found(&self) {
        if let Some(m) = self.metrics {
            m.inc_address_not_found();
        }
    }

    fn network(&self) -> bidx_core::Network {
        self.cfg.network.to_core()
    }

    /// Resolve a `/scripthash/:hash` segment (strictly 64 hex chars).
    /// Note: `Blockstream/electrs` Esplora HTTP REST parses `/scripthash/:hash`
    /// in raw forward `SHA256(scriptPubKey)` byte order (`FullHash::from_hex`),
    /// unlike Electrum JSON-RPC which reverses the 32 bytes.
    fn resolve_scripthash_seg(&self, segment: &str) -> Result<Option<ResolvedTarget>, StoreError> {
        if segment.len() != 64 || !segment.chars().all(|c| c.is_ascii_hexdigit()) {
            return Ok(None);
        }
        let sh = store::parse_hex32(&segment.to_ascii_lowercase())?;
        if let Some((_st, address_hash)) = self.store.resolve_scripthash(&sh)? {
            return Ok(Some(ResolvedTarget::Known {
                address_hash,
                is_scripthash: true,
            }));
        }
        if let Some(mp) = self.mempool {
            if let Some((_st, address_hash)) = mp.resolve_scripthash(&sh) {
                return Ok(Some(ResolvedTarget::Known {
                    address_hash,
                    is_scripthash: true,
                }));
            }
        }
        Ok(Some(ResolvedTarget::UnusedScripthash))
    }

    /// Resolve an `/address/:addr` segment (address string, or 64-hex scripthash
    /// for backwards compatibility).
    fn resolve_address_seg(&self, segment: &str) -> Result<Option<ResolvedTarget>, StoreError> {
        if segment.len() == 64 && segment.chars().all(|c| c.is_ascii_hexdigit()) {
            return self.resolve_scripthash_seg(segment);
        }
        Ok(
            address::parse_address(self.network(), segment).map(|(_st, address_hash)| {
                ResolvedTarget::Known {
                    address_hash,
                    is_scripthash: false,
                }
            }),
        )
    }

    /// `GET /blocks/tip/height` → the tip height as `text/plain` decimal digits.
    pub fn tip_height(&self) -> Response {
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            if let Some(h) = ht.tip_height() {
                return Response::ok_text(h.to_string());
            }
        }
        match self.store.tip_height() {
            Ok(Some(h)) => Response::ok_text(h.to_string()),
            Ok(None) => Response::not_found("no blocks indexed"),
            Err(e) => Response::from_store_error(e),
        }
    }

    /// `GET /blocks/tip/hash` → the tip block hash (display order) as `text/plain`.
    pub fn tip_hash(&self) -> Response {
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            if let Some((_, mut wire)) = ht.tip() {
                wire.reverse();
                return Response::ok_text(store::to_hex(&wire));
            }
        }
        let h = match self.store.tip_height() {
            Ok(Some(h)) => h,
            Ok(None) => return Response::not_found("no blocks indexed"),
            Err(e) => return Response::from_store_error(e),
        };
        let b = match self.store.block_by_height(h) {
            Ok(Some(b)) => b,
            Ok(None) => return Response::not_found("tip block missing"),
            Err(e) => return Response::from_store_error(e),
        };
        match store::reverse_hex(&b.hash) {
            Ok(disp) => Response::ok_text(disp),
            Err(e) => Response::from_store_error(e),
        }
    }

    /// `GET /block/:hash` (or by height) → `Blockstream/electrs` `BlockValue` metadata.
    pub fn block(&self, height: Option<u32>, hash: Option<&str>) -> Response {
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            if let Some(h) = height {
                if let Some(b) = ht.block_row_by_height(h) {
                    return match self.block_json(&b) {
                        Ok(v) => Response::ok(v),
                        Err(e) => Response::from_store_error(e),
                    };
                }
            } else if let Some(h) = hash {
                let Some(wire) = parse_display_hash32(h) else {
                    return Response::bad_request("malformed block hash");
                };
                if let Some(b) = ht.block_row_by_hash(&wire) {
                    return match self.block_json(&b) {
                        Ok(v) => Response::ok(v),
                        Err(e) => Response::from_store_error(e),
                    };
                }
            }
        }
        let row = if let Some(h) = height {
            self.store.block_by_height(h)
        } else if let Some(h) = hash {
            match parse_display_hash32(h) {
                Some(b) => self.store.block_by_hash(&b),
                None => return Response::bad_request("malformed block hash"),
            }
        } else {
            return Response::bad_request("missing height or hash");
        };
        match row {
            Ok(Some(b)) => match self.block_json(&b) {
                Ok(v) => Response::ok(v),
                Err(e) => Response::from_store_error(e),
            },
            Ok(None) => Response::not_found("block not found"),
            Err(e) => Response::from_store_error(e),
        }
    }

    /// `GET /blocks` or `GET /blocks/:start_height` → up to 10 blocks descending
    /// from `start_height` (or current tip when `start_height` is `None`).
    pub fn blocks(&self, start_height: Option<u32>) -> Response {
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            let start_opt = start_height.or_else(|| ht.tip_height());
            if let Some(start) = start_opt {
                if let Some(rows) = ht.blocks_from_height(start, BLOCKS_PER_PAGE) {
                    let mut out = Vec::with_capacity(rows.len());
                    for b in &rows {
                        match self.block_json(b) {
                            Ok(v) => out.push(v),
                            Err(e) => return Response::from_store_error(e),
                        }
                    }
                    return Response::ok(json!(out));
                }
            }
        }
        let start = match start_height {
            Some(h) => h,
            None => match self.store.tip_height() {
                Ok(Some(h)) => h,
                Ok(None) => return Response::ok(json!([])),
                Err(e) => return Response::from_store_error(e),
            },
        };
        let rows = match self.store.blocks_from_height(start, BLOCKS_PER_PAGE) {
            Ok(r) => r,
            Err(e) => return Response::from_store_error(e),
        };
        let mut out = Vec::with_capacity(rows.len());
        for b in &rows {
            match self.block_json(b) {
                Ok(v) => out.push(v),
                Err(e) => return Response::from_store_error(e),
            }
        }
        Response::ok(json!(out))
    }

    fn block_json(&self, b: &BlockRow) -> Result<Value, StoreError> {
        let mediantime = match self.headers.and_then(|ht| ht.mediantime(b.height)) {
            Some(mtp) => mtp,
            None => self.store.block_mediantime(b.height, b.time)?,
        };
        let prev_hash = if b.height == 0 {
            Value::Null
        } else {
            Value::String(store::reverse_hex(&b.prev_hash)?)
        };
        Ok(json!({
            "id": store::reverse_hex(&b.hash)?,
            "height": b.height,
            "version": b.version,
            "timestamp": b.time,
            "tx_count": b.tx_count,
            "size": b.size,
            "weight": b.weight,
            "merkle_root": store::reverse_hex(&b.merkle_root)?,
            "previousblockhash": prev_hash,
            "mediantime": mediantime,
            "nonce": b.nonce,
            "bits": b.bits,
            "difficulty": b.difficulty(),
        }))
    }

    /// `GET /block/:hash/header` → 80-byte raw block header as 160-char hex (`text/plain`).
    pub fn block_header(&self, hash: &str) -> Response {
        let wire = match parse_display_hash32(hash) {
            Some(b) => b,
            None => return Response::bad_request("malformed block hash"),
        };
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            return match ht.height_for_hash(&wire).and_then(|h| ht.header_hex(h)) {
                Some(hdr) => Response::ok_text(hdr),
                None => Response::not_found("block not found"),
            };
        }
        match self.store.block_by_hash(&wire) {
            Ok(Some(b)) => match b.header_hex() {
                Ok(hdr) => Response::ok_text(hdr),
                Err(e) => Response::from_store_error(e),
            },
            Ok(None) => Response::not_found("block not found"),
            Err(e) => Response::from_store_error(e),
        }
    }

    /// `GET /block/:hash/status` → `{ in_best_chain, height, next_best }`.
    ///
    /// ClickHouse stores only canonical-chain blocks; orphaned/retracted blocks
    /// are not in `blocks`, matching `electrs`'s `BlockStatus::orphaned()` when
    /// a block hash is unknown vs `in_best_chain: true` when present.
    pub fn block_status(&self, hash: &str) -> Response {
        let wire = match parse_display_hash32(hash) {
            Some(b) => b,
            None => return Response::bad_request("malformed block hash"),
        };
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            return match ht.height_for_hash(&wire) {
                Some(h) => {
                    let next_best = match ht.hash_at(h.saturating_add(1)) {
                        Some(mut nw) => {
                            nw.reverse();
                            Value::String(store::to_hex(&nw))
                        }
                        None => Value::Null,
                    };
                    Response::ok(json!({
                        "in_best_chain": true,
                        "height": h,
                        "next_best": next_best,
                    }))
                }
                None => Response::ok(json!({
                    "in_best_chain": false,
                    "height": Value::Null,
                    "next_best": Value::Null,
                })),
            };
        }
        let block = match self.store.block_by_hash(&wire) {
            Ok(Some(b)) => b,
            Ok(None) => {
                return Response::ok(json!({
                    "in_best_chain": false,
                    "height": Value::Null,
                    "next_best": Value::Null,
                }));
            }
            Err(e) => return Response::from_store_error(e),
        };
        let next_best = match self.store.block_by_height(block.height.saturating_add(1)) {
            Ok(Some(next)) => match store::reverse_hex(&next.hash) {
                Ok(d) => Value::String(d),
                Err(e) => return Response::from_store_error(e),
            },
            Ok(None) => Value::Null,
            Err(e) => return Response::from_store_error(e),
        };
        Response::ok(json!({
            "in_best_chain": true,
            "height": block.height,
            "next_best": next_best,
        }))
    }

    /// Resolve a block hash to its canonical height, using the RAM header
    /// table when available and ClickHouse otherwise.
    fn resolve_block_height(&self, hash: &str) -> Result<u32, Response> {
        let Some(wire) = parse_display_hash32(hash) else {
            return Err(Response::bad_request("malformed block hash"));
        };
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            return match ht.height_for_hash(&wire) {
                Some(h) => Ok(h),
                None => Err(Response::not_found("block not found")),
            };
        }
        match self.store.block_by_hash(&wire) {
            Ok(Some(b)) => Ok(b.height),
            Ok(None) => Err(Response::not_found("block not found")),
            Err(e) => Err(Response::from_store_error(e)),
        }
    }

    /// Fetch the txid list for a block as wire-order `[u8; 32]` leaves, using
    /// the RAM cache when configured and ClickHouse otherwise.
    fn block_txid_leaves(&self, height: u32) -> Result<Vec<[u8; 32]>, StoreError> {
        if let Some(cache) = self.txid_cache {
            return Ok(cache.get_or_load(height, self.store)?.to_vec());
        }
        let rows = self.store.block_txids(height)?;
        let mut leaves = Vec::with_capacity(rows.len());
        for row in rows {
            leaves.push(store::parse_hex32(&row.txid)?);
        }
        Ok(leaves)
    }

    /// `GET /block/:hash/txs[/:start_index]` → one page (25) of full
    /// transactions in block order. `start_index` is the first tx index to
    /// return; pages past the end of the block return an empty array.
    pub fn block_txs(&self, hash: &str, start_index: u32) -> Response {
        let height = match self.resolve_block_height(hash) {
            Ok(h) => h,
            Err(r) => return r,
        };
        let txs = match self
            .store
            .block_txs_page(height, start_index, BLOCK_TXS_PER_PAGE)
        {
            Ok(rows) => rows,
            Err(e) => return Response::from_store_error(e),
        };
        if txs.is_empty() {
            // `start_index == tx_count` (and beyond) is a valid empty page.
            return Response::ok(json!([]));
        }
        let (block_hash, block_time) = self.block_status_fields(height);
        let inputs = match self
            .store
            .block_inputs_page(height, start_index, BLOCK_TXS_PER_PAGE)
        {
            Ok(rows) => rows,
            Err(e) => return Response::from_store_error(e),
        };
        let outputs = match self
            .store
            .block_outputs_page(height, start_index, BLOCK_TXS_PER_PAGE)
        {
            Ok(rows) => rows,
            Err(e) => return Response::from_store_error(e),
        };

        let mut out = Vec::with_capacity(txs.len());
        let mut in_pos = 0usize;
        let mut out_pos = 0usize;
        let net = self.network();
        // One input/output per tx is the common shape; pre-sizing avoids the
        // repeated reallocation of a bare `Vec::new()` on block pages.
        let in_per_tx = (inputs.len() / txs.len().max(1)).max(1);
        let out_per_tx = (outputs.len() / txs.len().max(1)).max(1);
        for tx in &txs {
            let mut vin = Vec::with_capacity(in_per_tx);
            while in_pos < inputs.len() && inputs[in_pos].tx_index == tx.tx_index {
                let i = &inputs[in_pos];
                let is_cb = i.is_coinbase != 0
                    || (i.prev_vout == 0xffff_ffff && i.prev_txid.chars().all(|c| c == '0'));
                let prevout = if is_cb {
                    Value::Null
                } else {
                    render_txout_value(
                        net,
                        i.spent_script_type,
                        &i.spent_address_hash,
                        i.spent_value_sat,
                    )
                };
                vin.push(json!({
                    "txid": store::reverse_hex(&i.prev_txid).unwrap_or_else(|_| i.prev_txid.clone()),
                    "vout": i.prev_vout,
                    "prevout": prevout,
                    "scriptsig": "",
                    "scriptsig_asm": "",
                    "is_coinbase": is_cb,
                    "sequence": i.sequence,
                }));
                in_pos += 1;
            }
            let mut vout = Vec::with_capacity(out_per_tx);
            while out_pos < outputs.len() && outputs[out_pos].tx_index == tx.tx_index {
                let o = &outputs[out_pos];
                vout.push(render_txout_value(
                    net,
                    o.script_type,
                    &o.address_hash,
                    o.value_sat,
                ));
                out_pos += 1;
            }
            out.push(json!({
                "txid": store::reverse_hex(&tx.txid).unwrap_or_else(|_| tx.txid.clone()),
                "version": tx.version,
                "locktime": tx.locktime,
                "vin": vin,
                "vout": vout,
                "size": tx.size,
                "weight": tx.weight,
                "fee": tx.fee,
                "status": {
                    "confirmed": true,
                    "block_height": height,
                    "block_hash": block_hash,
                    "block_time": block_time,
                },
            }));
        }
        Response::ok(json!(out))
    }

    /// `GET /tx/:txid/merkle-proof` → `{ block_height, merkle, pos }` where
    /// `merkle` is the display-order sibling branch and `pos` is the tx's
    /// index in the block.
    pub fn tx_merkle_proof(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        let tx = match self.store.tx(&wire) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::not_found("transaction not found"),
            Err(e) => return Response::from_store_error(e),
        };
        let leaves = match self.block_txid_leaves(tx.height) {
            Ok(l) => l,
            Err(e) => return Response::from_store_error(e),
        };
        let pos = tx.tx_index as usize;
        if pos >= leaves.len() {
            return Response::server_error("transaction index missing from block txid list");
        }
        if leaves[pos] != wire {
            return Response::server_error("transaction order mismatch in block txid list");
        }
        let (branch, _root) = crate::headers_table::simd_merkle_branch_and_root(&leaves, pos);
        Response::ok(json!({
            "block_height": tx.height,
            "merkle": branch,
            "pos": pos,
        }))
    }

    /// `GET /tx/:txid/merkleblock` → a BIP37 `merkleblock` message payload
    /// (80-byte header + transaction count + partial merkle tree) proving the
    /// transaction's inclusion in its block.
    pub fn tx_merkleblock(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        let tx = match self.store.tx(&wire) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::not_found("transaction not found"),
            Err(e) => return Response::from_store_error(e),
        };
        let leaves = match self.block_txid_leaves(tx.height) {
            Ok(l) => l,
            Err(e) => return Response::from_store_error(e),
        };
        if leaves.len() > MAX_MERKLEBLOCK_TXS as usize {
            return Response::server_error("block too large for merkleblock proof");
        }
        let pos = tx.tx_index as usize;
        if pos >= leaves.len() {
            return Response::server_error("transaction index missing from block txid list");
        }
        if leaves[pos] != wire {
            return Response::server_error("transaction order mismatch in block txid list");
        }
        let block = match self.store.block_by_height(tx.height) {
            Ok(Some(b)) => b,
            Ok(None) => return Response::not_found("block not found"),
            Err(e) => return Response::from_store_error(e),
        };
        let header = match block.header_hex() {
            Ok(h) => h,
            Err(e) => return Response::from_store_error(e),
        };
        let Some(header_bytes) = store::hex_to_bytes(&header).ok() else {
            return Response::server_error("invalid block header encoding"); // coverage-exempt — BlockRow::header_hex always emits valid hex
        };

        let mut matches = vec![false; leaves.len()];
        matches[pos] = true;
        let mut out = Vec::with_capacity(header_bytes.len() + 4 + leaves.len() / 2 * 32);
        out.extend_from_slice(&header_bytes);
        out.extend_from_slice(&(leaves.len() as u32).to_le_bytes());
        let mut hashes = Vec::new();
        let mut bits = Vec::new();
        build_partial_merkle(&leaves, &mut matches, &mut hashes, &mut bits);
        write_varint(hashes.len() as u64, &mut out);
        for h in &hashes {
            out.extend_from_slice(h);
        }
        write_varint(bits.len().div_ceil(8) as u64, &mut out);
        let mut packed = vec![0u8; bits.len().div_ceil(8)];
        for (i, bit) in bits.iter().enumerate() {
            if *bit {
                packed[i / 8] |= 1 << (i % 8);
            }
        }
        out.extend_from_slice(&packed);
        Response::ok_bytes(out)
    }

    /// `GET /block/:hash/txids` → JSON array of transaction IDs in block order.
    pub fn block_txids(&self, hash: &str) -> Response {
        let wire = match parse_display_hash32(hash) {
            Some(b) => b,
            None => return Response::bad_request("malformed block hash"),
        };
        let height = if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            match ht.height_for_hash(&wire) {
                Some(h) => h,
                None => return Response::not_found("block not found"),
            }
        } else {
            match self.store.block_by_hash(&wire) {
                Ok(Some(b)) => b.height,
                Ok(None) => return Response::not_found("block not found"),
                Err(e) => return Response::from_store_error(e),
            }
        };
        if let Some(cache) = self.txid_cache {
            match cache.get_or_load(height, self.store) {
                Ok(leaves) => {
                    let txids: Vec<String> = leaves
                        .iter()
                        .map(|w| {
                            let mut rev = *w;
                            rev.reverse();
                            store::to_hex(&rev)
                        })
                        .collect();
                    return Response::ok(json!(txids));
                }
                Err(e) => return Response::from_store_error(e),
            }
        }
        let rows = match self.store.block_txids(height) {
            Ok(r) => r,
            Err(e) => return Response::from_store_error(e),
        };
        let txids: Vec<String> = rows
            .into_iter()
            .map(|t| store::reverse_hex(&t.txid).unwrap_or(t.txid))
            .collect();
        Response::ok(json!(txids))
    }

    /// `GET /block-height/:height` → the block hash (display order) as `text/plain`.
    pub fn block_hash_at_height(&self, height: u32) -> Response {
        if let Some(ht) = self.headers.filter(|t| !t.is_empty()) {
            return match ht.hash_at(height) {
                Some(mut wire) => {
                    wire.reverse();
                    Response::ok_text(store::to_hex(&wire))
                }
                None => Response::not_found("block not found"),
            };
        }
        match self.store.block_by_height(height) {
            Ok(Some(b)) => match store::reverse_hex(&b.hash) {
                Ok(disp) => Response::ok_text(disp),
                Err(e) => Response::from_store_error(e),
            },
            Ok(None) => Response::not_found("block not found"),
            Err(e) => Response::from_store_error(e),
        }
    }

    /// `GET /block/:hash/raw` → raw consensus-serialized block bytes (`application/octet-stream`).
    /// Serves directly via zero-RPC `pread` from local `blkNNNNN.dat` when available,
    /// falling back to Bitcoin Core RPC `getblock(..., 0)`.
    pub fn block_raw(&self, hash: &str) -> Response {
        let Some(wire) = parse_display_hash32(hash) else {
            return Response::bad_request("malformed block hash");
        };
        if let Some(rc) = self.raw_chain {
            match self.store.block_raw_pos(&wire) {
                Ok(Some(pos)) => {
                    if let Ok(bytes) =
                        rc.read_raw_block(pos.blk_file_id, pos.blk_data_offset, pos.size)
                    {
                        return Response::ok_bytes(bytes);
                    }
                }
                Ok(None) => {}
                Err(e) => return Response::from_store_error(e),
            }
        }
        let Some(node) = self.node else {
            return Response::not_found("raw block unavailable (no blocks_dir or node RPC)");
        };
        match node.get_block_raw(&bidx_core::Hash32(wire)) {
            Ok(bytes) => Response::ok_bytes(bytes),
            Err(bidx_live::RpcError::Rpc { code: -5, .. }) => Response::not_found("block not found"),
            Err(e) => Response::server_error(&e.to_string()),
        }
    }

    /// `GET /block/:hash/filter` → raw BIP-158 Basic Compact Block Filter (`application/octet-stream`, Project 15).
    /// Serves directly from `{db}.block_filters` when materialized, or synthesizes on-the-fly from
    /// `{db}.outputs` + `{db}.inputs`.
    pub fn block_filter(&self, hash: &str) -> Response {
        match self.resolve_block_filter_bytes(hash) {
            Ok((bytes, _)) => Response::ok_bytes(bytes),
            Err(resp) => resp,
        }
    }

    /// `GET /block/:hash/filter/header` → BIP-157/158 filter header hex (`text/plain`) when materialized
    /// in `{db}.block_filters`, or `filter_hash` hex (`dsha256(filter)`) when synthesized on-the-fly.
    pub fn block_filter_header(&self, hash: &str) -> Response {
        match self.resolve_block_filter_bytes(hash) {
            Ok((_bytes, hdr_hex)) => Response::ok_text(hdr_hex),
            Err(resp) => resp,
        }
    }

    fn resolve_block_filter_bytes(&self, hash: &str) -> Result<(Vec<u8>, String), Response> {
        let Some(wire) = parse_display_hash32(hash) else {
            return Err(Response::bad_request("malformed block hash"));
        };
        let block = match self.store.block_by_hash(&wire) {
            Ok(Some(b)) => b,
            Ok(None) => return Err(Response::not_found("block not found")),
            Err(e) => return Err(Response::from_store_error(e)),
        };
        if let Ok(Some(row)) = self.store.block_filter_by_height(block.height) {
            if let Ok(hdr_disp) = store::reverse_hex(&row.filter_header) {
                return Ok((row.filter_bytes, hdr_disp));
            }
        }
        let rows = self
            .store
            .block_filter_scripts(block.height)
            .map_err(Response::from_store_error)?;
        let mut spks: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
        for r in rows {
            if let Ok(addr_bytes) = store::hex_to_bytes(&r.address_hash) {
                if addr_bytes.len() == 32 {
                    let mut h = [0u8; 32];
                    h.copy_from_slice(&addr_bytes);
                    if let Some(spk) = address::script_pubkey(r.script_type, &h) {
                        spks.push(spk);
                    }
                }
            }
        }
        let bh = bidx_core::Hash32(wire);
        let filter = bidx_core::Bip158Filter::build_basic(&bh, spks.iter().map(|v| v.as_slice()));
        let hdr_hex = if block.height == 0 {
            filter.filter_header(&bidx_core::Hash32::ZERO).to_hex()
        } else {
            filter.filter_hash().to_hex()
        };
        Ok((filter.into_bytes(), hdr_hex))
    }

    /// `GET /address/:addr` → confirmed stats + mempool stats.
    pub fn address(&self, segment: &str) -> Response {
        let target = match self.resolve_address_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid address or scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.stats_response(segment, target)
    }

    /// `GET /scripthash/:hash` → confirmed stats + mempool stats keyed by `"scripthash"`.
    pub fn scripthash(&self, segment: &str) -> Response {
        let target = match self.resolve_scripthash_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.stats_response(segment, target)
    }

    fn stats_response(&self, label: &str, target: ResolvedTarget) -> Response {
        let (address_hash, is_scripthash) = match target {
            ResolvedTarget::Known { address_hash, is_scripthash } => (address_hash, is_scripthash),
            ResolvedTarget::UnusedScripthash => {
                self.note_address_not_found();
                return Response::ok(empty_stats_json(label, true));
            }
        };
        let stats = match self.store.address_stats(&address_hash) {
            Ok(v) => v,
            Err(e) => return Response::from_store_error(e),
        };
        let key = if is_scripthash {
            "scripthash"
        } else {
            "address"
        };
        let mp_stats = self
            .mempool
            .map(|mp| mp.address_stats(&address_hash))
            .unwrap_or_default();
        let mp_json = json!({
            "funded_txo_count": mp_stats.funded_txo_count,
            "funded_txo_sum": mp_stats.funded_txo_sum,
            "spent_txo_count": mp_stats.spent_txo_count,
            "spent_txo_sum": mp_stats.spent_txo_sum,
            "tx_count": mp_stats.tx_count,
        });
        if let Some(s) = stats {
            let tx_count = match self.store.address_tx_count(&address_hash) {
                Ok(c) => c,
                Err(e) => return Response::from_store_error(e),
            };
            if s.funded_count == 0 && s.spent_count == 0 && tx_count == 0 && mp_stats.tx_count == 0
            {
                self.note_address_not_found();
            }
            Response::ok(json!({
                key: label,
                "chain_stats": {
                    "funded_txo_count": s.funded_count,
                    "funded_txo_sum": s.funded_sum,
                    "spent_txo_count": s.spent_count,
                    "spent_txo_sum": s.spent_sum,
                    "tx_count": tx_count,
                },
                "mempool_stats": mp_json,
            }))
        } else {
            if mp_stats.tx_count == 0 {
                self.note_address_not_found();
            }
            Response::ok(json!({
                key: label,
                "chain_stats": {
                    "funded_txo_count": 0,
                    "funded_txo_sum": 0,
                    "spent_txo_count": 0,
                    "spent_txo_sum": 0,
                    "tx_count": 0,
                },
                "mempool_stats": mp_json,
            }))
        }
    }

    /// `GET /address/:addr/utxo` → confirmed UTXOs in ascending confirmation order.
    pub fn address_utxo(&self, segment: &str, limit: u32) -> Response {
        let target = match self.resolve_address_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid address or scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.utxo_response(target, limit)
    }

    /// `GET /scripthash/:hash/utxo` → confirmed UTXOs in ascending confirmation order.
    pub fn scripthash_utxo(&self, segment: &str, limit: u32) -> Response {
        let target = match self.resolve_scripthash_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.utxo_response(target, limit)
    }

    fn utxo_response(&self, target: ResolvedTarget, limit: u32) -> Response {
        let address_hash = match target {
            ResolvedTarget::Known { address_hash, .. } => address_hash,
            ResolvedTarget::UnusedScripthash => return Response::ok(json!([])),
        };
        let rows = match self.store.address_utxos(&address_hash, limit) {
            Ok(r) => r,
            Err(e) => return Response::from_store_error(e),
        };
        let mut out: Vec<Value> = Vec::with_capacity(rows.len());
        for u in &rows {
            if let Some(mp) = self.mempool {
                if let Ok(txid_wire) = store::parse_hex32(&u.txid) {
                    if mp.outpoint_spend(&txid_wire, u.output_index).is_some() {
                        continue;
                    }
                }
            }
            let block_hash = store::reverse_hex(&u.block_hash).unwrap_or_default();
            out.push(json!({
                "txid": store::reverse_hex(&u.txid).unwrap_or_else(|_| u.txid.clone()),
                "vout": u.output_index,
                "status": {
                    "confirmed": true,
                    "block_height": u.height,
                    "block_hash": block_hash,
                    "block_time": u.block_time,
                },
                "value": u.value_sat,
            }));
        }
        if let Some(mp) = self.mempool {
            for mu in mp.address_unspent_outputs(&address_hash) {
                if out.len() >= limit as usize {
                    break;
                }
                out.push(json!({
                    "txid": display_hex(&mu.txid),
                    "vout": mu.vout,
                    "status": { "confirmed": false },
                    "value": mu.value_sat,
                }));
            }
        }
        Response::ok(json!(out))
    }

    /// `GET /address/:addr/txs/mempool` → unconfirmed transactions touching `addr`.
    pub fn address_txs_mempool(&self, segment: &str) -> Response {
        let target = match self.resolve_address_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid address or scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.mempool_txs_response(target)
    }

    /// `GET /scripthash/:hash/txs/mempool` → unconfirmed transactions touching `hash`.
    pub fn scripthash_txs_mempool(&self, segment: &str) -> Response {
        let target = match self.resolve_scripthash_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.mempool_txs_response(target)
    }

    fn mempool_txs_response(&self, target: ResolvedTarget) -> Response {
        let address_hash = match target {
            ResolvedTarget::Known { address_hash, .. } => address_hash,
            ResolvedTarget::UnusedScripthash => return Response::ok(json!([])),
        };
        let Some(mp) = self.mempool else {
            return Response::ok(json!([]));
        };
        let net = self.network();
        let out: Vec<Value> = mp
            .address_txs(&address_hash)
            .iter()
            .map(|tx| render_mempool_tx_value(net, tx))
            .collect();
        Response::ok(json!(out))
    }

    /// `GET /address/:addr/txs` (prepends unconfirmed txs when `include_mempool` and `last_seen_txid.is_none()`)
    /// or `/address/:addr/txs/chain[/:last_seen_txid]`.
    pub fn address_txs(
        &self,
        segment: &str,
        last_seen_txid: Option<&str>,
        limit: u32,
    ) -> Response {
        self.address_txs_opts(segment, last_seen_txid, limit, last_seen_txid.is_none())
    }

    pub fn address_txs_opts(
        &self,
        segment: &str,
        last_seen_txid: Option<&str>,
        limit: u32,
        include_mempool: bool,
    ) -> Response {
        let target = match self.resolve_address_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid address or scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.txs_response(target, last_seen_txid, limit, include_mempool)
    }

    /// `GET /scripthash/:hash/txs` or `/scripthash/:hash/txs/chain[/:last_seen_txid]`.
    pub fn scripthash_txs(
        &self,
        segment: &str,
        last_seen_txid: Option<&str>,
        limit: u32,
    ) -> Response {
        self.scripthash_txs_opts(segment, last_seen_txid, limit, last_seen_txid.is_none())
    }

    pub fn scripthash_txs_opts(
        &self,
        segment: &str,
        last_seen_txid: Option<&str>,
        limit: u32,
        include_mempool: bool,
    ) -> Response {
        let target = match self.resolve_scripthash_seg(segment) {
            Ok(Some(t)) => t,
            Ok(None) => return Response::bad_request("invalid scripthash"),
            Err(e) => return Response::from_store_error(e),
        };
        self.txs_response(target, last_seen_txid, limit, include_mempool)
    }

    fn txs_response(
        &self,
        target: ResolvedTarget,
        last_seen_txid: Option<&str>,
        limit: u32,
        include_mempool: bool,
    ) -> Response {
        let cursor = if let Some(txid_str) = last_seen_txid {
            let Some(wire) = parse_display_hash32(txid_str) else {
                return Response::bad_request("malformed last_seen_txid");
            };
            match self.store.tx(&wire) {
                Ok(Some(tx_row)) => Some((tx_row.height, tx_row.tx_index)),
                Ok(None) => return Response::ok(json!([])),
                Err(e) => return Response::from_store_error(e),
            }
        } else {
            None
        };
        let address_hash = match target {
            ResolvedTarget::Known { address_hash, .. } => address_hash,
            ResolvedTarget::UnusedScripthash => return Response::ok(json!([])),
        };
        let mut out = Vec::new();
        if include_mempool && cursor.is_none() {
            if let Some(mp) = self.mempool {
                let net = self.network();
                for mtx in mp.address_txs(&address_hash) {
                    out.push(render_mempool_tx_value(net, &mtx));
                }
            }
        }
        let page_limit = limit.min(CHAIN_TXS_PER_PAGE);
        let positions = match self
            .store
            .address_tx_positions(&address_hash, cursor, page_limit)
        {
            Ok(p) => p,
            Err(e) => return Response::from_store_error(e),
        };
        out.reserve(positions.len());
        // Cache block headers encountered on this page so txs in the same block
        // don't re-query `blocks`.
        let mut block_cache = std::collections::BTreeMap::<u32, (String, u32)>::new();
        for pos in positions {
            let tx_row = match self.store.tx_at(pos.height, pos.tx_index) {
                Ok(Some(t)) => t,
                Ok(None) => continue,
                Err(e) => return Response::from_store_error(e),
            };
            let (block_hash, block_time) = if let Some(cached) = block_cache.get(&tx_row.height) {
                cached.clone()
            } else {
                let info = self.block_status_fields(tx_row.height);
                block_cache.insert(tx_row.height, info.clone());
                info
            };
            match self.render_tx_value(&tx_row, &block_hash, block_time) {
                Ok(v) => out.push(v),
                Err(e) => return Response::from_store_error(e),
            }
        }
        Response::ok(json!(out))
    }

    /// `GET /tx/:txid` → full transaction detail with `vin`/`vout` and `status`
    /// (serves unconfirmed mempool transactions when not yet confirmed on chain).
    pub fn tx(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        let tx = match self.store.tx(&wire) {
            Ok(Some(t)) => t,
            Ok(None) => {
                if let Some(mp) = self.mempool {
                    if let Some(mtx) = mp.get_tx(&wire) {
                        return Response::ok(render_mempool_tx_value(self.network(), &mtx));
                    }
                }
                return Response::not_found("transaction not found");
            }
            Err(e) => return Response::from_store_error(e),
        };
        let (block_hash, block_time) = self.block_status_fields(tx.height);
        match self.render_tx_value(&tx, &block_hash, block_time) {
            Ok(v) => Response::ok(v),
            Err(e) => Response::from_store_error(e),
        }
    }

    /// Fetch raw transaction bytes from mempool, zero-RPC `RawChainReader`, or RPC fallback.
    fn fetch_raw_tx_bytes(&self, wire: &[u8; 32]) -> Result<Option<Vec<u8>>, Response> {
        if let Some(mp) = self.mempool {
            if let Some(mtx) = mp.get_tx(wire) {
                return Ok(Some(mtx.raw));
            }
        }
        if let Some(rc) = self.raw_chain {
            match self.store.tx_raw_pos(wire) {
                Ok(Some(pos)) => {
                    if let Ok(bytes) = rc.read_raw_tx(
                        pos.blk_file_id,
                        pos.blk_data_offset,
                        pos.tx_offset,
                        pos.tx_len,
                    ) {
                        return Ok(Some(bytes));
                    }
                }
                Ok(None) => {}
                Err(e) => return Err(Response::from_store_error(e)),
            }
        }
        let Some(node) = self.node else {
            return Ok(None);
        };
        match node.get_raw_transaction(&bidx_core::Hash32(*wire)) {
            Ok(raw) => Ok(Some(raw)),
            Err(bidx_live::RpcError::Rpc { code: -5, .. }) => Ok(None),
            Err(e) => Err(Response::server_error(&e.to_string())),
        }
    }

    /// `GET /tx/:txid/hex` → raw transaction hex (`text/plain`).
    pub fn tx_hex(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        match self.fetch_raw_tx_bytes(&wire) {
            Ok(Some(raw)) => Response::ok_text(store::to_hex(&raw)),
            Ok(None) => Response::not_found("transaction not found"),
            Err(resp) => resp,
        }
    }

    /// `GET /tx/:txid/raw` → raw consensus-serialized transaction bytes (`application/octet-stream`).
    pub fn tx_raw(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        match self.fetch_raw_tx_bytes(&wire) {
            Ok(Some(raw)) => Response::ok_bytes(raw),
            Ok(None) => Response::not_found("transaction not found"),
            Err(resp) => resp,
        }
    }

    /// `POST /tx` → broadcast a hex-encoded raw transaction via Bitcoin Core RPC
    /// and return its display-order txid as `text/plain` alongside any optimistic
    /// [`bidx_live::MempoolUpdate`] so callers can trigger instant cache eviction
    /// and Electrum scripthash push notifications (Project 14).
    pub fn post_tx_with_update(
        &self,
        raw_hex_body: &str,
    ) -> (Response, Option<bidx_live::MempoolUpdate>) {
        let trimmed = raw_hex_body.trim();
        if trimmed.is_empty()
            || !trimmed.len().is_multiple_of(2)
            || !trimmed.chars().all(|c| c.is_ascii_hexdigit())
        {
            return (Response::bad_request("invalid raw transaction hex"), None);
        }
        let Ok(raw_bytes) = store::hex_to_bytes(trimmed) else {
            return (Response::bad_request("invalid raw transaction hex"), None); // coverage-exempt — guarded by even-len + is_ascii_hexdigit above
        };
        let Some(node) = self.node else {
            return (
                Response::server_error("broadcast unavailable: no Bitcoin Core RPC configured"),
                None,
            );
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
                (Response::ok_text(txid_disp), upd)
            }
            Err(bidx_live::RpcError::Rpc { message, .. }) => {
                (Response::bad_request(&message), None)
            }
            Err(e) => (Response::server_error(&e.to_string()), None),
        }
    }

    /// `POST /tx` → broadcast a hex-encoded raw transaction via Bitcoin Core RPC
    /// and return its display-order txid as `text/plain`. If `mempool` is attached,
    /// optimistically admits the transaction into the mempool immediately.
    pub fn post_tx(&self, raw_hex_body: &str) -> Response {
        self.post_tx_with_update(raw_hex_body).0
    }

    /// `GET /mempool` → `{ count, vsize, total_fee, fee_histogram }`.
    pub fn mempool_info(&self) -> Response {
        let info = self.mempool.map(|mp| mp.info()).unwrap_or(bidx_live::MempoolInfo {
            count: 0,
            vsize: 0,
            total_fee: 0,
            fee_histogram: Vec::new(),
        });
        let hist: Vec<Value> = info
            .fee_histogram
            .into_iter()
            .map(|(rate, vs)| json!([rate, vs]))
            .collect();
        Response::ok(json!({
            "count": info.count,
            "vsize": info.vsize,
            "total_fee": info.total_fee,
            "fee_histogram": hist,
        }))
    }

    /// `GET /mempool/txids` → JSON array of unconfirmed display-order txids.
    pub fn mempool_txids(&self) -> Response {
        let txids: Vec<String> = self
            .mempool
            .map(|mp| mp.txids().into_iter().map(|t| display_hex(&t)).collect())
            .unwrap_or_default();
        Response::ok(json!(txids))
    }

    /// `GET /mempool/recent` → up to 10 most recent mempool transactions.
    pub fn mempool_recent(&self) -> Response {
        let recent: Vec<Value> = self
            .mempool
            .map(|mp| {
                mp.recent_txs()
                    .into_iter()
                    .map(|r| {
                        json!({
                            "txid": display_hex(&r.txid),
                            "fee": r.fee,
                            "vsize": r.vsize,
                            "value": r.value,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        Response::ok(json!(recent))
    }

    /// `GET /fee-estimates` → `{ "1": sat_vb, ..., "1008": sat_vb }`.
    pub fn fee_estimates(&self) -> Response {
        let mut obj = serde_json::Map::with_capacity(FEE_TARGETS.len());
        if let Some(mp) = self.mempool {
            for (target, rate) in mp.fee_estimates_map() {
                obj.insert(target.to_string(), json!(rate));
            }
        } else {
            for &target in FEE_TARGETS {
                obj.insert(target.to_string(), json!(MIN_RELAY_FEE_SAT_VB));
            }
        }
        Response::ok(Value::Object(obj))
    }

    /// `GET /tx/:txid/status` → confirmation status of a transaction.
    pub fn tx_status(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        let tx = match self.store.tx(&wire) {
            Ok(Some(t)) => t,
            Ok(None) => {
                return Response::ok(json!({
                    "confirmed": false,
                }));
            }
            Err(e) => return Response::from_store_error(e),
        };
        let (block_hash, block_time) = self.block_status_fields(tx.height);
        Response::ok(json!({
            "confirmed": true,
            "block_height": tx.height,
            "block_hash": block_hash,
            "block_time": block_time,
        }))
    }

    fn block_status_fields(&self, height: u32) -> (String, u32) {
        match self.store.block_by_height(height) {
            Ok(Some(b)) => (store::reverse_hex(&b.hash).unwrap_or_default(), b.time),
            _ => (String::new(), 0),
        }
    }

    fn render_tx_value(
        &self,
        tx: &TxRow,
        block_hash: &str,
        block_time: u32,
    ) -> Result<Value, StoreError> {
        let inputs = self.store.tx_inputs_at(tx.height, tx.tx_index)?;
        let outputs = self.store.tx_outputs_at(tx.height, tx.tx_index)?;
        let net = self.network();

        let vin: Vec<Value> = inputs
            .iter()
            .map(|i| {
                let is_cb = i.is_coinbase != 0
                    || (i.prev_vout == 0xffff_ffff && i.prev_txid.chars().all(|c| c == '0'));
                let prevout = if is_cb {
                    Value::Null
                } else {
                    render_txout_value(net, i.spent_script_type, &i.spent_address_hash, i.spent_value_sat)
                };
                json!({
                    "txid": store::reverse_hex(&i.prev_txid).unwrap_or_else(|_| i.prev_txid.clone()),
                    "vout": i.prev_vout,
                    "prevout": prevout,
                    "scriptsig": "",
                    "scriptsig_asm": "",
                    "is_coinbase": is_cb,
                    "sequence": i.sequence,
                })
            })
            .collect();

        let vout: Vec<Value> = outputs
            .iter()
            .map(|o| render_txout_value(net, o.script_type, &o.address_hash, o.value_sat))
            .collect();

        Ok(json!({
            "txid": store::reverse_hex(&tx.txid).unwrap_or_else(|_| tx.txid.clone()),
            "version": tx.version,
            "locktime": tx.locktime,
            "vin": vin,
            "vout": vout,
            "size": tx.size,
            "weight": tx.weight,
            "fee": tx.fee,
            "status": {
                "confirmed": true,
                "block_height": tx.height,
                "block_hash": block_hash,
                "block_time": block_time,
            },
        }))
    }

    /// `GET /tx/:txid/outspends` → one entry per output of the tx matching `electrs` `SpendingValue`.
    pub fn tx_outspends(&self, txid_display: &str) -> Response {
        let Some(wire) = parse_display_hash32(txid_display) else {
            return Response::bad_request("malformed txid");
        };
        let tx = match self.store.tx(&wire) {
            Ok(Some(t)) => t,
            Ok(None) => {
                if let Some(mp) = self.mempool {
                    if let Some(mtx) = mp.get_tx(&wire) {
                        let mut out = Vec::with_capacity(mtx.outputs.len());
                        for o in &mtx.outputs {
                            if let Some(ms) = mp.outpoint_spend(&wire, o.vout) {
                                out.push(json!({
                                    "spent": true,
                                    "txid": display_hex(&ms.spending_txid),
                                    "vin": ms.spending_vin,
                                    "status": { "confirmed": false },
                                }));
                            } else {
                                out.push(json!({ "spent": false }));
                            }
                        }
                        return Response::ok(json!(out));
                    }
                }
                return Response::not_found("transaction not found");
            }
            Err(e) => return Response::from_store_error(e),
        };
        let spends = match self.store.tx_outspends(&wire) {
            Ok(s) => s,
            Err(e) => return Response::from_store_error(e),
        };
        let mut by_vout = std::collections::BTreeMap::<u32, &store::OutspendRow>::new();
        for s in &spends {
            by_vout.insert(s.spent_vout, s);
        }
        let mut out = Vec::with_capacity(tx.output_count as usize);
        for vout in 0..tx.output_count {
            if let Some(s) = by_vout.get(&vout) {
                out.push(json!({
                    "spent": true,
                    "txid": store::reverse_hex(&s.spending_txid).unwrap_or_else(|_| s.spending_txid.clone()),
                    "vin": s.spending_input_index,
                    "status": {
                        "confirmed": true,
                        "block_height": s.height,
                        "block_hash": store::reverse_hex(&s.block_hash).unwrap_or_default(),
                        "block_time": s.block_time,
                    },
                }));
            } else if let Some(ms) = self.mempool.and_then(|mp| mp.outpoint_spend(&wire, vout)) {
                out.push(json!({
                    "spent": true,
                    "txid": display_hex(&ms.spending_txid),
                    "vin": ms.spending_vin,
                    "status": { "confirmed": false },
                }));
            } else {
                out.push(json!({ "spent": false }));
            }
        }
        Response::ok(json!(out))
    }

    /// `GET /address-prefix/:prefix` → matching addresses (up to 10, matching `electrs`).
    pub fn address_prefix(&self, prefix: &str) -> Response {
        if prefix.is_empty() || prefix.len() > 64 {
            return Response::bad_request("invalid prefix");
        }
        let rows = match self.store.address_prefix(prefix, 10) {
            Ok(r) => r,
            Err(e) => return Response::from_store_error(e),
        };
        let out: Vec<String> = rows.into_iter().map(|r| r.address).collect();
        Response::ok(json!(out))
    }
}

fn parse_display_hash32(display_hex: &str) -> Option<[u8; 32]> {
    let wire = store::reverse_hex(display_hex).ok()?;
    store::parse_hex32(&wire).ok()
}

fn display_hex(wire: &[u8; 32]) -> String {
    let mut rev = *wire;
    rev.reverse();
    store::to_hex(&rev)
}

fn render_mempool_tx_value(net: bidx_core::Network, tx: &MempoolTx) -> Value {
    let vin: Vec<Value> = tx
        .inputs
        .iter()
        .map(|i| {
            let prevout = if i.is_coinbase {
                Value::Null
            } else if let Some(p) = &i.prevout {
                render_txout_bytes(net, p.script_type, &p.address_hash, None, p.value_sat)
            } else {
                Value::Null
            };
            json!({
                "txid": display_hex(&i.prev_txid),
                "vout": i.prev_vout,
                "prevout": prevout,
                "scriptsig": "",
                "scriptsig_asm": "",
                "is_coinbase": i.is_coinbase,
                "sequence": i.sequence,
            })
        })
        .collect();

    let vout: Vec<Value> = tx
        .outputs
        .iter()
        .map(|o| {
            render_txout_bytes(
                net,
                o.script_type,
                &o.address_hash,
                Some(&o.script_pubkey),
                o.value_sat,
            )
        })
        .collect();

    json!({
        "txid": display_hex(&tx.txid),
        "version": tx.version,
        "locktime": tx.locktime,
        "vin": vin,
        "vout": vout,
        "size": tx.size,
        "weight": tx.weight,
        "fee": tx.fee,
        "status": {
            "confirmed": false,
        },
    })
}

fn render_txout_bytes(
    net: bidx_core::Network,
    script_type: u8,
    address_hash: &[u8; 32],
    raw_spk: Option<&[u8]>,
    value_sat: u64,
) -> Value {
    let spk_hex = match raw_spk {
        Some(raw) => store::to_hex(raw),
        None => address::script_pubkey(script_type, address_hash)
            .map(|b| store::to_hex(&b))
            .unwrap_or_default(),
    };
    let spk_asm = address::script_pubkey_asm(script_type, address_hash);
    let addr = address::render_address(net, script_type, address_hash);
    let mut obj = serde_json::Map::with_capacity(5);
    obj.insert("scriptpubkey".into(), Value::String(spk_hex));
    obj.insert("scriptpubkey_asm".into(), Value::String(spk_asm));
    obj.insert(
        "scriptpubkey_type".into(),
        Value::String(address::esplora_script_type(script_type).to_string()),
    );
    if let Some(a) = addr {
        obj.insert("scriptpubkey_address".into(), Value::String(a));
    }
    obj.insert("value".into(), json!(value_sat));
    Value::Object(obj)
}

fn empty_stats_json(label: &str, is_scripthash: bool) -> Value {
    let key = if is_scripthash {
        "scripthash"
    } else {
        "address"
    };
    json!({
        key: label,
        "chain_stats": {
            "funded_txo_count": 0,
            "funded_txo_sum": 0,
            "spent_txo_count": 0,
            "spent_txo_sum": 0,
            "tx_count": 0,
        },
        "mempool_stats": {
            "funded_txo_count": 0,
            "funded_txo_sum": 0,
            "spent_txo_count": 0,
            "spent_txo_sum": 0,
            "tx_count": 0,
        },
    })
}

fn render_txout_value(
    net: bidx_core::Network,
    script_type: u8,
    address_hash_hex: &str,
    value_sat: u64,
) -> Value {
    let parsed_hash = store::parse_hex32(address_hash_hex).ok();
    let spk_hex = parsed_hash
        .as_ref()
        .and_then(|h| address::script_pubkey(script_type, h))
        .map(|b| store::to_hex(&b))
        .unwrap_or_default();
    let spk_asm = parsed_hash
        .as_ref()
        .map(|h| address::script_pubkey_asm(script_type, h))
        .unwrap_or_default();
    let addr = parsed_hash
        .as_ref()
        .and_then(|h| address::render_address(net, script_type, h));
    let mut obj = serde_json::Map::with_capacity(5);
    obj.insert("scriptpubkey".into(), Value::String(spk_hex));
    obj.insert("scriptpubkey_asm".into(), Value::String(spk_asm));
    obj.insert(
        "scriptpubkey_type".into(),
        Value::String(address::esplora_script_type(script_type).to_string()),
    );
    if let Some(a) = addr {
        obj.insert("scriptpubkey_address".into(), Value::String(a));
    }
    obj.insert("value".into(), json!(value_sat));
    Value::Object(obj)
}

/// Write a Bitcoin compact-size (varint) integer.
fn write_varint(n: u64, out: &mut Vec<u8>) {
    if n < 0xfd {
        out.push(n as u8);
    } else if n <= 0xffff {
        out.push(0xfd);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n <= 0xffff_ffff {
        out.push(0xfe);
        out.extend_from_slice(&(n as u32).to_le_bytes());
    } else {
        out.push(0xff);
        out.extend_from_slice(&n.to_le_bytes());
    }
}

/// BIP37 `calc_tree_width`: number of nodes at `height` in a tree over
/// `total_transactions` leaves.
fn merkle_tree_width(total_transactions: usize, height: u32) -> usize {
    (total_transactions + (1usize << height) - 1) >> height
}

/// BIP37 `calc_hash`: Merkle hash of the subtree rooted at `pos` (in the
/// node numbering of a tree of height `height`), duplicating the rightmost
/// node when a level has odd width.
fn merkle_calc_hash(
    leaves: &[[u8; 32]],
    total_transactions: usize,
    height: u32,
    pos: usize,
) -> [u8; 32] {
    if height == 0 {
        // Leaves are txids in wire order; out-of-range padding duplicates the
        // final leaf (callers only request in-range positions).
        return leaves[pos.min(leaves.len() - 1)];
    }
    let left = merkle_calc_hash(leaves, total_transactions, height - 1, pos * 2);
    let right_pos = (pos * 2 + 1).min(merkle_tree_width(total_transactions, height - 1) - 1);
    let right = merkle_calc_hash(leaves, total_transactions, height - 1, right_pos);
    let mut buf = [0u8; 64];
    buf[..32].copy_from_slice(&left);
    buf[32..].copy_from_slice(&right);
    bidx_core::dsha256(&buf).0
}

/// BIP37 `traverse_and_build`: emit the depth-first hash/bit stream for a
/// partial Merkle tree committing to the leaves flagged in `matches`.
fn build_partial_merkle(
    leaves: &[[u8; 32]],
    matches: &mut [bool],
    hashes: &mut Vec<[u8; 32]>,
    bits: &mut Vec<bool>,
) {
    let total = leaves.len();
    let height = (usize::BITS - (total.saturating_sub(1)).leading_zeros()) as u32;
    traverse_and_build(leaves, total, height, 0, matches, hashes, bits);
}

fn traverse_and_build(
    leaves: &[[u8; 32]],
    total: usize,
    height: u32,
    pos: usize,
    matches: &mut [bool],
    hashes: &mut Vec<[u8; 32]>,
    bits: &mut Vec<bool>,
) {
    let start = pos << height;
    let end = ((pos + 1) << height).min(total);
    let parent_match = matches[start..end].iter().any(|m| *m);
    bits.push(parent_match);
    if height == 0 || !parent_match {
        // Leaf, or a subtree with no matched transactions: emit the subtree
        // hash and stop descending.
        hashes.push(merkle_calc_hash(leaves, total, height, pos));
        return;
    }
    traverse_and_build(leaves, total, height - 1, pos * 2, matches, hashes, bits);
    if pos * 2 + 1 < merkle_tree_width(total, height - 1) {
        traverse_and_build(
            leaves,
            total,
            height - 1,
            pos * 2 + 1,
            matches,
            hashes,
            bits,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{hex64, store, wire};

    fn cfg() -> &'static Config {
        Box::leak(Box::new(Config::default()))
    }

    #[test]
    fn tip_endpoints_return_plaintext() {
        let (s, _) = store(
            &[("max(height)", r#"{"data":[{"height":840000}],"rows":1}"#)],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let r = e.tip_height();
        assert_eq!(r.status, 200);
        assert_eq!(r.text.as_deref(), Some("840000"));

        // Empty index → 404.
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Esplora::new(&s, cfg());
        assert_eq!(e.tip_height().status, 404);
    }

    #[test]
    fn tip_hash_reverses_display_order_as_plaintext() {
        let disp = hex64(0xab);
        let body = format!(
            r#"{{"data":[{{"height":1,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0x01)),
            wire(&hex64(0x02))
        );
        let (s, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":1}],"rows":1}"#),
                ("WHERE height = 1", &body),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let r = e.tip_hash();
        assert_eq!(r.status, 200);
        assert_eq!(r.text.as_deref(), Some(disp.as_str()));
    }

    #[test]
    fn block_by_height_and_hash_and_genesis_null_prev() {
        let disp = hex64(0xaa);
        let block100 = format!(
            r#"{{"data":[{{"height":100,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1600000000,"version":2,"bits":486604799,"nonce":42,"tx_count":2,"size":1000,"weight":3990}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0xbb)),
            wire(&hex64(0xcc))
        );
        let block0 = format!(
            r#"{{"data":[{{"height":0,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1231006505,"version":1,"bits":486604799,"nonce":2083236893,"tx_count":1,"size":285,"weight":1140}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0x00)),
            wire(&hex64(0xcc))
        );
        let times = r#"{"data":[{"time":1599999900},{"time":1600000000},{"time":1600000100}],"rows":3}"#;
        let (s, _) = store(
            &[
                ("WHERE height = 0", &block0),
                ("SELECT time FROM", times),
                ("FROM bitcoin.blocks", &block100),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());

        let r = e.block(Some(100), None);
        assert_eq!(r.status, 200);
        assert_eq!(r.body["height"], 100);
        assert_eq!(r.body["id"], disp);
        assert_eq!(r.body["tx_count"], 2);
        assert_eq!(r.body["previousblockhash"], hex64(0xbb));
        assert_eq!(r.body["mediantime"], 1600000000);
        assert!((r.body["difficulty"].as_f64().unwrap() - 1.0).abs() < 1e-9);
        assert!(r.body.get("txs").is_none());

        // Genesis block has previousblockhash = null and mediantime = timestamp.
        let r0 = e.block(Some(0), None);
        assert_eq!(r0.status, 200);
        assert!(r0.body["previousblockhash"].is_null());
        assert_eq!(r0.body["mediantime"], 1231006505);

        // By hash (display order).
        let r2 = e.block(None, Some(&disp));
        assert_eq!(r2.status, 200);
        assert_eq!(r2.body["height"], 100);

        // Malformed hash, missing args, and not-found.
        assert_eq!(e.block(None, Some("xyz")).status, 400);
        assert_eq!(e.block(None, None).status, 400);
        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        assert_eq!(Esplora::new(&s_empty, cfg()).block(Some(999), None).status, 404);
    }

    #[test]
    fn blocks_list_header_status_and_txids() {
        let disp0 = hex64(0x10);
        let disp1 = hex64(0x11);
        let b1 = format!(
            r#"{{"height":1,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":100,"version":1,"bits":486604799,"nonce":7,"tx_count":2,"size":300,"weight":1200}}"#,
            wire(&disp1),
            wire(&disp0),
            wire(&hex64(0x22))
        );
        let b0 = format!(
            r#"{{"height":0,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":90,"version":1,"bits":486604799,"nonce":1,"tx_count":1,"size":285,"weight":1140}}"#,
            wire(&disp0),
            wire(&hex64(0x00)),
            wire(&hex64(0x33))
        );
        let list_body = format!(r#"{{"data":[{b1},{b0}],"rows":2}}"#);
        let single_b0 = format!(r#"{{"data":[{b0}],"rows":1}}"#);
        let single_b1 = format!(r#"{{"data":[{b1}],"rows":1}}"#);
        let txids = format!(
            r#"{{"data":[{{"txid":"{}"}},{{"txid":"{}"}}],"rows":2}}"#,
            wire(&hex64(0xaa)),
            wire(&hex64(0xbb))
        );
        let times = r#"{"data":[{"time":90},{"time":100}],"rows":2}"#;
        let (s, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":1}],"rows":1}"#),
                ("ORDER BY height DESC", &list_body),
                ("SELECT time FROM", times),
                ("FROM bitcoin.transactions", &txids),
                ("WHERE height = 1", &single_b1),
                (&format!("unhex('{}')", wire(&disp0)), &single_b0),
                (&format!("unhex('{}')", wire(&disp1)), &single_b1),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());

        // /blocks (no start_height uses tip) and /blocks/:start_height
        let r = e.blocks(None);
        assert_eq!(r.status, 200);
        assert_eq!(r.body.as_array().unwrap().len(), 2);
        assert_eq!(r.body[0]["height"], 1);
        assert_eq!(r.body[1]["height"], 0);

        let r_explicit = e.blocks(Some(1));
        assert_eq!(r_explicit.status, 200);
        assert_eq!(r_explicit.body.as_array().unwrap().len(), 2);

        // /blocks on empty DB → []
        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e_empty = Esplora::new(&s_empty, cfg());
        assert_eq!(e_empty.blocks(None).body, json!([]));

        // /block/:hash/header → 160 hex chars plaintext
        let hdr = e.block_header(&disp1);
        assert_eq!(hdr.status, 200);
        assert_eq!(hdr.text.as_ref().unwrap().len(), 160);
        assert_eq!(e.block_header("bad").status, 400);
        assert_eq!(e_empty.block_header(&disp1).status, 404);

        // /block/:hash/status → block 0 has next_best = disp1, block 1 (tip) has next_best = null, unknown has in_best_chain = false
        let st0 = e.block_status(&disp0);
        assert_eq!(st0.status, 200);
        assert_eq!(st0.body["in_best_chain"], true);
        assert_eq!(st0.body["height"], 0);
        assert_eq!(st0.body["next_best"], disp1);

        let st1 = e.block_status(&disp1);
        assert_eq!(st1.body["in_best_chain"], true);
        assert!(st1.body["next_best"].is_null());

        let st_missing = e_empty.block_status(&disp1);
        assert_eq!(st_missing.status, 200);
        assert_eq!(st_missing.body["in_best_chain"], false);
        assert!(st_missing.body["height"].is_null());
        assert_eq!(e.block_status("bad").status, 400);

        // /block/:hash/txids
        let txs = e.block_txids(&disp1);
        assert_eq!(txs.status, 200);
        assert_eq!(txs.body, json!([hex64(0xaa), hex64(0xbb)]));
        assert_eq!(e.block_txids("bad").status, 400);
        assert_eq!(e_empty.block_txids(&disp1).status, 404);
    }

    #[test]
    fn block_hash_at_height_and_missing() {
        let disp = hex64(0xaa);
        let block = format!(
            r#"{{"data":[{{"height":7,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0)),
            wire(&hex64(0))
        );
        let (s, _) = store(
            &[("FROM bitcoin.blocks", &block)],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let r = e.block_hash_at_height(7);
        assert_eq!(r.status, 200);
        assert_eq!(r.text.as_deref(), Some(disp.as_str()));
        // Missing.
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Esplora::new(&s, cfg());
        assert_eq!(e.block_hash_at_height(7).status, 404);
    }

    #[test]
    fn address_and_scripthash_stats_utxos_and_paginated_txs() {
        let txid1_disp = hex64(0xaa);
        let txid2_disp = hex64(0xbb);
        let bhash_disp = hex64(0xcc);
        let stats = r#"{"data":[{"funded_count":2,"funded_sum":10000,"spent_count":1,"spent_sum":4000,"history_count":3}],"rows":1}"#;
        let zero_stats = r#"{"data":[{"funded_count":0,"funded_sum":0,"spent_count":0,"spent_sum":0,"history_count":0}],"rows":1}"#;
        let tx_count = r#"{"data":[{"cnt":2}],"rows":1}"#;
        let utxos = format!(
            r#"{{"data":[{{"txid":"{}","output_index":1,"value_sat":"6000","height":50,"tx_index":0,"block_hash":"{}","block_time":1700000050}}],"rows":1}}"#,
            wire(&txid1_disp),
            wire(&bhash_disp)
        );
        let positions = r#"{"data":[{"txid":"aa","height":60,"tx_index":1},{"txid":"bb","height":60,"tx_index":0},{"txid":"cc","height":99,"tx_index":0}],"rows":3}"#;
        let tx1 = format!(
            r#"{{"data":[{{"txid":"{}","height":60,"tx_index":1,"version":2,"locktime":0,"size":200,"weight":800,"fee":"500","output_count":1}}],"rows":1}}"#,
            wire(&txid2_disp)
        );
        let tx0 = format!(
            r#"{{"data":[{{"txid":"{}","height":60,"tx_index":0,"version":2,"locktime":0,"size":150,"weight":600,"fee":"0","output_count":1}}],"rows":1}}"#,
            wire(&txid1_disp)
        );
        let block60 = format!(
            r#"{{"data":[{{"height":60,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1700000060,"version":2,"bits":486604799,"nonce":1,"tx_count":2,"size":350,"weight":1400}}],"rows":1}}"#,
            wire(&bhash_disp),
            wire(&hex64(0x01)),
            wire(&hex64(0x02))
        );
        let (s, _) = store(
            &[
                ("FROM bitcoin.address_stats", stats),
                ("uniqExact", tx_count),
                ("utxos_by_address", &utxos),
                ("GROUP BY height, tx_index", positions),
                ("FROM bitcoin.transactions_by_txid", &tx1),
                ("FROM bitcoin.transactions WHERE height = 60 AND tx_index = 1", &tx1),
                ("FROM bitcoin.transactions WHERE height = 60 AND tx_index = 0", &tx0),
                ("FROM bitcoin.transactions WHERE height = 99", r#"{"data":[],"rows":0}"#),
                ("FROM bitcoin.blocks WHERE height = 60", &block60),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let addr = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa";

        let r = e.address(addr);
        assert_eq!(r.status, 200);
        assert_eq!(r.body["address"], addr);
        assert_eq!(r.body["chain_stats"]["funded_txo_sum"], 10000);
        assert_eq!(r.body["chain_stats"]["spent_txo_sum"], 4000);
        assert_eq!(r.body["chain_stats"]["tx_count"], 2);

        let r = e.address_utxo(addr, 50);
        assert_eq!(r.body[0]["vout"], 1);
        assert_eq!(r.body[0]["value"], 6000);
        assert_eq!(r.body[0]["status"]["block_height"], 50);
        assert_eq!(r.body[0]["status"]["block_hash"], bhash_disp);
        assert_eq!(r.body[0]["status"]["block_time"], 1700000050);

        // /address/:addr/txs returns full tx objects newest-first, skipping missing tx rows
        // and reusing cached block headers for txs in the same block.
        let r = e.address_txs(addr, None, 50);
        assert_eq!(r.status, 200, "address_txs failed: {:?}", r.body);
        let arr = r.body.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["txid"], txid2_disp);
        assert_eq!(arr[0]["status"]["block_hash"], bhash_disp);
        assert_eq!(arr[1]["txid"], txid1_disp);

        // Cursor pagination with valid, unknown, and malformed last_seen_txid.
        let r_cursor = e.address_txs(addr, Some(&txid2_disp), 25);
        assert_eq!(r_cursor.status, 200);
        assert_eq!(e.address_txs(addr, Some("bad"), 25).status, 400);
        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e_empty = Esplora::new(&s_empty, cfg());
        assert_eq!(e_empty.address_txs(addr, Some(&txid2_disp), 25).body, json!([]));

        // Zeroed stats row (e.g. post-reorg) bumps address_not_found metric.
        let m = Metrics::new();
        let (s_zero, _) = store(
            &[
                ("FROM bitcoin.address_stats", zero_stats),
                ("uniqExact", r#"{"data":[{"cnt":0}],"rows":1}"#),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e_zero = Esplora::with_metrics(&s_zero, cfg(), &m);
        assert_eq!(e_zero.address(addr).status, 200);
        assert!(m.registry.render().contains("bidx_address_not_found_total 1\n"));

        // Invalid address / scripthash → 400.
        assert_eq!(e.address("not-an-address").status, 400);
        assert_eq!(e.address_utxo("not-an-address", 10).status, 400);
        assert_eq!(e.address_txs("not-an-address", None, 10).status, 400);
        assert_eq!(e.scripthash("not-hex").status, 400);
        assert_eq!(e.scripthash_utxo("not-hex", 10).status, 400);
        assert_eq!(e.scripthash_txs("not-hex", None, 10).status, 400);
    }

    #[test]
    fn scripthash_routes_handle_known_and_unused_scripthashes() {
        let addr = "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4";
        let (_, hash) = address::parse_address(bidx_core::Network::Mainnet, addr).unwrap();
        let sh = address::scripthash(&address::script_pubkey(4, &hash).unwrap());
        let sh_hex = store::to_hex(&sh);

        let map = format!(
            r#"{{"data":[{{"script_type":4,"address_hash":"{}"}}],"rows":1}}"#,
            store::to_hex(&hash)
        );
        let stats = r#"{"data":[{"funded_count":1,"funded_sum":100,"spent_count":0,"spent_sum":0,"history_count":1}],"rows":1}"#;
        let tx_count = r#"{"data":[{"cnt":1}],"rows":1}"#;
        let (s, m) = store(
            &[
                ("FROM bitcoin.scripthash_map", &map),
                ("FROM bitcoin.address_stats", stats),
                ("uniqExact", tx_count),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let r = e.scripthash(&sh_hex);
        assert_eq!(r.status, 200);
        assert_eq!(r.body["scripthash"], sh_hex);
        assert_eq!(r.body["chain_stats"]["funded_txo_sum"], 100);
        assert!(m.saw("scripthash_map"));
        assert_eq!(e.scripthash_utxo(&sh_hex, 10).status, 200);
        assert_eq!(e.scripthash_txs(&sh_hex, None, 10).status, 200);

        // An unused 64-hex scripthash returns 200 with zeroed stats / empty arrays!
        let (s_unused, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e_unused = Esplora::new(&s_unused, cfg());
        let unused = hex64(0x99);
        let r_unused = e_unused.scripthash(&unused);
        assert_eq!(r_unused.status, 200);
        assert_eq!(r_unused.body["scripthash"], unused);
        assert_eq!(r_unused.body["chain_stats"]["tx_count"], 0);
        assert_eq!(e_unused.scripthash_utxo(&unused, 10).body, json!([]));
        assert_eq!(e_unused.scripthash_txs(&unused, None, 10).body, json!([]));
    }

    #[test]
    fn tx_detail_status_and_outspends_include_full_electrs_fields() {
        let txid_disp = hex64(0xaa);
        let bhash_disp = hex64(0xbb);
        let p2pkh_hash = "62e907b15cbf27d5425399ebf6f0fb50ebb88f18".to_string() + &"0".repeat(24);
        let tx = format!(
            r#"{{"data":[{{"txid":"{}","height":100,"tx_index":1,"version":2,"locktime":10,"size":225,"weight":900,"fee":"1500","output_count":2}}],"rows":1}}"#,
            wire(&txid_disp)
        );
        let block = format!(
            r#"{{"data":[{{"height":100,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1700000100,"version":2,"bits":486604799,"nonce":1,"tx_count":2,"size":500,"weight":2000}}],"rows":1}}"#,
            wire(&bhash_disp),
            wire(&hex64(0x00)),
            wire(&hex64(0x00))
        );
        let inputs = format!(
            r#"{{"data":[{{"input_index":0,"prev_txid":"{}","prev_vout":0,"sequence":4294967294,"is_coinbase":0,"spent_value_sat":"6500","spent_script_type":2,"spent_address_hash":"{}"}},{{"input_index":1,"prev_txid":"{}","prev_vout":4294967295,"sequence":4294967295,"is_coinbase":1,"spent_value_sat":"0","spent_script_type":0,"spent_address_hash":"{}"}}],"rows":2}}"#,
            wire(&hex64(0x77)),
            p2pkh_hash,
            "0".repeat(64),
            "0".repeat(64),
        );
        let outputs = format!(
            r#"{{"data":[{{"output_index":0,"value_sat":"5000","script_type":2,"address_hash":"{}"}},{{"output_index":1,"value_sat":"0","script_type":7,"address_hash":"{}"}}],"rows":2}}"#,
            p2pkh_hash,
            "0".repeat(64)
        );
        let outspends = format!(
            r#"{{"data":[{{"spent_vout":0,"spending_txid":"{}","spending_input_index":2,"height":101,"block_hash":"{}","block_time":1700000200}}],"rows":1}}"#,
            wire(&hex64(0x88)),
            wire(&hex64(0xcc)),
        );
        let (s, _) = store(
            &[
                ("FROM bitcoin.transactions_by_txid", &tx),
                ("FROM bitcoin.transactions", &tx),
                ("FROM bitcoin.inputs", &inputs),
                ("FROM bitcoin.outputs", &outputs),
                ("FROM bitcoin.spends_by_spent_outpoint", &outspends),
                ("FROM bitcoin.blocks", &block),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());

        let r = e.tx(&txid_disp);
        assert_eq!(r.status, 200);
        assert_eq!(r.body["txid"], txid_disp);
        assert_eq!(r.body["version"], 2);
        assert_eq!(r.body["locktime"], 10);
        assert_eq!(r.body["size"], 225);
        assert_eq!(r.body["weight"], 900);
        assert_eq!(r.body["fee"], 1500);
        assert_eq!(r.body["status"]["block_height"], 100);
        assert_eq!(r.body["status"]["block_hash"], bhash_disp);
        assert_eq!(r.body["status"]["block_time"], 1700000100);

        // Regular input has prevout with value, type, spk, and address; coinbase has prevout = null.
        assert_eq!(r.body["vin"][0]["txid"], hex64(0x77));
        assert_eq!(r.body["vin"][0]["sequence"], 4294967294u64);
        assert_eq!(r.body["vin"][0]["is_coinbase"], false);
        assert_eq!(r.body["vin"][0]["prevout"]["value"], 6500);
        assert_eq!(r.body["vin"][0]["prevout"]["scriptpubkey_type"], "p2pkh");
        assert_eq!(
            r.body["vin"][0]["prevout"]["scriptpubkey_address"],
            "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"
        );
        assert_eq!(r.body["vin"][1]["is_coinbase"], true);
        assert!(r.body["vin"][1]["prevout"].is_null());

        // Outputs: P2PKH has scriptpubkey_address, OP_RETURN omits scriptpubkey_address.
        assert_eq!(
            r.body["vout"][0]["scriptpubkey_address"],
            "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"
        );
        assert_eq!(r.body["vout"][0]["scriptpubkey_type"], "p2pkh");
        assert_eq!(r.body["vout"][1]["scriptpubkey_type"], "op_return");
        assert!(r.body["vout"][1].get("scriptpubkey_address").is_none());

        // /tx/:txid/status confirmed + unconfirmed (missing) + malformed.
        let st = e.tx_status(&txid_disp);
        assert_eq!(st.status, 200);
        assert_eq!(st.body["confirmed"], true);
        assert_eq!(st.body["block_time"], 1700000100);
        assert_eq!(e.tx_status("nope").status, 400);

        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e_empty = Esplora::new(&s_empty, cfg());
        assert_eq!(e_empty.tx_status(&txid_disp).body, json!({"confirmed": false}));

        // Outspends: output 0 spent (with vin, block_hash, block_time), output 1 unspent ({spent: false}).
        let r = e.tx_outspends(&txid_disp);
        assert_eq!(r.status, 200);
        let arr = r.body.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["spent"], true);
        assert_eq!(arr[0]["txid"], hex64(0x88));
        assert_eq!(arr[0]["vin"], 2);
        assert_eq!(arr[0]["status"]["block_hash"], hex64(0xcc));
        assert_eq!(arr[0]["status"]["block_time"], 1700000200);
        assert_eq!(arr[1], json!({"spent": false}));

        // Malformed txid → 400.
        assert_eq!(e.tx("nope").status, 400);
        assert_eq!(e.tx_outspends("nope").status, 400);
    }

    #[test]
    fn tx_not_found() {
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Esplora::new(&s, cfg());
        assert_eq!(e.tx(&hex64(0xaa)).status, 404);
        assert_eq!(e.tx_outspends(&hex64(0xaa)).status, 404);
    }

    #[test]
    fn address_prefix_endpoint() {
        let body = r#"{"data":[{"address":"bc1qxyz","script_type":4},{"address":"bc1qabc","script_type":4}],"rows":2}"#;
        let (s, _) = store(&[("address_prefix", body)], r#"{"data":[],"rows":0}"#);
        let e = Esplora::new(&s, cfg());
        let r = e.address_prefix("bc1q");
        assert_eq!(r.status, 200);
        assert_eq!(r.body.as_array().unwrap().len(), 2);
        assert_eq!(r.body[0], "bc1qxyz");
        assert_eq!(e.address_prefix("").status, 400);
        assert_eq!(e.address_prefix(&"a".repeat(65)).status, 400);
    }

    #[test]
    fn store_failures_map_to_500() {
        struct Failing;
        impl crate::store::Transport for Failing {
            fn query(&self, _: &str) -> Result<String, StoreError> {
                Err(StoreError::Transport("down".into()))
            }
        }
        let s = Store::new(Box::new(Failing), "bitcoin");
        let e = Esplora::new(&s, cfg());
        let addr = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa";
        let sh = hex64(0x55);
        assert_eq!(e.tip_height().status, 500);
        assert_eq!(e.tip_hash().status, 500);
        assert_eq!(e.block(Some(1), None).status, 500);
        assert_eq!(e.blocks(None).status, 500);
        assert_eq!(e.blocks(Some(1)).status, 500);
        assert_eq!(e.block_header(&sh).status, 500);
        assert_eq!(e.block_status(&sh).status, 500);
        assert_eq!(e.block_txids(&sh).status, 500);
        assert_eq!(e.block_hash_at_height(1).status, 500);
        assert_eq!(e.address(addr).status, 500);
        assert_eq!(e.address_utxo(addr, 10).status, 500);
        assert_eq!(e.address_txs(addr, None, 10).status, 500);
        assert_eq!(e.address_txs(addr, Some(&sh), 10).status, 500);
        assert_eq!(e.scripthash(&sh).status, 500);
        assert_eq!(e.scripthash_utxo(&sh, 10).status, 500);
        assert_eq!(e.scripthash_txs(&sh, None, 10).status, 500);
        assert_eq!(e.tx(&sh).status, 500);
        assert_eq!(e.tx_status(&sh).status, 500);
        assert_eq!(e.tx_outspends(&sh).status, 500);
        assert_eq!(e.address_prefix("bc1q").status, 500);
        assert_eq!(e.address(&sh).status, 500);
        assert_eq!(e.address_utxo(&sh, 10).status, 500);
        assert_eq!(e.address_txs(&sh, None, 10).status, 500);
    }

    #[test]
    fn partial_store_failures_surface_500() {
        // Exercise secondary-query error arms (e.g. block found, but mediantime /
        // next_best / txids / inputs / address_tx_count / tx_at fail).
        let disp = hex64(0xaa);
        let b1 = format!(
            r#"{{"data":[{{"height":1,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":100,"version":1,"bits":486604799,"nonce":1,"tx_count":1,"size":285,"weight":1140}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0x01)),
            wire(&hex64(0x02))
        );
        let stats = r#"{"data":[{"funded_count":1,"funded_sum":100,"spent_count":0,"spent_sum":0,"history_count":1}],"rows":1}"#;
        let positions = r#"{"data":[{"txid":"aa","height":1,"tx_index":0}],"rows":1}"#;
        let tx_row = format!(
            r#"{{"data":[{{"txid":"{}","height":1,"tx_index":0,"version":1,"locktime":0,"size":100,"weight":400,"fee":"0","output_count":1}}],"rows":1}}"#,
            wire(&disp)
        );

        struct SelectiveFail {
            fail_on: &'static str,
            b1: String,
            stats: String,
            positions: String,
            tx_row: String,
        }
        impl crate::store::Transport for SelectiveFail {
            fn query(&self, sql: &str) -> Result<String, StoreError> {
                if sql.contains(self.fail_on) {
                    return Err(StoreError::Transport("selective fail".into()));
                }
                if sql.contains("max(height)") {
                    return Ok(r#"{"data":[{"height":1}],"rows":1}"#.to_string());
                }
                if sql.contains("FROM bitcoin.address_stats") {
                    return Ok(self.stats.clone());
                }
                if sql.contains("GROUP BY height, tx_index") {
                    return Ok(self.positions.clone());
                }
                if sql.contains("FROM bitcoin.transactions") {
                    return Ok(self.tx_row.clone());
                }
                if sql.contains("FROM bitcoin.blocks") {
                    return Ok(self.b1.clone());
                }
                Ok(r#"{"data":[],"rows":0}"#.to_string())
            }
        }

        let make = |fail_on: &'static str| {
            Store::new(
                Box::new(SelectiveFail {
                    fail_on,
                    b1: b1.clone(),
                    stats: stats.to_string(),
                    positions: positions.to_string(),
                    tx_row: tx_row.clone(),
                }),
                "bitcoin",
            )
        };
        let addr = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa";

        // tip_hash block lookup fails (tip_height succeeds via max(height), block_by_height fails on WHERE height = 1)
        assert_eq!(Esplora::new(&make("WHERE height = 1 LIMIT 1"), cfg()).tip_hash().status, 500);
        // block / blocks mediantime fails
        assert_eq!(Esplora::new(&make("SELECT time FROM"), cfg()).block(Some(1), None).status, 500);
        assert_eq!(Esplora::new(&make("SELECT time FROM"), cfg()).blocks(Some(1)).status, 500);
        // block_status next_best lookup fails
        assert_eq!(Esplora::new(&make("WHERE height = 2"), cfg()).block_status(&disp).status, 500);
        // block_txids second query fails
        assert_eq!(
            Esplora::new(&make("FROM bitcoin.transactions"), cfg())
                .block_txids(&disp)
                .status,
            500
        );
        // address stats succeeds, address_tx_count fails
        assert_eq!(Esplora::new(&make("uniqExact"), cfg()).address(addr).status, 500);
        // address_txs positions succeed, tx_at fails
        assert_eq!(
            Esplora::new(&make("WHERE height = 1 AND tx_index = 0"), cfg())
                .address_txs(addr, None, 10)
                .status,
            500
        );
        // address_txs tx_at succeeds, tx_inputs_at fails
        assert_eq!(
            Esplora::new(&make("FROM bitcoin.inputs"), cfg())
                .address_txs(addr, None, 10)
                .status,
            500
        );
        // address_txs with last_seen_txid when store.tx(&wire) fails
        assert_eq!(
            Esplora::new(&make("FROM bitcoin.transactions_by_txid"), cfg())
                .address_txs(addr, Some(&disp), 10)
                .status,
            500
        );
        // tx succeeds on tx lookup, fails on outputs
        assert_eq!(
            Esplora::new(&make("FROM bitcoin.outputs"), cfg())
                .tx(&disp)
                .status,
            500
        );
    }

    #[test]
    fn tip_block_missing_and_malformed_hashes() {
        let (s, _) = store(
            &[("max(height)", r#"{"data":[{"height":9}],"rows":1}"#)],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        assert_eq!(e.tip_hash().status, 404);

        let (s_empty, _) = store(&[], r#"{"data":[],"rows":0}"#);
        assert_eq!(Esplora::new(&s_empty, cfg()).tip_hash().status, 404);

        // Malformed hex in stored block row → 500 across header/status/hash/tip.
        let disp = hex64(0xaa);
        let bad_block = r#"{"data":[{"height":1,"hash":"zz","prev_hash":"zz","merkle_root":"zz","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}],"rows":1}"#;
        let good_b0 = format!(
            r#"{{"data":[{{"height":0,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1,"version":1,"bits":1,"nonce":1,"tx_count":0,"size":1,"weight":1}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0)),
            wire(&hex64(0))
        );
        let (s_bad, _) = store(
            &[
                ("max(height)", r#"{"data":[{"height":1}],"rows":1}"#),
                (&format!("unhex('{}')", wire(&disp)), &good_b0),
                ("FROM bitcoin.blocks", bad_block),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e_bad = Esplora::new(&s_bad, cfg());
        assert_eq!(e_bad.block(Some(1), None).status, 500);
        assert_eq!(e_bad.block_hash_at_height(1).status, 500);
        assert_eq!(e_bad.tip_hash().status, 500);
        // block_status: b0 found, next_best (height=1) has malformed hash "zz" → 500
        assert_eq!(e_bad.block_status(&disp).status, 500);

        let (s_bad_hdr, _) = store(
            &[("FROM bitcoin.blocks", bad_block)],
            r#"{"data":[],"rows":0}"#,
        );
        assert_eq!(Esplora::new(&s_bad_hdr, cfg()).block_header(&disp).status, 500);
    }

    #[test]
    fn tx_detail_survives_missing_block_and_malformed_txid_fallbacks() {
        let tx = r#"{"data":[{"txid":"zz","height":100,"tx_index":0,"version":1,"locktime":0,"size":100,"weight":400,"fee":"1","output_count":1}],"rows":1}"#.to_string();
        let spends = r#"{"data":[{"spent_vout":0,"spending_txid":"zz","spending_input_index":0,"height":2,"block_hash":"zz","block_time":5}],"rows":1}"#;
        let inputs = r#"{"data":[{"input_index":0,"prev_txid":"0000000000000000000000000000000000000000000000000000000000000000","prev_vout":4294967295,"sequence":0,"is_coinbase":0,"spent_value_sat":"0","spent_script_type":0,"spent_address_hash":"00"}],"rows":1}"#;
        let (s, _) = store(
            &[
                ("FROM bitcoin.transactions_by_txid", &tx),
                ("FROM bitcoin.transactions", &tx),
                ("FROM bitcoin.inputs", inputs),
                ("FROM bitcoin.spends_by_spent_outpoint", spends),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let r = e.tx(&hex64(0xaa));
        assert_eq!(r.status, 200);
        assert_eq!(r.body["status"]["block_hash"], "");
        assert_eq!(r.body["txid"], "zz");
        assert_eq!(r.body["vin"][0]["is_coinbase"], true);

        let r_sp = e.tx_outspends(&hex64(0xaa));
        assert_eq!(r_sp.status, 200);
        assert_eq!(r_sp.body[0]["txid"], "zz");

        // Unparseable spends JSON → 500
        let (s_err, _) = store(
            &[
                ("FROM bitcoin.transactions_by_txid", &tx),
                ("FROM bitcoin.transactions", &tx),
                ("FROM bitcoin.spends_by_spent_outpoint", "not json"),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        assert_eq!(Esplora::new(&s_err, cfg()).tx_outspends(&hex64(0xaa)).status, 500);
    }

    #[test]
    fn address_not_found_metrics_and_response_constructors() {
        let m = Metrics::new();
        let (s, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e = Esplora::with_metrics(&s, cfg(), &m);
        assert_eq!(e.address("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa").status, 200);
        assert!(m.registry.render().contains("bidx_address_not_found_total 1\n"));
        assert_eq!(e.address("not-an-address").status, 400);
        assert!(m.registry.render().contains("bidx_address_not_found_total 1\n"));

        let e_nom = Esplora::new(&s, cfg());
        assert_eq!(e_nom.address("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa").status, 200);

        assert_eq!(Response::ok(json!(1)).status, 200);
        assert_eq!(Response::ok_text("abc").text.as_deref(), Some("abc"));
        assert_eq!(Response::not_found("x").status, 404);
        assert_eq!(Response::bad_request("x").status, 400);
        let err = Response::from_store_error(StoreError::Transport("boom".into()));
        assert_eq!(err.status, 500);
        assert!(err.body["error"].as_str().unwrap().contains("boom"));
        // Exercise Payload enum Debug/Clone/PartialEq.
        let p = Payload::Text("hi".into());
        assert_eq!(p.clone(), Payload::Text("hi".into()));
        assert_ne!(p, Payload::Json(json!(1)));
        let _ = format!("{p:?}");
    }

    #[test]
    fn block_filter_and_header_serve_materialized_and_synthesized_filters() {
        let disp_hash = hex64(0x22);
        let mut wire = [0u8; 32];
        hex::decode_to_slice(&disp_hash, &mut wire).unwrap();
        wire.reverse();
        let wire_hex = hex::encode(wire);
        let blk_json = format!(
            r#"{{"data":[{{"height":0,"hash":"{wire_hex}","prev_hash":"{z}","merkle_root":"{z}","time":1,"version":1,"bits":486604799,"nonce":0,"tx_count":1,"size":285,"weight":1140}}],"rows":1}}"#,
            z = "00".repeat(32)
        );
        // 1. Pre-materialized in `block_filters`
        let bf_json = format!(
            r#"{{"data":[{{"height":0,"block_hash":"{wire_hex}","filter_hash":"{z}","filter_header":"{fh}","filter_bytes":[1,127,168,128]}}],"rows":1}}"#,
            z = "00".repeat(32),
            fh = "11".repeat(32)
        );
        let (s_mat, _) = store(
            &[
                ("FROM bitcoin.blocks", &blk_json),
                ("FROM bitcoin.block_filters", &bf_json),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e_mat = Esplora::new(&s_mat, cfg());
        let r_f = e_mat.block_filter(&disp_hash);
        assert_eq!(r_f.status, 200);
        assert_eq!(r_f.bytes.as_deref(), Some(&[1u8, 127, 168, 128][..]));
        let r_fh = e_mat.block_filter_header(&disp_hash);
        assert_eq!(r_fh.status, 200);
        assert_eq!(r_fh.text.as_deref(), Some("11".repeat(32).as_str()));

        // 2. Synthesized on the fly from `outputs UNION ALL inputs` (height=0 and height=5)
        let scripts_json = format!(
            r#"{{"data":[{{"script_type":4,"address_hash":"{ah}"}}],"rows":1}}"#,
            ah = "aa".repeat(20) + &"00".repeat(12)
        );
        let (s_syn0, _) = store(
            &[
                ("FROM bitcoin.blocks", &blk_json),
                ("UNION ALL", &scripts_json),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e_syn0 = Esplora::new(&s_syn0, cfg());
        assert_eq!(e_syn0.block_filter(&disp_hash).status, 200);
        assert_eq!(e_syn0.block_filter_header(&disp_hash).status, 200);

        let blk5_json = blk_json.replace(r#""height":0"#, r#""height":5"#);
        let (s_syn5, _) = store(
            &[
                ("FROM bitcoin.blocks", &blk5_json),
                ("UNION ALL", &scripts_json),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        assert_eq!(Esplora::new(&s_syn5, cfg()).block_filter_header(&disp_hash).status, 200);

        // 3. Error cases: malformed hash (400), missing block (404)
        assert_eq!(e_syn0.block_filter("bad").status, 400);
        assert_eq!(e_syn0.block_filter_header("bad").status, 400);
        let (s_404, _) = store(&[], r#"{"data":[],"rows":0}"#);
        assert_eq!(Esplora::new(&s_404, cfg()).block_filter(&disp_hash).status, 404);
    }

    #[test]
    fn block_txs_paginates_full_transactions_with_inputs_and_outputs() {
        let disp = hex64(0x11);
        let txid_a = hex64(0xaa);
        let txid_b = hex64(0xbb);
        let p2pkh = "62e907b15cbf27d5425399ebf6f0fb50ebb88f18".to_string() + &"0".repeat(24);
        let block = format!(
            r#"{{"data":[{{"height":1,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":100,"version":1,"bits":486604799,"nonce":7,"tx_count":2,"size":300,"weight":1200}}],"rows":1}}"#,
            wire(&disp),
            wire(&hex64(0x00)),
            wire(&hex64(0x22))
        );
        let txs = format!(
            r#"{{"data":[{{"txid":"{}","tx_index":0,"version":1,"locktime":0,"size":100,"weight":400,"fee":"0"}},{{"txid":"{}","tx_index":1,"version":2,"locktime":5,"size":200,"weight":800,"fee":"1500"}}],"rows":2}}"#,
            wire(&txid_a),
            wire(&txid_b)
        );
        let inputs = format!(
            r#"{{"data":[{{"tx_index":0,"input_index":0,"prev_txid":"{}","prev_vout":4294967295,"sequence":4294967295,"is_coinbase":1,"spent_value_sat":"0","spent_script_type":0,"spent_address_hash":"{}"}},{{"tx_index":1,"input_index":0,"prev_txid":"{}","prev_vout":0,"sequence":4294967294,"is_coinbase":0,"spent_value_sat":"6500","spent_script_type":2,"spent_address_hash":"{}"}}],"rows":2}}"#,
            "0".repeat(64),
            "0".repeat(64),
            wire(&txid_a),
            p2pkh
        );
        let outputs = format!(
            r#"{{"data":[{{"tx_index":0,"output_index":0,"value_sat":"5000000000","script_type":2,"address_hash":"{p2pkh}"}},{{"tx_index":1,"output_index":0,"value_sat":"5000","script_type":2,"address_hash":"{p2pkh}"}}],"rows":2}}"#
        );
        let (s, mock) = store(
            &[
                ("FROM bitcoin.blocks", &block),
                ("tx_index, version, locktime", &txs),
                ("FROM bitcoin.inputs", &inputs),
                ("FROM bitcoin.outputs", &outputs),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());
        let r = e.block_txs(&disp, 0);
        assert_eq!(r.status, 200);
        let arr = r.body.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["txid"], txid_a);
        assert_eq!(arr[0]["vin"][0]["is_coinbase"], true);
        assert!(arr[0]["vin"][0]["prevout"].is_null());
        assert_eq!(arr[0]["vout"][0]["value"], 5_000_000_000u64);
        assert_eq!(arr[1]["fee"], 1500);
        assert_eq!(arr[1]["status"]["block_height"], 1);
        assert_eq!(arr[1]["status"]["confirmed"], true);
        assert_eq!(arr[1]["vin"][0]["prevout"]["scriptpubkey_type"], "p2pkh");
        assert!(mock.saw("tx_index >= 0"));
        assert!(mock.saw("LIMIT 25"));
        assert!(mock.saw("tx_index < 0 + 25"));

        // Explicit start index is forwarded to the query.
        let r = e.block_txs(&disp, 25);
        assert_eq!(r.status, 200);
        assert!(mock.saw("tx_index >= 25"));
        assert!(mock.saw("tx_index < 25 + 25"));
        // Start index past the mocked page → empty array.
        let (s_empty, _) = store(
            &[("FROM bitcoin.blocks", &block)],
            r#"{"data":[],"rows":0}"#,
        );
        let e_empty = Esplora::new(&s_empty, cfg());
        assert_eq!(e_empty.block_txs(&disp, 999).body, json!([]));
        // Unknown block and malformed hash.
        let (s_404, _) = store(&[], r#"{"data":[],"rows":0}"#);
        assert_eq!(Esplora::new(&s_404, cfg()).block_txs(&disp, 0).status, 404);
        assert_eq!(e.block_txs("bad", 0).status, 400);
        // Store error propagates.
        let (s_err, _) = store(&[], "not json");
        assert_eq!(Esplora::new(&s_err, cfg()).block_txs(&disp, 0).status, 500);
    }

    /// Decode a compact-size integer from `buf[pos..]`, advancing `pos`.
    fn read_varint(buf: &[u8], pos: &mut usize) -> u64 {
        let b = buf[*pos];
        *pos += 1;
        match b {
            0xff => {
                let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().unwrap());
                *pos += 8;
                v
            }
            0xfe => {
                let v = u32::from_le_bytes(buf[*pos..*pos + 4].try_into().unwrap()) as u64;
                *pos += 4;
                v
            }
            0xfd => {
                let v = u16::from_le_bytes(buf[*pos..*pos + 2].try_into().unwrap()) as u64;
                *pos += 2;
                v
            }
            _ => b as u64,
        }
    }

    /// Re-derive the matched txids from a BIP37 partial merkle payload, the
    /// same traversal a light client performs.
    fn parse_merkleblock(buf: &[u8]) -> (Vec<[u8; 32]>, [u8; 32], u32) {
        let mut pos = 80;
        // BIP37 `CPartialMerkleTree::nTransactions` is a fixed little-endian
        // u32, not a compact-size integer.
        let total = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        let n_hashes = read_varint(buf, &mut pos) as usize;
        let mut hashes = Vec::with_capacity(n_hashes);
        for _ in 0..n_hashes {
            hashes.push(buf[pos..pos + 32].try_into().unwrap());
            pos += 32;
        }
        let n_flag_bytes = read_varint(buf, &mut pos) as usize;
        let flag_bytes = &buf[pos..pos + n_flag_bytes];
        let mut bits = Vec::new();
        for byte in flag_bytes {
            for bit in 0..8 {
                bits.push((byte >> bit) & 1 == 1);
            }
        }
        let mut bit_pos = 0usize;
        let mut hash_pos = 0usize;
        let mut matched = Vec::new();
        let root = traverse_merkle(
            total,
            tree_height(total),
            0,
            &hashes,
            &bits,
            &mut bit_pos,
            &mut hash_pos,
            &mut matched,
        );
        assert!(bit_pos <= bits.len(), "no out-of-bounds flag reads");
        assert_eq!(hash_pos, hashes.len(), "all hashes consumed");
        (matched, root, total as u32)
    }

    fn tree_height(total: usize) -> u32 {
        (usize::BITS - total.saturating_sub(1).leading_zeros()) as u32
    }

    #[allow(clippy::too_many_arguments)]
    fn traverse_merkle(
        total: usize,
        height: u32,
        pos: usize,
        hashes: &[[u8; 32]],
        bits: &[bool],
        bit_pos: &mut usize,
        hash_pos: &mut usize,
        matched: &mut Vec<[u8; 32]>,
    ) -> [u8; 32] {
        let parent_match = bits[*bit_pos];
        *bit_pos += 1;
        if height == 0 || !parent_match {
            let h = hashes[*hash_pos];
            *hash_pos += 1;
            if height == 0 && parent_match {
                matched.push(h);
            }
            return h;
        }
        let left = traverse_merkle(
            total,
            height - 1,
            pos * 2,
            hashes,
            bits,
            bit_pos,
            hash_pos,
            matched,
        );
        let right_pos = pos * 2 + 1;
        let right = if right_pos < merkle_tree_width(total, height - 1) {
            traverse_merkle(
                total,
                height - 1,
                right_pos,
                hashes,
                bits,
                bit_pos,
                hash_pos,
                matched,
            )
        } else {
            left
        };
        let mut buf = [0u8; 64];
        buf[..32].copy_from_slice(&left);
        buf[32..].copy_from_slice(&right);
        bidx_core::dsha256(&buf).0
    }

    #[test]
    fn tx_merkle_proof_and_merkleblock_prove_inclusion() {
        let leaves = [[0x11u8; 32], [0x22; 32], [0x33; 32], [0x44; 32], [0x55; 32]];
        let target_pos = 3usize;
        let target_wire = leaves[target_pos];
        let mut disp_bytes = target_wire;
        disp_bytes.reverse();
        let txid_disp = store::to_hex(&disp_bytes);
        let (branch, root) = crate::headers_table::simd_merkle_branch_and_root(&leaves, target_pos);

        let tx_row = format!(
            r#"{{"data":[{{"txid":"{}","height":7,"tx_index":3,"version":2,"locktime":0,"size":200,"weight":800,"fee":"100","output_count":1}}],"rows":1}}"#,
            store::to_hex(&target_wire)
        );
        let txid_rows = format!(
            r#"{{"data":[{}],"rows":5}}"#,
            leaves
                .iter()
                .map(|l| format!(r#"{{"txid":"{}"}}"#, store::to_hex(l)))
                .collect::<Vec<_>>()
                .join(",")
        );
        let block_row = format!(
            r#"{{"data":[{{"height":7,"hash":"{}","prev_hash":"{}","merkle_root":"{}","time":1700000000,"version":536870912,"bits":486604799,"nonce":9,"tx_count":5,"size":1000,"weight":4000}}],"rows":1}}"#,
            store::to_hex(&[0xab; 32]),
            store::to_hex(&[0u8; 32]),
            store::to_hex(&root)
        );
        let (s, mock) = store(
            &[
                ("FROM bitcoin.transactions_by_txid", &tx_row),
                ("FROM bitcoin.transactions", &txid_rows),
                ("FROM bitcoin.blocks", &block_row),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e = Esplora::new(&s, cfg());

        let proof = e.tx_merkle_proof(&txid_disp);
        assert_eq!(proof.status, 200);
        assert_eq!(proof.body["block_height"], 7);
        assert_eq!(proof.body["pos"], 3);
        let got_branch: Vec<String> = proof.body["merkle"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(got_branch, branch);
        assert!(mock.saw("FROM bitcoin.transactions"));

        let mb = e.tx_merkleblock(&txid_disp);
        assert_eq!(mb.status, 200);
        let bytes = mb.bytes.unwrap();
        assert_eq!(&bytes[..80], {
            let b: [u8; 32] = [0u8; 32];
            let mut hdr = Vec::new();
            hdr.extend_from_slice(&536870912i32.to_le_bytes());
            hdr.extend_from_slice(&b);
            hdr.extend_from_slice(&root);
            hdr.extend_from_slice(&1700000000u32.to_le_bytes());
            hdr.extend_from_slice(&486604799u32.to_le_bytes());
            hdr.extend_from_slice(&9u32.to_le_bytes());
            hdr
        });
        let (matched, parsed_root, total) = parse_merkleblock(&bytes);
        assert_eq!(total, 5);
        assert_eq!(matched, vec![target_wire]);
        assert_eq!(parsed_root, root);

        // Malformed / missing / mismatched-order failures.
        assert_eq!(e.tx_merkle_proof("bad").status, 400);
        assert_eq!(e.tx_merkleblock("bad").status, 400);
        let (s_404, _) = store(&[], r#"{"data":[],"rows":0}"#);
        let e_404 = Esplora::new(&s_404, cfg());
        assert_eq!(e_404.tx_merkle_proof(&txid_disp).status, 404);
        assert_eq!(e_404.tx_merkleblock(&txid_disp).status, 404);
        let bad_tx_rows = format!(
            r#"{{"data":[{{"txid":"{}","height":7,"tx_index":4,"version":2,"locktime":0,"size":200,"weight":800,"fee":"100","output_count":1}}],"rows":1}}"#,
            store::to_hex(&target_wire)
        );
        let (s_bad, _) = store(
            &[
                ("FROM bitcoin.transactions_by_txid", &bad_tx_rows),
                ("FROM bitcoin.transactions", &txid_rows),
            ],
            r#"{"data":[],"rows":0}"#,
        );
        let e_bad = Esplora::new(&s_bad, cfg());
        assert_eq!(e_bad.tx_merkle_proof(&txid_disp).status, 500);
        assert_eq!(e_bad.tx_merkleblock(&txid_disp).status, 500);
        // Store error path.
        let (s_err, _) = store(&[("FROM bitcoin.transactions_by_txid", "bad json")], "{}");
        let e_err = Esplora::new(&s_err, cfg());
        assert_eq!(e_err.tx_merkle_proof(&txid_disp).status, 500);
        assert_eq!(e_err.tx_merkleblock(&txid_disp).status, 500);
    }

    #[test]
    fn esplora_serves_blocks_headers_status_and_txids_from_ram_with_zero_clickhouse_queries() {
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
        let tc = BlockTxidCache::new(8);

        let mut prev = [0u8; 32];
        let mut hashes = Vec::new();
        for h in 0..3u32 {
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
                tx_count: 2,
                size: 400,
                weight: 1600,
                coinbase_value: 50_0000_0000,
                total_fee: 0,
                blk_file_id: 0,
                blk_data_offset: 128,
            });
            prev = hash;
            hashes.push(hash);
        }
        tc.put(1, Arc::from(vec![[0xaa; 32], [0xbb; 32]]));

        let disp_of = |w: [u8; 32]| {
            let mut r = w;
            r.reverse();
            store::to_hex(&r)
        };

        let e = Esplora::new(&s, cfg())
            .with_headers(Some(&ht))
            .with_txid_cache(Some(&tc));

        assert_eq!(e.tip_height().text.as_deref(), Some("2"));
        assert_eq!(e.tip_hash().text.as_deref(), Some(disp_of(hashes[2]).as_str()));
        assert_eq!(
            e.block_hash_at_height(1).text.as_deref(),
            Some(disp_of(hashes[1]).as_str())
        );
        assert_eq!(e.block_hash_at_height(99).status, 404);

        let b1_disp = disp_of(hashes[1]);
        assert_eq!(e.block_header(&b1_disp).status, 200);
        assert_eq!(e.block_header(&disp_of([0xff; 32])).status, 404);

        let st1 = e.block_status(&b1_disp);
        assert_eq!(st1.body["in_best_chain"], true);
        assert_eq!(st1.body["height"], 1);
        assert_eq!(st1.body["next_best"], disp_of(hashes[2]));
        let st2 = e.block_status(&disp_of(hashes[2]));
        assert!(st2.body["next_best"].is_null());
        let st_orf = e.block_status(&disp_of([0xee; 32]));
        assert_eq!(st_orf.body["in_best_chain"], false);

        assert_eq!(e.block(Some(1), None).status, 200);
        assert_eq!(e.block(None, Some(&b1_disp)).status, 200);
        assert_eq!(e.block(None, Some("bad")).status, 400);

        let page = e.blocks(None);
        assert_eq!(page.status, 200);
        assert_eq!(page.body.as_array().unwrap().len(), 3);

        let txids_r = e.block_txids(&b1_disp);
        assert_eq!(txids_r.status, 200);
        assert_eq!(txids_r.body.as_array().unwrap().len(), 2);
        assert_eq!(e.block_txids(&disp_of([0xdd; 32])).status, 404);
    }
}
