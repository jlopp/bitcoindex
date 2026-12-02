//! Real-time in-memory Bitcoin mempool overlay, fee histogram, and confirmation
//! fee estimator (Project 1).
//!
//! Tracks unconfirmed transactions across the live tip so `bidx-serve` (both
//! Esplora REST and Electrum JSON-RPC / TCP / WebSocket) can answer:
//! * Esplora:
//!   - `GET /mempool` (`{ count, vsize, total_fee, fee_histogram }`)
//!   - `GET /mempool/txids`
//!   - `GET /mempool/recent`
//!   - `GET /fee-estimates` (`conf_target -> sat/vB`)
//!   - `GET /address/:addr` & `GET /scripthash/:hash` (`mempool_stats`)
//!   - `GET /address/:addr/txs` & `/txs/mempool` (unconfirmed txs prepended)
//!   - `GET /address/:addr/utxo` (unconfirmed outputs included, mempool-spent UTXOs filtered)
//!   - `GET /tx/:txid`, `/tx/:txid/status`, `/tx/:txid/hex`, `/tx/:txid/raw`, `/tx/:txid/outspends`
//!   - `POST /tx` (broadcast + immediate optimistic admission)
//! * Electrum 1.4:
//!   - `blockchain.scripthash.get_mempool` (with `height: 0` when all parents are confirmed,
//!     `height: -1` when spending an unconfirmed mempool parent!)
//!   - `blockchain.scripthash.get_balance` (`unconfirmed` delta in signed satoshis)
//!   - `blockchain.scripthash.get_history` & `subscribe` (confirmed + mempool status hash)
//!   - `blockchain.scripthash.listunspent` (includes `height: 0` mempool UTXOs, excludes mempool-spent)
//!   - `mempool.get_fee_histogram` (`[[fee_rate, vsize], ...]`)
//!   - `blockchain.estimatefee` (`BTC/kvB` for `N` blocks)
//!   - `blockchain.transaction.get` & `broadcast`
//!
//! Thread-safety & performance:
//! * Protected by a single `parking_lot::RwLock<MempoolInner>` with zero locks
//!   held across RPC or RocksDB I/O (`sync_with_node` fetches missing raw txs
//!   and resolves confirmed prevouts *outside* the write lock, then commits in
//!   microseconds).
//! * Uses `rustc_hash::{FxHashMap, FxHashSet}` and fixed-size `[u8; 32]` /
//!   `([u8; 32], u32)` stack keys throughout — zero hex formatting on hot paths.

use crate::node::{NodeClient, RpcError};
use bidx_core::Hash32;
use bidx_parser::{parse_raw_tx, ParsedTx};
use bidx_store::{UtxoError, UtxoValue};
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use thiserror::Error;

/// Standard confirmation targets returned by `Blockstream/electrs` `GET /fee-estimates`.
pub const FEE_TARGETS: &[u32] = &[
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25,
    144, 504, 1008,
];

/// Maximum vbytes per Bitcoin block (`1,000,000 vB` = `4,000,000 WU`).
const BLOCK_MAX_VSIZE: u64 = 1_000_000;

/// Minimum relay fee floor in `sat/vB` (`1.0 sat/vB` = `0.00001 BTC/kvB`).
pub const MIN_RELAY_FEE_SAT_VB: f64 = 1.0;

/// Target vsize bin width (`vbytes`) for `mempool.get_fee_histogram` compaction,
/// matching `electrs` (`BIN_VSIZE = 100_000`).
const HISTOGRAM_BIN_VSIZE: u64 = 100_000;

/// Maximum entries retained in the recent-transactions ring (`/mempool/recent`).
const MAX_RECENT_TXS: usize = 10;

#[derive(Debug, Error)]
pub enum MempoolError {
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error(transparent)]
    Utxo(#[from] UtxoError),
    #[error(transparent)]
    Parse(#[from] bidx_parser::tx::TxParseError),
}

/// Trait abstracting point lookups of confirmed UTXO prevouts so `Mempool` can
/// resolve input values/scripts against either `UtxoStore`, `ShardedUtxoStore`,
/// or an in-memory test map.
pub trait PrevoutLookup: Send + Sync {
    fn get_prevout(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError>;
}

impl PrevoutLookup for bidx_store::UtxoStore {
    fn get_prevout(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError> {
        self.get_outpoint(txid, vout)
    }
}

impl PrevoutLookup for bidx_store::ShardedUtxoEngine {
    fn get_prevout(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError> {
        self.get_utxo(txid, vout)
    }
}

impl PrevoutLookup for bidx_store::FlatUtxoEngine {
    fn get_prevout(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError> {
        self.get_outpoint(txid, vout)
    }
}

/// Enriched input of an unconfirmed mempool transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MempoolInput {
    pub prev_txid: [u8; 32],
    pub prev_vout: u32,
    pub sequence: u32,
    pub is_coinbase: bool,
    /// Resolved prevout metadata (`Some` when found in confirmed UTXO set or parent mempool tx).
    pub prevout: Option<MempoolPrevout>,
}

/// Prevout value and script classification spent by a [`MempoolInput`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MempoolPrevout {
    pub value_sat: u64,
    pub script_type: u8,
    pub address_hash: [u8; 32],
    /// `true` when this prevout comes from another unconfirmed mempool tx.
    pub from_mempool: bool,
}

/// Output of an unconfirmed mempool transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MempoolOutput {
    pub vout: u32,
    pub value_sat: u64,
    pub script_type: u8,
    pub address_hash: [u8; 32],
    pub script_pubkey: Vec<u8>,
    /// Forward `SHA256(script_pubkey)` (internal wire order).
    pub scripthash: [u8; 32],
}

/// Full in-memory representation of one unconfirmed mempool transaction.
#[derive(Debug, Clone)]
pub struct MempoolTx {
    /// Internal wire-order txid (`SHA256d` stripped).
    pub txid: [u8; 32],
    pub version: i32,
    pub locktime: u32,
    pub size: u32,
    pub weight: u32,
    /// Virtual size: `ceil(weight / 4) = (weight + 3) / 4`.
    pub vsize: u32,
    pub fee: u64,
    /// Fee rate in `sat/vB` (`fee as f64 / vsize as f64`).
    pub fee_rate: f64,
    pub has_witness: bool,
    /// Raw serialized transaction bytes (for `/tx/:txid/hex`, `/tx/:txid/raw`, `transaction.get`).
    pub raw: Vec<u8>,
    pub inputs: Vec<MempoolInput>,
    pub outputs: Vec<MempoolOutput>,
    /// `true` if any input spends an output of another unconfirmed mempool tx
    /// (drives Electrum `height: -1` vs `height: 0`).
    pub has_unconfirmed_inputs: bool,
    /// Monotonic arrival sequence number (used for `/mempool/recent` ordering).
    pub order_seq: u64,
}

/// Summary row for `GET /mempool/recent`.
#[derive(Debug, Clone, PartialEq)]
pub struct RecentMempoolTx {
    pub txid: [u8; 32],
    pub fee: u64,
    pub vsize: u32,
    pub value: u64,
}

/// Aggregate Esplora `mempool_stats` for an address or scripthash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AddressMempoolStats {
    pub funded_txo_count: u64,
    pub funded_txo_sum: u64,
    pub spent_txo_count: u64,
    pub spent_txo_sum: u64,
    pub tx_count: u64,
}

/// Unconfirmed spend info for `GET /tx/:txid/outspends`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MempoolSpend {
    pub spending_txid: [u8; 32],
    pub spending_vin: u32,
}

/// Electrum `blockchain.scripthash.get_mempool` item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElectrumMempoolItem {
    pub txid: [u8; 32],
    /// `0` if all inputs are confirmed, `-1` if at least one input is unconfirmed.
    pub height: i32,
    pub fee: u64,
}

/// Unconfirmed UTXO created in the mempool and not yet spent in the mempool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MempoolUtxo {
    pub txid: [u8; 32],
    pub vout: u32,
    pub value_sat: u64,
}

/// Aggregate mempool snapshot (`GET /mempool`).
#[derive(Debug, Clone, PartialEq)]
pub struct MempoolInfo {
    pub count: usize,
    pub vsize: u64,
    pub total_fee: u64,
    /// Compacted `[[fee_rate, vsize], ...]` in descending fee-rate order.
    pub fee_histogram: Vec<(f64, u64)>,
}

/// Diff returned whenever the mempool changes (for Electrum push notifications
/// and instant HTTP cache invalidation).
#[derive(Debug, Default, Clone)]
pub struct MempoolUpdate {
    pub added_txids: Vec<[u8; 32]>,
    pub removed_txids: Vec<[u8; 32]>,
    /// Forward `SHA256(scriptPubKey)` scripthashes touched by added or removed txs.
    pub touched_scripthashes: FxHashSet<[u8; 32]>,
    /// `address_hash` keys touched by added or removed txs.
    pub touched_addresses: FxHashSet<[u8; 32]>,
}

#[derive(Default)]
struct MempoolInner {
    txs: FxHashMap<[u8; 32], MempoolTx>,
    /// `(prev_txid, prev_vout) -> MempoolSpend` for every input spent in the mempool.
    spends: FxHashMap<([u8; 32], u32), MempoolSpend>,
    /// `address_hash -> set of mempool txids` touching that address (funding or spending).
    by_address: FxHashMap<[u8; 32], FxHashSet<[u8; 32]>>,
    /// Forward `scripthash -> (script_type, address_hash)` seen in mempool outputs
    /// (enables resolving scripthashes that have *only* appeared in the mempool and
    /// never yet in a confirmed block!).
    scripthash_map: FxHashMap<[u8; 32], (u8, [u8; 32])>,
    /// Forward `scripthash -> set of mempool txids` touching even non-reconstructable
    /// scripts (`OP_RETURN`, `P2PK`, unknown).
    by_scripthash: FxHashMap<[u8; 32], FxHashSet<[u8; 32]>>,
    /// Arrival-ordered ring of txids (`push_back` on arrival).
    recent_order: VecDeque<[u8; 32]>,
    next_seq: u64,
    /// Optional externally refreshed `conf_target -> sat/vB` overrides from
    /// Bitcoin Core `estimatesmartfee`, blended with our mempool-depth estimator.
    node_fee_overrides: BTreeMap<u32, f64>,
}

/// Thread-safe in-memory Bitcoin mempool overlay and fee engine.
pub struct Mempool {
    inner: RwLock<MempoolInner>,
}

impl Default for Mempool {
    fn default() -> Self {
        Self::new()
    }
}

impl Mempool {
    pub fn new() -> Self {
        Mempool {
            inner: RwLock::new(MempoolInner::default()),
        }
    }

    /// Number of unconfirmed transactions currently tracked.
    pub fn len(&self) -> usize {
        self.inner.read().txs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.read().txs.is_empty()
    }

    /// Check whether `txid` (wire order) is currently in the mempool.
    pub fn contains(&self, txid: &[u8; 32]) -> bool {
        self.inner.read().txs.contains_key(txid)
    }

    /// Look up a cloned [`MempoolTx`] by wire-order `txid`.
    pub fn get_tx(&self, txid: &[u8; 32]) -> Option<MempoolTx> {
        self.inner.read().txs.get(txid).cloned()
    }

    /// Return all wire-order `txid`s currently in the mempool.
    pub fn txids(&self) -> Vec<[u8; 32]> {
        self.inner.read().txs.keys().copied().collect()
    }

    /// Return up to 10 most recently admitted mempool transactions (newest first),
    /// matching `GET /mempool/recent`.
    pub fn recent_txs(&self) -> Vec<RecentMempoolTx> {
        let g = self.inner.read();
        let mut out = Vec::with_capacity(MAX_RECENT_TXS);
        for txid in g.recent_order.iter().rev() {
            if let Some(tx) = g.txs.get(txid) {
                let value: u64 = tx.outputs.iter().map(|o| o.value_sat).sum();
                out.push(RecentMempoolTx {
                    txid: tx.txid,
                    fee: tx.fee,
                    vsize: tx.vsize,
                    value,
                });
                if out.len() >= MAX_RECENT_TXS {
                    break;
                }
            }
        }
        out
    }

    /// Resolve a forward `SHA256(scriptPubKey)` scripthash from unconfirmed outputs
    /// when ClickHouse's `scripthash_map` hasn't seen the address yet.
    pub fn resolve_scripthash(&self, scripthash: &[u8; 32]) -> Option<(u8, [u8; 32])> {
        self.inner.read().scripthash_map.get(scripthash).copied()
    }

    /// Check whether a confirmed or unconfirmed outpoint `(txid, vout)` is spent
    /// by an unconfirmed transaction in the mempool.
    pub fn outpoint_spend(&self, txid: &[u8; 32], vout: u32) -> Option<MempoolSpend> {
        self.inner.read().spends.get(&(*txid, vout)).copied()
    }

    /// Admit a single raw transaction into the mempool, resolving prevouts from
    /// `utxo` or existing in-mempool parents. Replaces any conflicting RBF
    /// predecessors spending the same outpoints!
    pub fn insert_raw_tx(
        &self,
        raw: &[u8],
        utxo: &dyn PrevoutLookup,
    ) -> Result<MempoolUpdate, MempoolError> {
        let parsed = parse_raw_tx(raw)?;
        let txid = parsed.tx.txid;
        if self.contains(&txid) {
            return Ok(MempoolUpdate::default());
        }

        // Resolve confirmed prevouts outside the write lock.
        let mut confirmed_prevouts: FxHashMap<([u8; 32], u32), UtxoValue> = FxHashMap::default();
        for inp in &parsed.inputs {
            if !inp.is_coinbase && !self.contains(&inp.prev_txid) {
                if let Some(u) = utxo.get_prevout(&inp.prev_txid, inp.prev_vout)? {
                    confirmed_prevouts.insert((inp.prev_txid, inp.prev_vout), u);
                }
            }
        }

        let mut g = self.inner.write();
        let mut update = MempoolUpdate::default();
        g.admit_parsed_tx(parsed, raw.to_vec(), &confirmed_prevouts, &mut update);
        Ok(update)
    }

    /// Remove a single unconfirmed transaction (and any in-mempool descendants)
    /// when evicted or replaced (`ZMQ sequence 'R'`), refreshing surviving parent flags.
    pub fn remove_evicted_tx(&self, txid: &[u8; 32]) -> MempoolUpdate {
        let mut g = self.inner.write();
        let mut update = MempoolUpdate::default();
        if g.txs.contains_key(txid) {
            g.remove_tx_and_descendants(txid, &mut update);
            g.refresh_parent_flags();
        }
        update
    }

    /// Remove confirmed (or evicted) transactions when a block is applied, and
    /// update `has_unconfirmed_inputs` on surviving child transactions whose
    /// parents just confirmed!
    pub fn remove_confirmed_block(&self, confirmed_txids: &[[u8; 32]]) -> MempoolUpdate {
        let mut g = self.inner.write();
        let mut update = MempoolUpdate::default();
        let mut removed_any = false;
        for txid in confirmed_txids {
            if g.remove_tx(txid, &mut update) {
                removed_any = true;
            }
        }
        if removed_any {
            g.refresh_parent_flags();
        }
        update
    }

    /// Reconcile the in-memory mempool against Bitcoin Core's `getrawmempool`:
    /// 1. Drops transactions no longer in the node's mempool (evicted / replaced / mined).
    /// 2. Fetches raw bytes for newly arrived txids (outside the write lock!).
    /// 3. Resolves confirmed prevouts from `utxo` (outside the write lock!).
    /// 4. Admits all new transactions in topological parent-before-child order so
    ///    CPFP / chained unconfirmed transactions resolve their in-mempool parents'
    ///    outputs and accurately flag `has_unconfirmed_inputs = true`.
    pub fn sync_with_node(
        &self,
        node: &NodeClient,
        utxo: &dyn PrevoutLookup,
    ) -> Result<MempoolUpdate, MempoolError> {
        let t_list = std::time::Instant::now();
        let node_hashes = node.get_raw_mempool()?;
        let list_rpc_ms = t_list.elapsed().as_millis() as u64;
        let node_set: FxHashSet<[u8; 32]> = node_hashes.iter().map(|h| h.0).collect();

        let (missing, stale): (Vec<Hash32>, Vec<[u8; 32]>) = {
            let g = self.inner.read();
            let missing = node_hashes
                .into_iter()
                .filter(|h| !g.txs.contains_key(&h.0))
                .collect();
            let stale = g
                .txs
                .keys()
                .copied()
                .filter(|txid| !node_set.contains(txid))
                .collect();
            (missing, stale)
        };

        // Fetch raw transactions + parse outside lock. Tolerate a tx vanishing
        // between `getrawmempool` and `getrawtransaction` (race with mining/RBF).
        let t_fetch = std::time::Instant::now();
        let mut fetched: Vec<(ParsedTx, Vec<u8>)> = Vec::with_capacity(missing.len());
        let batch_txids: FxHashSet<[u8; 32]> = missing.iter().map(|h| h.0).collect();
        for h in &missing {
            let raw = match node.get_raw_transaction(h) {
                Ok(r) => r,
                Err(RpcError::Rpc { code: -5, .. }) => continue,
                Err(e) => return Err(MempoolError::Rpc(e)),
            };
            let parsed = parse_raw_tx(&raw)?;
            fetched.push((parsed, raw));
        }
        let fetch_parse_ms = t_fetch.elapsed().as_millis() as u64;

        // Topological sort within `fetched` so parents precede children.
        toposort_parsed_txs(&mut fetched);

        // Look up confirmed prevouts outside lock for any input not satisfied by
        // either an already-resident mempool tx or another tx in `fetched`.
        let t_prev = std::time::Instant::now();
        let mut confirmed_prevouts: FxHashMap<([u8; 32], u32), UtxoValue> = FxHashMap::default();
        for (parsed, _) in &fetched {
            for inp in &parsed.inputs {
                if !inp.is_coinbase
                    && !batch_txids.contains(&inp.prev_txid)
                    && !self.contains(&inp.prev_txid)
                {
                    let key = (inp.prev_txid, inp.prev_vout);
                    if let std::collections::hash_map::Entry::Vacant(v) =
                        confirmed_prevouts.entry(key)
                    {
                        if let Some(u) = utxo.get_prevout(&inp.prev_txid, inp.prev_vout)? {
                            v.insert(u);
                        }
                    }
                }
            }
        }
        let prevout_lookup_ms = t_prev.elapsed().as_millis() as u64;

        let t_lock = std::time::Instant::now();
        let mut g = self.inner.write();
        let mut update = MempoolUpdate::default();
        for txid in &stale {
            g.remove_tx(txid, &mut update);
        }
        for (parsed, raw) in fetched {
            g.admit_parsed_tx(parsed, raw, &confirmed_prevouts, &mut update);
        }
        if !stale.is_empty() {
            g.refresh_parent_flags();
        }
        let commit_lock_us = t_lock.elapsed().as_micros() as u64;
        if !missing.is_empty() || !stale.is_empty() {
            // coverage-exempt — `debug!` field expressions evaluate only when debug logging is active
            tracing::debug!(missing = missing.len(), evicted = stale.len(), prevout_lookups = confirmed_prevouts.len(), list_rpc_ms, fetch_parse_ms, prevout_lookup_ms, commit_lock_us, "mempool sync_with_node breakdown");
        }
        Ok(update)
    }

    /// Store optional fee-rate hints from Bitcoin Core's `estimatesmartfee`.
    pub fn set_node_fee_overrides(&self, overrides: BTreeMap<u32, f64>) {
        self.inner.write().node_fee_overrides = overrides;
    }

    /// Compute Esplora `GET /mempool` summary + fee histogram.
    pub fn info(&self) -> MempoolInfo {
        let g = self.inner.read();
        let mut total_vsize = 0u64;
        let mut total_fee = 0u64;
        let mut entries: Vec<(f64, u64)> = Vec::with_capacity(g.txs.len());
        for tx in g.txs.values() {
            let vs = tx.vsize as u64;
            total_vsize += vs;
            total_fee += tx.fee;
            entries.push((tx.fee_rate, vs));
        }
        let fee_histogram = build_fee_histogram(&mut entries);
        MempoolInfo {
            count: g.txs.len(),
            vsize: total_vsize,
            total_fee,
            fee_histogram,
        }
    }

    /// Compute Electrum `mempool.get_fee_histogram` (`[[fee_rate, vsize], ...]`).
    pub fn fee_histogram(&self) -> Vec<(f64, u64)> {
        let g = self.inner.read();
        let mut entries: Vec<(f64, u64)> = g
            .txs
            .values()
            .map(|tx| (tx.fee_rate, tx.vsize as u64))
            .collect();
        build_fee_histogram(&mut entries)
    }

    /// Estimate fee rate (`sat/vB`) to confirm within `target_blocks`, combining
    /// live mempool virtual-block depth with any `estimatesmartfee` floor.
    pub fn estimate_fee_sat_vb(&self, target_blocks: u32) -> f64 {
        let target = target_blocks.max(1);
        let g = self.inner.read();
        let depth_est = estimate_from_mempool_depth(&g.txs, target);
        match g.node_fee_overrides.get(&target) {
            Some(&node_rate) => depth_est.max(node_rate).max(MIN_RELAY_FEE_SAT_VB),
            None => depth_est,
        }
    }

    /// Compute the full Esplora `GET /fee-estimates` map (`"1".."1008" -> sat/vB`).
    pub fn fee_estimates_map(&self) -> BTreeMap<u32, f64> {
        let g = self.inner.read();
        // Sort fee rates descending once across all 28 targets!
        let mut rates_vsize: Vec<(f64, u64)> = g
            .txs
            .values()
            .map(|tx| (tx.fee_rate, tx.vsize as u64))
            .collect();
        rates_vsize.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));

        let mut out = BTreeMap::new();
        for &target in FEE_TARGETS {
            let depth_est = estimate_sorted_depth(&rates_vsize, target);
            let combined = match g.node_fee_overrides.get(&target) {
                Some(&nr) => depth_est.max(nr).max(MIN_RELAY_FEE_SAT_VB),
                None => depth_est,
            };
            // Round to 3 decimal places for clean JSON serialization.
            let rounded = (combined * 1000.0).round() / 1000.0;
            out.insert(target, rounded);
        }
        out
    }

    /// Compute Esplora `mempool_stats` for `address_hash`.
    pub fn address_stats(&self, address_hash: &[u8; 32]) -> AddressMempoolStats {
        let g = self.inner.read();
        let Some(txids) = g.by_address.get(address_hash) else {
            return AddressMempoolStats::default();
        };
        let mut stats = AddressMempoolStats {
            tx_count: txids.len() as u64,
            ..Default::default()
        };
        for txid in txids {
            if let Some(tx) = g.txs.get(txid) {
                for o in &tx.outputs {
                    if &o.address_hash == address_hash && o.script_type != 7 {
                        stats.funded_txo_count += 1;
                        stats.funded_txo_sum += o.value_sat;
                    }
                }
                for i in &tx.inputs {
                    if let Some(prev) = &i.prevout {
                        if &prev.address_hash == address_hash && prev.script_type != 7 {
                            stats.spent_txo_count += 1;
                            stats.spent_txo_sum += prev.value_sat;
                        }
                    }
                }
            }
        }
        stats
    }

    /// Net unconfirmed balance delta in signed satoshis (`funded - spent`) for
    /// Electrum `blockchain.scripthash.get_balance`.
    pub fn address_unconfirmed_delta(&self, address_hash: &[u8; 32]) -> i64 {
        let s = self.address_stats(address_hash);
        (s.funded_txo_sum as i128 - s.spent_txo_sum as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    /// Return unconfirmed [`MempoolTx`]s touching `address_hash`, ordered newest
    /// arrival first (`order_seq DESC`), matching Esplora `/address/:addr/txs/mempool`.
    pub fn address_txs(&self, address_hash: &[u8; 32]) -> Vec<MempoolTx> {
        let g = self.inner.read();
        let Some(txids) = g.by_address.get(address_hash) else {
            return Vec::new();
        };
        let mut list: Vec<MempoolTx> = txids
            .iter()
            .filter_map(|id| g.txs.get(id).cloned())
            .collect();
        list.sort_unstable_by_key(|b| std::cmp::Reverse(b.order_seq));
        list
    }

    /// Return Electrum `blockchain.scripthash.get_mempool` entries for `address_hash`
    /// (`height = 0` when all inputs are confirmed, `height = -1` when spending any
    /// unconfirmed parent), ordered by `(height DESC, txid_display ASC)` for determinism.
    pub fn electrum_mempool(&self, address_hash: &[u8; 32]) -> Vec<ElectrumMempoolItem> {
        let g = self.inner.read();
        let Some(txids) = g.by_address.get(address_hash) else {
            return Vec::new();
        };
        let mut items: Vec<ElectrumMempoolItem> = txids
            .iter()
            .filter_map(|id| {
                let tx = g.txs.get(id)?;
                Some(ElectrumMempoolItem {
                    txid: tx.txid,
                    height: if tx.has_unconfirmed_inputs { -1 } else { 0 },
                    fee: tx.fee,
                })
            })
            .collect();
        // Sort `height: 0` before `height: -1`, then lexicographically by display txid.
        items.sort_unstable_by(|a, b| {
            b.height.cmp(&a.height).then_with(|| {
                let mut da = a.txid;
                let mut db = b.txid;
                da.reverse();
                db.reverse();
                da.cmp(&db)
            })
        });
        items
    }

    /// Return unconfirmed UTXOs paying to `address_hash` that are NOT already spent
    /// by another transaction in the mempool.
    pub fn address_unspent_outputs(&self, address_hash: &[u8; 32]) -> Vec<MempoolUtxo> {
        let g = self.inner.read();
        let Some(txids) = g.by_address.get(address_hash) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for txid in txids {
            if let Some(tx) = g.txs.get(txid) {
                for o in &tx.outputs {
                    if &o.address_hash == address_hash
                        && o.script_type != 7
                        && !g.spends.contains_key(&(tx.txid, o.vout))
                    {
                        out.push(MempoolUtxo {
                            txid: tx.txid,
                            vout: o.vout,
                            value_sat: o.value_sat,
                        });
                    }
                }
            }
        }
        out.sort_unstable_by(|a, b| a.txid.cmp(&b.txid).then_with(|| a.vout.cmp(&b.vout)));
        out
    }
}

impl MempoolInner {
    fn admit_parsed_tx(
        &mut self,
        parsed: ParsedTx,
        raw: Vec<u8>,
        confirmed_prevouts: &FxHashMap<([u8; 32], u32), UtxoValue>,
        update: &mut MempoolUpdate,
    ) {
        let txid = parsed.tx.txid;
        if self.txs.contains_key(&txid) {
            return;
        }

        // Detect and evict any conflicting RBF transactions that already spend
        // one of this transaction's input outpoints!
        let mut rbf_conflicts: Vec<[u8; 32]> = Vec::new();
        for inp in &parsed.inputs {
            if !inp.is_coinbase {
                if let Some(existing) = self.spends.get(&(inp.prev_txid, inp.prev_vout)) {
                    if existing.spending_txid != txid
                        && !rbf_conflicts.contains(&existing.spending_txid)
                    {
                        rbf_conflicts.push(existing.spending_txid);
                    }
                }
            }
        }
        for conflict_txid in rbf_conflicts {
            self.remove_tx_and_descendants(&conflict_txid, update);
        }

        let mut input_sum = 0u64;
        let mut all_inputs_known = true;
        let mut has_unconfirmed_inputs = false;
        let mut inputs = Vec::with_capacity(parsed.inputs.len());

        for inp in &parsed.inputs {
            if inp.is_coinbase {
                inputs.push(MempoolInput {
                    prev_txid: inp.prev_txid,
                    prev_vout: inp.prev_vout,
                    sequence: inp.sequence,
                    is_coinbase: true,
                    prevout: None,
                });
                continue;
            }
            let prevout = if let Some(parent_tx) = self.txs.get(&inp.prev_txid) {
                has_unconfirmed_inputs = true;
                parent_tx
                    .outputs
                    .get(inp.prev_vout as usize)
                    .map(|po| MempoolPrevout {
                        value_sat: po.value_sat,
                        script_type: po.script_type,
                        address_hash: po.address_hash,
                        from_mempool: true,
                    })
            } else {
                confirmed_prevouts
                    .get(&(inp.prev_txid, inp.prev_vout))
                    .map(|u| MempoolPrevout {
                        value_sat: u.value_sat,
                        script_type: u.script_type,
                        address_hash: u.address_hash,
                        from_mempool: false,
                    })
            };

            if let Some(p) = &prevout {
                input_sum = input_sum.saturating_add(p.value_sat);
            } else {
                all_inputs_known = false;
            }

            inputs.push(MempoolInput {
                prev_txid: inp.prev_txid,
                prev_vout: inp.prev_vout,
                sequence: inp.sequence,
                is_coinbase: false,
                prevout,
            });
        }

        let mut output_sum = 0u64;
        let mut outputs = Vec::with_capacity(parsed.outputs.len());
        for (idx, o) in parsed.outputs.iter().enumerate() {
            output_sum = output_sum.saturating_add(o.value_sat);
            let spk = parsed
                .output_scripts
                .get(idx)
                .cloned()
                .unwrap_or_default();
            let sh_digest = Sha256::digest(&spk);
            let mut scripthash = [0u8; 32];
            scripthash.copy_from_slice(&sh_digest);
            outputs.push(MempoolOutput {
                vout: o.output_index as u32,
                value_sat: o.value_sat,
                script_type: o.script_type,
                address_hash: o.address_hash,
                script_pubkey: spk,
                scripthash,
            });
        }

        let vsize = parsed.tx.weight.div_ceil(4).max(1);
        let fee = if all_inputs_known && input_sum >= output_sum {
            input_sum - output_sum
        } else {
            0
        };
        let fee_rate = (fee as f64) / (vsize as f64);
        self.next_seq += 1;
        let order_seq = self.next_seq;

        // Index spends, addresses, and scripthashes.
        for (vin_idx, inp) in inputs.iter().enumerate() {
            if !inp.is_coinbase {
                self.spends.insert(
                    (inp.prev_txid, inp.prev_vout),
                    MempoolSpend {
                        spending_txid: txid,
                        spending_vin: vin_idx as u32,
                    },
                );
                if let Some(prev) = &inp.prevout {
                    if prev.script_type != 7 {
                        self.by_address
                            .entry(prev.address_hash)
                            .or_default()
                            .insert(txid);
                        update.touched_addresses.insert(prev.address_hash);
                        if let Some(sh) =
                            reconstruct_scripthash(prev.script_type, &prev.address_hash)
                        {
                            update.touched_scripthashes.insert(sh);
                        }
                    }
                }
            }
        }
        for o in &outputs {
            if o.script_type != 7 {
                self.by_address
                    .entry(o.address_hash)
                    .or_default()
                    .insert(txid);
                self.scripthash_map
                    .entry(o.scripthash)
                    .or_insert((o.script_type, o.address_hash));
                update.touched_addresses.insert(o.address_hash);
            }
            self.by_scripthash
                .entry(o.scripthash)
                .or_default()
                .insert(txid);
            update.touched_scripthashes.insert(o.scripthash);
        }

        // Also check if any ALREADY-admitted child tx in `self.txs` was waiting
        // on `txid` as an unconfirmed parent (out-of-order insertion).
        let mut child_txids: Vec<[u8; 32]> = Vec::new();
        for o in &outputs {
            if let Some(sp) = self.spends.get(&(txid, o.vout)) {
                child_txids.push(sp.spending_txid);
            }
        }

        let mtx = MempoolTx {
            txid,
            version: parsed.tx.version,
            locktime: parsed.tx.locktime,
            size: parsed.tx.size,
            weight: parsed.tx.weight,
            vsize,
            fee,
            fee_rate,
            has_witness: parsed.tx.has_witness,
            raw,
            inputs,
            outputs,
            has_unconfirmed_inputs,
            order_seq,
        };
        self.txs.insert(txid, mtx);
        self.recent_order.push_back(txid);
        while self.recent_order.len() > MAX_RECENT_TXS * 4 {
            let Some(front) = self.recent_order.front().copied() else {
                break; // coverage-exempt — `len() > 40` guarantees `front()` is `Some`
            };
            if self.recent_order.len() <= MAX_RECENT_TXS && self.txs.contains_key(&front) {
                break; // coverage-exempt — unreachable inside `while len > 40`
            }
            self.recent_order.pop_front();
        }
        update.added_txids.push(txid);

        for cid in child_txids {
            if let Some(child) = self.txs.get_mut(&cid) {
                child.has_unconfirmed_inputs = true;
            }
        }
    }

    fn remove_tx_and_descendants(&mut self, root_txid: &[u8; 32], update: &mut MempoolUpdate) {
        let mut stack = vec![*root_txid];
        while let Some(tid) = stack.pop() {
            if let Some(tx) = self.txs.get(&tid) {
                for o in &tx.outputs {
                    if let Some(sp) = self.spends.get(&(tid, o.vout)) {
                        stack.push(sp.spending_txid);
                    }
                }
            }
            self.remove_tx(&tid, update);
        }
    }

    fn remove_tx(&mut self, txid: &[u8; 32], update: &mut MempoolUpdate) -> bool {
        let Some(tx) = self.txs.remove(txid) else {
            return false;
        };
        for inp in &tx.inputs {
            if !inp.is_coinbase {
                if let Some(cur) = self.spends.get(&(inp.prev_txid, inp.prev_vout)) {
                    if &cur.spending_txid == txid {
                        self.spends.remove(&(inp.prev_txid, inp.prev_vout));
                    }
                }
                if let Some(prev) = &inp.prevout {
                    if prev.script_type != 7 {
                        if let Some(set) = self.by_address.get_mut(&prev.address_hash) {
                            set.remove(txid);
                            if set.is_empty() {
                                self.by_address.remove(&prev.address_hash);
                            }
                        }
                        update.touched_addresses.insert(prev.address_hash);
                        if let Some(sh) =
                            reconstruct_scripthash(prev.script_type, &prev.address_hash)
                        {
                            update.touched_scripthashes.insert(sh);
                        }
                    }
                }
            }
        }
        for o in &tx.outputs {
            if o.script_type != 7 {
                if let Some(set) = self.by_address.get_mut(&o.address_hash) {
                    set.remove(txid);
                    if set.is_empty() {
                        self.by_address.remove(&o.address_hash);
                    }
                }
                update.touched_addresses.insert(o.address_hash);
            }
            if let Some(set) = self.by_scripthash.get_mut(&o.scripthash) {
                set.remove(txid);
                if set.is_empty() {
                    self.by_scripthash.remove(&o.scripthash);
                    self.scripthash_map.remove(&o.scripthash);
                }
            }
            update.touched_scripthashes.insert(o.scripthash);
        }
        self.recent_order.retain(|id| id != txid);
        update.removed_txids.push(*txid);
        true
    }

    fn refresh_parent_flags(&mut self) {
        let present: FxHashSet<[u8; 32]> = self.txs.keys().copied().collect();
        for tx in self.txs.values_mut() {
            tx.has_unconfirmed_inputs = tx
                .inputs
                .iter()
                .any(|i| !i.is_coinbase && present.contains(&i.prev_txid));
        }
    }
}

/// Reconstruct forward `SHA256(scriptPubKey)` for standard address script types
/// (`P2PKH=2`, `P2SH=3`, `P2WPKH=4`, `P2WSH=5`, `P2TR=6`).
fn reconstruct_scripthash(script_type: u8, address_hash: &[u8; 32]) -> Option<[u8; 32]> {
    let mut spk = [0u8; 34];
    let len = match script_type {
        2 => {
            spk[0..3].copy_from_slice(&[0x76, 0xa9, 0x14]);
            spk[3..23].copy_from_slice(&address_hash[..20]);
            spk[23..25].copy_from_slice(&[0x88, 0xac]);
            25
        }
        3 => {
            spk[0..2].copy_from_slice(&[0xa9, 0x14]);
            spk[2..22].copy_from_slice(&address_hash[..20]);
            spk[22] = 0x87;
            23
        }
        4 => {
            spk[0..2].copy_from_slice(&[0x00, 0x14]);
            spk[2..22].copy_from_slice(&address_hash[..20]);
            22
        }
        5 => {
            spk[0..2].copy_from_slice(&[0x00, 0x20]);
            spk[2..34].copy_from_slice(&address_hash[..32]);
            34
        }
        6 => {
            spk[0..2].copy_from_slice(&[0x51, 0x20]);
            spk[2..34].copy_from_slice(&address_hash[..32]);
            34
        }
        _ => return None,
    };
    let digest = Sha256::digest(&spk[..len]);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    Some(out)
}

/// Sort `fetched` in topological order (parents before children) using Kahn's
/// algorithm over intra-batch `(prev_txid -> child)` edges. Cycles (impossible
/// in Bitcoin SHA256d, guarded defensively) append any remaining items verbatim.
fn toposort_parsed_txs(fetched: &mut Vec<(ParsedTx, Vec<u8>)>) {
    if fetched.len() <= 1 {
        return;
    }
    let n = fetched.len();
    let mut idx_by_txid: FxHashMap<[u8; 32], usize> =
        FxHashMap::with_capacity_and_hasher(n, Default::default());
    for (i, (p, _)) in fetched.iter().enumerate() {
        idx_by_txid.insert(p.tx.txid, i);
    }

    let mut in_degree = vec![0usize; n];
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (child_idx, (p, _)) in fetched.iter().enumerate() {
        for inp in &p.inputs {
            if !inp.is_coinbase {
                if let Some(&parent_idx) = idx_by_txid.get(&inp.prev_txid) {
                    if parent_idx != child_idx {
                        children[parent_idx].push(child_idx);
                        in_degree[child_idx] += 1;
                    }
                }
            }
        }
    }

    let mut queue: VecDeque<usize> = (0..n).filter(|&i| in_degree[i] == 0).collect();
    if queue.len() == n {
        return; // No intra-batch dependencies; already valid!
    }

    let mut order = Vec::with_capacity(n);
    while let Some(u) = queue.pop_front() {
        order.push(u);
        for &v in &children[u] {
            in_degree[v] -= 1;
            if in_degree[v] == 0 {
                queue.push_back(v);
            }
        }
    }

    // Reorder `fetched` according to `order`.
    let mut slots: Vec<Option<(ParsedTx, Vec<u8>)>> = fetched.drain(..).map(Some).collect();
    for idx in order {
        if let Some(item) = slots[idx].take() {
            fetched.push(item);
        }
    }
    for item in slots.into_iter().flatten() {
        fetched.push(item);
    }
}

/// Build the Electrum / Esplora compacted fee histogram `[[fee_rate, vsize], ...]`
/// in descending `fee_rate` order, merging adjacent fee-rate tiers until each
/// bin reaches at least `HISTOGRAM_BIN_VSIZE` (`100_000 vB`), matching
/// `Blockstream/electrs`.
pub fn build_fee_histogram(entries: &mut [(f64, u64)]) -> Vec<(f64, u64)> {
    if entries.is_empty() {
        return Vec::new();
    }
    // Sort descending by fee_rate.
    entries.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));

    let mut histogram: Vec<(f64, u64)> = Vec::new();
    let mut cur_vsize = 0u64;
    let mut cur_floor_rate = entries[0].0;

    for &(rate, vsize) in entries.iter() {
        // Round rate to 3 decimal places for stable bucket boundaries.
        let r = (rate * 1000.0).round() / 1000.0;
        if cur_vsize >= HISTOGRAM_BIN_VSIZE && r < cur_floor_rate {
            histogram.push((cur_floor_rate, cur_vsize));
            cur_vsize = 0;
        }
        cur_floor_rate = r;
        cur_vsize += vsize;
    }
    if cur_vsize > 0 {
        histogram.push((cur_floor_rate, cur_vsize));
    }
    histogram
}

fn estimate_from_mempool_depth(txs: &FxHashMap<[u8; 32], MempoolTx>, target_blocks: u32) -> f64 {
    let mut rates_vsize: Vec<(f64, u64)> = txs
        .values()
        .map(|tx| (tx.fee_rate, tx.vsize as u64))
        .collect();
    rates_vsize.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
    estimate_sorted_depth(&rates_vsize, target_blocks)
}

/// Given mempool transactions sorted by `fee_rate DESC`, find the marginal clearing
/// fee rate required to place a transaction inside the top `(target_blocks - 0.5)`
/// virtual blocks (`BLOCK_MAX_VSIZE = 1,000,000 vB` per block). When the mempool
/// has less total weight than that depth budget, `MIN_RELAY_FEE_SAT_VB` (`1.0`)
/// suffices to clear!
fn estimate_sorted_depth(sorted_desc: &[(f64, u64)], target_blocks: u32) -> f64 {
    if sorted_desc.is_empty() {
        return MIN_RELAY_FEE_SAT_VB;
    }
    // Aim for the midpoint of block `target_blocks` (e.g. 500 kvB for target=1,
    // 1.5 MvB for target=2) so a small burst before the next block doesn't push
    // the tx out of its target window.
    let budget_vsize = (target_blocks as u64)
        .saturating_sub(1)
        .saturating_mul(BLOCK_MAX_VSIZE)
        .saturating_add(BLOCK_MAX_VSIZE / 2);

    let mut cumulative = 0u64;
    for &(rate, vsize) in sorted_desc {
        cumulative = cumulative.saturating_add(vsize);
        if cumulative >= budget_vsize {
            return rate.max(MIN_RELAY_FEE_SAT_VB);
        }
    }
    MIN_RELAY_FEE_SAT_VB
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::RpcTransport;
    use std::sync::Mutex as StdMutex;

    #[derive(Default)]
    struct MapPrevouts {
        map: FxHashMap<([u8; 32], u32), UtxoValue>,
    }

    impl PrevoutLookup for MapPrevouts {
        fn get_prevout(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError> {
            Ok(self.map.get(&(*txid, vout)).copied())
        }
    }

    fn p2wpkh_spk(tag: u8) -> (Vec<u8>, [u8; 32]) {
        let mut spk = vec![0x00, 0x14];
        spk.extend_from_slice(&[tag; 20]);
        let mut addr_hash = [0u8; 32];
        addr_hash[..20].copy_from_slice(&[tag; 20]);
        (spk, addr_hash)
    }

    fn build_raw_tx(
        inputs: &[([u8; 32], u32)],
        outputs: &[(u64, Vec<u8>)],
        locktime: u32,
    ) -> (Vec<u8>, [u8; 32]) {
        let mut raw = Vec::new();
        raw.extend_from_slice(&2i32.to_le_bytes());
        raw.push(inputs.len() as u8);
        for (prev_txid, prev_vout) in inputs {
            raw.extend_from_slice(prev_txid);
            raw.extend_from_slice(&prev_vout.to_le_bytes());
            raw.push(0u8); // scriptSig len
            raw.extend_from_slice(&0xffff_fffdu32.to_le_bytes());
        }
        raw.push(outputs.len() as u8);
        for (val, spk) in outputs {
            raw.extend_from_slice(&val.to_le_bytes());
            raw.push(spk.len() as u8);
            raw.extend_from_slice(spk);
        }
        raw.extend_from_slice(&locktime.to_le_bytes());
        let txid = *bidx_core::dsha256(&raw).as_bytes();
        (raw, txid)
    }

    #[test]
    fn mempool_admits_parent_and_child_computes_stats_utxos_and_rbf_eviction() {
        let mp = Mempool::default();
        assert!(mp.is_empty());
        assert_eq!(mp.len(), 0);
        assert_eq!(mp.address_stats(&[0xAA; 32]), AddressMempoolStats::default());
        assert!(mp.address_txs(&[0xAA; 32]).is_empty());
        assert!(mp.electrum_mempool(&[0xAA; 32]).is_empty());
        assert!(mp.address_unspent_outputs(&[0xAA; 32]).is_empty());

        let (spk_alice, hash_alice) = p2wpkh_spk(0x11);
        let (spk_bob, hash_bob) = p2wpkh_spk(0x22);
        let (spk_carol, _hash_carol) = p2wpkh_spk(0x33);
        let op_return_spk = vec![0x6a, 0x04, b't', b'e', b's', b't'];

        // Confirmed UTXO belonging to Alice: 100_000 sat at ([0x01; 32], 0).
        let mut prevs = MapPrevouts::default();
        prevs.map.insert(
            ([0x01; 32], 0),
            UtxoValue {
                value_sat: 100_000,
                script_type: 4,
                address_hash: hash_alice,
                height: 100,
            },
        );

        // Parent tx: Alice spends 100_000 -> sends 60_000 to Bob + 38_000 change to Alice + 0 OP_RETURN (fee = 2_000).
        let (raw_parent, txid_parent) = build_raw_tx(
            &[([0x01; 32], 0)],
            &[
                (60_000, spk_bob.clone()),
                (38_000, spk_alice.clone()),
                (0, op_return_spk),
            ],
            0,
        );
        let upd1 = mp.insert_raw_tx(&raw_parent, &prevs).unwrap();
        assert_eq!(upd1.added_txids, vec![txid_parent]);
        assert!(upd1.touched_addresses.contains(&hash_alice));
        assert!(upd1.touched_addresses.contains(&hash_bob));
        // Duplicate insert is a no-op.
        let upd_dup = mp.insert_raw_tx(&raw_parent, &prevs).unwrap();
        assert!(upd_dup.added_txids.is_empty());

        let parent_loaded = mp.get_tx(&txid_parent).unwrap();
        assert_eq!(parent_loaded.fee, 2_000);
        assert!(!parent_loaded.has_unconfirmed_inputs);

        // Scripthash resolution works for Bob even before any block confirms!
        let bob_sh: [u8; 32] = Sha256::digest(&spk_bob).into();
        assert_eq!(mp.resolve_scripthash(&bob_sh), Some((4, hash_bob)));

        // Child tx (CPFP): Bob spends unconfirmed output `(txid_parent, 0)` (60_000) -> 55_000 to Carol (fee = 5_000).
        let (raw_child, txid_child) =
            build_raw_tx(&[(txid_parent, 0)], &[(55_000, spk_carol.clone())], 0);
        mp.insert_raw_tx(&raw_child, &prevs).unwrap();
        assert_eq!(mp.len(), 2);
        assert_eq!(mp.txids().len(), 2);

        let child_loaded = mp.get_tx(&txid_child).unwrap();
        assert_eq!(child_loaded.fee, 5_000);
        assert!(child_loaded.has_unconfirmed_inputs);

        // Outpoint spend tracking: ([0x01;32], 0) -> parent; (txid_parent, 0) -> child; (txid_parent, 1) -> None.
        assert_eq!(
            mp.outpoint_spend(&[0x01; 32], 0),
            Some(MempoolSpend {
                spending_txid: txid_parent,
                spending_vin: 0
            })
        );
        assert_eq!(
            mp.outpoint_spend(&txid_parent, 0),
            Some(MempoolSpend {
                spending_txid: txid_child,
                spending_vin: 0
            })
        );
        assert_eq!(mp.outpoint_spend(&txid_parent, 1), None);

        // Bob's stats: funded 60_000 (1 txo), spent 60_000 (1 txo), 2 txs, net delta = 0, 0 unspent outputs!
        assert_eq!(
            mp.address_stats(&hash_bob),
            AddressMempoolStats {
                funded_txo_count: 1,
                funded_txo_sum: 60_000,
                spent_txo_count: 1,
                spent_txo_sum: 60_000,
                tx_count: 2,
            }
        );
        assert_eq!(mp.address_unconfirmed_delta(&hash_bob), 0);
        assert!(mp.address_unspent_outputs(&hash_bob).is_empty());

        // Electrum `get_mempool` for Bob has BOTH parent (`height: 0`) and child (`height: -1`).
        let bob_electrum = mp.electrum_mempool(&hash_bob);
        assert_eq!(bob_electrum.len(), 2);
        assert_eq!(bob_electrum[0].txid, txid_parent);
        assert_eq!(bob_electrum[0].height, 0);
        assert_eq!(bob_electrum[1].txid, txid_child);
        assert_eq!(bob_electrum[1].height, -1);

        // Alice's delta: funded 38_000 - spent 100_000 = -62_000; 1 unspent output (vout 1, 38_000).
        assert_eq!(mp.address_unconfirmed_delta(&hash_alice), -62_000);
        assert_eq!(
            mp.address_unspent_outputs(&hash_alice),
            vec![MempoolUtxo {
                txid: txid_parent,
                vout: 1,
                value_sat: 38_000,
            }]
        );

        // Recent txs returns child first, then parent.
        let recent = mp.recent_txs();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].txid, txid_child);
        assert_eq!(recent[1].txid, txid_parent);

        // Address txs for Bob returns child first (`order_seq DESC`).
        let bob_txs = mp.address_txs(&hash_bob);
        assert_eq!(bob_txs.len(), 2);
        assert_eq!(bob_txs[0].txid, txid_child);
        assert_eq!(bob_txs[1].txid, txid_parent);

        // Now test RBF replacement! Alice broadcasts a higher-fee replacement spending `([0x01; 32], 0)`
        // directly to Carol (90_000 sat, fee = 10_000). Both `txid_parent` AND its descendant `txid_child`
        // must be evicted atomically!
        let (raw_rbf, txid_rbf) =
            build_raw_tx(&[([0x01; 32], 0)], &[(90_000, spk_carol.clone())], 1);
        let upd_rbf = mp.insert_raw_tx(&raw_rbf, &prevs).unwrap();
        assert_eq!(mp.len(), 1);
        assert!(mp.contains(&txid_rbf));
        assert!(!mp.contains(&txid_parent));
        assert!(!mp.contains(&txid_child));
        assert_eq!(upd_rbf.removed_txids.len(), 2);
        assert_eq!(mp.resolve_scripthash(&bob_sh), None);
    }

    #[test]
    fn remove_confirmed_block_promotes_child_from_minus_one_to_zero() {
        let mp = Mempool::new();
        let (spk_a, hash_a) = p2wpkh_spk(0x44);
        let mut prevs = MapPrevouts::default();
        prevs.map.insert(
            ([0x09; 32], 0),
            UtxoValue {
                value_sat: 50_000,
                script_type: 4,
                address_hash: hash_a,
                height: 1,
            },
        );

        let (raw_p, txid_p) = build_raw_tx(&[([0x09; 32], 0)], &[(49_000, spk_a.clone())], 0);
        let (raw_c, txid_c) = build_raw_tx(&[(txid_p, 0)], &[(48_000, spk_a.clone())], 0);

        // Insert child BEFORE parent to exercise out-of-order parent linkage too!
        mp.insert_raw_tx(&raw_c, &prevs).unwrap();
        assert!(!mp.get_tx(&txid_c).unwrap().has_unconfirmed_inputs);
        mp.insert_raw_tx(&raw_p, &prevs).unwrap();
        assert!(mp.get_tx(&txid_c).unwrap().has_unconfirmed_inputs);

        // Confirm `txid_p` in a block (plus an unknown coinbase txid): `txid_c` remains in
        // mempool and its `has_unconfirmed_inputs` flips to `false` (`height: 0`)!
        let upd = mp.remove_confirmed_block(&[[0xFF; 32], txid_p]);
        assert_eq!(upd.removed_txids, vec![txid_p]);
        assert!(!mp.get_tx(&txid_c).unwrap().has_unconfirmed_inputs);
        assert_eq!(mp.electrum_mempool(&hash_a)[0].height, 0);
    }

    #[test]
    fn reconstruct_scripthash_covers_all_standard_and_non_standard_types() {
        let addr = [0x12u8; 32];
        assert!(reconstruct_scripthash(2, &addr).is_some()); // P2PKH
        assert!(reconstruct_scripthash(3, &addr).is_some()); // P2SH
        assert!(reconstruct_scripthash(4, &addr).is_some()); // P2WPKH
        assert!(reconstruct_scripthash(5, &addr).is_some()); // P2WSH
        assert!(reconstruct_scripthash(6, &addr).is_some()); // P2TR
        assert!(reconstruct_scripthash(1, &addr).is_none()); // P2PK
        assert!(reconstruct_scripthash(7, &addr).is_none()); // OP_RETURN

        // Also test spending P2PKH/P2SH/P2WSH/P2TR inputs + coinbase / missing prevout fallback.
        let mp = Mempool::new();
        let mut prevs = MapPrevouts::default();
        for (vout, st) in [(0u32, 2u8), (1, 3), (2, 5), (3, 6), (4, 1)] {
            prevs.map.insert(
                ([0x77; 32], vout),
                UtxoValue {
                    value_sat: 10_000,
                    script_type: st,
                    address_hash: addr,
                    height: 5,
                },
            );
        }
        let (spk, _) = p2wpkh_spk(0x88);
        // Include a missing prevout `([0x88; 32], 9)` -> `all_inputs_known = false` -> `fee = 0`.
        let (raw, txid) = build_raw_tx(
            &[
                ([0x77; 32], 0),
                ([0x77; 32], 1),
                ([0x77; 32], 2),
                ([0x77; 32], 3),
                ([0x77; 32], 4),
                ([0x88; 32], 9),
            ],
            &[(10_000, spk.clone())],
            0,
        );
        mp.insert_raw_tx(&raw, &prevs).unwrap();
        assert_eq!(mp.get_tx(&txid).unwrap().fee, 0);
        mp.remove_confirmed_block(&[txid]);

        // Synthetic coinbase-shaped raw tx exercises `inp.is_coinbase` branch cleanly.
        let (raw_cb, txid_cb) = build_raw_tx(&[([0u8; 32], 0xffff_ffff)], &[(5_000, spk)], 0);
        mp.insert_raw_tx(&raw_cb, &prevs).unwrap();
        mp.remove_confirmed_block(&[txid_cb]);
    }

    #[test]
    fn fee_histogram_and_fee_estimator_handle_empty_and_multiblock_mempools() {
        let mp = Mempool::new();
        assert!(mp.fee_histogram().is_empty());
        assert_eq!(mp.estimate_fee_sat_vb(1), MIN_RELAY_FEE_SAT_VB);
        assert_eq!(mp.info().count, 0);

        // Populate >1.6 MvB of synthetic entries via `build_fee_histogram` and `Mempool`.
        let mut entries = vec![
            (50.0, 60_000),
            (50.0, 50_000), // reaches 110_000 >= 100_000 bin!
            (20.0, 120_000),
            (5.0, 30_000),
        ];
        let hist = build_fee_histogram(&mut entries);
        assert_eq!(hist, vec![(50.0, 110_000), (20.0, 120_000), (5.0, 30_000)]);

        // Test `estimate_sorted_depth` across multiple virtual blocks:
        // 600 kvB @ 40 sat/vB, 1_000 kvB @ 15 sat/vB, 500 kvB @ 3 sat/vB.
        let sorted = vec![(40.0, 600_000), (15.0, 1_000_000), (3.0, 500_000)];
        // target=1 (budget 500 kvB) -> 40.0 sat/vB
        assert_eq!(estimate_sorted_depth(&sorted, 1), 40.0);
        // target=2 (budget 1.5 MvB) -> 15.0 sat/vB
        assert_eq!(estimate_sorted_depth(&sorted, 2), 15.0);
        // target=3 (budget 2.5 MvB > total 2.1 MvB) -> MIN_RELAY_FEE_SAT_VB (1.0)
        assert_eq!(estimate_sorted_depth(&sorted, 3), MIN_RELAY_FEE_SAT_VB);

        // Exercise `fee_estimates_map` + `node_fee_overrides` + `recent_txs` > 40 cap.
        let mut prevs = MapPrevouts::default();
        let (spk, hash_a) = p2wpkh_spk(0x55);
        for i in 0..45u32 {
            prevs.map.insert(
                ([0xAA; 32], i),
                UtxoValue {
                    value_sat: 50_000 + (i as u64) * 100,
                    script_type: 4,
                    address_hash: hash_a,
                    height: 1,
                },
            );
            let (raw, _) = build_raw_tx(&[([0xAA; 32], i)], &[(40_000, spk.clone())], i);
            mp.insert_raw_tx(&raw, &prevs).unwrap();
        }
        assert_eq!(mp.recent_txs().len(), MAX_RECENT_TXS);
        assert_eq!(mp.info().count, 45);

        let mut overrides = BTreeMap::new();
        overrides.insert(1, 77.5);
        mp.set_node_fee_overrides(overrides);
        assert_eq!(mp.estimate_fee_sat_vb(1), 77.5);
        let map = mp.fee_estimates_map();
        assert_eq!(map.len(), FEE_TARGETS.len());
        assert_eq!(map[&1], 77.5);
        assert_eq!(map[&1008], MIN_RELAY_FEE_SAT_VB);
    }

    #[test]
    fn sync_with_node_toposorts_chained_txs_evicts_stale_and_handles_vanished_rpc() {
        let (spk, hash_a) = p2wpkh_spk(0x99);
        let mut prevs = MapPrevouts::default();
        prevs.map.insert(
            ([0x33; 32], 0),
            UtxoValue {
                value_sat: 80_000,
                script_type: 4,
                address_hash: hash_a,
                height: 10,
            },
        );

        let (raw_parent, txid_parent) =
            build_raw_tx(&[([0x33; 32], 0)], &[(75_000, spk.clone())], 0);
        let (raw_child, txid_child) = build_raw_tx(&[(txid_parent, 0)], &[(70_000, spk.clone())], 0);
        let (raw_stale, txid_stale) =
            build_raw_tx(&[([0x44; 32], 0)], &[(10_000, spk.clone())], 0);
        let vanished_hash = Hash32::from_bytes([0xEE; 32]);

        struct FakeMempoolRpc {
            mempool_list: StdMutex<Vec<String>>,
            raw_map: FxHashMap<String, String>,
            fail_getraw: bool,
        }
        impl RpcTransport for FakeMempoolRpc {
            fn roundtrip(&self, body: &serde_json::Value) -> Result<serde_json::Value, RpcError> {
                match body["method"].as_str().unwrap_or("") {
                    "getrawmempool" => {
                        let list = self.mempool_list.lock().unwrap().clone();
                        Ok(serde_json::json!({ "result": list, "error": null }))
                    }
                    "getrawtransaction" => {
                        if self.fail_getraw {
                            return Ok(serde_json::json!({
                                "result": null,
                                "error": { "code": -1, "message": "boom" }
                            }));
                        }
                        let want = body["params"][0].as_str().unwrap_or("");
                        if let Some(hex_raw) = self.raw_map.get(want) {
                            Ok(serde_json::json!({ "result": hex_raw, "error": null }))
                        } else {
                            Ok(serde_json::json!({
                                "result": null,
                                "error": { "code": -5, "message": "No such mempool transaction" }
                            }))
                        }
                    }
                    _ => Ok(serde_json::json!({ "result": null, "error": null })),
                }
            }
        }

        let mp = Mempool::new();
        mp.insert_raw_tx(&raw_stale, &prevs).unwrap();
        assert!(mp.contains(&txid_stale));

        // Return `[child, vanished, parent]` intentionally in REVERSE topological order!
        let mut raw_map = FxHashMap::default();
        raw_map.insert(Hash32(txid_parent).to_hex(), hex::encode(&raw_parent));
        raw_map.insert(Hash32(txid_child).to_hex(), hex::encode(&raw_child));

        let client = NodeClient::with_transport(Box::new(FakeMempoolRpc {
            mempool_list: StdMutex::new(vec![
                Hash32(txid_child).to_hex(),
                vanished_hash.to_hex(),
                Hash32(txid_parent).to_hex(),
            ]),
            raw_map: raw_map.clone(),
            fail_getraw: false,
        }));

        let upd = mp.sync_with_node(&client, &prevs).unwrap();
        assert_eq!(upd.removed_txids, vec![txid_stale]);
        assert_eq!(upd.added_txids, vec![txid_parent, txid_child]);
        // Because `toposort_parsed_txs` ordered parent before child, child resolved
        // parent's 75_000 output -> fee = 5_000 and `has_unconfirmed_inputs = true`!
        let c = mp.get_tx(&txid_child).unwrap();
        assert_eq!(c.fee, 5_000);
        assert!(c.has_unconfirmed_inputs);

        // Second sync when already up-to-date exercises empty/single-item paths.
        let client_noop = NodeClient::with_transport(Box::new(FakeMempoolRpc {
            mempool_list: StdMutex::new(vec![
                Hash32(txid_parent).to_hex(),
                Hash32(txid_child).to_hex(),
            ]),
            raw_map,
            fail_getraw: false,
        }));
        let upd2 = mp.sync_with_node(&client_noop, &prevs).unwrap();
        assert!(upd2.added_txids.is_empty());

        // Non-(-5) RPC error from `getrawtransaction` propagates cleanly.
        let client_err = NodeClient::with_transport(Box::new(FakeMempoolRpc {
            mempool_list: StdMutex::new(vec![Hash32([0xDD; 32]).to_hex()]),
            raw_map: FxHashMap::default(),
            fail_getraw: true,
        }));
        assert!(matches!(
            mp.sync_with_node(&client_err, &prevs),
            Err(MempoolError::Rpc(_))
        ));

        // Also test `PrevoutLookup` impls on real `UtxoStore` and `ShardedUtxoStore`.
        let dir_u = std::env::temp_dir().join(format!("bidx-mp-utxo-{}", std::process::id()));
        let dir_s = std::env::temp_dir().join(format!("bidx-mp-sharded-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir_u);
        let _ = std::fs::remove_dir_all(&dir_s);
        {
            let u = bidx_store::UtxoStore::open_live(&dir_u).unwrap();
            assert_eq!(PrevoutLookup::get_prevout(&u, &[0x11; 32], 0).unwrap(), None);
            let s = bidx_store::ShardedUtxoEngine::open(&dir_s, 1 << 20, 1 << 20).unwrap();
            assert_eq!(PrevoutLookup::get_prevout(&s, &[0x11; 32], 0).unwrap(), None);
        }
        let _ = std::fs::remove_dir_all(&dir_u);
        let _ = std::fs::remove_dir_all(&dir_s);

        // Exercise independent multi-tx batch in `toposort_parsed_txs` (`queue.len() == n`)
        // and synthetic 2-cycle fallback (`slots.into_iter().flatten()`).
        let (p1, _) = build_raw_tx(&[([0x01; 32], 0)], &[(1000, spk.clone())], 1);
        let (p2, _) = build_raw_tx(&[([0x02; 32], 0)], &[(1000, spk.clone())], 2);
        let mut indep = vec![
            (parse_raw_tx(&p1).unwrap(), p1),
            (parse_raw_tx(&p2).unwrap(), p2),
        ];
        toposort_parsed_txs(&mut indep);
        assert_eq!(indep.len(), 2);

        let cyc1 = indep[0].clone();
        let mut cyc2 = indep[1].clone();
        let mut cyc1 = cyc1;
        cyc1.0.inputs[0].prev_txid = cyc2.0.tx.txid;
        cyc2.0.inputs[0].prev_txid = cyc1.0.tx.txid;
        let mut cyclic = vec![cyc1, cyc2];
        toposort_parsed_txs(&mut cyclic);
        assert_eq!(cyclic.len(), 2);

        // Exercise `remove_evicted_tx` (evicts parent + descendants and no-ops on missing txid).
        assert!(mp.remove_evicted_tx(&[0xEE; 32]).removed_txids.is_empty());
        let ev_upd = mp.remove_evicted_tx(&txid_parent);
        assert_eq!(ev_upd.removed_txids.len(), 2);
        assert!(!mp.contains(&txid_parent));
        assert!(!mp.contains(&txid_child));
    }
}
