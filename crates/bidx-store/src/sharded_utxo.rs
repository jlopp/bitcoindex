//! Sharded parallel UTXO engine (Project 4).
//!
//! Partitions the 256-bit outpoint space into [`NUM_UTXO_SHARDS`] (`64`)
//! completely independent shards routed by `outpoint_key[0] & 0x3F` (uniform
//! across all `SHA256d` txids).
//!
//! Why sharded parallel UTXO:
//! - In a monolithic UTXO store, Pass 1 (`pending` insertion + spend
//!   cancellation + `RecentUtxoCache` lookup) and Pass 3
//!   (`RecentUtxoCache` admission + FIFO eviction + `WriteBatch` encoding)
//!   execute sequentially on a single consumer thread across tens of
//!   thousands of inputs/outputs per 64-block window.
//! - Partitioning into 64 disjoint shards lets Rayon execute Pass 1 (intra-window
//!   cross-block spend cancellation + in-memory shard cache lookup), Pass 2
//!   (parallel RocksDB `MultiGet` across cold shards), and Pass 3 (shard cache
//!   admission + FIFO eviction + `WriteBatch` construction) across all CPU cores
//!   simultaneously with **zero lock contention** between shards.
//! - Backing storage uses a single RocksDB instance (same on-disk key/value
//!   format `txid(32) || vout(4 LE) -> EncodedUtxo` as [`crate::UtxoStore`], so
//!   sharded bulk indexing hands off seamlessly to live [`crate::UtxoStore`]
//!   without data migration!).

use crate::utxo::{
    should_cache_utxo, TipState, UtxoError, UtxoStore, UtxoValue, WindowBlock, WindowStats,
};
use bidx_core::Hash32;
use parking_lot::Mutex;
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::path::Path;

/// Number of disjoint outpoint shards (`64`, power of two, `key[0] & 0x3F`).
pub const NUM_UTXO_SHARDS: usize = 64;
const SHARD_MASK: usize = NUM_UTXO_SHARDS - 1;

/// Approximate memory cost per resident shard-cache entry.
///
/// The shard cache stores each live UTXO twice: once in an `FxHashMap` slot
/// (`[u8;36]` key + `UtxoValue` + hash, with the map kept at ~87% load) and
/// once in the FIFO ring (`[u8;36]`, plus a `VecDeque` slot). Counting only the
/// logical key+value understates RSS by ~20%, which let the planned shard-cache
/// budget overshoot the watchdog ceiling by ~1.5 GiB on a 7 GiB budget.
const SHARD_ENTRY_BYTES: usize = 152;

#[inline]
pub fn shard_for_key(key: &[u8; 36]) -> usize {
    (key[0] as usize) & SHARD_MASK
}

#[inline]
fn make_outpoint_key(txid: &[u8; 32], vout: u32) -> [u8; 36] {
    let mut k = [0u8; 36];
    k[..32].copy_from_slice(txid);
    k[32..36].copy_from_slice(&vout.to_le_bytes());
    k
}

/// Bounded FIFO write-back UTXO cache owned exclusively by a single shard.
struct ShardCache {
    map: FxHashMap<[u8; 36], UtxoValue>,
    fifo: std::collections::VecDeque<[u8; 36]>,
    max_entries: usize,
    /// Current byte budget for this shard. Lowered under memory pressure and
    /// restored by `grow_to`, so cache capacity is no longer a one-way trip.
    budget_bytes: usize,
    /// Planned byte budget this shard opened with; growth is clamped here.
    max_budget_bytes: usize,
    hits: u64,
    misses: u64,
}

impl ShardCache {
    fn new(budget_bytes: usize) -> Self {
        let max_entries = budget_bytes / SHARD_ENTRY_BYTES;
        Self {
            map: FxHashMap::with_capacity_and_hasher(max_entries.min(65_536), Default::default()),
            fifo: std::collections::VecDeque::with_capacity(max_entries.min(65_536)),
            max_entries,
            budget_bytes,
            max_budget_bytes: budget_bytes,
            hits: 0,
            misses: 0,
        }
    }

    /// Take an unspent entry on spend (write-back cancellation: never touches RocksDB!).
    #[inline]
    fn take(&mut self, key: &[u8; 36]) -> Option<UtxoValue> {
        if let Some(v) = self.map.remove(key) {
            self.hits += 1;
            Some(v)
        } else {
            self.misses += 1;
            None
        }
    }

    #[inline]
    fn peek(&self, key: &[u8; 36]) -> Option<UtxoValue> {
        self.map.get(key).copied()
    }

    /// Insert a surviving output into the shard cache, returning `Some((evicted_key, evicted_val))`
    /// when a live entry must spill to RocksDB.
    #[inline]
    fn insert(&mut self, key: [u8; 36], val: UtxoValue) -> Option<([u8; 36], UtxoValue)> {
        if self.max_entries == 0 {
            return Some((key, val));
        }
        if let Some(existing) = self.map.get_mut(&key) {
            *existing = val;
            return None;
        }
        let mut evicted = None;
        while self.map.len() >= self.max_entries {
            if let Some(old_key) = self.fifo.pop_front() {
                if let Some(old_val) = self.map.remove(&old_key) {
                    evicted = Some((old_key, old_val));
                    break;
                }
            } else {
                // Provably unreachable when `map.len() >= max_entries > 0` because every
                // map insertion pushes to `fifo`, but guarded cleanly without panic.
                break; // coverage-exempt — invariant fallback
            }
        }
        self.map.insert(key, val);
        self.fifo.push_back(key);
        // Amortized ghost-key compaction when spend churn leaves >2x dead keys in `fifo`.
        if self.fifo.len() > self.map.len().saturating_mul(2).max(1024) {
            let map_ref = &self.map;
            self.fifo.retain(|k| map_ref.contains_key(k));
        }
        evicted
    }

    /// Drain all resident dirty entries so they can be flushed to RocksDB.
    fn drain_all(&mut self) -> Vec<([u8; 36], UtxoValue)> {
        self.fifo.clear();
        self.map.drain().collect()
    }

    /// Lower the resident-entry cap, evicting oldest FIFO entries into `evicted`
    /// so the caller can persist them to RocksDB without losing unspent UTXOs.
    /// Returns the number of entries evicted.
    fn shrink_to(&mut self, max_entries: usize, evicted: &mut Vec<([u8; 36], UtxoValue)>) -> usize {
        let before = self.map.len();
        self.max_entries = max_entries;
        while self.map.len() > self.max_entries {
            let Some(old_key) = self.fifo.pop_front() else {
                break; // coverage-exempt — every map entry has one fifo slot
            };
            if let Some(old_val) = self.map.remove(&old_key) {
                evicted.push((old_key, old_val));
            }
        }
        // Release ghost-key fifo slots and excess map capacity so the shrink
        // actually lowers RSS rather than just the logical entry count.
        if self.fifo.len() > self.map.len().saturating_mul(2).max(1024) {
            let map_ref = &self.map;
            self.fifo.retain(|k| map_ref.contains_key(k));
        }
        self.fifo.shrink_to_fit();
        self.map.shrink_to_fit();
        before - self.map.len()
    }

    /// Raise the resident-entry cap (memory is committed lazily as outputs are
    /// admitted), returning the new cap.
    fn grow_to(&mut self, max_entries: usize) -> usize {
        self.max_entries = max_entries;
        self.max_entries
    }
}

#[derive(Clone, Copy)]
struct TaggedOutput {
    key: [u8; 36],
    val: UtxoValue,
    ord: u32,
    /// Output count of the creating transaction; used by
    /// [`should_cache_utxo`] to bypass high-fanout mass-dusting outputs.
    tx_output_count: u32,
}

#[derive(Clone, Copy)]
struct TaggedInput {
    key: [u8; 36],
    flat_input_idx: u32,
    ord: u32,
}

/// Per-shard worker result for one window.
#[derive(Default)]
struct ShardWindowWork {
    resolved: Vec<(u32, UtxoValue)>,
    db_misses: Vec<([u8; 36], u32)>,
    db_puts: Vec<([u8; 36], UtxoValue)>,
    pending_hits: u64,
    cache_hits: u64,
    cache_inserts: u64,
    cache_evictions: u64,
    cache_bypasses: u64,
    /// Wall time this shard spent in the parallel pass; the spread across
    /// shards reveals partition skew / lock contention.
    work_nanos: u64,
    /// Inputs assigned to this shard (for skew analysis).
    inputs: u64,
}

/// Per-window reusable buffers for [`ShardedUtxoEngine::apply_window_parallel`].
///
/// The engine is driven by the single ordered consumer, so one scratch set
/// behind a `Mutex` is uncontended in practice and avoids re-allocating the
/// per-shard partition vectors every window.
#[derive(Default)]
struct ShardApplyScratch {
    shard_outputs: Vec<Vec<TaggedOutput>>,
    shard_inputs: Vec<Vec<TaggedInput>>,
    block_in_offsets: Vec<usize>,
    resolved_flat: Vec<Option<UtxoValue>>,
    all_db_misses: Vec<([u8; 36], u32)>,
    all_db_puts: Vec<([u8; 36], UtxoValue)>,
    /// Flat input indices written into `resolved_flat` this window, cleared
    /// (not the whole vector) at the start of the next one.
    resolved_touched: Vec<u32>,
}

/// Per-Rayon-worker fee accumulator buffers reused across every block.
#[derive(Default)]
struct FeeScratch {
    in_sum: Vec<u64>,
    out_sum: Vec<u64>,
    unresolved: Vec<bool>,
    is_coinbase: Vec<bool>,
}

/// 64-shard parallel UTXO engine backed by a shared RocksDB store.
pub struct ShardedUtxoEngine {
    shards: Vec<Mutex<ShardCache>>,
    backing: UtxoStore,
    scratch: Mutex<ShardApplyScratch>,
}

impl ShardedUtxoEngine {
    /// Open a 64-shard parallel UTXO engine at `path` with `total_cache_bytes`
    /// split evenly across all 64 shards (`total_cache_bytes / 64` per shard)
    /// and `block_cache_bytes` allocated to the shared RocksDB `HyperClockCache`.
    pub fn open(
        path: &Path,
        block_cache_bytes: usize,
        total_cache_bytes: usize,
    ) -> Result<Self, UtxoError> {
        Self::open_with_memtable(path, block_cache_bytes, total_cache_bytes, 0, false)
    }

    /// Open from a host [`bidx_core::MemoryPlan`].
    pub fn open_planned(path: &Path, plan: &bidx_core::MemoryPlan) -> Result<Self, UtxoError> {
        Self::open_with_memtable(
            path,
            plan.block_cache_bytes,
            plan.recent_cache_bytes,
            plan.memtable_budget_bytes,
            false,
        )
    }

    /// Open a sharded engine for a bulk initial load: same planning as
    /// [`Self::open_planned`] plus the coarse L0 batching triggers used by
    /// [`UtxoStore::open_planned_bulk`], so shards don't fight 8/20/30
    /// compactions during the 6.17B-row ingest.
    pub fn open_planned_bulk(
        path: &Path,
        plan: &bidx_core::MemoryPlan,
    ) -> Result<Self, UtxoError> {
        Self::open_with_memtable(
            path,
            plan.block_cache_bytes,
            plan.recent_cache_bytes,
            plan.memtable_budget_bytes,
            true,
        )
    }

    fn open_with_memtable(
        path: &Path,
        block_cache_bytes: usize,
        total_cache_bytes: usize,
        memtable_budget_bytes: usize,
        bulk_l0_batching: bool,
    ) -> Result<Self, UtxoError> {
        // Backing `UtxoStore` is opened with `recent_cache_bytes = 0` because the
        // 64 parallel `ShardCache` instances own the write-back RAM budget directly.
        let backing = UtxoStore::open_sharded_backing(
            path,
            block_cache_bytes,
            memtable_budget_bytes,
            bulk_l0_batching,
        )?;
        let per_shard = total_cache_bytes / NUM_UTXO_SHARDS;
        let shards = (0..NUM_UTXO_SHARDS)
            .map(|_| Mutex::new(ShardCache::new(per_shard)))
            .collect();
        let scratch = ShardApplyScratch {
            shard_outputs: (0..NUM_UTXO_SHARDS).map(|_| Vec::new()).collect(),
            shard_inputs: (0..NUM_UTXO_SHARDS).map(|_| Vec::new()).collect(),
            ..ShardApplyScratch::default()
        };
        Ok(Self {
            shards,
            backing,
            scratch: Mutex::new(scratch),
        })
    }

    /// Borrow the underlying [`UtxoStore`] (e.g. for metrics, compaction, or live UTXO export after [`Self::flush`]).
    #[inline]
    pub fn backing(&self) -> &UtxoStore {
        &self.backing
    }

    /// Look up an unspent outpoint across its owning shard cache first, then RocksDB.
    pub fn get_utxo(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError> {
        let key = make_outpoint_key(txid, vout);
        let s = shard_for_key(&key);
        if let Some(v) = self.shards[s].lock().peek(&key) {
            return Ok(Some(v));
        }
        self.backing.get_raw_key(&key)
    }

    /// Read the persisted tip state.
    pub fn get_tip(&self) -> Result<Option<TipState>, UtxoError> {
        self.backing.get_tip()
    }

    /// Aggregate resident entry count and cumulative hit/miss counters across all 64 shards.
    pub fn total_cached_entries_and_hits(&self) -> (usize, u64, u64) {
        let mut entries = 0usize;
        let mut hits = 0u64;
        let mut misses = 0u64;
        for sh in &self.shards {
            let g = sh.lock();
            entries += g.map.len();
            hits += g.hits;
            misses += g.misses;
        }
        (entries, hits, misses)
    }

    /// Flush all 64 write-back shard caches into RocksDB so on-disk state is complete
    /// (e.g. before handing off to live `UtxoStore` or shutting down).
    pub fn flush(&self) -> Result<(), UtxoError> {
        let t_drain = std::time::Instant::now();
        let (_, total_hits, total_misses) = self.total_cached_entries_and_hits();
        let drained: Vec<Vec<([u8; 36], UtxoValue)>> = self
            .shards
            .par_iter()
            .map(|sh| sh.lock().drain_all())
            .collect();
        let drained_entries: usize = drained.iter().map(|v| v.len()).sum();
        let drain_ms = t_drain.elapsed().as_millis() as u64;

        let t_wr = std::time::Instant::now();
        self.backing.write_raw_puts_and_deletes(
            drained.into_iter().flatten(),
            std::iter::empty::<[u8; 36]>(),
            None,
        )?;
        let write_batch_ms = t_wr.elapsed().as_millis() as u64;

        let t_fl = std::time::Instant::now();
        self.backing.flush()?;
        let rocks_flush_ms = t_fl.elapsed().as_millis() as u64;
        // coverage-exempt — `tracing::info!` field expressions evaluate only when a subscriber is active
        tracing::info!(
            drained_entries,
            total_hits,
            total_misses,
            drain_ms,
            write_batch_ms,
            rocks_flush_ms,
            "ShardedUtxoEngine::flush breakdown"
        );
        Ok(())
    }

    /// Consume the sharded engine after flushing all shard caches, returning the
    /// underlying [`UtxoStore`] ready for steady-state queries or reorg-safe handoff.
    pub fn into_inner_flushed(self) -> Result<UtxoStore, UtxoError> {
        self.flush()?;
        Ok(self.backing)
    }

    /// Shed shard-cache memory under watchdog pressure.
    ///
    /// The 64 shard caches own the bulk write-back RAM budget on the default
    /// `bidx run` path, but they were previously invisible to
    /// `PressureState`: only the backing `UtxoStore` (whose own recent cache is
    /// disabled) was trimmed, so the process could be aborted at the hard
    /// ceiling with several GiB still pinned in shard caches. This evicts the
    /// oldest entries down to `num/denom` of the current per-shard budget,
    /// persists them to RocksDB in one batch, and shrinks the backing block
    /// cache by the same factor. Returns the bytes of capacity removed.
    pub fn relieve_pressure(&self, num: usize, denom: usize) -> Result<usize, UtxoError> {
        let denom = denom.max(1);
        let num = num.min(denom);
        let mut freed = 0usize;
        let mut evicted: Vec<([u8; 36], UtxoValue)> = Vec::new();
        let mut largest_shard = 0usize;
        for sh in &self.shards {
            let mut g = sh.lock();
            largest_shard = largest_shard.max(g.budget_bytes);
            let target_bytes = (g.budget_bytes / denom * num).max(SHARD_ENTRY_BYTES);
            if target_bytes < g.budget_bytes {
                freed += g.budget_bytes - target_bytes;
                g.budget_bytes = target_bytes;
                let target_entries = target_bytes / SHARD_ENTRY_BYTES;
                g.shrink_to(target_entries, &mut evicted);
            }
        }
        if !evicted.is_empty() {
            self.backing.write_raw_puts_and_deletes(
                evicted.into_iter(),
                std::iter::empty::<[u8; 36]>(),
                None,
            )?;
        }
        // Do not repeatedly halve the RocksDB block cache on every normal
        // shard-cache relief step. In a 32 GiB sharded run this drove the
        // block cache from 8.8 GiB to 889 MiB while the shard caches were
        // already being cut, turning a transient pressure episode into a
        // permanent L6 read-amplification cliff. Shed the block cache only
        // when the shard tier is already at/below one entry per shard (the
        // shard tier has no more meaningful capacity to give) or for the
        // emergency 50% retention path.
        let shard_floor = SHARD_ENTRY_BYTES;
        let emergency = num * 2 <= denom;
        if emergency || largest_shard <= shard_floor {
            // Preserve the requested fraction: emergency 1/2 must actually
            // halve the block cache, not fall back to the gentle 3/4 step.
            freed += self.backing.relieve_pressure_fraction(num, denom)?;
        }
        if freed > 0 {
            bidx_core::trim_allocator();
        }
        Ok(freed)
    }

    /// Restore previously shed shard-cache budgets toward their planned caps.
    ///
    /// Growth is bounded by `max_add_bytes` (the watchdog's live host-headroom
    /// estimate) and by each shard's initial planned budget. Memory is
    /// committed lazily as new outputs are admitted, so a growth step never
    /// itself allocates the whole increment.
    pub fn reclaim_headroom(&self, max_add_bytes: usize) -> usize {
        if max_add_bytes == 0 {
            return 0;
        }
        // Split each step between the two cache tiers so a large shard-cache
        // deficit cannot starve the backing RocksDB block cache of recovery
        // headroom (or vice versa). Unused shard headroom rolls into the block
        // cache, whose restoration is what prevents the next cold-L6 wave.
        let shard_cap = max_add_bytes / 2;
        let mut shard_added = 0usize;
        for sh in &self.shards {
            if shard_added >= shard_cap {
                break;
            }
            let mut g = sh.lock();
            if g.budget_bytes >= g.max_budget_bytes {
                continue;
            }
            let step = (g.budget_bytes / 4).max(SHARD_ENTRY_BYTES);
            let target = g
                .budget_bytes
                .saturating_add(step)
                .min(g.max_budget_bytes)
                .min(g.budget_bytes.saturating_add(shard_cap - shard_added));
            if target > g.budget_bytes {
                shard_added += target - g.budget_bytes;
                g.budget_bytes = target;
                g.grow_to(target / SHARD_ENTRY_BYTES);
            }
        }
        let block_budget = max_add_bytes.saturating_sub(shard_added);
        shard_added + self.backing.reclaim_headroom(block_budget)
    }

    /// Current backing-RocksDB block-cache capacity.
    ///
    /// Exposed so pressure-relief tests can prove normal sharded relief does
    /// not silently collapse the warm L5/L6 block cache.
    pub fn block_cache_capacity(&self) -> usize {
        self.backing.block_cache_capacity()
    }

    /// Total byte budget currently assigned across all 64 shard caches.
    pub fn cache_budget_bytes(&self) -> usize {
        self.shards.iter().map(|sh| sh.lock().budget_bytes).sum()
    }

    /// Total planned (pre-pressure) byte budget across all 64 shard caches.
    pub fn max_cache_budget_bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|sh| sh.lock().max_budget_bytes)
            .sum()
    }

    /// Lightweight point-in-time gauge combining the backing RocksDB state
    /// with the 64 write-back shard caches.
    ///
    /// `UtxoStore::quick_gauge` on the backing store reports the *disabled*
    /// monolithic recent cache, which made the periodic `ucache` line read
    /// `0/0MB` for the sharded engine even while several GiB were resident.
    pub fn quick_gauge(&self) -> crate::RocksDbGauge {
        let mut gauge = self.backing.quick_gauge();
        let mut entries = 0usize;
        let mut budget_bytes = 0usize;
        for sh in &self.shards {
            let g = sh.lock();
            entries += g.map.len();
            budget_bytes += g.budget_bytes;
        }
        gauge.recent_cache_entries = entries;
        gauge.recent_cache_bytes = entries.saturating_mul(SHARD_ENTRY_BYTES);
        gauge.recent_cache_budget_bytes = budget_bytes;
        gauge
    }

    /// Apply a contiguous window of blocks in parallel across all 64 shards,
    /// populating `spent_*` fields on every non-coinbase `InputRow`, computing
    /// `TxRow.fee` and `BlockRow.total_fee` / `BlockRow.coinbase_value`, and
    /// advancing tip state to the last block in `window`.
    pub fn apply_window_parallel(
        &self,
        window: &mut [WindowBlock<'_>],
    ) -> Result<WindowStats, UtxoError> {
        if window.is_empty() {
            return Ok(WindowStats::default());
        }
        let t_lookup = std::time::Instant::now();

        // Reuse the per-engine scratch buffers. This is the only consumer of
        // the engine, so the lock is uncontended; the alternative is 128 fresh
        // `Vec`s plus four per-block fee vectors allocated every window.
        let mut scratch = self.scratch.lock();
        let ShardApplyScratch {
            shard_outputs,
            shard_inputs,
            block_in_offsets,
            resolved_flat,
            all_db_misses,
            all_db_puts,
            resolved_touched,
        } = &mut *scratch;
        for &i in resolved_touched.iter() {
            resolved_flat[i as usize] = None;
        }
        resolved_touched.clear();
        for v in shard_outputs.iter_mut() {
            v.clear();
        }
        for v in shard_inputs.iter_mut() {
            v.clear();
        }
        block_in_offsets.clear();
        all_db_misses.clear();
        all_db_puts.clear();

        // Partition all outputs and non-coinbase inputs across the 64 shards,
        // preserving strict intra-window causal ordering `ord` so same-tx / same-window
        // outputs created before an input are cancelled in memory.
        block_in_offsets.push(0usize);

        let mut flat_in = 0u32;
        let mut ord = 0u32;

        for wb in window.iter() {
            // Within a block, outputs created by tx_i can be spent by tx_j (j > i).
            // Bitcoin consensus forbids a tx spending its own outputs, and outputs in
            // tx_i have `tx_index == i`. Assigning `ord = block_base + tx_index * 2` to
            // inputs and `ord = block_base + tx_index * 2 + 1` to outputs guarantees
            // outputs of `tx_i` are visible to inputs of `tx_j` (`j > i`) and later blocks,
            // while never allowing `tx_i` to spend its own output!
            let block_base = ord;
            let mut max_tx_idx = 0u32;
            for out in wb.outputs.iter() {
                if out.script_type == bidx_core::ScriptType::OpReturn as u8 {
                    // Provably unspendable OP_RETURN output (even when burned sats > 0): skip UTXO insertion!
                    continue;
                }
                let tx_i = out.tx_index as u32;
                max_tx_idx = max_tx_idx.max(tx_i);
                let key = make_outpoint_key(&wb.txs[tx_i as usize].txid, out.output_index as u32);
                let s = shard_for_key(&key);
                shard_outputs[s].push(TaggedOutput {
                    key,
                    val: UtxoValue {
                        value_sat: out.value_sat,
                        script_type: out.script_type,
                        height: wb.height,
                        address_hash: out.address_hash,
                    },
                    ord: block_base + tx_i * 2 + 1,
                    tx_output_count: wb.txs[tx_i as usize].output_count,
                });
            }
            for inp in wb.inputs.iter() {
                let idx = flat_in;
                flat_in += 1;
                if inp.is_coinbase {
                    continue;
                }
                let tx_i = inp.tx_index as u32;
                max_tx_idx = max_tx_idx.max(tx_i);
                let key = make_outpoint_key(&inp.prev_txid, inp.prev_vout);
                let s = shard_for_key(&key);
                shard_inputs[s].push(TaggedInput {
                    key,
                    flat_input_idx: idx,
                    ord: block_base + tx_i * 2,
                });
            }
            ord = block_base + (max_tx_idx + 1) * 2 + 2;
            block_in_offsets.push(flat_in as usize);
        }

        let total_inputs = flat_in as usize;

        // Parallel Pass 1 + Pass 3 across all 64 shards simultaneously!
        let shard_results: Vec<ShardWindowWork> = (0..NUM_UTXO_SHARDS)
            .into_par_iter()
            .map(|s| {
                let t_shard = std::time::Instant::now();
                let outs = &shard_outputs[s];
                let ins = &shard_inputs[s];
                if outs.is_empty() && ins.is_empty() {
                    return ShardWindowWork::default();
                }
                let mut work = ShardWindowWork {
                    resolved: Vec::with_capacity(ins.len()),
                    inputs: ins.len() as u64,
                    ..ShardWindowWork::default()
                };
                let mut pending: FxHashMap<[u8; 36], TaggedOutput> =
                    FxHashMap::with_capacity_and_hasher(outs.len(), Default::default());

                let mut out_cur = 0usize;
                let mut guard = self.shards[s].lock();

                for inp in ins {
                    while out_cur < outs.len() && outs[out_cur].ord < inp.ord {
                        let o = &outs[out_cur];
                        pending.insert(o.key, *o);
                        out_cur += 1;
                    }
                    if let Some(o) = pending.remove(&inp.key) {
                        work.pending_hits += 1;
                        work.resolved.push((inp.flat_input_idx, o.val));
                    } else if let Some(v) = guard.take(&inp.key) {
                        work.cache_hits += 1;
                        work.resolved.push((inp.flat_input_idx, v));
                    } else {
                        work.db_misses.push((inp.key, inp.flat_input_idx));
                    }
                }
                while out_cur < outs.len() {
                    let o = &outs[out_cur];
                    pending.insert(o.key, *o);
                    out_cur += 1;
                }

                // Admit surviving window outputs into the shard's FIFO write-back
                // cache using the same selective policy as the monolithic
                // `UtxoStore` (`should_cache_utxo`): cold dust, non-standard
                // scripts, and high-fanout mass-dusting outputs bypass RAM and
                // go straight to RocksDB.
                for (k, o) in pending {
                    if !should_cache_utxo(&o.val, o.tx_output_count) {
                        work.cache_bypasses += 1;
                        work.db_puts.push((k, o.val));
                    } else {
                        work.cache_inserts += 1;
                        if let Some(evicted) = guard.insert(k, o.val) {
                            work.cache_evictions += 1;
                            work.db_puts.push(evicted);
                        }
                    }
                }
                work.work_nanos = t_shard.elapsed().as_nanos() as u64;
                work
            })
            .collect();

        let lookup_nanos = t_lookup.elapsed().as_nanos() as u64;

        // Gather resolved values and collect any cold RocksDB misses.
        if resolved_flat.len() < total_inputs {
            resolved_flat.resize(total_inputs, None);
        }
        let mut stats = WindowStats {
            lookup_nanos,
            ..WindowStats::default()
        };

        for sw in shard_results {
            stats.pending_hits += sw.pending_hits;
            stats.cache_hits += sw.cache_hits;
            stats.cache_inserts += sw.cache_inserts;
            stats.cache_evictions += sw.cache_evictions;
            stats.cache_bypasses += sw.cache_bypasses;
            stats.shard_max_nanos = stats.shard_max_nanos.max(sw.work_nanos);
            stats.shard_total_nanos = stats.shard_total_nanos.saturating_add(sw.work_nanos);
            stats.shard_max_inputs = stats.shard_max_inputs.max(sw.inputs);
            stats.shard_total_inputs = stats.shard_total_inputs.saturating_add(sw.inputs);
            for (idx, val) in sw.resolved {
                resolved_flat[idx as usize] = Some(val);
                resolved_touched.push(idx);
            }
            all_db_misses.extend(sw.db_misses);
            all_db_puts.extend(sw.db_puts);
        }

        // Pass 2: Sorted batched MultiGet against RocksDB for cold misses + delete spent cold keys.
        let mut cold_deletes: Vec<[u8; 36]> = Vec::with_capacity(all_db_misses.len());
        if !all_db_misses.is_empty() {
            let t_db = std::time::Instant::now();
            all_db_misses.sort_unstable_by_key(|a| a.0);
            stats.db_lookups = all_db_misses.len() as u64;
            // No intermediate `keys` copy: `multi_get_raw_keys_iter` reads the
            // 36-byte keys straight out of the miss tuples.
            let fetched = self
                .backing
                .multi_get_raw_keys_iter(all_db_misses.iter().map(|(k, _)| k))?;
            for ((key, flat_idx), maybe_val) in all_db_misses.drain(..).zip(fetched) {
                if let Some(v) = maybe_val {
                    resolved_flat[flat_idx as usize] = Some(v);
                    resolved_touched.push(flat_idx);
                    cold_deletes.push(key);
                } else {
                    stats.missing += 1;
                }
            }
            stats.db_nanos = t_db.elapsed().as_nanos() as u64;
        }

        // Populate `InputRow.spent_*`, `TxRow.fee`, and `BlockRow.total_fee` / `coinbase_value`
        // across the blocks in `window` in parallel! Per-worker `FeeScratch`
        // buffers are reused across every block, replacing four fresh
        // `txs.len()`-sized `Vec` allocations per block.
        window
            .par_iter_mut()
            .enumerate()
            .try_for_each_init(FeeScratch::default, |fs, (b_idx, wb)| {
                let start = block_in_offsets[b_idx];
                let slice = &resolved_flat[start..start + wb.inputs.len()];
                let n_txs = wb.txs.len();
                fs.in_sum.clear();
                fs.in_sum.resize(n_txs, 0);
                fs.out_sum.clear();
                fs.out_sum.resize(n_txs, 0);
                fs.unresolved.clear();
                fs.unresolved.resize(n_txs, false);
                fs.is_coinbase.clear();
                fs.is_coinbase.resize(n_txs, false);

                for (inp, res) in wb.inputs.iter_mut().zip(slice.iter()) {
                    let txi = inp.tx_index as usize;
                    if inp.is_coinbase {
                        fs.is_coinbase[txi] = true;
                        continue;
                    }
                    if let Some(v) = res {
                        inp.spent_value_sat = v.value_sat;
                        inp.spent_script_type = v.script_type;
                        inp.spent_address_hash = v.address_hash;
                        inp.spent_height = v.height;
                        fs.in_sum[txi] = fs.in_sum[txi].saturating_add(v.value_sat);
                    } else {
                        fs.unresolved[txi] = true;
                    }
                }
                for out in wb.outputs.iter() {
                    let txi = out.tx_index as usize;
                    fs.out_sum[txi] = fs.out_sum[txi].saturating_add(out.value_sat);
                }

                let mut block_fee = 0u64;
                let mut cb_val = 0u64;
                for (txi, tx) in wb.txs.iter_mut().enumerate() {
                    if fs.is_coinbase[txi] || txi == 0 && wb.inputs.is_empty() {
                        cb_val = cb_val.saturating_add(fs.out_sum[txi]);
                        tx.fee = 0;
                    } else if fs.unresolved[txi] {
                        tx.fee = 0;
                    } else {
                        let fee = fs.in_sum[txi].saturating_sub(fs.out_sum[txi]);
                        tx.fee = fee;
                        block_fee = block_fee.saturating_add(fee);
                    }
                }
                wb.block_row.total_fee = block_fee;
                wb.block_row.coinbase_value = cb_val;
                Ok::<(), UtxoError>(())
            })?;

        // Commit cold deletes, evicted/bypassed puts, and tip update in one
        // atomic WriteBatch. `submit_raw_puts_and_deletes` pipelines the commit
        // through the background writer so the next window's parallel
        // shard-resolution pass can overlap this memtable insertion.
        let last = window.last().expect("window checked non-empty");
        let tip = TipState {
            height: last.height,
            hash: Hash32(last.block_row.hash),
        };
        stats.db_write_nanos = self.backing.submit_raw_puts_and_deletes(
            all_db_puts.drain(..),
            cold_deletes.into_iter(),
            Some(tip),
        )?;

        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bidx_core::{BlockRow, InputRow, OutputRow, ScriptType, TxRow};

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "bidx_sharded_utxo_{label}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn sharded_engine_cancels_same_window_evicts_to_rocksdb_and_hands_off_cleanly() {
        let dir = temp_dir("full_flow");
        // Small cache budget (`64 * 256` bytes => 2 entries per shard) so FIFO eviction,
        // RocksDB fallback `MultiGet`, ghost-key compaction, and `0`-sat bypass are all exercised!
        let engine = ShardedUtxoEngine::open(&dir, 8 << 20, NUM_UTXO_SHARDS * SHARD_ENTRY_BYTES * 2)
            .unwrap();
        assert_eq!(engine.get_tip().unwrap(), None);
        assert_eq!(engine.backing().tip().unwrap(), None);

        // Empty window is a fast no-op.
        let empty_stats = engine.apply_window_parallel(&mut []).unwrap();
        assert_eq!(empty_stats, WindowStats::default());

        // Window 1: Block 0 (coinbase + OP_RETURN + zero-value non-OP_RETURN) and Block 1
        // (spending Block 0 coinbase in-window + creating 200 outputs across shards to trigger FIFO eviction).
        let tx0_id = [0x00u8; 32]; // shard 0
        let mut b0_row = BlockRow {
            height: 0,
            hash: [0xA0; 32],
            ..BlockRow::default()
        };
        let mut b0_txs = vec![TxRow {
            height: 0,
            tx_index: 0,
            txid: tx0_id,
            ..TxRow::default()
        }];
        let mut b0_ins = vec![InputRow {
            height: 0,
            tx_index: 0,
            input_index: 0,
            is_coinbase: true,
            ..InputRow::default()
        }];
        let b0_outs = vec![
            OutputRow {
                height: 0,
                tx_index: 0,
                output_index: 0,
                value_sat: 5_000_000_000,
                script_type: ScriptType::P2PKH as u8,
                address_hash: [0x11; 32],
                ..OutputRow::default()
            },
            // Zero-sat and burned (>0 sat) OP_RETURN outputs (both skipped completely)
            OutputRow {
                height: 0,
                tx_index: 0,
                output_index: 1,
                value_sat: 0,
                script_type: ScriptType::OpReturn as u8,
                ..OutputRow::default()
            },
            OutputRow {
                height: 0,
                tx_index: 0,
                output_index: 3,
                value_sat: 777,
                script_type: ScriptType::OpReturn as u8,
                ..OutputRow::default()
            },
            // Zero-sat non-OP_RETURN (bypasses shard cache straight to RocksDB)
            OutputRow {
                height: 0,
                tx_index: 0,
                output_index: 2,
                value_sat: 0,
                script_type: ScriptType::P2WPKH as u8,
                address_hash: [0x22; 32],
                ..OutputRow::default()
            },
        ];

        // Block 1: tx 0 coinbase, tx 1 spends tx0_id:0 and creates 6 outputs on shard 0 (`txid[0] = 0`)
        // so shard 0 overflows its 2-entry cap and spills 4 outputs into RocksDB.
        let tx1_cb = [0x01; 32];
        let mut tx1_spend_id = [0u8; 32];
        tx1_spend_id[0] = 0x40; // shard 0!
        tx1_spend_id[1] = 0x99;

        let mut b1_row = BlockRow {
            height: 1,
            hash: [0xA1; 32],
            ..BlockRow::default()
        };
        let mut b1_txs = vec![
            TxRow {
                height: 1,
                tx_index: 0,
                txid: tx1_cb,
                ..TxRow::default()
            },
            TxRow {
                height: 1,
                tx_index: 1,
                txid: tx1_spend_id,
                ..TxRow::default()
            },
        ];
        let mut b1_ins = vec![
            InputRow {
                height: 1,
                tx_index: 0,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            },
            InputRow {
                height: 1,
                tx_index: 1,
                input_index: 0,
                prev_txid: tx0_id,
                prev_vout: 0,
                ..InputRow::default()
            },
        ];
        let mut b1_outs = vec![OutputRow {
            height: 1,
            tx_index: 0,
            output_index: 0,
            value_sat: 5_000_010_000,
            script_type: ScriptType::P2TR as u8,
            ..OutputRow::default()
        }];
        for vout in 0..6u16 {
            b1_outs.push(OutputRow {
                height: 1,
                tx_index: 1,
                output_index: vout,
                value_sat: 800_000_000,
                script_type: ScriptType::P2WPKH as u8,
                address_hash: [vout as u8 + 1; 32],
                ..OutputRow::default()
            });
        }

        {
            let mut win = vec![
                WindowBlock {
                    height: 0,
                    block_row: &mut b0_row,
                    txs: &mut b0_txs,
                    inputs: &mut b0_ins,
                    outputs: &b0_outs,
                },
                WindowBlock {
                    height: 1,
                    block_row: &mut b1_row,
                    txs: &mut b1_txs,
                    inputs: &mut b1_ins,
                    outputs: &b1_outs,
                },
            ];
            let st1 = engine.apply_window_parallel(&mut win).unwrap();
            assert_eq!(st1.pending_hits, 1);
            assert!(st1.cache_evictions >= 4);
            assert_eq!(st1.cache_bypasses, 1);
        }

        // Verify fee calculation on Block 1 (`5_000_000_000 - 6 * 800_000_000 = 200_000_000`).
        assert_eq!(b1_ins[1].spent_value_sat, 5_000_000_000);
        assert_eq!(b1_txs[1].fee, 200_000_000);
        assert_eq!(b1_row.total_fee, 200_000_000);
        assert_eq!(b0_row.coinbase_value, 5_000_000_777);
        assert_eq!(
            engine.get_tip().unwrap(),
            Some(TipState {
                height: 1,
                hash: Hash32([0xA1; 32]),
            })
        );

        // `get_utxo` finds both shard-cached (vout 5) and RocksDB-evicted (vout 0) outpoints,
        // and returns `None` for spent `tx0_id:0`.
        assert!(engine.get_utxo(&tx0_id, 0).unwrap().is_none());
        assert_eq!(
            engine.get_utxo(&tx1_spend_id, 5).unwrap().unwrap().value_sat,
            800_000_000
        );
        assert_eq!(
            engine.get_utxo(&tx1_spend_id, 0).unwrap().unwrap().value_sat,
            800_000_000
        );

        // Window 2: Block 2 spends:
        // - `tx1_spend_id:5` (hit in ShardCache!)
        // - `tx1_spend_id:0` (miss in ShardCache -> MultiGet hit in RocksDB!)
        // - `tx0_id:2` (zero-value output bypassed to RocksDB -> MultiGet hit!)
        // - `[0xFF; 32]:9` (missing prevout -> increments `stats.missing`, sets `tx.fee = 0`!)
        let mut b2_row = BlockRow {
            height: 2,
            hash: [0xA2; 32],
            ..BlockRow::default()
        };
        let mut b2_txs = vec![
            TxRow {
                height: 2,
                tx_index: 0,
                txid: [0x20; 32],
                ..TxRow::default()
            },
            TxRow {
                height: 2,
                tx_index: 1,
                txid: [0x21; 32],
                ..TxRow::default()
            },
            TxRow {
                height: 2,
                tx_index: 2,
                txid: [0x22; 32],
                ..TxRow::default()
            },
        ];
        let mut b2_ins = vec![
            InputRow {
                height: 2,
                tx_index: 0,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            },
            InputRow {
                height: 2,
                tx_index: 1,
                input_index: 0,
                prev_txid: tx1_spend_id,
                prev_vout: 5,
                ..InputRow::default()
            },
            InputRow {
                height: 2,
                tx_index: 1,
                input_index: 1,
                prev_txid: tx1_spend_id,
                prev_vout: 0,
                ..InputRow::default()
            },
            InputRow {
                height: 2,
                tx_index: 1,
                input_index: 2,
                prev_txid: tx0_id,
                prev_vout: 2,
                ..InputRow::default()
            },
            InputRow {
                height: 2,
                tx_index: 2,
                input_index: 0,
                prev_txid: [0xFF; 32],
                prev_vout: 9,
                ..InputRow::default()
            },
        ];
        let b2_outs = vec![
            OutputRow {
                height: 2,
                tx_index: 0,
                output_index: 0,
                value_sat: 5_000_000_000,
                script_type: ScriptType::P2TR as u8,
                ..OutputRow::default()
            },
            OutputRow {
                height: 2,
                tx_index: 1,
                output_index: 0,
                value_sat: 1_599_990_000,
                script_type: ScriptType::P2TR as u8,
                ..OutputRow::default()
            },
        ];
        {
            let mut win2 = vec![WindowBlock {
                height: 2,
                block_row: &mut b2_row,
                txs: &mut b2_txs,
                inputs: &mut b2_ins,
                outputs: &b2_outs,
            }];
            let st2 = engine.apply_window_parallel(&mut win2).unwrap();
            assert_eq!(st2.cache_hits, 1);
            assert_eq!(st2.db_lookups, 3);
            assert_eq!(st2.missing, 1);
        }
        assert_eq!(b2_txs[1].fee, 10_000);
        assert_eq!(b2_txs[2].fee, 0); // unresolved input forces fee = 0 safely

        let (cached_n, hits, misses) = engine.total_cached_entries_and_hits();
        assert!(cached_n > 0);
        assert_eq!(hits, 1);
        assert_eq!(misses, 3);

        // Handoff to `UtxoStore`: flushes all shard caches so `tx1_spend_id:4` (resident in shard 0)
        // is persisted in RocksDB while spent `tx1_spend_id:0` and `tx1_spend_id:5` are gone.
        let backing = engine.into_inner_flushed().unwrap();
        assert!(backing.get_raw_key(&make_outpoint_key(&tx1_spend_id, 0)).unwrap().is_none());
        assert!(backing.get_raw_key(&make_outpoint_key(&tx1_spend_id, 5)).unwrap().is_none());
        assert_eq!(
            backing
                .get_raw_key(&make_outpoint_key(&tx1_spend_id, 4))
                .unwrap()
                .unwrap()
                .value_sat,
            800_000_000
        );
        drop(backing);

        // Also exercise `open_planned`, zero-budget shard cache (`max_entries == 0`),
        // duplicate key update in `ShardCache::insert`, and ghost-key `fifo` compaction.
        let dir2 = temp_dir("planned_and_edge");
        let plan = bidx_core::MemoryPlan {
            ceiling_kb: 64 * 1024,
            block_cache_bytes: 8 << 20,
            recent_cache_bytes: 0,
            memtable_budget_bytes: 8 << 20,
            file_cache_files: 1,
        };
        let eng_zero = ShardedUtxoEngine::open_planned(&dir2, &plan).unwrap();
        let mut sc = ShardCache::new(0);
        let k = [7u8; 36];
        let v = UtxoValue {
            value_sat: 100,
            script_type: 1,
            height: 1,
            address_hash: [0; 32],
        };
        assert!(sc.insert(k, v).is_some());

        let mut sc_big = ShardCache::new(SHARD_ENTRY_BYTES * 2048);
        assert!(sc_big.insert(k, v).is_none());
        // Duplicate key updates in place without growing fifo
        assert!(sc_big.insert(k, UtxoValue { value_sat: 200, ..v }).is_none());
        assert_eq!(sc_big.peek(&k).unwrap().value_sat, 200);
        // Churn 1025 insert+take cycles (`i = 1..=1025` so we don't collide with `k = [0; 36]`)
        // to trigger ghost-key `fifo.retain(...)` inside the loop (`1 + 1024 = 1025 > 1024`),
        // shrinking `fifo` back to live keys; then `ck_final` leaves `fifo` at `2` (`k` + `ck_final`).
        for i in 1..=1025u32 {
            let mut ck = [0u8; 36];
            ck[0..4].copy_from_slice(&i.to_le_bytes());
            sc_big.insert(ck, v);
            let _ = sc_big.take(&ck);
        }
        let mut ck_final = [9u8; 36];
        ck_final[0] = 42;
        sc_big.insert(ck_final, v);
        assert_eq!(sc_big.fifo.len(), 4); // k + ghost(1024) + ghost(1025) + ck_final

        drop(eng_zero);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir2);
    }
    /// Regression: `resolved_flat` is cleared sparsely (only slots written by
    /// the previous window). A later window that reuses the same flat input
    /// indices must not observe stale resolved values from an earlier window.
    #[test]
    fn sharded_engine_reused_scratch_does_not_leak_resolved_slots_across_windows() {
        let dir = temp_dir("scratch_reuse");
        let engine =
            ShardedUtxoEngine::open(&dir, 8 << 20, NUM_UTXO_SHARDS * SHARD_ENTRY_BYTES * 64)
                .unwrap();

        // Window 1: one coinbase output at flat input index 0 (coinbase) and a
        // funded tx at index 1.
        let cb0 = [0x10u8; 32];
        let spend_txid = [0x11u8; 32];
        let mut row0 = BlockRow {
            height: 0,
            hash: [0xB0; 32],
            ..BlockRow::default()
        };
        let mut txs0 = vec![
            TxRow {
                height: 0,
                tx_index: 0,
                txid: cb0,
                output_count: 1,
                ..TxRow::default()
            },
            TxRow {
                height: 0,
                tx_index: 1,
                txid: spend_txid,
                output_count: 1,
                ..TxRow::default()
            },
        ];
        let mut ins0 = vec![InputRow {
            height: 0,
            tx_index: 0,
            input_index: 0,
            is_coinbase: true,
            ..InputRow::default()
        }];
        let outs0 = vec![OutputRow {
            height: 0,
            tx_index: 0,
            output_index: 0,
            value_sat: 1_000_000,
            script_type: ScriptType::P2PKH as u8,
            ..OutputRow::default()
        }];
        {
            let mut win = [WindowBlock {
                height: 0,
                block_row: &mut row0,
                txs: &mut txs0,
                inputs: &mut ins0,
                outputs: &outs0,
            }];
            let st = engine.apply_window_parallel(&mut win).unwrap();
            // Coinbase inputs are not partitioned to shards, but the shard
            // owning the coinbase output still performs admission work.
            assert_eq!(st.shard_total_inputs, 0);
            assert_eq!(st.shard_max_inputs, 0);
            assert!(st.shard_max_nanos > 0);
            assert!(st.shard_total_nanos >= st.shard_max_nanos);
        }

        // Window 2: flat input index 1 (same slot that held window 1's
        // resolved spend) now spends a *missing* outpoint. If the previous
        // window's resolved slot leaked, this input would be incorrectly
        // enriched and `missing` would be 0.
        let mut row1 = BlockRow {
            height: 1,
            hash: [0xB1; 32],
            ..BlockRow::default()
        };
        let mut txs1 = vec![
            TxRow {
                height: 1,
                tx_index: 0,
                txid: [0x12u8; 32],
                output_count: 0,
                ..TxRow::default()
            },
            TxRow {
                height: 1,
                tx_index: 1,
                txid: [0x13u8; 32],
                output_count: 0,
                ..TxRow::default()
            },
        ];
        let mut ins1 = vec![
            InputRow {
                height: 1,
                tx_index: 0,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            },
            InputRow {
                height: 1,
                tx_index: 1,
                input_index: 0,
                prev_txid: [0xEE; 32],
                prev_vout: 7,
                ..InputRow::default()
            },
        ];
        {
            let mut win = [WindowBlock {
                height: 1,
                block_row: &mut row1,
                txs: &mut txs1,
                inputs: &mut ins1,
                outputs: &[],
            }];
            let st = engine.apply_window_parallel(&mut win).unwrap();
            assert_eq!(st.missing, 1, "stale resolved slot leaked across windows");
            assert_eq!(st.db_lookups, 1);
            // Non-coinbase input is partitioned to one shard.
            assert_eq!(st.shard_total_inputs, 1);
            assert_eq!(st.shard_max_inputs, 1);
            assert!(st.shard_max_nanos > 0);
            assert!(st.shard_total_nanos >= st.shard_max_nanos);
        }
        assert_eq!(ins1[1].spent_value_sat, 0);
        assert_eq!(txs1[1].fee, 0);

        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sharded_engine_relieve_pressure_evicts_and_reclaims_shard_cache() {
        let dir = temp_dir("shard_pressure");
        // 64 shards * 4 entries each = 256 entries of budget.
        let per_shard = SHARD_ENTRY_BYTES * 4;
        let plan = bidx_core::MemoryPlan {
            ceiling_kb: 64 * 1024,
            block_cache_bytes: 256 << 20,
            recent_cache_bytes: NUM_UTXO_SHARDS * per_shard,
            memtable_budget_bytes: 8 << 20,
            file_cache_files: 1,
        };
        let engine = ShardedUtxoEngine::open_planned_bulk(&dir, &plan).unwrap();
        let planned = engine.max_cache_budget_bytes();
        assert_eq!(planned, NUM_UTXO_SHARDS * per_shard);
        assert_eq!(engine.cache_budget_bytes(), planned);
        assert_eq!(engine.block_cache_capacity(), 256 << 20);
        let gauge = engine.quick_gauge();
        assert_eq!(gauge.recent_cache_entries, 0);
        assert_eq!(gauge.recent_cache_budget_bytes, planned);
        assert_eq!(gauge.block_cache_capacity, (256 << 20) as u64);

        // Load 4 entries into every shard via one window of outputs.
        let mut row = BlockRow {
            height: 0,
            hash: [1; 32],
            ..BlockRow::default()
        };
        let mut txs = Vec::new();
        let mut ins = Vec::new();
        let mut outs = Vec::new();
        for s in 0..NUM_UTXO_SHARDS {
            let mut txid = [0u8; 32];
            txid[0] = s as u8;
            txid[1] = 0xAA;
            txs.push(TxRow {
                height: 0,
                tx_index: s as u16,
                txid,
                output_count: 4,
                ..TxRow::default()
            });
            ins.push(InputRow {
                height: 0,
                tx_index: s as u16,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            });
            for v in 0..4u16 {
                outs.push(OutputRow {
                    height: 0,
                    tx_index: s as u16,
                    output_index: v,
                    value_sat: 10_000 + v as u64,
                    script_type: ScriptType::P2WPKH as u8,
                    address_hash: [s as u8; 32],
                    ..OutputRow::default()
                });
            }
        }
        let mut window = [WindowBlock {
            height: 0,
            block_row: &mut row,
            txs: &mut txs,
            inputs: &mut ins,
            outputs: &outs,
        }];
        let stats = engine.apply_window_parallel(&mut window).unwrap();
        assert_eq!(stats.missing, 0);
        let (entries, _, _) = engine.total_cached_entries_and_hits();
        assert_eq!(entries, NUM_UTXO_SHARDS * 4, "all outputs cached");
        let gauge = engine.quick_gauge();
        assert_eq!(gauge.recent_cache_entries, NUM_UTXO_SHARDS * 4);
        assert_eq!(
            gauge.recent_cache_bytes,
            NUM_UTXO_SHARDS * 4 * SHARD_ENTRY_BYTES
        );

        // Normal pressure trims shard caches but protects the warm RocksDB block
        // cache. This is the regression test for the mainnet 800k+ cliff.
        let freed = engine.relieve_pressure(3, 4).unwrap();
        assert_eq!(freed, planned / 4, "quarter of shard budgets freed");
        assert_eq!(engine.cache_budget_bytes(), planned * 3 / 4);
        assert_eq!(
            engine.block_cache_capacity(),
            256 << 20,
            "normal sharded relief must not shrink the L5/L6 block cache"
        );
        let (entries_after, _, _) = engine.total_cached_entries_and_hits();
        assert_eq!(entries_after, NUM_UTXO_SHARDS * 3);
        // Evicted entries are not lost: every one is readable from the backing.
        for s in 0..NUM_UTXO_SHARDS {
            let mut txid = [0u8; 32];
            txid[0] = s as u8;
            txid[1] = 0xAA;
            let mut found = 0;
            for v in 0..4u32 {
                if engine
                    .backing()
                    .get_raw_key(&make_outpoint_key(&txid, v))
                    .unwrap()
                    .is_some()
                {
                    found += 1;
                }
            }
            assert_eq!(found, 1, "shard {s}: one evicted entry must be in RocksDB");
        }

        // The emergency 50% path is allowed to shrink both cache tiers: shard
        // budgets 3/4 -> 3/8 of planned, block cache 256 -> 128 MiB.
        let freed2 = engine.relieve_pressure(1, 2).unwrap();
        assert_eq!(freed2, planned * 3 / 8 + (128 << 20));
        assert_eq!(engine.cache_budget_bytes(), planned * 3 / 8);
        assert_eq!(engine.block_cache_capacity(), 128 << 20);

        // Reclaim restores capacity in bounded steps and never exceeds the
        // planned cap, even with a huge headroom estimate.
        let mut restored = 0;
        for _ in 0..16 {
            restored += engine.reclaim_headroom(usize::MAX / 4);
        }
        assert_eq!(engine.cache_budget_bytes(), planned);
        assert!(restored > 0);
        assert_eq!(engine.reclaim_headroom(1 << 30), 0, "at cap: no-op");

        // Zero headroom is a no-op.
        assert_eq!(engine.reclaim_headroom(0), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sharded_engine_bulk_open_selective_admission_and_pipelined_commit() {
        let dir = temp_dir("bulk_parity");
        let plan = bidx_core::MemoryPlan {
            ceiling_kb: 64 * 1024,
            block_cache_bytes: 8 << 20,
            recent_cache_bytes: NUM_UTXO_SHARDS * SHARD_ENTRY_BYTES * 4,
            memtable_budget_bytes: 8 << 20,
            file_cache_files: 1,
        };
        let engine = ShardedUtxoEngine::open_planned_bulk(&dir, &plan).unwrap();

        // Block 0: tx0 coinbase with one standard output; tx1 is a high-fanout
        // mass-dusting airdrop (output_count 64, <= 1000 sat) which must bypass
        // the shard cache. A zero-sat non-OP_RETURN output also bypasses.
        let coinbase_id = [0x10u8; 32];
        let airdrop_id = [0x20u8; 32];
        let mut row = BlockRow {
            height: 0,
            hash: [0xB0; 32],
            ..BlockRow::default()
        };
        let mut txs = vec![
            TxRow {
                height: 0,
                tx_index: 0,
                txid: coinbase_id,
                output_count: 1,
                ..TxRow::default()
            },
            TxRow {
                height: 0,
                tx_index: 1,
                txid: airdrop_id,
                output_count: 64,
                ..TxRow::default()
            },
        ];
        let mut ins = vec![
            InputRow {
                height: 0,
                tx_index: 0,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            },
            InputRow {
                height: 0,
                tx_index: 1,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            },
        ];
        let outs = vec![
            OutputRow {
                height: 0,
                tx_index: 0,
                output_index: 0,
                value_sat: 5_000_000_000,
                script_type: ScriptType::P2WPKH as u8,
                address_hash: [0x11; 32],
                ..OutputRow::default()
            },
            OutputRow {
                height: 0,
                tx_index: 1,
                output_index: 0,
                value_sat: 1_000,
                script_type: ScriptType::P2TR as u8,
                address_hash: [0x22; 32],
                ..OutputRow::default()
            },
            OutputRow {
                height: 0,
                tx_index: 1,
                output_index: 1,
                value_sat: 0,
                script_type: ScriptType::P2WPKH as u8,
                address_hash: [0x33; 32],
                ..OutputRow::default()
            },
        ];

        // Block 1 spends the standard coinbase output and creates another
        // standard output, exercising the pipelined submit path across two
        // consecutive windows (the second call joins the first batch).
        let spend_id = [0x30u8; 32];
        let mut row1 = BlockRow {
            height: 1,
            hash: [0xB1; 32],
            ..BlockRow::default()
        };
        let mut txs1 = vec![
            TxRow {
                height: 1,
                tx_index: 0,
                txid: [0x31; 32],
                output_count: 1,
                ..TxRow::default()
            },
            TxRow {
                height: 1,
                tx_index: 1,
                txid: spend_id,
                output_count: 1,
                ..TxRow::default()
            },
        ];
        let mut ins1 = vec![
            InputRow {
                height: 1,
                tx_index: 0,
                input_index: 0,
                is_coinbase: true,
                ..InputRow::default()
            },
            InputRow {
                height: 1,
                tx_index: 1,
                input_index: 0,
                prev_txid: coinbase_id,
                prev_vout: 0,
                ..InputRow::default()
            },
        ];
        let outs1 = vec![
            OutputRow {
                height: 1,
                tx_index: 0,
                output_index: 0,
                value_sat: 2_000,
                script_type: ScriptType::P2WPKH as u8,
                address_hash: [0x44; 32],
                ..OutputRow::default()
            },
            OutputRow {
                height: 1,
                tx_index: 1,
                output_index: 0,
                value_sat: 1_000,
                script_type: ScriptType::P2WPKH as u8,
                address_hash: [0x55; 32],
                ..OutputRow::default()
            },
        ];

        let mut win0 = vec![WindowBlock {
            height: 0,
            block_row: &mut row,
            txs: &mut txs,
            inputs: &mut ins,
            outputs: &outs,
        }];
        let st0 = engine.apply_window_parallel(&mut win0).unwrap();
        // airdrop dust + zero-sat output bypass; standard coinbase output caches.
        assert_eq!(st0.cache_bypasses, 2);
        assert_eq!(st0.cache_inserts, 1);
        assert!(engine.get_utxo(&airdrop_id, 0).unwrap().is_some());
        assert!(engine.get_utxo(&airdrop_id, 1).unwrap().is_some());

        let mut win1 = vec![WindowBlock {
            height: 1,
            block_row: &mut row1,
            txs: &mut txs1,
            inputs: &mut ins1,
            outputs: &outs1,
        }];
        let st1 = engine.apply_window_parallel(&mut win1).unwrap();
        assert_eq!(st1.pending_hits, 0);
        assert_eq!(st1.cache_hits, 1);
        assert_eq!(ins1[1].spent_value_sat, 5_000_000_000);
        assert_eq!(engine.get_tip().unwrap().unwrap().height, 1);

        // Bulk finalization restores steady-state L0 triggers and drains the
        // write-back cache; after it, `finalize_bulk_load` is a no-op.
        assert!(engine.backing().finalize_bulk_load().unwrap());
        engine.flush().unwrap();
        let backing = engine.into_inner_flushed().unwrap();
        assert!(backing
            .get_raw_key(&make_outpoint_key(&coinbase_id, 0))
            .unwrap()
            .is_none());
        assert_eq!(
            backing
                .get_raw_key(&make_outpoint_key(&spend_id, 0))
                .unwrap()
                .unwrap()
                .value_sat,
            1_000
        );
        drop(backing);
        let _ = std::fs::remove_dir_all(&dir);
    }

}
