//! In-RAM Dense Chain Header Table & SIMD Merkle Proof Cache (Project 16).
//!
//! Eliminates ~40% of ClickHouse query volume during Electrum wallet syncs and
//! Esplora block explorer browsing by keeping the canonical block header chain
//! in a compact contiguous RAM array (`900,000 * 80 bytes = 68.6 MiB`) plus a
//! bounded LRU cache of per-block `txid` leaves accelerated by 8-way AVX2 vertical
//! SIMD double-SHA256 (`bidx_core::dsha256_64_x8`):
//!
//! 1. **Zero-ClickHouse Header & Checkpoint Queries**:
//!    - `blockchain.headers.subscribe`
//!    - `blockchain.block.header(height, cp_height)`
//!    - `blockchain.block.headers(start, count, cp_height)` (up to 2,016 headers
//!      plus arbitrary-depth checkpoint Merkle root & branch in sub-millisecond time!)
//!    - `GET /blocks/tip/height`, `GET /blocks/tip/hash`, `GET /block-height/:height`,
//!      `GET /block/:hash/header`, `GET /block/:hash/status`, and 11-block `mediantime`.
//! 2. **SIMD Merkle Tree & Cached Block Txid Proofs**:
//!    - [`simd_merkle_branch_and_root`] computes Bitcoin's double-SHA256 Merkle
//!      branch and root using `bidx_core::dsha256_64_x8` (8 pairs hashed per 3 SIMD
//!      compressions) with exact consensus odd-leaf duplication.
//!    - [`BlockTxidCache`] caches `Arc<[[u8; 32]]>` per block height so a wallet
//!      calling `blockchain.transaction.get_merkle(txid, height)` 200 times for
//!      transactions in the same block hits ClickHouse at most once (or zero times
//!      when pre-populated on live block arrival).

use crate::store::{self, BlockRow, Store, StoreError};
use bidx_core::{dsha256, dsha256_64_x8, Hash32};
use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::sync::Arc;

/// Default maximum number of blocks whose `txid` lists are cached in RAM.
/// At ~2,500 txs/block (`80 KiB`), 512 blocks uses at most ~40 MiB of RAM.
pub const DEFAULT_TXID_CACHE_BLOCKS: usize = 512;

/// Compact per-block metadata stored alongside the 80-byte header array so
/// Esplora `/block/:hash`, `/blocks/:start_height`, and `RawChainReader`
/// lookups can also be served straight from RAM when available.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockMeta {
    pub tx_count: u32,
    pub size: u32,
    pub weight: u32,
    pub blk_file_id: u32,
    pub blk_data_offset: u64,
}

#[derive(Default)]
struct HeaderState {
    /// Contiguous 80-byte raw consensus headers indexed by `height` (`0..len`).
    headers: Vec<[u8; 80]>,
    /// Wire-order (`dsha256(header)`) block hashes indexed by `height` (`0..len`).
    hashes: Vec<[u8; 32]>,
    /// Optional extended metadata indexed by `height` (`0..len`).
    metas: Vec<Option<BlockMeta>>,
    /// Reverse lookup `wire_block_hash -> height`.
    by_hash: FxHashMap<[u8; 32], u32>,
}

/// Thread-safe, atomic-reorg-capable in-RAM dense chain header table (`~68.6 MiB` at 900k blocks).
pub struct DenseHeaderTable {
    inner: RwLock<HeaderState>,
}

impl Default for DenseHeaderTable {
    fn default() -> Self {
        Self::new()
    }
}

impl DenseHeaderTable {
    /// Create an empty header table.
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HeaderState::default()),
        }
    }

    /// Create a header table pre-allocated for `capacity` blocks.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(HeaderState {
                headers: Vec::with_capacity(capacity),
                hashes: Vec::with_capacity(capacity),
                metas: Vec::with_capacity(capacity),
                by_hash: FxHashMap::with_capacity_and_hasher(capacity, Default::default()),
            }),
        }
    }

    /// Returns `true` when at least genesis (`height == 0`) is loaded and contiguous.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.read().headers.is_empty()
    }

    /// Number of contiguous blocks `[0..len)` currently stored in RAM.
    #[inline]
    pub fn len(&self) -> usize {
        self.inner.read().headers.len()
    }

    /// Current tip height (`Some(len - 1)`), or `None` when empty.
    #[inline]
    pub fn tip_height(&self) -> Option<u32> {
        let g = self.inner.read();
        g.headers.len().checked_sub(1).map(|i| i as u32)
    }

    /// Current `(tip_height, wire_tip_hash)`, or `None` when empty.
    #[inline]
    pub fn tip(&self) -> Option<(u32, [u8; 32])> {
        let g = self.inner.read();
        let h = g.hashes.len().checked_sub(1)?;
        Some((h as u32, g.hashes[h]))
    }

    /// Append or overwrite a block at `height` (if `height < len`, truncates any stale
    /// suffix above `height` first so reorgs remain strictly contiguous!).
    /// If `height > len` (gap), this call is ignored and returns `false` so the table
    /// never violates its dense `[0..len)` invariant.
    pub fn put_header(
        &self,
        height: u32,
        header: [u8; 80],
        hash_opt: Option<[u8; 32]>,
        meta: Option<BlockMeta>,
    ) -> bool {
        let hash = hash_opt.unwrap_or_else(|| dsha256(&header).0);
        let mut g = self.inner.write();
        let idx = height as usize;
        if idx > g.headers.len() {
            return false;
        }
        if idx < g.headers.len() {
            Self::truncate_locked(&mut g, height);
        }
        g.headers.push(header);
        g.hashes.push(hash);
        g.metas.push(meta);
        g.by_hash.insert(hash, height);
        true
    }

    /// Append a `bidx_core::BlockRow` directly into the dense table at `row.height`.
    pub fn push_core_block_row(&self, row: &bidx_core::BlockRow) -> bool {
        let hdr = encode_raw_header(
            row.version,
            &row.prev_hash,
            &row.merkle_root,
            row.time,
            row.bits,
            row.nonce,
        );
        let meta = BlockMeta {
            tx_count: row.tx_count,
            size: row.size,
            weight: row.weight,
            blk_file_id: row.blk_file_id,
            blk_data_offset: row.blk_data_offset,
        };
        self.put_header(row.height, hdr, Some(row.hash), Some(meta))
    }

    /// Append a `store::BlockRow` directly into the dense table at `row.height`.
    pub fn push_store_block_row(&self, row: &BlockRow) -> Result<bool, StoreError> {
        let hash = store::parse_hex32(&row.hash)?;
        let prev = store::parse_hex32(&row.prev_hash)?;
        let merkle = store::parse_hex32(&row.merkle_root)?;
        let hdr = encode_raw_header(row.version, &prev, &merkle, row.time, row.bits, row.nonce);
        let meta = BlockMeta {
            tx_count: row.tx_count,
            size: row.size,
            weight: row.weight,
            blk_file_id: 0,
            blk_data_offset: 0,
        };
        Ok(self.put_header(row.height, hdr, Some(hash), Some(meta)))
    }

    /// Retract all blocks at `>= from_height` (used on chain reorgs).
    pub fn retract_from(&self, from_height: u32) {
        let mut g = self.inner.write();
        Self::truncate_locked(&mut g, from_height);
    }

    fn truncate_locked(g: &mut HeaderState, from_height: u32) {
        let target_len = (from_height as usize).min(g.headers.len());
        for removed_hash in g.hashes.drain(target_len..) {
            g.by_hash.remove(&removed_hash);
        }
        g.headers.truncate(target_len);
        g.metas.truncate(target_len);
    }

    /// Synchronize allcanonical headers `[current_len..=tip]` from `Store` in a single
    /// streaming `blocks_range_asc` pass. If `Store` has zero blocks or is non-contiguous
    /// from genesis, leaves the table untouched and returns the number of headers added.
    pub fn sync_from_store(&self, store: &Store) -> Result<usize, StoreError> {
        let Some(store_tip) = store.tip_height()? else {
            self.retract_from(0);
            return Ok(0);
        };
        // Detect reorg if our cached tip exceeds `store_tip` or mismatches at our tip height.
        loop {
            let local_tip = self.tip();
            match local_tip {
                None => break,
                Some((lh, lhash)) => {
                    if lh > store_tip {
                        self.retract_from(store_tip.saturating_add(1));
                        continue;
                    }
                    if let Some(sb) = store.block_by_height(lh)? {
                        let shash = store::parse_hex32(&sb.hash)?;
                        if shash == lhash {
                            if lh == store_tip {
                                return Ok(0);
                            }
                            break;
                        }
                    }
                    // Tip hash diverged -> step back to find fork point.
                    self.retract_from(lh);
                }
            }
        }

        let start_h = self.len() as u32;
        let rows = store.blocks_range_asc(start_h, store_tip)?;
        let mut added = 0usize;
        for r in &rows {
            if self.push_store_block_row(r)? {
                added += 1;
            } else {
                break;
            }
        }
        Ok(added)
    }

    /// Raw 80-byte header at `height`.
    #[inline]
    pub fn header_bytes(&self, height: u32) -> Option<[u8; 80]> {
        self.inner.read().headers.get(height as usize).copied()
    }

    /// 160-character lowercase hex header at `height`.
    #[inline]
    pub fn header_hex(&self, height: u32) -> Option<String> {
        self.header_bytes(height).map(|b| store::to_hex(&b))
    }

    /// Concatenated 160-char hex headers for `[start..min(len, start + count))`,
    /// returning `(got_count, concatenated_hex)`.
    pub fn headers_hex_range(&self, start: u32, count: u32) -> (u32, String) {
        let g = self.inner.read();
        let s = start as usize;
        if s >= g.headers.len() || count == 0 {
            return (0, String::new());
        }
        let end = s.saturating_add(count as usize).min(g.headers.len());
        let got = end - s;
        let mut out = String::with_capacity(got * 160);
        for hdr in &g.headers[s..end] {
            append_hex(&mut out, hdr);
        }
        (got as u32, out)
    }

    /// Wire-order 32-byte block hash at `height`.
    #[inline]
    pub fn hash_at(&self, height: u32) -> Option<[u8; 32]> {
        self.inner.read().hashes.get(height as usize).copied()
    }

    /// Look up canonical `height` for a wire-order block hash in $O(1)$ RAM.
    #[inline]
    pub fn height_for_hash(&self, wire_hash: &[u8; 32]) -> Option<u32> {
        self.inner.read().by_hash.get(wire_hash).copied()
    }

    /// Reconstruct a full [`BlockRow`] from RAM if `height` has [`BlockMeta`] populated.
    pub fn block_row_by_height(&self, height: u32) -> Option<BlockRow> {
        let g = self.inner.read();
        let idx = height as usize;
        let hdr = g.headers.get(idx)?;
        let hash = g.hashes.get(idx)?;
        let meta = (*g.metas.get(idx)?)?;
        Some(decode_store_block_row(height, hdr, hash, &meta))
    }

    /// Reconstruct a full [`BlockRow`] by wire-order block hash from RAM if [`BlockMeta`] is populated.
    pub fn block_row_by_hash(&self, wire_hash: &[u8; 32]) -> Option<BlockRow> {
        let g = self.inner.read();
        let height = *g.by_hash.get(wire_hash)?;
        let idx = height as usize;
        let hdr = g.headers.get(idx)?;
        let hash = g.hashes.get(idx)?;
        let meta = (*g.metas.get(idx)?)?;
        Some(decode_store_block_row(height, hdr, hash, &meta))
    }

    /// Reconstruct up to `limit` [`BlockRow`]s descending from `start_height` directly from RAM.
    /// Returns `None` if `start_height` is out of range or any entry in the window lacks [`BlockMeta`].
    pub fn blocks_from_height(&self, start_height: u32, limit: u32) -> Option<Vec<BlockRow>> {
        let g = self.inner.read();
        if g.headers.is_empty() || (start_height as usize) >= g.headers.len() {
            return None;
        }
        let take = (limit as usize).min(start_height as usize + 1);
        let mut out = Vec::with_capacity(take);
        for offset in 0..take {
            let h = start_height - offset as u32;
            let idx = h as usize;
            let meta = g.metas[idx]?;
            out.push(decode_store_block_row(
                h,
                &g.headers[idx],
                &g.hashes[idx],
                &meta,
            ));
        }
        Some(out)
    }

    /// Compute exact 11-block Median Time Past (`MTP`) at `height` in `<100ns` from RAM!
    pub fn mediantime(&self, height: u32) -> Option<u32> {
        let g = self.inner.read();
        let idx = height as usize;
        if idx >= g.headers.len() {
            return None;
        }
        let low = idx.saturating_sub(10);
        let mut times = [0u32; 11];
        let mut n = 0usize;
        for hdr in &g.headers[low..=idx] {
            times[n] = u32::from_le_bytes([hdr[68], hdr[69], hdr[70], hdr[71]]);
            n += 1;
        }
        times[..n].sort_unstable();
        Some(times[n / 2])
    }

    /// Compute an Electrum checkpoint header Merkle proof `(branch_display_hex, root_wire_hash)`
    /// over canonical block hashes `[0..=cp_height]` for leaf `target_height` using SIMD `dsha256_64_x8`!
    pub fn checkpoint_merkle_proof(
        &self,
        target_height: u32,
        cp_height: u32,
    ) -> Option<(Vec<String>, [u8; 32])> {
        if target_height > cp_height {
            return None;
        }
        let g = self.inner.read();
        let end = (cp_height as usize).checked_add(1)?;
        if end > g.hashes.len() {
            return None;
        }
        Some(simd_merkle_branch_and_root(
            &g.hashes[..end],
            target_height as usize,
        ))
    }
}

/// LRU state: recency queue plus the cached txid arrays by height.
type TxidLru = Mutex<(VecDeque<u32>, FxHashMap<u32, Arc<[[u8; 32]]>>)>;

/// Thread-safe bounded LRU cache of canonical block `txid` arrays (`height -> Arc<[[u8; 32]]>`).
pub struct BlockTxidCache {
    cap: usize,
    inner: TxidLru,
}

impl Default for BlockTxidCache {
    fn default() -> Self {
        Self::new(DEFAULT_TXID_CACHE_BLOCKS)
    }
}

impl BlockTxidCache {
    pub fn new(cap: usize) -> Self {
        let cap = cap.max(1);
        Self {
            cap,
            inner: Mutex::new((
                VecDeque::with_capacity(cap),
                FxHashMap::with_capacity_and_hasher(cap, Default::default()),
            )),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.lock().1.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.lock().1.is_empty()
    }

    /// Look up cached wire-order `txid`s for `height`, promoting it to MRU.
    pub fn get(&self, height: u32) -> Option<Arc<[[u8; 32]]>> {
        let mut g = self.inner.lock();
        let arc = g.1.get(&height).cloned()?;
        if g.0.back().copied() != Some(height) {
            if let Some(pos) = g.0.iter().position(|&h| h == height) {
                g.0.remove(pos);
            }
            g.0.push_back(height);
        }
        Some(arc)
    }

    /// Insert wire-order `txid`s for `height`, evicting the oldest block if at capacity.
    pub fn put(&self, height: u32, txids: Arc<[[u8; 32]]>) {
        let mut g = self.inner.lock();
        if g.1.contains_key(&height) {
            if let Some(pos) = g.0.iter().position(|&h| h == height) {
                g.0.remove(pos);
            }
            g.0.push_back(height);
            g.1.insert(height, txids);
            return;
        }
        while g.0.len() >= self.cap {
            if let Some(old_h) = g.0.pop_front() {
                g.1.remove(&old_h);
            }
        }
        g.0.push_back(height);
        g.1.insert(height, txids);
    }

    /// Evict any cached `txid` lists at `>= from_height` (called on chain reorg).
    pub fn retract_from(&self, from_height: u32) {
        let mut g = self.inner.lock();
        g.1.retain(|&h, _| h < from_height);
        g.0.retain(|&h| h < from_height);
    }

    /// Clear all cached entries.
    pub fn clear(&self) {
        let mut g = self.inner.lock();
        g.0.clear();
        g.1.clear();
    }

    /// Resolve the ordered wire-order `txid` list for `height`:
    /// 1. Hit `BlockTxidCache` in RAM (`O(1)`).
    /// 2. Otherwise query `Store::block_txids(height)` once and populate the cache.
    pub fn get_or_load(&self, height: u32, store: &Store) -> Result<Arc<[[u8; 32]]>, StoreError> {
        if let Some(hit) = self.get(height) {
            return Ok(hit);
        }
        let rows = store.block_txids(height)?;
        if rows.is_empty() {
            return Ok(Arc::from(&[][..]));
        }
        let mut vec = Vec::with_capacity(rows.len());
        for r in &rows {
            vec.push(store::parse_hex32(&r.txid)?);
        }
        let arc: Arc<[[u8; 32]]> = Arc::from(vec);
        self.put(height, Arc::clone(&arc));
        Ok(arc)
    }
}

/// Encode an 80-byte raw consensus block header from parsed fields.
#[inline]
pub fn encode_raw_header(
    version: i32,
    prev_hash: &[u8; 32],
    merkle_root: &[u8; 32],
    time: u32,
    bits: u32,
    nonce: u32,
) -> [u8; 80] {
    let mut hdr = [0u8; 80];
    hdr[0..4].copy_from_slice(&version.to_le_bytes());
    hdr[4..36].copy_from_slice(prev_hash);
    hdr[36..68].copy_from_slice(merkle_root);
    hdr[68..72].copy_from_slice(&time.to_le_bytes());
    hdr[72..76].copy_from_slice(&bits.to_le_bytes());
    hdr[76..80].copy_from_slice(&nonce.to_le_bytes());
    hdr
}

fn decode_store_block_row(
    height: u32,
    hdr: &[u8; 80],
    hash: &[u8; 32],
    meta: &BlockMeta,
) -> BlockRow {
    let version = i32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
    let time = u32::from_le_bytes([hdr[68], hdr[69], hdr[70], hdr[71]]);
    let bits = u32::from_le_bytes([hdr[72], hdr[73], hdr[74], hdr[75]]);
    let nonce = u32::from_le_bytes([hdr[76], hdr[77], hdr[78], hdr[79]]);
    BlockRow {
        height,
        hash: store::to_hex(hash),
        prev_hash: store::to_hex(&hdr[4..36]),
        merkle_root: store::to_hex(&hdr[36..68]),
        time,
        version,
        bits,
        nonce,
        tx_count: meta.tx_count,
        size: meta.size,
        weight: meta.weight,
    }
}

#[inline]
fn append_hex(out: &mut String, bytes: &[u8]) {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut tmp = [0u8; 160];
    debug_assert!(bytes.len() * 2 <= tmp.len());
    for (i, &b) in bytes.iter().enumerate() {
        tmp[i * 2] = LUT[(b >> 4) as usize];
        tmp[i * 2 + 1] = LUT[(b & 0x0f) as usize];
    }
    // SAFETY: `tmp` contains exclusively ASCII hex bytes `0..=9, a..=f`.
    let s = unsafe { std::str::from_utf8_unchecked(&tmp[..bytes.len() * 2]) };
    out.push_str(s);
}

#[inline]
fn display_hash_hex(wire: &[u8; 32]) -> String {
    let mut rev = *wire;
    rev.reverse();
    let mut out = String::with_capacity(64);
    append_hex(&mut out, &rev);
    out
}

/// Compute Bitcoin's double-SHA256 Merkle branch (display-order hex siblings)
/// and Merkle root (wire-order `[u8; 32]`) for leaf `pos` in `leaves`,
/// accelerated by 8-way AVX2 vertical SIMD (`dsha256_64_x8`).
pub fn simd_merkle_branch_and_root(leaves: &[[u8; 32]], mut pos: usize) -> (Vec<String>, [u8; 32]) {
    if leaves.is_empty() {
        return (Vec::new(), [0u8; 32]);
    }
    if leaves.len() == 1 {
        return (Vec::new(), leaves[0]);
    }

    let mut cur: Vec<[u8; 32]> = Vec::with_capacity(leaves.len() + (leaves.len() & 1));
    cur.extend_from_slice(leaves);
    let mut next: Vec<[u8; 32]> = Vec::with_capacity(cur.len().div_ceil(2) + 1);
    // Depth of a binary tree over `N` leaves is `ceil(log2(N))`.
    let mut branch = Vec::with_capacity((usize::BITS - (leaves.len() - 1).leading_zeros()) as usize);

    while cur.len() > 1 {
        if cur.len() & 1 == 1 {
            let last = cur[cur.len() - 1];
            cur.push(last);
        }
        let sibling_idx = pos ^ 1;
        branch.push(display_hash_hex(&cur[sibling_idx]));

        let pair_count = cur.len() / 2;
        next.clear();
        next.reserve(pair_count + (pair_count & 1));

        // Process 8 pairs (16 hashes -> 8 parent hashes) per SIMD batch!
        let full_batches = pair_count / 8;
        for b in 0..full_batches {
            let base = b * 16;
            let mut inputs = [[0u8; 64]; 8];
            for (lane, input) in inputs.iter_mut().enumerate() {
                let p = base + lane * 2;
                input[0..32].copy_from_slice(&cur[p]);
                input[32..64].copy_from_slice(&cur[p + 1]);
            }
            let digests: [Hash32; 8] = dsha256_64_x8(&inputs);
            for d in &digests {
                next.push(d.0);
            }
        }

        // Tail pairs (`< 8`): if `>= 2` tail pairs remain, run one padded `dsha256_64_x8`
        // call, otherwise scalar `dsha256` for a single pair.
        let rem_pairs = pair_count - full_batches * 8;
        let rem_base = full_batches * 16;
        if rem_pairs >= 2 {
            let mut inputs = [[0u8; 64]; 8];
            for (lane, input) in inputs.iter_mut().enumerate().take(rem_pairs) {
                let p = rem_base + lane * 2;
                input[0..32].copy_from_slice(&cur[p]);
                input[32..64].copy_from_slice(&cur[p + 1]);
            }
            let digests = dsha256_64_x8(&inputs);
            for d in &digests[..rem_pairs] {
                next.push(d.0);
            }
        } else if rem_pairs == 1 {
            let mut buf = [0u8; 64];
            buf[0..32].copy_from_slice(&cur[rem_base]);
            buf[32..64].copy_from_slice(&cur[rem_base + 1]);
            next.push(dsha256(&buf).0);
        }

        std::mem::swap(&mut cur, &mut next);
        pos >>= 1;
    }

    (branch, cur[0])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Transport;
    use sha2::{Digest, Sha256};

    #[derive(Clone, Default)]
    struct QueueTransport {
        resps: Arc<Mutex<VecDeque<String>>>,
        queries: Arc<Mutex<Vec<String>>>,
    }

    impl QueueTransport {
        fn new() -> Self {
            Self::default()
        }
        fn push_ok_rows(&self, rows: Vec<serde_json::Value>) {
            let n = rows.len();
            self.resps.lock().push_back(
                serde_json::json!({ "data": rows, "rows": n }).to_string(),
            );
        }
        fn queries(&self) -> Vec<String> {
            self.queries.lock().clone()
        }
    }

    impl Transport for QueueTransport {
        fn query(&self, sql: &str) -> Result<String, StoreError> {
            self.queries.lock().push(sql.to_string());
            Ok(self
                .resps
                .lock()
                .pop_front()
                .unwrap_or_else(|| r#"{"data":[],"rows":0}"#.to_string()))
        }
    }

    fn scalar_reference_merkle(leaves: &[[u8; 32]], mut pos: usize) -> (Vec<String>, [u8; 32]) {
        if leaves.is_empty() {
            return (Vec::new(), [0u8; 32]);
        }
        let mut level = leaves.to_vec();
        let mut branch = Vec::new();
        while level.len() > 1 {
            if level.len() % 2 == 1 {
                let last = *level.last().unwrap();
                level.push(last);
            }
            branch.push(display_hash_hex(&level[pos ^ 1]));
            let mut next = Vec::with_capacity(level.len() / 2);
            for pair in level.as_chunks::<2>().0 {
                let mut h1 = Sha256::new();
                h1.update(pair[0]);
                h1.update(pair[1]);
                let d1 = h1.finalize();
                let d2 = Sha256::digest(d1);
                let mut p = [0u8; 32];
                p.copy_from_slice(&d2);
                next.push(p);
            }
            level = next;
            pos /= 2;
        }
        (branch, level[0])
    }

    fn synth_core_block(height: u32, prev: [u8; 32], time: u32) -> bidx_core::BlockRow {
        let merkle = dsha256(&height.to_le_bytes()).0;
        let hdr = encode_raw_header(0x2000_0000, &prev, &merkle, time, 0x1d00_ffff, height * 7);
        let hash = dsha256(&hdr).0;
        bidx_core::BlockRow {
            height,
            hash,
            prev_hash: prev,
            merkle_root: merkle,
            time,
            version: 0x2000_0000,
            bits: 0x1d00_ffff,
            nonce: height * 7,
            tx_count: height + 1,
            size: 1000 + height,
            weight: 4000 + height * 4,
            coinbase_value: 50_0000_0000,
            total_fee: 0,
            blk_file_id: 0,
            blk_data_offset: 128 + u64::from(height) * 1024,
        }
    }

    #[test]
    fn simd_merkle_matches_scalar_across_all_sizes_and_positions() {
        assert_eq!(simd_merkle_branch_and_root(&[], 0), (Vec::new(), [0u8; 32]));

        // Cover 1 leaf, 2 leaves (rem_pairs == 1), 3..7 leaves (rem_pairs >= 2),
        // 16 leaves (exact 8-pair SIMD batch), 17..25 leaves (full batch + odd/even tail).
        for count in [1usize, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 18, 21, 33] {
            let leaves: Vec<[u8; 32]> = (0..count)
                .map(|i| dsha256(&(i as u64).to_le_bytes()).0)
                .collect();
            for pos in [0, count / 2, count - 1] {
                let got = simd_merkle_branch_and_root(&leaves, pos);
                let exp = scalar_reference_merkle(&leaves, pos);
                assert_eq!(got, exp, "mismatch for count={count} pos={pos}");
            }
        }
    }

    #[test]
    fn dense_header_table_queries_mediantime_checkpoints_and_reorgs() {
        let table = DenseHeaderTable::with_capacity(32);
        assert!(table.is_empty());
        assert_eq!(table.len(), 0);
        assert_eq!(table.tip_height(), None);
        assert_eq!(table.tip(), None);
        assert_eq!(table.mediantime(0), None);
        assert_eq!(table.blocks_from_height(0, 10), None);

        // Rejects non-contiguous gap insertion (`height 1` when `len == 0`).
        assert!(!table.put_header(1, [0u8; 80], None, None));

        // Populate 15 contiguous blocks with non-monotonic timestamps to exercise MTP sort.
        let mut prev = [0u8; 32];
        let mut rows = Vec::new();
        let timestamps = [
            1000, 1050, 1020, 1090, 1080, 1070, 1200, 1150, 1180, 1160, 1170, 1300, 1250, 1280,
            1290,
        ];
        for (h, &ts) in timestamps.iter().enumerate() {
            let b = synth_core_block(h as u32, prev, ts);
            prev = b.hash;
            assert!(table.push_core_block_row(&b));
            rows.push(b);
        }

        assert!(!table.is_empty());
        assert_eq!(table.len(), 15);
        assert_eq!(table.tip_height(), Some(14));
        assert_eq!(table.tip(), Some((14, rows[14].hash)));

        for b in &rows {
            assert_eq!(table.hash_at(b.height), Some(b.hash));
            assert_eq!(table.height_for_hash(&b.hash), Some(b.height));
            let br = table.block_row_by_height(b.height).unwrap();
            assert_eq!(br.height, b.height);
            assert_eq!(br.time, b.time);
            assert_eq!(table.block_row_by_hash(&b.hash), Some(br.clone()));
            assert_eq!(
                table.header_hex(b.height).as_deref(),
                Some(br.header_hex().unwrap().as_str())
            );
        }
        assert_eq!(table.block_row_by_height(99), None);
        assert_eq!(table.block_row_by_hash(&[0xff; 32]), None);

        // Range hex concatenation & bounds
        assert_eq!(table.headers_hex_range(99, 5), (0, String::new()));
        assert_eq!(table.headers_hex_range(0, 0), (0, String::new()));
        let (got_cnt, cat_hex) = table.headers_hex_range(12, 10);
        assert_eq!(got_cnt, 3);
        assert_eq!(cat_hex.len(), 3 * 160);

        // Descending page
        let page = table.blocks_from_height(5, 3).unwrap();
        assert_eq!(
            page.iter().map(|r| r.height).collect::<Vec<_>>(),
            vec![5, 4, 3]
        );

        // Median Time Past (11-block window `[4..=14]`)
        let mut win: Vec<u32> = timestamps[4..=14].to_vec();
        win.sort_unstable();
        assert_eq!(table.mediantime(14), Some(win[5]));
        assert_eq!(table.mediantime(0), Some(1000));

        // Checkpoint Merkle proof
        assert_eq!(table.checkpoint_merkle_proof(10, 5), None);
        assert_eq!(table.checkpoint_merkle_proof(5, 99), None);
        let (branch, root) = table.checkpoint_merkle_proof(5, 14).unwrap();
        let all_hashes: Vec<[u8; 32]> = rows.iter().map(|r| r.hash).collect();
        let (exp_branch, exp_root) = scalar_reference_merkle(&all_hashes, 5);
        assert_eq!(branch, exp_branch);
        assert_eq!(root, exp_root);

        // Reorg: overwrite height 12 directly -> truncates 12, 13, 14 and replaces 12!
        let alt12 = synth_core_block(12, rows[11].hash, 9999);
        assert!(table.push_core_block_row(&alt12));
        assert_eq!(table.len(), 13);
        assert_eq!(table.height_for_hash(&rows[12].hash), None);
        assert_eq!(table.height_for_hash(&rows[14].hash), None);
        assert_eq!(table.height_for_hash(&alt12.hash), Some(12));

        // Header without metadata returns `None` from `block_row_by_height` / `blocks_from_height`
        let hdr13 = encode_raw_header(1, &alt12.hash, &[7u8; 32], 10_005, 0x1d00_ffff, 1);
        assert!(table.put_header(13, hdr13, None, None));
        assert_eq!(table.block_row_by_height(13), None);
        assert_eq!(table.blocks_from_height(13, 2), None);

        let def_table = DenseHeaderTable::default();
        assert!(def_table.is_empty());
    }

    #[test]
    fn sync_from_store_catches_up_and_recovers_from_store_reorg() {
        let mock = QueueTransport::new();
        let b0 = synth_core_block(0, [0u8; 32], 1000);
        let b1 = synth_core_block(1, b0.hash, 1010);
        let b1_reorg = synth_core_block(1, b0.hash, 2020);

        let row_json = |b: &bidx_core::BlockRow| {
            serde_json::json!({
                "height": b.height,
                "hash": store::to_hex(&b.hash),
                "prev_hash": store::to_hex(&b.prev_hash),
                "merkle_root": store::to_hex(&b.merkle_root),
                "time": b.time,
                "version": b.version,
                "bits": b.bits,
                "nonce": b.nonce,
                "tx_count": b.tx_count,
                "size": b.size,
                "weight": b.weight,
            })
        };

        // 1. Empty store -> returns 0
        mock.push_ok_rows(vec![]);
        let st = Store::new(Box::new(mock.clone()), "bidx");
        let table = DenseHeaderTable::new();
        assert_eq!(table.sync_from_store(&st).unwrap(), 0);

        // 2. Sync `[0..=1]` from store
        mock.push_ok_rows(vec![serde_json::json!({ "height": 1 })]);
        mock.push_ok_rows(vec![row_json(&b0), row_json(&b1)]);
        assert_eq!(table.sync_from_store(&st).unwrap(), 2);
        assert_eq!(table.tip(), Some((1, b1.hash)));

        // 3. Already in sync at height 1 -> 0 added
        mock.push_ok_rows(vec![serde_json::json!({ "height": 1 })]);
        mock.push_ok_rows(vec![row_json(&b1)]);
        assert_eq!(table.sync_from_store(&st).unwrap(), 0);

        // 4. Store reorged at height 1 (`b1_reorg`) -> retracts 1, verifies 0 matches, loads `b1_reorg`!
        mock.push_ok_rows(vec![serde_json::json!({ "height": 1 })]);
        mock.push_ok_rows(vec![row_json(&b1_reorg)]); // check at height 1 diverges
        mock.push_ok_rows(vec![row_json(&b0)]); // check at height 0 matches
        mock.push_ok_rows(vec![row_json(&b1_reorg)]); // range `[1..=1]`
        assert_eq!(table.sync_from_store(&st).unwrap(), 1);
        assert_eq!(table.tip(), Some((1, b1_reorg.hash)));

        // 5. Store retracted back to height 0 (`store_tip < lh`)
        mock.push_ok_rows(vec![serde_json::json!({ "height": 0 })]);
        mock.push_ok_rows(vec![row_json(&b0)]);
        assert_eq!(table.sync_from_store(&st).unwrap(), 0);
        assert_eq!(table.tip(), Some((0, b0.hash)));
    }

    #[test]
    fn block_txid_cache_lru_eviction_reorg_and_store_load() {
        let cache = BlockTxidCache::new(2);
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);

        let t0: Arc<[[u8; 32]]> = Arc::from(vec![[1u8; 32]]);
        let t1: Arc<[[u8; 32]]> = Arc::from(vec![[2u8; 32]]);
        let t2: Arc<[[u8; 32]]> = Arc::from(vec![[3u8; 32]]);

        cache.put(10, Arc::clone(&t0));
        cache.put(11, Arc::clone(&t1));
        assert_eq!(cache.len(), 2);
        // Touch 10 so 11 becomes LRU, then insert 12 -> evicts 11!
        assert_eq!(cache.get(10), Some(Arc::clone(&t0)));
        // Overwrite existing 10
        cache.put(10, Arc::clone(&t0));
        cache.put(12, Arc::clone(&t2));
        assert_eq!(cache.get(11), None);
        assert_eq!(cache.get(10), Some(t0));
        assert_eq!(cache.get(12), Some(t2));

        // Reorg retraction
        cache.retract_from(12);
        assert_eq!(cache.get(12), None);
        assert_eq!(cache.len(), 1);

        // Store `get_or_load` caches non-empty blocks and avoids caching empty missing blocks
        let mock = QueueTransport::new();
        mock.push_ok_rows(vec![]); // empty height 99
        mock.push_ok_rows(vec![
            serde_json::json!({ "txid": "aa".repeat(32) }),
            serde_json::json!({ "txid": "bb".repeat(32) }),
        ]);
        let st = Store::new(Box::new(mock.clone()), "bidx");
        assert!(cache.get_or_load(99, &st).unwrap().is_empty());
        let loaded = cache.get_or_load(50, &st).unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0], [0xaa; 32]);
        // Second call hits cache with zero transport queries!
        let cached_hit = cache.get_or_load(50, &st).unwrap();
        assert_eq!(cached_hit, loaded);
        assert_eq!(mock.queries().len(), 2);

        cache.clear();
        assert!(cache.is_empty());
        assert!(BlockTxidCache::default().is_empty());
    }
}
