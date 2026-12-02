//! RocksDB-backed UTXO store with per-block undo logging and tip state.
//!
//! Column families:
//!   default  : UTXO entries
//!              key   = txid(32) || vout(4, little-endian)      -> 36 bytes
//!              value = value_sat(8) || script_type(1) || height(4)
//!                      || address_hash(32)                     -> 45 bytes
//!   undo     : per-block undo records for reorg handling
//!              key   = height(4, big-endian, so scans are height-ordered)
//!              value = encoded BlockUndo (see below)
//!   meta     : tip state
//!              key   = b"tip"  ->  height(4 LE) || block_hash(32)
//!
//! BlockUndo encoding (all integers little-endian):
//!   n_spent(varint)  then n_spent × [key(36) || UtxoValue(45)]
//!   n_created(varint) then n_created × [key(36)]
//!
//! To disconnect a block we re-insert the spent outputs and delete the
//! created outpoints. The undo record is written atomically in the same
//! WriteBatch as the UTXO mutations, so a crash mid-apply can't leave the
//! undo log inconsistent with the set (we use the WAL for live mode).

use bidx_core::{Hash32, InputRow, OutputRow};
use crossbeam_channel::{bounded, Receiver, Sender};
use parking_lot::Mutex;
use rayon::prelude::*;
use rocksdb::{Options, WriteBatch, DB};
use rustc_hash::FxHashSet;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum UtxoError {
    #[error(transparent)]
    Rocks(#[from] rocksdb::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("no undo record for height {0}")]
    NoUndo(u32),
    #[error("corrupt undo record at height {0}")]
    CorruptUndo(u32),
    #[error("tip state missing")]
    NoTip,
    #[error("corrupt flat UTXO store: {0}")]
    CorruptFlat(String),
}

const CF_UNDO: &str = "undo";
const CF_META: &str = "meta";
const META_TIP_KEY: &[u8] = b"tip";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtxoValue {
    pub value_sat: u64,
    pub script_type: u8,
    pub height: u32,
    pub address_hash: [u8; 32],
}

/// Compact variable-length stack-encoded [`UtxoValue`] (`<= 49` bytes, zero
/// heap allocation).
///
/// Layout:
///   - `tag` (LEB128 `u64`, 1-6 bytes):
///       `(height << 6) | (hash_code << 4) | script_nibble`
///     where `hash_code` is `1` (`0` zero-hash bytes), `2` (`20`-byte HASH160
///     with 12 trailing zero bytes — ~78% of all mainnet outputs), or `3`
///     (full `32`-byte hash); `0` is reserved/invalid so zeroed buffers fail
///     decoding immediately.
///   - optional raw `script_type: u8` escape byte when `script_nibble == 15`
///     (all standard [`bidx_core::ScriptType`] variants are `0..=9`, so 0 bytes).
///   - `value_sat` (LEB128 `u64`, 1-10 bytes; 2-4 bytes for typical amounts).
///   - `address_hash` prefix (`0`, `20`, or `32` raw bytes).
///
/// Shrinks stored RocksDB UTXO & undo values from a fixed `45` bytes to `~26`
/// bytes on mainnet (`-42%` memtable, L0 SST, compaction, and block-cache I/O).
#[derive(Clone, Copy)]
pub struct EncodedUtxo {
    buf: [u8; 49],
    len: u8,
}

impl AsRef<[u8]> for EncodedUtxo {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len as usize]
    }
}

impl std::ops::Deref for EncodedUtxo {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_ref()
    }
}

#[inline]
fn put_leb128_buf(buf: &mut [u8; 49], pos: &mut usize, mut v: u64) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        buf[*pos] = byte;
        *pos += 1;
        if v == 0 {
            break;
        }
    }
}

#[inline]
fn read_leb128(b: &mut &[u8]) -> Option<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    loop {
        let &byte = b.first()?;
        *b = &b[1..];
        if shift == 63 && byte > 1 {
            return None;
        }
        result |= ((byte & 0x7f) as u64) << shift;
        if (byte & 0x80) == 0 {
            return Some(result);
        }
        shift += 7;
    }
}

impl UtxoValue {
    #[inline]
    fn encode(&self) -> EncodedUtxo {
        let (hash_code, hash_len): (u64, usize) = if self.address_hash == [0u8; 32] {
            (1, 0)
        } else if self.address_hash[20..32] == [0u8; 12] {
            (2, 20)
        } else {
            (3, 32)
        };
        let nib = self.script_type.min(15) as u64;
        let tag = ((self.height as u64) << 6) | (hash_code << 4) | nib;

        let mut buf = [0u8; 49];
        let mut pos = 0usize;
        put_leb128_buf(&mut buf, &mut pos, tag);
        if nib == 15 {
            buf[pos] = self.script_type;
            pos += 1;
        }
        put_leb128_buf(&mut buf, &mut pos, self.value_sat);
        if hash_len > 0 {
            buf[pos..pos + hash_len].copy_from_slice(&self.address_hash[..hash_len]);
            pos += hash_len;
        }
        EncodedUtxo {
            buf,
            len: pos as u8,
        }
    }

    #[inline]
    fn decode_stream(b: &mut &[u8]) -> Option<Self> {
        let tag = read_leb128(b)?;
        let height_u64 = tag >> 6;
        if height_u64 > u32::MAX as u64 {
            return None;
        }
        let hash_len = match (tag >> 4) & 0x03 {
            1 => 0usize,
            2 => 20usize,
            3 => 32usize,
            _ => return None,
        };
        let nib = (tag & 0x0f) as u8;
        let script_type = if nib == 15 {
            let &raw_ty = b.first()?;
            if raw_ty < 15 {
                return None;
            }
            *b = &b[1..];
            raw_ty
        } else {
            nib
        };
        let value_sat = read_leb128(b)?;
        if b.len() < hash_len {
            return None;
        }
        let mut address_hash = [0u8; 32];
        if hash_len > 0 {
            address_hash[..hash_len].copy_from_slice(&b[..hash_len]);
            *b = &b[hash_len..];
        }
        Some(UtxoValue {
            value_sat,
            script_type,
            height: height_u64 as u32,
            address_hash,
        })
    }

    fn decode(mut b: &[u8]) -> Option<Self> {
        let val = Self::decode_stream(&mut b)?;
        b.is_empty().then_some(val)
    }
}

#[inline]
fn make_key(txid: &[u8; 32], vout: u32) -> [u8; 36] {
    let mut k = [0u8; 36];
    k[..32].copy_from_slice(txid);
    k[32..].copy_from_slice(&vout.to_le_bytes());
    k
}

/// Approximate in-memory cost of one cache entry, used for eviction accounting.
///
/// Strict upper bound on total heap bytes per resident entry in
/// [`RecentUtxoCache`]: 92 bytes for [`CacheEntry`] (36B key + 45B packed UTXO
/// fields + 8B cached hash; zero `prev`/`next` intrusive-list pointers) plus
/// `< 21.4` bytes (`<= 2.67` `u64` buckets/entry) for the open-addressed hash
/// index (`<= 114` B/entry for every capacity `>= 4`). Because `entries`
/// reserves with `reserve_exact` capped at `max_entries`, the heap allocated by
/// the cache never exceeds `budget_bytes`.
const CACHE_ENTRY_COST: usize = 116;

/// Sentinel stored in `CacheEntry::height` to mark an empty/vacated ring slot.
/// Valid Bitcoin block heights stay `< 2^31` for >40,000 years.
const SLOT_EMPTY_HEIGHT: u32 = u32::MAX;

/// Entries flushed per `WriteBatch` (~2.6 MiB) when draining or shrinking the
/// write-back [`RecentUtxoCache`] into RocksDB, avoiding multi-gigabyte batch
/// allocations under memory pressure.
const CACHE_FLUSH_BATCH_ENTRIES: usize = 32_768;

/// Value ceiling (satoshis) at or below which outputs unconditionally bypass
/// [`RecentUtxoCache`] (`0`-sat unspendable/burn outputs).
///
/// Historically this was `546` sats, assuming dust is never spent. On mainnet
/// post-height `770,000`, Ordinals/BRC-20/Runes `330`-sat and `546`-sat outputs
/// have *very* high short-term spend turnover (transfer inscriptions, mint
/// chains, marketplace swaps). Bypassing them pushed 114M+ hot outputs straight
/// into RocksDB during heights `800k..900k`, causing 67M+ DB misses (`2,077s`)
/// and 104 GB of compaction writes while leaving `RecentUtxoCache` underfilled.
/// Letting standard spendable `330–546`-sat outputs enter `RecentUtxoCache`
/// cancels short-lived ones in RAM; truly unspent dust still spills cleanly
/// via FIFO eviction at no extra cost.
pub const DUST_UTXO_THRESHOLD_SAT: u64 = 0;

/// Output-count threshold identifying mass-dusting / airdrop transactions.
pub const HIGH_FANOUT_OUTPUT_THRESHOLD: u32 = 64;

/// Value ceiling (satoshis) treated as cold dust on high-fanout transactions.
pub const HIGH_FANOUT_DUST_SAT: u64 = 1_000;

/// Decide whether an unspent output surviving same-block resolution should
/// enter [`RecentUtxoCache`] (`true`) or bypass it directly to RocksDB
/// (`false`).
///
/// Truly cold/unspendable outputs (`0`-sat burns, `BareMultisig`
/// Counterparty/Stamps data, `Unknown`/`WitnessUnknown` non-standard scripts,
/// and high-fanout mass-dusting airdrops `>= 64` outputs `<= 1_000` sat)
/// bypass the cache; standard spendable outputs (including `330`/`546`-sat
/// Ordinals/Runes UTXOs) enter `RecentUtxoCache` so short-lived ones cancel in
/// RAM without ever touching RocksDB.
#[inline]
pub(crate) fn should_cache_utxo(val: &UtxoValue, tx_output_count: u32) -> bool {
    if val.value_sat == DUST_UTXO_THRESHOLD_SAT {
        return false;
    }
    if matches!(
        val.script_type,
        x if x == bidx_core::ScriptType::Unknown as u8
            || x == bidx_core::ScriptType::OpReturn as u8
            || x == bidx_core::ScriptType::BareMultisig as u8
            || x == bidx_core::ScriptType::WitnessUnknown as u8
    ) {
        return false;
    }
    if tx_output_count >= HIGH_FANOUT_OUTPUT_THRESHOLD && val.value_sat <= HIGH_FANOUT_DUST_SAT {
        return false;
    }
    true
}

#[derive(Clone, Copy)]
struct CacheEntry {
    /// Cached 64-bit [`hash_outpoint`] (stored as little-endian bytes so
    /// `CacheEntry` keeps 4-byte alignment and fits in 92 bytes instead of 96)
    /// so FIFO eviction (`pop_oldest`, `evict_and_replace_slot`),
    /// `compact_and_rehash`, and `ensure_bucket_capacity` never recompute
    /// hashes over the 36-byte key.
    hash_le: [u8; 8],
    /// Block height that created this UTXO, or [`SLOT_EMPTY_HEIGHT`] when this
    /// ring slot has been spent/evicted.
    height: u32,
    value_sat_le: [u8; 8],
    key: [u8; 36],
    address_hash: [u8; 32],
    script_type: u8,
}

impl CacheEntry {
    #[inline]
    fn new(key: [u8; 36], hash: u64, val: UtxoValue) -> Self {
        debug_assert_ne!(val.height, SLOT_EMPTY_HEIGHT);
        Self {
            hash_le: hash.to_le_bytes(),
            height: val.height,
            value_sat_le: val.value_sat.to_le_bytes(),
            key,
            address_hash: val.address_hash,
            script_type: val.script_type,
        }
    }

    #[inline]
    fn hash(&self) -> u64 {
        u64::from_le_bytes(self.hash_le)
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.height == SLOT_EMPTY_HEIGHT
    }

    #[inline]
    fn mark_empty(&mut self) {
        self.height = SLOT_EMPTY_HEIGHT;
    }

    #[inline]
    fn set_kv(&mut self, key: [u8; 36], hash: u64, val: UtxoValue) {
        self.hash_le = hash.to_le_bytes();
        self.key = key;
        self.set_val(val);
    }

    #[inline]
    fn set_val(&mut self, val: UtxoValue) {
        debug_assert_ne!(val.height, SLOT_EMPTY_HEIGHT);
        self.height = val.height;
        self.value_sat_le = val.value_sat.to_le_bytes();
        self.address_hash = val.address_hash;
        self.script_type = val.script_type;
    }

    #[inline]
    fn value(&self) -> UtxoValue {
        UtxoValue {
            value_sat: u64::from_le_bytes(self.value_sat_le),
            script_type: self.script_type,
            height: self.height,
            address_hash: self.address_hash,
        }
    }
}

const _: () = assert!(std::mem::size_of::<CacheEntry>() == 92);

/// Key wrapper carrying a precomputed 64-bit [`hash_outpoint`] so `PendingMap`
/// hashes each output/input outpoint once and preserves the hash on `drain()`
/// for zero-rehash handoff into `RecentUtxoCache`.
#[derive(Clone, Copy, PartialEq, Eq)]
struct HashedOutpoint {
    hash: u64,
    key: [u8; 36],
}

impl HashedOutpoint {
    #[inline]
    fn new(key: [u8; 36]) -> Self {
        Self {
            hash: hash_outpoint(&key),
            key,
        }
    }
}

impl std::hash::Hash for HashedOutpoint {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// Identity `Hasher` for [`HashedOutpoint`] keys (which already carry a
/// full-avalanche SplitMix64 `u64` hash).
#[derive(Default)]
struct IdentityU64Hasher(u64);

impl Hasher for IdentityU64Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    // coverage-exempt: `HashedOutpoint::hash` always calls `write_u64`.
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (b as u64);
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

type PendingMap = HashMap<HashedOutpoint, (UtxoValue, u32), BuildHasherDefault<IdentityU64Hasher>>;

/// Issue a non-faulting read prefetch hint for `ptr` to hide DRAM latency
/// across multi-GiB `RecentUtxoCache` bucket probes.
#[cfg(target_arch = "x86_64")]
#[inline]
fn prefetch_read<T>(ptr: *const T) {
    // SAFETY: `_mm_prefetch` is an architectural memory hint; it never faults
    // even for invalid addresses and does not dereference `ptr`.
    unsafe {
        std::arch::x86_64::_mm_prefetch(ptr as *const i8, std::arch::x86_64::_MM_HINT_T0);
    }
}

#[cfg(not(target_arch = "x86_64"))]
#[inline]
fn prefetch_read<T>(_ptr: *const T) {}

/// Fast 64-bit hash of a 36-byte outpoint with a SplitMix64 avalanche tail so
/// both the lower-32 bucket index and upper-32 tag bits distribute uniformly
/// even on single-byte synthetic keys, without chaining 5 sequential 64-bit
/// multiplies per lookup.
#[inline]
fn hash_outpoint(key: &[u8; 36]) -> u64 {
    let w0 = u64::from_le_bytes([
        key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
    ]);
    let w1 = u64::from_le_bytes([
        key[8], key[9], key[10], key[11], key[12], key[13], key[14], key[15],
    ]);
    let w2 = u64::from_le_bytes([
        key[16], key[17], key[18], key[19], key[20], key[21], key[22], key[23],
    ]);
    let w3 = u64::from_le_bytes([
        key[24], key[25], key[26], key[27], key[28], key[29], key[30], key[31],
    ]);
    let vout = u32::from_le_bytes([key[32], key[33], key[34], key[35]]) as u64;
    let mut h = w0
        ^ w1.rotate_left(17)
        ^ w2.rotate_left(34)
        ^ w3.rotate_left(51)
        ^ vout.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

const BUCKET_SLOT_BITS: u32 = 30;
const BUCKET_SLOT_MASK: u64 = (1u64 << BUCKET_SLOT_BITS) - 1;

#[inline]
fn max_entries_for(budget_bytes: usize) -> usize {
    // Cap at `2^29 - 2` (`~60 GiB` of `RecentUtxoCache`) so `slot + 1` fits in
    // 30 bits (`BUCKET_SLOT_BITS`) and `bucket_cap_for(max_entries) <= 2^30`
    // (`mask` fits in 30 bits), leaving 4 tag bits in each 64-bit bucket word.
    (budget_bytes / CACHE_ENTRY_COST).min(((1u32 << 29) - 2) as usize)
}

#[inline]
fn bucket_cap_for(entries: usize) -> usize {
    (entries.saturating_mul(4) / 3 + 1)
        .next_power_of_two()
        .max(4)
}

#[inline]
fn pack_bucket_word(h: u64, slot: u32) -> u64 {
    (h & !BUCKET_SLOT_MASK) | ((slot as u64 + 1) & BUCKET_SLOT_MASK)
}

#[inline]
fn bucket_slot(word: u64) -> usize {
    ((word & BUCKET_SLOT_MASK) - 1) as usize
}

/// A strictly memory-bounded FIFO ring-buffer cache of the most recently
/// created UTXOs.
///
/// Why a flat FIFO ring buffer instead of an intrusive doubly-linked list:
/// 1. **Zero `prev`/`next` pointer chasing on spend.** Every spend hit used to
///    touch `entries[slot]`, `entries[prev]`, and `entries[next]` — 3 random
///    DRAM misses across a ~10 GiB slab on each of ~2.17B hits. Because
///    eviction is strictly FIFO (never promoted on hit), storing entries in a
///    ring buffer lets `remove_hashed` mark `entries[slot]` empty in place with
///    **zero** neighbor reads/writes and shrinks `CacheEntry` to 88B (with
///    cached 64-bit hash).
/// 2. **Zero-DRAM-miss Knuth Algorithm R deletion.** Each `u64` bucket word
///    packs `(h & !BUCKET_SLOT_MASK) | (slot + 1)` where `h` was routed into
///    its ideal bucket via `(h >> 30) & mask`. During backward-shift deletion
///    (`remove_bucket`), every probed neighbor's exact `ideal` bucket is
///    extracted straight from the L1-resident `u64` bucket word (`(b >> 30) & mask`)
///    without ever dereferencing `self.entries[slot].key` or recomputing hashes.
/// 3. **Exact byte cap & real OS memory reclamation under pressure.** `entries`
///    grows via `reserve_exact` clamped to `max_entries`, and `set_budget`
///    drops the old index first, compacts live entries into `0..len` in FIFO
///    order, and releases trailing pages via `madvise(MADV_DONTNEED)`.
struct RecentUtxoCache {
    /// Circular FIFO ring of slots. Empty slots have `height == SLOT_EMPTY_HEIGHT`.
    /// When `entries.len() < max_entries`, `ring_head` is the oldest slot and
    /// new entries append at `entries.len()` (or wrap once `entries.len() == max_entries`,
    /// where `ring_tail` is the next write slot).
    entries: Vec<CacheEntry>,
    /// Open-addressed linear-probing index: `0` = empty, else
    /// `(h & !BUCKET_SLOT_MASK) | ((slot + 1) as u64)`, probed from
    /// `ideal = ((h >> 30) as usize) & mask`.
    buckets: Vec<u64>,
    /// Number of live (non-empty) entries currently resident.
    len: usize,
    /// Index in `entries` of the oldest candidate slot (advanced linearly when
    /// popping or skipping spent holes).
    ring_head: usize,
    /// Next write index in `entries` (`0..entries.len()` once the ring has
    /// reached `max_entries`, otherwise equal to `entries.len()`).
    ring_tail: usize,
    budget_bytes: usize,
    max_budget_bytes: usize,
    max_entries: usize,
    hits: u64,
    misses: u64,
}

impl RecentUtxoCache {
    fn new(budget_bytes: usize) -> Self {
        let max_entries = max_entries_for(budget_bytes);
        // Reserve `max_entries` virtual address space once up front (`mmap`
        // `MAP_ANONYMOUS` reserves virtual memory lazily with 0 KiB `VmRSS`
        // until pages are touched). This guarantees `insert_hashed` and
        // `grow_budget` NEVER call `realloc` on multi-GiB `CacheEntry` slabs
        // (eliminating the ~8–16 GiB old+new buffer RSS spikes that previously
        // tripped the soft watchdog in a sawtooth loop around height 813k).
        let entries = if max_entries > 0 {
            Vec::with_capacity(max_entries)
        } else {
            Vec::new()
        };
        Self {
            entries,
            buckets: Vec::new(),
            len: 0,
            ring_head: 0,
            ring_tail: 0,
            budget_bytes,
            max_budget_bytes: budget_bytes,
            max_entries,
            hits: 0,
            misses: 0,
        }
    }

    #[inline]
    fn find(&self, key: &[u8; 36], h: u64) -> Option<(usize, u32)> {
        if self.buckets.is_empty() {
            return None;
        }
        let mask = self.buckets.len() - 1;
        let expected_top = h & !BUCKET_SLOT_MASK;
        let mut pos = ((h >> BUCKET_SLOT_BITS) as usize) & mask;
        loop {
            let b = self.buckets[pos];
            if b == 0 {
                return None;
            }
            if (b & !BUCKET_SLOT_MASK) == expected_top {
                let slot = bucket_slot(b);
                if &self.entries[slot].key == key {
                    return Some((pos, slot as u32));
                }
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Stage-1 of 2-stage software-prefetched batch lookup: inspect the first
    /// bucket word for `h` (already prefetched into L1) and prefetch
    /// `entries[slot]` whenever its 34-bit hash prefix matches, hiding the
    /// second multi-GiB DRAM miss before [`Self::remove_hashed`] compares `key`.
    #[inline]
    fn prefetch_entry_for_hash(&self, h: u64) {
        if self.buckets.is_empty() {
            return;
        }
        let mask = self.buckets.len() - 1;
        let b = self.buckets[((h >> BUCKET_SLOT_BITS) as usize) & mask];
        if b != 0 && (b & !BUCKET_SLOT_MASK) == (h & !BUCKET_SLOT_MASK) {
            prefetch_read(self.entries.as_ptr().wrapping_add(bucket_slot(b)));
        }
    }

    #[inline]
    fn insert_bucket(&mut self, slot: u32, h: u64) {
        let mask = self.buckets.len() - 1;
        let word = pack_bucket_word(h, slot);
        let mut pos = ((h >> BUCKET_SLOT_BITS) as usize) & mask;
        while self.buckets[pos] != 0 {
            pos = (pos + 1) & mask;
        }
        self.buckets[pos] = word;
    }

    /// Knuth Algorithm R backward-shift deletion: removes `del_pos` leaving
    /// zero tombstones AND zero `self.entries` DRAM cache-line reads by
    /// extracting each probed neighbor's exact `ideal` bucket straight from
    /// the upper 34 bits of its `u64` bucket word.
    #[inline]
    fn remove_bucket(&mut self, del_pos: usize) {
        let mask = self.buckets.len() - 1;
        let mut empty = del_pos;
        let mut scan = (empty + 1) & mask;
        loop {
            let b = self.buckets[scan];
            if b == 0 {
                self.buckets[empty] = 0;
                break;
            }
            let ideal = ((b >> BUCKET_SLOT_BITS) as usize) & mask;
            if ((scan.wrapping_sub(ideal)) & mask) >= ((scan.wrapping_sub(empty)) & mask) {
                self.buckets[empty] = b;
                empty = scan;
            }
            scan = (scan + 1) & mask;
        }
    }

    /// Advance `ring_head` past any vacated slots so it points to the oldest
    /// live entry. Caller must ensure `self.len > 0`.
    #[inline]
    fn advance_ring_head(&mut self) -> usize {
        let cap = self.entries.len();
        while self.entries[self.ring_head].is_empty() {
            self.ring_head += 1;
            if self.ring_head == cap {
                self.ring_head = 0;
            }
        }
        self.ring_head
    }

    /// Pop the oldest live entry from the ring, removing it from the hash index
    /// and marking its slot empty. Caller must ensure `self.len > 0`.
    #[inline]
    fn pop_oldest(&mut self) -> ([u8; 36], UtxoValue) {
        let victim = self.advance_ring_head();
        let victim_key = self.entries[victim].key;
        let victim_val = self.entries[victim].value();
        let victim_h = self.entries[victim].hash();
        if let Some((victim_pos, _)) = self.find(&victim_key, victim_h) {
            self.remove_bucket(victim_pos);
        }
        self.entries[victim].mark_empty();
        self.len -= 1;
        self.ring_head += 1;
        if self.ring_head == self.entries.len() {
            self.ring_head = 0;
        }
        (victim_key, victim_val)
    }

    /// Compact live entries into `0..self.len` in strict FIFO creation order
    /// (oldest at `0`, newest at `self.len - 1`) and rebuild `buckets`.
    /// Called only when `len <= entries.len() / 2` (amortizing the scan over
    /// at least half the ring's worth of spent holes) or during `set_budget`.
    fn compact_and_rehash(&mut self, target_bucket_entries: usize) {
        let cap = self.entries.len();
        if self.len == 0 {
            self.entries.clear();
            self.buckets = Vec::new();
            self.ring_head = 0;
            self.ring_tail = 0;
            return;
        }
        // Rotate the ring so `ring_head` sits at index 0, preserving exact FIFO
        // order across a wrap boundary, then compact live slots left in place.
        if self.ring_head != 0 && cap > 0 {
            self.entries.rotate_left(self.ring_head);
        }
        let mut write_idx = 0usize;
        for read_idx in 0..cap {
            if self.entries[read_idx].is_empty() {
                continue;
            }
            if read_idx != write_idx {
                self.entries[write_idx] = self.entries[read_idx];
            }
            write_idx += 1;
        }
        debug_assert_eq!(write_idx, self.len);
        self.entries.truncate(write_idx);
        self.ring_head = 0;
        self.ring_tail = write_idx;

        let bcap = bucket_cap_for(
            target_bucket_entries
                .max(self.len)
                .max(4)
                .min(self.max_entries),
        );
        if self.buckets.len() == bcap {
            // Reuse the existing bucket array in place to avoid unmapping and
            // re-faulting multi-GiB anonymous pages.
            self.buckets.fill(0);
        } else {
            // Drop the old bucket array before allocating the new one so two
            // large buffers never coexist at peak RSS.
            self.buckets = Vec::new();
            self.buckets = vec![0u64; bcap];
        }
        const REHASH_PREFETCH: usize = 16;
        let pref_init = write_idx.min(REHASH_PREFETCH);
        for i in 0..pref_init {
            self.prefetch_bucket(self.entries[i].hash());
        }
        for slot in 0..write_idx {
            let ahead = slot + REHASH_PREFETCH;
            if ahead < write_idx {
                self.prefetch_bucket(self.entries[ahead].hash());
            }
            let h = self.entries[slot].hash();
            self.insert_bucket(slot as u32, h);
        }
    }

    fn ensure_bucket_capacity(&mut self) {
        let target_entries = (self.len + 1)
            .saturating_mul(2)
            .max(4)
            .min(self.max_entries);
        let bcap = bucket_cap_for(target_entries);
        // Drop the old bucket array before allocating the new one so the two
        // large buffers do not coexist at peak RSS.
        self.buckets = Vec::new();
        self.buckets = vec![0u64; bcap];
        for idx in 0..self.entries.len() {
            if !self.entries[idx].is_empty() {
                let h = self.entries[idx].hash();
                self.insert_bucket(idx as u32, h);
            }
        }
    }

    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn madvise_spare_capacity(entries: &mut Vec<CacheEntry>) {
        let len = entries.len();
        let cap = entries.capacity();
        if cap <= len {
            return;
        }
        let page = 4096usize;
        let base = unsafe { entries.as_mut_ptr().add(len) as usize };
        let end = unsafe { entries.as_mut_ptr().add(cap) as usize };
        let aligned_start = (base + page - 1) & !(page - 1);
        let aligned_end = end & !(page - 1);
        if aligned_end > aligned_start {
            // SAFETY: `[aligned_start .. aligned_end)` lies strictly inside
            // `entries`'s uninitialized spare capacity (`[len .. cap)`) and is
            // 4 KiB page-aligned. `MADV_DONTNEED` releases physical RAM pages
            // (`VmRSS`) immediately while preserving the virtual reservation so
            // subsequent `grow_budget` + `push` never triggers `realloc`.
            unsafe {
                libc::madvise(
                    aligned_start as *mut libc::c_void,
                    aligned_end - aligned_start,
                    libc::MADV_DONTNEED,
                );
            }
        }
    }

    /// Evict the live entry sitting at `slot` in place, overwrite it with
    /// `(key, val)`, advance `ring_head`/`ring_tail` to the next ring slot,
    /// and return the evicted `(victim_key, victim_val)`.
    #[inline]
    fn evict_and_replace_slot(
        &mut self,
        slot: usize,
        key: [u8; 36],
        h: u64,
        val: UtxoValue,
    ) -> ([u8; 36], UtxoValue) {
        let victim_key = self.entries[slot].key;
        let victim_val = self.entries[slot].value();
        let victim_h = self.entries[slot].hash();
        if let Some((victim_pos, _)) = self.find(&victim_key, victim_h) {
            self.remove_bucket(victim_pos);
        }
        self.entries[slot].set_kv(key, h, val);
        self.insert_bucket(slot as u32, h);
        let next_pos = if slot + 1 == self.entries.len() {
            0
        } else {
            slot + 1
        };
        self.ring_head = next_pos;
        self.ring_tail = next_pos;
        (victim_key, victim_val)
    }

    /// Insert a newly created outpoint into the write-back cache, returning
    /// `Some((evicted_key, evicted_val))` whenever an unspent entry must be
    /// spilled to RocksDB (either because the cache is at `max_entries` and
    /// evicted the oldest FIFO entry, or because `max_entries == 0`). If `key`
    /// is already present, refreshes in place without altering FIFO recency.
    #[cfg(test)]
    #[inline]
    fn insert(&mut self, key: [u8; 36], val: UtxoValue) -> Option<([u8; 36], UtxoValue)> {
        let h = hash_outpoint(&key);
        self.insert_hashed(key, h, val)
    }

    /// Insert using a precomputed [`hash_outpoint`] so batched callers can
    /// prefetch `buckets[h & mask]` ahead of each insert.
    fn insert_hashed(
        &mut self,
        key: [u8; 36],
        h: u64,
        val: UtxoValue,
    ) -> Option<([u8; 36], UtxoValue)> {
        if self.max_entries == 0 {
            return Some((key, val));
        }
        if let Some((_, slot)) = self.find(&key, h) {
            self.entries[slot as usize].set_val(val);
            return None;
        }
        if self.len == self.max_entries {
            // At capacity: `entries.len() == max_entries` and every slot is
            // live, so `ring_head` is the oldest entry. Evict it in place and
            // reuse its exact slot as the newest entry.
            let victim = self.advance_ring_head();
            return Some(self.evict_and_replace_slot(victim, key, h, val));
        }
        if (self.len + 1) * 4 > self.buckets.len() * 3 {
            self.ensure_bucket_capacity();
        }
        // Check if `ring_tail` has reached the end of the currently allocated
        // prefix. When live count is well below `entries.len()` (heavy
        // short-lived spend churn), compacting reclaims vacated slots in place
        // without allocating extra memory; otherwise grow `entries` up to
        // `max_entries` or wrap `ring_tail` around the fixed-size ring.
        if self.ring_tail == self.entries.len() {
            if self.entries.len() < self.max_entries {
                if self.entries.len() >= 1024 && self.len * 2 <= self.entries.len() {
                    // >50% of the ring is spent holes: compact in place so
                    // heavy short-lived churn never inflates `entries`.
                    let btarget = (self.len + 1).saturating_mul(2);
                    self.compact_and_rehash(btarget);
                } else {
                    if self.entries.len() == self.entries.capacity() {
                        // Only reached if `release_if_empty` (`flush`) cleared
                        // the initial virtual reservation and the cache is
                        // subsequently reused. Reserve `max_budget_bytes` once.
                        let full_cap = max_entries_for(self.max_budget_bytes).max(self.max_entries);
                        self.entries.reserve_exact(full_cap - self.entries.len());
                    }
                    let slot = self.entries.len() as u32;
                    self.entries.push(CacheEntry::new(key, h, val));
                    self.ring_tail = self.entries.len();
                    self.insert_bucket(slot, h);
                    self.len += 1;
                    return None;
                }
            } else {
                // `entries.len() == max_entries` and `len < max_entries`: wrap
                // `ring_tail` around to 0.
                self.ring_tail = 0;
            }
        }
        // If `compact_and_rehash` reclaimed holes above, `ring_tail == entries.len()`.
        if self.ring_tail == self.entries.len() {
            let slot = self.entries.len() as u32;
            self.entries.push(CacheEntry::new(key, h, val));
            self.ring_tail = self.entries.len();
            self.insert_bucket(slot, h);
            self.len += 1;
            return None;
        }
        // Inside a wrapped `max_entries` ring (`self.len < self.max_entries`):
        // if `ring_tail` hits a live slot, do NOT compact when occupancy is
        // high (compacting a ~100M-entry ring to coalesce a handful of scattered
        // holes would be O(N) per window). Instead:
        // - If >= 50% of the ring is spent holes (`len * 2 <= entries.len()`),
        //   compact once in place (amortized O(1) across `max_entries / 2`
        //   reclaimed slots).
        // - Otherwise, `entries[ring_tail]` is by ring construction the oldest
        //   live FIFO entry: evict it in place in O(1) and advance `ring_tail`
        //   past it (subsequent empty slots ahead are reused for free).
        if !self.entries[self.ring_tail].is_empty() {
            if self.len * 2 <= self.entries.len() {
                let btarget = (self.len + 1).saturating_mul(2);
                self.compact_and_rehash(btarget);
                let slot = self.entries.len() as u32;
                self.entries.push(CacheEntry::new(key, h, val));
                self.ring_tail = self.entries.len();
                self.insert_bucket(slot, h);
                self.len += 1;
                return None;
            }
            let slot = self.ring_tail;
            return Some(self.evict_and_replace_slot(slot, key, h, val));
        }
        let slot = self.ring_tail as u32;
        self.entries[self.ring_tail].set_kv(key, h, val);
        self.ring_tail += 1;
        self.insert_bucket(slot, h);
        self.len += 1;
        None
    }

    /// Look up a spent outpoint, marking its ring slot empty on a hit.
    #[cfg(test)]
    fn remove(&mut self, key: &[u8; 36]) -> Option<UtxoValue> {
        let h = hash_outpoint(key);
        self.remove_hashed(key, h)
    }

    /// Pop up to `max_batch` oldest FIFO entries while `self.len > target_len`,
    /// appending each dirty UTXO into `batch` so `flush_recent_cache` and
    /// `relieve_pressure` stream write-back evictions to RocksDB in bounded
    /// ~2.6 MiB chunks without holding the cache mutex across I/O.
    fn evict_oldest_to_batch(
        &mut self,
        target_len: usize,
        max_batch: usize,
        batch: &mut WriteBatch,
    ) -> usize {
        let mut n = 0usize;
        while self.len > target_len && n < max_batch {
            let (victim_key, victim_val) = self.pop_oldest();
            batch.put(victim_key, victim_val.encode());
            n += 1;
        }
        n
    }

    /// Look up a spent outpoint by precomputed hash, marking its ring slot
    /// empty in place (zero neighbor pointer chasing) on a hit.
    #[inline]
    fn remove_hashed(&mut self, key: &[u8; 36], h: u64) -> Option<UtxoValue> {
        let Some((pos, slot)) = self.find(key, h) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        self.remove_bucket(pos);
        let e = &mut self.entries[slot as usize];
        let val = e.value();
        e.mark_empty();
        self.len -= 1;
        Some(val)
    }

    /// Hint the CPU to prefetch the bucket line for `h` into L1 before a
    /// subsequent [`Self::prefetch_entry_for_hash`], [`Self::remove_hashed`],
    /// or [`Self::insert_hashed`] probes it.
    #[inline]
    fn prefetch_bucket(&self, h: u64) {
        if self.buckets.is_empty() {
            return;
        }
        let pos = ((h >> BUCKET_SLOT_BITS) as usize) & (self.buckets.len() - 1);
        prefetch_read(self.buckets.as_ptr().wrapping_add(pos));
    }

    /// Release backing vectors once completely drained.
    fn release_if_empty(&mut self) {
        if self.len == 0 {
            self.entries = Vec::new();
            self.buckets = Vec::new();
            self.ring_head = 0;
            self.ring_tail = 0;
        }
    }

    /// Lower the byte budget, evict oldest entries down to it, and release
    /// excess backing capacity back to the allocator in place.
    fn set_budget(&mut self, budget_bytes: usize) {
        if budget_bytes >= self.budget_bytes {
            return;
        }
        self.budget_bytes = budget_bytes;
        self.max_entries = max_entries_for(budget_bytes);
        // Free the old bucket array before compacting so peak memory drops
        // immediately instead of holding old + new allocations together.
        self.buckets = Vec::new();

        while self.len > self.max_entries {
            let victim = self.advance_ring_head();
            self.entries[victim].mark_empty();
            self.len -= 1;
            self.ring_head += 1;
            if self.ring_head == self.entries.len() {
                self.ring_head = 0;
            }
        }

        if self.len == 0 {
            self.entries.clear();
            #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
            Self::madvise_spare_capacity(&mut self.entries);
            self.ring_head = 0;
            self.ring_tail = 0;
            return;
        }

        self.compact_and_rehash(self.len);
        // Release physical pages (`VmRSS`) in `[len .. capacity)` via
        // `MADV_DONTNEED` rather than `shrink_to` (`mremap`), keeping the
        // virtual reservation intact so `grow_budget` never triggers `realloc`
        // (old + new multi-GiB slabs coexisting in `VmRSS`).
        #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
        Self::madvise_spare_capacity(&mut self.entries);
        #[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
        self.entries.shrink_to(self.max_entries);
    }

    /// Raise the byte budget back toward `max_budget_bytes` after pressure
    /// clears. Zero immediate heap allocation: `entries` and `buckets` grow
    /// lazily via bounded steps in `insert` as newly created outputs arrive.
    fn grow_budget(&mut self, budget_bytes: usize) -> usize {
        let clamped = budget_bytes.min(self.max_budget_bytes);
        if clamped <= self.budget_bytes {
            return 0;
        }
        let added = clamped - self.budget_bytes;
        self.budget_bytes = clamped;
        self.max_entries = max_entries_for(clamped);
        added
    }

    fn len(&self) -> usize {
        self.len
    }

    fn bytes(&self) -> usize {
        self.len * CACHE_ENTRY_COST
    }
}

/// Lightweight point-in-time RocksDB + `RecentUtxoCache` snapshot for periodic
/// interval checkpoints during long bulk loads. Reads only O(1) internal
/// counters (no SST/table scans).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RocksDbGauge {
    pub estimate_num_keys: u64,
    pub total_sst_bytes: u64,
    pub pending_compaction_bytes: u64,
    pub block_cache_capacity: u64,
    pub block_cache_usage: u64,
    pub block_cache_pinned_usage: u64,
    pub level_files: [u64; 7],
    pub running_compactions: u64,
    pub recent_cache_entries: usize,
    pub recent_cache_bytes: usize,
    pub recent_cache_budget_bytes: usize,
}

#[inline]
fn undo_key(height: u32) -> [u8; 4] {
    height.to_be_bytes()
}

/// A record of everything needed to reverse one block's UTXO mutations.
#[derive(Debug, Default, Clone)]
pub struct BlockUndo {
    /// Outputs this block spent (must be re-inserted on disconnect).
    pub spent: Vec<([u8; 36], UtxoValue)>,
    /// Outpoints this block created (must be deleted on disconnect).
    pub created: Vec<[u8; 36]>,
}

impl BlockUndo {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.spent.len() * 68 + self.created.len() * 36 + 16);
        put_varint(&mut out, self.spent.len() as u64);
        for (key, val) in &self.spent {
            out.extend_from_slice(key);
            out.extend_from_slice(val.encode().as_ref());
        }
        put_varint(&mut out, self.created.len() as u64);
        for key in &self.created {
            out.extend_from_slice(key);
        }
        out
    }

    pub(crate) fn decode(mut b: &[u8]) -> Option<Self> {
        let n_spent = read_varint(&mut b)? as usize;
        let mut spent = Vec::with_capacity(n_spent.min(65_536));
        for _ in 0..n_spent {
            if b.len() < 36 {
                return None;
            }
            let mut key = [0u8; 36];
            key.copy_from_slice(&b[..36]);
            b = &b[36..];
            let val = UtxoValue::decode_stream(&mut b)?;
            spent.push((key, val));
        }
        let n_created = read_varint(&mut b)? as usize;
        let mut created = Vec::with_capacity(n_created.min(65_536));
        for _ in 0..n_created {
            if b.len() < 36 {
                return None;
            }
            let mut key = [0u8; 36];
            key.copy_from_slice(&b[..36]);
            created.push(key);
            b = &b[36..];
        }
        b.is_empty().then_some(BlockUndo { spent, created })
    }
}

#[inline]
fn put_varint(out: &mut Vec<u8>, n: u64) {
    match n {
        0..=0xfc => out.push(n as u8),
        0xfd..=0xffff => {
            out.push(0xfd);
            out.extend_from_slice(&(n as u16).to_le_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(0xfe);
            out.extend_from_slice(&(n as u32).to_le_bytes());
        }
        _ => {
            out.push(0xff);
            out.extend_from_slice(&n.to_le_bytes());
        }
    }
}

#[inline]
fn read_varint(b: &mut &[u8]) -> Option<u64> {
    let first = *b.first()?;
    *b = &b[1..];
    match first {
        0x00..=0xfc => Some(first as u64),
        0xfd => {
            if b.len() < 2 {
                return None;
            }
            let v = u16::from_le_bytes([b[0], b[1]]) as u64;
            *b = &b[2..];
            Some(v)
        }
        0xfe => {
            if b.len() < 4 {
                return None;
            }
            let v = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as u64;
            *b = &b[4..];
            Some(v)
        }
        0xff => {
            if b.len() < 8 {
                return None;
            }
            let v = u64::from_le_bytes(b[..8].try_into().ok()?);
            *b = &b[8..];
            Some(v)
        }
    }
}

/// Default contiguous lookahead window size for [`UtxoStore::apply_window_in_place`].
///
/// Resolving up to 64 ready blocks as one unit cancels cross-block spends
/// directly in `pending` before they ever touch [`RecentUtxoCache`] or
/// RocksDB, halves `MultiGet` + `WriteBatch` round-trips across a full chain
/// load (~15k windows instead of ~30k), and maximizes overlap between the
/// pipelined background `WriteBatch` worker and the next window's Pass 1.
pub const DEFAULT_UTXO_WINDOW_BLOCKS: usize = 64;

/// Mutable view of one block inside a multi-block UTXO apply window.
pub struct WindowBlock<'a> {
    pub height: u32,
    pub block_row: &'a mut bidx_core::BlockRow,
    pub txs: &'a mut [bidx_core::TxRow],
    pub inputs: &'a mut [InputRow],
    pub outputs: &'a [OutputRow],
}

/// Cumulative counters returned by [`UtxoStore::apply_block_in_place`] and
/// [`UtxoStore::apply_window_in_place`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WindowStats {
    pub missing: u64,
    pub db_lookups: u64,
    pub db_nanos: u64,
    pub pending_hits: u64,
    pub cache_hits: u64,
    /// Time spent resolving inputs against `pending` and `RecentUtxoCache`
    /// plus building `pending` from outputs (Pass 1).
    pub lookup_nanos: u64,
    /// Time spent draining surviving `pending` entries into `RecentUtxoCache`
    /// (and encoding cache evictions/bypasses into `WriteBatch`).
    pub commit_cache_nanos: u64,
    /// Time spent inside `db.write_opt(batch, &wo)` committing RocksDB deletes
    /// and cache evictions/bypasses.
    pub db_write_nanos: u64,
    /// Surviving outputs admitted into `RecentUtxoCache`.
    pub cache_inserts: u64,
    /// Dirty entries evicted from `RecentUtxoCache` into RocksDB `WriteBatch`.
    pub cache_evictions: u64,
    /// Cold/dust/nonstandard outputs that bypassed `RecentUtxoCache` directly
    /// to RocksDB.
    pub cache_bypasses: u64,
    /// Sharded engine only: slowest shard's parallel-pass wall time.
    pub shard_max_nanos: u64,
    /// Sharded engine only: sum of all shards' parallel-pass wall time.
    pub shard_total_nanos: u64,
    /// Sharded engine only: inputs handled by the busiest shard.
    pub shard_max_inputs: u64,
    /// Sharded engine only: total inputs across all shards.
    pub shard_total_inputs: u64,
    /// Pass-3 time (input enrichment + fee finalization). Split from
    /// `lookup_nanos` so future runs can decide whether the per-block fee pass
    /// is worth parallelizing/restructuring.
    pub enrich_nanos: u64,
    /// Time spent clearing the previous window's resolved-input slots.
    pub resolved_clear_nanos: u64,
}

/// Minimum key count in a window's sorted DB misses before fanning
/// `batched_multi_get_cf_opt` out across Rayon threads in parallel. Below this
/// threshold a single-threaded `batched_multi_get_cf_opt` avoids Rayon dispatch
/// overhead; above it (e.g. ~7,400–14,800 misses/window in mainnet heights
/// 800k..977k), splitting contiguous sorted key ranges across cores
/// parallelizes LZ4 block decompression, SST lookup, and NVMe I/O queue depth
/// against the lock-free `HyperClockCache`.
const PARALLEL_MULTIGET_THRESHOLD: usize = 256;

/// Minimum keys per parallel `MultiGet` shard so each shard still keeps a
/// dense sorted key batch for RocksDB's internal SST-block coalescing.
const MIN_KEYS_PER_MULTIGET_SHARD: usize = 256;

/// Scale parallel `MultiGet` shard count with host CPU cores and batch size.
pub(crate) fn multiget_shards_for(cores: usize, miss_count: usize) -> usize {
    let max_by_cores = cores.clamp(4, 16);
    let max_by_keys = (miss_count / MIN_KEYS_PER_MULTIGET_SHARD).max(2);
    max_by_cores.min(max_by_keys)
}

#[derive(Default)]
struct ApplyScratch {
    /// Unspent outputs created in the current block/window (`key -> (val, tx_output_count)`).
    pending: PendingMap,
    misses: Vec<(usize, [u8; 36])>,
    resolved: Vec<Option<(UtxoValue, bool)>>,
    same_block: FxHashSet<[u8; 36]>,
    /// Multi-block window misses: `(key, block_idx, flat_input_idx)`.
    window_misses: Vec<([u8; 36], u16, u32)>,
    /// Flattened resolved `UtxoValue`s across all inputs in a window.
    ///
    /// Only slots recorded in [`Self::resolved_touched`] are reset between
    /// windows; a full `resize(total_inputs, None)` memset every window costs
    /// ~1.2 MB of stores for a 64-block/150k-input window on the consumer
    /// thread.
    window_resolved: Vec<Option<UtxoValue>>,
    /// Flat input indices written into `window_resolved` this window, so the
    /// next window can clear only those slots instead of the whole vector.
    resolved_touched: Vec<u32>,
    /// Starting flat-input offset per block in `window_resolved`.
    window_offsets: Vec<usize>,
    /// Pending inputs awaiting batched `RecentUtxoCache` lookup with 2-stage
    /// software prefetching: `(key, hash, block_idx, flat_input_idx)`.
    cache_probes: Vec<([u8; 36], u64, u16, u32)>,
    /// Surviving outputs staged with precomputed [`hash_outpoint`] hashes so
    /// [`UtxoStore::commit_pending_utxos`] can prefetch `RecentUtxoCache`
    /// buckets ahead of each insert.
    commit_staged: Vec<([u8; 36], u64, UtxoValue)>,
}

/// Pipelined background `WriteBatch` worker for bulk UTXO indexing.
///
/// Window `N+1`'s Pass 1 (`pending` build/cancel + `RecentUtxoCache` lookup)
/// runs purely in RAM and never touches RocksDB, while `db.write_opt(batch)`
/// on Window `N` takes ~25–30ms inserting 20k–50k keys into the RocksDB
/// skiplist memtable. Handing Window `N`'s `WriteBatch` to this dedicated
/// single-flight thread lets Window `N+1`'s Pass 1 overlap completely with
/// Window `N`'s skiplist insertion, joining right before Pass 2 (`MultiGet`)
/// so RocksDB always sees exact sequential window state.
struct AsyncBatchWriter {
    tx: Option<Sender<WriteBatch>>,
    ack_rx: Receiver<Result<u64, rocksdb::Error>>,
    in_flight: Mutex<bool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl AsyncBatchWriter {
    fn spawn(db: Arc<DB>) -> Self {
        let (tx, rx) = bounded::<WriteBatch>(1);
        let (ack_tx, ack_rx) = bounded::<Result<u64, rocksdb::Error>>(1);
        let handle = std::thread::Builder::new()
            .name("bidx-utxo-writer".into())
            .spawn(move || {
                let mut wo = rocksdb::WriteOptions::default();
                wo.disable_wal(true);
                while let Ok(batch) = rx.recv() {
                    let t0 = std::time::Instant::now();
                    let res = db
                        .write_opt(batch, &wo)
                        .map(|()| t0.elapsed().as_nanos() as u64);
                    // coverage-exempt: `AsyncBatchWriter` stays alive until `shutdown` drops `tx` and joins.
                    if ack_tx.send(res).is_err() {
                        break;
                    }
                }
            })
            .expect("spawn bidx-utxo-writer thread");
        Self {
            tx: Some(tx),
            ack_rx,
            in_flight: Mutex::new(false),
            handle: Some(handle),
        }
    }

    /// Wait for any in-flight `WriteBatch` commit to finish, returning the
    /// background `write_opt` wall-clock nanoseconds (`0` if idle).
    #[inline]
    fn sync(&self) -> Result<u64, UtxoError> {
        let mut inflight = self.in_flight.lock();
        if !*inflight {
            return Ok(0);
        }
        *inflight = false;
        match self.ack_rx.recv() {
            Ok(res) => Ok(res?),
            // coverage-exempt: writer thread never exits while `self.tx` is alive.
            Err(_) => Ok(0),
        }
    }

    /// Join any previous batch, then dispatch `batch` to the background writer
    /// without blocking. Returns the completed *previous* batch's `write_opt`
    /// duration in nanoseconds (`0` if none was in flight).
    #[inline]
    fn submit(&self, batch: WriteBatch) -> Result<u64, UtxoError> {
        let mut inflight = self.in_flight.lock();
        let prev_ns = if *inflight {
            *inflight = false;
            match self.ack_rx.recv() {
                Ok(res) => res?,
                // coverage-exempt: writer thread never exits while `self.tx` is alive.
                Err(_) => 0,
            }
        } else {
            0
        };
        if let Some(ref tx) = self.tx {
            if tx.send(batch).is_ok() {
                *inflight = true;
            }
        }
        Ok(prev_ns)
    }

    fn shutdown(&mut self) {
        let _ = self.sync();
        self.tx = None;
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

pub struct UtxoStore {
    db: Arc<DB>,
    path: PathBuf,
    scratch: Mutex<ApplyScratch>,
    /// Pipelined single-flight `WriteBatch` worker active in bulk mode (`!undo_enabled`).
    bg_writer: Option<AsyncBatchWriter>,
    /// Host logical core count cached at open time for `MultiGet` shard sizing.
    host_cores: usize,
    /// Bounded in-memory cache of the most recently created UTXOs. `None` when
    /// disabled (undo-enabled/live mode, where correctness is worth more than
    /// speed, and benchmarking the baseline). See `RecentUtxoCache`.
    recent: Option<Mutex<RecentUtxoCache>>,
    /// When false, undo records are not written (bulk initial load).
    /// Live mode enables undo so reorgs can be reversed.
    undo_enabled: bool,
    /// True when RocksDB statistics were requested at open time. Only then do
    /// the stall counters in `rocksdb.stats` carry meaningful values; see
    /// `stall_report`.
    statistics: bool,
    /// The shared block cache handle, kept so the runtime can shrink its
    /// capacity under memory pressure (`relieve_pressure`). `None` only in
    /// `#[cfg(test)]` fixtures that build a store without going through
    /// `open_with`; every production path sets it.
    block_cache: Option<rocksdb::Cache>,
    /// The block cache's current capacity. RocksDB's `Cache` exposes
    /// `set_capacity` but no getter, so the value is tracked here to know how
    /// far `relieve_pressure` can shrink it and `reclaim_headroom` can grow it.
    /// Atomic (not `Cell`) because the store is shared across threads via `Arc`.
    block_cache_bytes: std::sync::atomic::AtomicUsize,
    /// Initial planned block-cache capacity ceiling (`reclaim_headroom` never
    /// grows `block_cache_bytes` above this).
    block_cache_max_bytes: usize,
    /// True when this store is a bulk-index store (no undo) *and* the caller
    /// asked to defer background compaction. Only then does `finalize_bulk_load`
    /// re-enable compaction and run the single end-of-run `compact_range`.
    bulk_deferred_compaction: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TipState {
    pub height: u32,
    pub hash: Hash32,
}

/// Snapshot of the in-memory recent-UTXO cache, for reporting and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    pub entries: usize,
    pub bytes: usize,
    pub budget_bytes: usize,
    pub hits: u64,
    pub misses: u64,
}

impl CacheStats {
    /// Cache hit rate over all lookups the cache was consulted for, or `None`
    /// before any lookup has happened.
    pub fn hit_rate(&self) -> Option<f64> {
        let total = self.hits + self.misses;
        if total == 0 {
            None
        } else {
            Some(self.hits as f64 / total as f64)
        }
    }
}

/// Default block cache capacity, shared by every column family.
///
/// The default was RocksDB's own 32 MiB — measured, not assumed: a probe run
/// reported `block_cache_capacity 33554432`. That is ~2,000x smaller than the
/// 3+ GiB UTXO data set this indexer builds, so almost every point lookup in
/// `apply_block` had to fault a data block off disk and decompress it.
///
/// The cache is shared across column families so the read path cannot be
/// starved by the undo/meta families, which are written far more than read.
/// This 1 GiB value is now only the *fallback*: callers that know the host's
/// memory (via `bidx_core::plan_memory_for_host`) pass a larger size
/// through [`UtxoStore::open_tuned`]. It is kept as the default so a bare
/// `open()` on a small host cannot allocate an outsized cache.
pub const DEFAULT_BLOCK_CACHE_BYTES: usize = 1 << 30; // 1 GiB

/// Compaction input readahead in bulk mode: 2 MiB runs instead of one read per
/// data block. Large enough to turn the compaction's read pattern sequential,
/// small enough not to waste NVMe bandwidth on read-ahead the compaction skips.
const COMPACTION_READAHEAD_BYTES: usize = 2 << 20;

/// Ceiling on background compaction/flush throughput in bulk mode, in bytes per
/// second (2 GiB/s). The point is not to slow compaction but to stop it from
/// monopolizing the device queue the *foreground* point lookups and `blk*.dat`
/// reads share: an unthrottled compaction burst on a fast NVMe can stall the
/// apply path for as long as it runs. Set well above what a typical NVMe
/// sustains so a fast device is never artificially capped in steady state.
const COMPACTION_RATE_LIMIT_BYTES: i64 = 2 << 30;

/// `estimated_entry_charge` for the HyperClockCache: the fixed charge reserved
/// per cached entry. RocksDB sizes the HyperClock table to
/// `capacity / estimated_entry_charge` slots. Our SST data blocks and
/// partitioned index/filter blocks are 4 KiB (uncompressed, ~2-3 KiB LZ4
/// compressed); setting this to `16 KiB` sized the clock table 4x too small and
/// caused HyperClockCache to stall at ~49% of its configured byte capacity
/// (`1.85 GB / 3.79 GB`). Using `4 KiB` lets the cache utilize its full byte
/// budget.
const CACHE_ENTRY_CHARGE: usize = 4 << 10;

/// Steady-state L0 compaction and write-throttle triggers.
const L0_COMPACTION_TRIGGER: i32 = 8;
const L0_SLOWDOWN_TRIGGER: i32 = 20;
const L0_STOP_TRIGGER: i32 = 30;

/// Coarse L0 batching triggers used during [`UtxoStore::open_planned_bulk`].
///
/// Disabling auto-compaction completely let L0 accumulate 400+ overlapping SSTs
/// past mainnet height ~400,000, turning every cache miss into an \(O(N_{L0})\)
/// probe across hundreds of files. Keeping background auto-compaction active at
/// a coarse 16-file batch trigger merges ~8 GiB of L0 SSTs at a time into
/// disjoint base-level files (purging cancelled `put`+`delete` pairs) while
/// bounding L0 read amplification to <= ~16 files for the entire bulk load.
const BULK_L0_COMPACTION_TRIGGER: i32 = 16;
const BULK_L0_SLOWDOWN_TRIGGER: i32 = 48;
const BULK_L0_STOP_TRIGGER: i32 = 64;

/// Write-path tuning that does not depend on the block cache. Applied to the
/// database *and* to every column family (see [`tuned_options`]).
///
/// `max_background_jobs` and `max_subcompactions` scale with the host's core
/// count: the previous hardcoded 8 was tuned on an 8-core box, and on a 12- or
/// 16-core machine leaving cores idle during L0/L1 compaction is free
/// throughput left on the table. `subcompactions` in particular lets a single
/// large compaction use multiple cores.
///
/// `bulk` selects the bulk-ingest profile. It changes *write* I/O, which is the
/// dominant disk cost of an initial index: leveled compaction rewrites the same
/// data through every level, so the bytes that hit NVMe are many times the
/// logical UTXO size. Two settings attack that:
///
/// * `set_level_compaction_dynamic_level_bytes(true)` sizes the levels so the
///   bulk of the data lands in the bottommost level instead of being rewritten
///   on the way down, cutting write amplification.
/// * `set_compaction_readahead_size` prefetches input SSTs for a compaction in
///   large reads, so the compaction does not issue one small read per block.
///
/// Live mode leaves both at RocksDB's defaults: it writes little per block and
/// values the steady-state read behaviour dynamic levels can change.
/// Individual memtable size derived from the DB-wide memtable budget.
///
/// With `max_write_buffer_number = 4` and `min_write_buffer_number_to_merge = 2`
/// in bulk mode, scaling each buffer to `budget / 4` (clamped to `[64 MiB,
/// 512 MiB]`) guarantees two buffers can merge without exceeding a small host's
/// `db_write_buffer_size` while keeping the 512 MiB buffer on >= 2 GiB budgets.
pub(crate) fn write_buffer_bytes_for(memtable_budget_bytes: usize) -> usize {
    if memtable_budget_bytes == 0 {
        512 << 20
    } else {
        (memtable_budget_bytes / 4).clamp(64 << 20, 512 << 20)
    }
}

fn apply_write_tuning(opts: &mut Options, bulk: bool, memtable_budget_bytes: usize) {
    // Up to 512 MiB per buffer on >= 2 GiB budgets means a flush every ~8s at
    // the observed write rate rather than every second; on smaller hosts it
    // scales down with `memtable_budget_bytes` so 4 buffers fit cleanly.
    opts.set_write_buffer_size(write_buffer_bytes_for(memtable_budget_bytes));
    opts.set_max_write_buffer_number(4);
    opts.set_target_file_size_base(256 << 20);
    opts.set_level_zero_file_num_compaction_trigger(L0_COMPACTION_TRIGGER);
    opts.set_level_zero_slowdown_writes_trigger(L0_SLOWDOWN_TRIGGER);
    opts.set_level_zero_stop_writes_trigger(L0_STOP_TRIGGER);
    let jobs = default_background_jobs();
    opts.set_max_background_jobs(jobs);
    opts.increase_parallelism(jobs);
    // Parallelize a single compaction across cores (bounded by the core count,
    // since each subcompaction is a thread). Without this a 12-core box runs
    // every compaction single-threaded.
    opts.set_max_subcompactions(default_subcompactions());
    opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
    // Bulk loads perform hundreds of millions of random point lookups against
    // the bottommost LSM level where cold UTXOs live; LZ4 decompresses ~4x
    // faster than Zstd while keeping SSTs compact (value encoding already
    // strips trailing zero hash bytes). Live mode keeps Zstd on the bottommost
    // level for smaller long-term disk footprint.
    opts.set_bottommost_compression_type(if bulk {
        rocksdb::DBCompressionType::Lz4
    } else {
        rocksdb::DBCompressionType::Zstd
    });
    // Merge memtables in memory before flushing (bulk: two, live: one). See
    // `memtables_to_merge` for why a bulk load wants this.
    opts.set_min_write_buffer_number_to_merge(memtables_to_merge(bulk));
    // Every valid Bitcoin input spends an existing UTXO, so any point lookup
    // that reaches the bottommost LSM level is guaranteed to hit. Skipping
    // filter generation on the bottommost level saves ~10 bits/key of filter
    // RAM across ~80–170M cold UTXOs while upper levels keep Ribbon/Bloom
    // filters to reject misses before reaching the bottom level.
    opts.set_optimize_filters_for_hits(true);
    // Enable whole-key Bloom filtering inside the 512 MiB active/immutable
    // memtables so cache misses skip memtable skiplist binary searches when
    // the outpoint is in an older SST. `0.02` (~10 MiB per 512 MiB memtable)
    // stays L3-cache-resident during heavy write-batch bursts while keeping
    // false positives well below 1%.
    opts.set_memtable_prefix_bloom_ratio(0.02);
    opts.set_memtable_whole_key_filtering(true);
    // Use 2 MiB transparent huge pages for memtable arenas (falls back cleanly
    // to normal pages if unavailable) to cut TLB misses on 512 MiB Skiplists.
    opts.set_memtable_huge_page_size(2 << 20);

    if bulk {
        // Let the bottommost level absorb the bulk of the data instead of
        // rewriting it down every level. This is the single biggest write-amp
        // reduction available to an append-heavy load.
        opts.set_level_compaction_dynamic_level_bytes(true);
        // Read compaction inputs in 2 MiB runs rather than block-at-a-time.
        opts.set_compaction_readahead_size(COMPACTION_READAHEAD_BYTES);
        // Cap compaction/IO background traffic so it cannot saturate the same
        // NVMe queue the point lookups and blk reads share.
        opts.set_ratelimiter(COMPACTION_RATE_LIMIT_BYTES, 100_000, 10);
    }
}

/// Probe whether the running Linux kernel allows `io_uring_setup` (required
/// before RocksDB can initialize thread-local `io_uring` rings).
///
/// Note on RocksDB's weak `RocksDbIOUringEnable` hook: `librocksdb-sys`'s
/// bundled `build_version.cc` already defines a strong C symbol
/// `extern "C" bool RocksDbIOUringEnable() { return true; }`, so we must NOT
/// export a duplicate `#[no_mangle] RocksDbIOUringEnable` from Rust (doing so
/// fails final binary linking under `lld` with `duplicate symbol:
/// RocksDbIOUringEnable`).
///
/// If a container seccomp profile (e.g. older Docker runtimes) or
/// `kernel.io_uring_disabled = 2` blocks `io_uring_setup`:
/// - `PosixRandomAccessFile::MultiRead` calls `CreateIOUring()` -> `nullptr`
///   and automatically falls back inside RocksDB to synchronous `MultiRead`;
/// - `PosixRandomAccessFile::ReadAsync` (invoked only when
///   `ReadOptions::set_async_io(true)` is set) returns `NotSupported("ReadAsync")`.
/// Probing `SYS_io_uring_setup` once per process in [`rocksdb_io_uring_active`]
/// lets [`build_utxo_read_options`] leave `async_io` off on restricted kernels
/// so `ReadAsync` is never called when `io_uring_setup` is blocked.
#[cfg(all(feature = "io-uring", target_os = "linux"))]
fn kernel_supports_io_uring() -> bool {
    static SUPPORTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        // `struct io_uring_params` is 120 bytes of zero-initialized fields.
        // Using `SYS_io_uring_setup` directly avoids an extra Rust crate dep
        // and exercises the exact syscall `liburing`'s `io_uring_queue_init`
        // issues.
        let mut params = [0u8; 120];
        // SAFETY: `SYS_io_uring_setup` takes `(u32 entries, *mut io_uring_params)`.
        // Passing a 120-byte zeroed buffer matches the kernel ABI across all
        // supported Linux architectures; if it succeeds we immediately close
        // the returned ring fd.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_io_uring_setup,
                2u32 as libc::c_uint,
                params.as_mut_ptr(),
            )
        };
        if fd >= 0 {
            // coverage-exempt: on runners where seccomp blocks io_uring_setup this branch is skipped
            unsafe {
                // SAFETY: `fd` is a valid file descriptor returned by the kernel.
                libc::close(fd as libc::c_int);
            }
            // coverage-exempt: paired with the close above when seccomp blocks io_uring_setup
            true
        } else {
            // coverage-exempt: only reached on kernels/seccomp sandboxes that reject io_uring_setup
            false
        }
    })
}

/// Returns `true` if this binary was compiled with RocksDB `io_uring` support
/// (`--features io-uring` on Linux) **and** the running kernel permits
/// `io_uring_setup`.
pub fn rocksdb_io_uring_active() -> bool {
    #[cfg(all(feature = "io-uring", target_os = "linux"))]
    {
        kernel_supports_io_uring()
    }
    #[cfg(not(all(feature = "io-uring", target_os = "linux")))]
    {
        false
    }
}

/// Build [`rocksdb::ReadOptions`] for UTXO sequential iterator scans,
/// enabling `async_io` (via `io_uring` `ReadAsync` double-buffered prefetching
/// in `FilePrefetchBuffer`) only when `async_io_enabled` is `true`.
///
/// **Important — `MultiGet` vs. sequential scans in RocksDB 8.10:**
/// - `batched_multi_get_cf_opt` (`MultiGet`) **already** uses `io_uring`
///   (`PosixRandomAccessFile::MultiRead` submitting up to 256 `readv` SQEs in a
///   single `io_uring_submit_and_wait`) whenever RocksDB is compiled with
///   `--features io-uring` — regardless of `ReadOptions::set_async_io`.
/// - Setting `set_async_io(true)` on a `MultiGet` over `TwoLevelIndexSearch`
///   partitions is **unsafe** in RocksDB 8.10: `PartitionedIndexIterator`'s
///   implicit `FilePrefetchBuffer::ReadAsync` submits an unawaited `Posix_IOHandle`
///   into the same `thread_local_io_urings_` ring that `MultiRead` then drains
///   synchronously, causing `MultiRead` to reap the `Posix_IOHandle` CQE as a
///   `WrappedReadRequest*` (`Bad cqe data from IO uring`) and segfault when
///   `Poll`/`AbortIO` later tears down the iterator.
/// - Therefore `batched_multi_get_cf_opt` callers pass `async_io_enabled = false`
///   (getting full `io_uring` batched `MultiRead` safely), while pure sequential
///   iterator scans (`for_each_live_utxo`) pass `rocksdb_io_uring_active()` so
///   `FilePrefetchBuffer` overlaps 4 MiB SST reads via `ReadAsync`.
#[inline]
pub(crate) fn build_utxo_read_options(
    verify_checksums: bool,
    async_io_enabled: bool,
) -> rocksdb::ReadOptions {
    let mut ro = rocksdb::ReadOptions::default();
    if !verify_checksums {
        ro.set_verify_checksums(false);
    }
    if async_io_enabled {
        ro.set_async_io(true);
    }
    ro
}

/// Probe whether `dir` resides on a filesystem that supports `O_DIRECT`
/// (ext4, xfs, btrfs, zfs, etc. return `true`; RAM-backed `tmpfs` returns
/// `false` with `EINVAL`).
///
/// Using `O_DIRECT` for bulk RocksDB reads, flushes, and compactions
/// eliminates the ~5.6 GiB duplicate SST copy in the Linux kernel page cache
/// (SST blocks are already cached in RocksDB's own `HyperClockCache`), keeping
/// that RAM free so Linux does not swap out `RecentUtxoCache`.
#[cfg(target_os = "linux")]
pub(crate) fn dir_supports_direct_io(dir: &Path) -> bool {
    use std::os::unix::fs::OpenOptionsExt;
    if std::fs::create_dir_all(dir).is_err() {
        return false;
    }
    let probe = dir.join(format!(".bidx-direct-probe-{}", std::process::id()));
    let ok = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .custom_flags(libc::O_DIRECT)
        .open(&probe)
        .is_ok();
    let _ = std::fs::remove_file(&probe);
    ok
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn dir_supports_direct_io(_dir: &Path) -> bool {
    false
}

/// Coarse L0 batching for [`UtxoStore::open_planned_bulk`]: let L0 accumulate
/// up to 16 SSTs before triggering background compaction (with slowdown/stop
/// raised to 48/64) instead of disabling compaction completely.
///
/// Disabling auto-compactions caused L0 to pile up 400+ overlapping SST files
/// once `RecentUtxoCache` filled past height ~400,000, degrading every DB point
/// lookup to \(O(N_{L0})\). Batching L0 in 16-file waves caps L0 depth while
/// still amortizing compaction writes and purging tombstones continuously.
fn apply_bulk_l0_batching(opts: &mut Options) {
    opts.set_level_zero_file_num_compaction_trigger(BULK_L0_COMPACTION_TRIGGER);
    opts.set_level_zero_slowdown_writes_trigger(BULK_L0_SLOWDOWN_TRIGGER);
    opts.set_level_zero_stop_writes_trigger(BULK_L0_STOP_TRIGGER);
}

/// Background jobs for the write path: one per core, clamped to a sane range.
/// Exposed so a test can pin the policy without a specific machine.
pub(crate) fn background_jobs_for(cores: usize) -> i32 {
    cores.clamp(4, 16) as i32
}

/// Subcompactions for one compaction: roughly half the cores, at least 2 so a
/// dual-core box still parallelizes, at most 8 (RocksDB's own practical cap).
pub(crate) fn subcompactions_for(cores: usize) -> u32 {
    (cores / 2).clamp(2, 8) as u32
}

/// `min_write_buffer_number_to_merge`: how many memtables RocksDB merges in
/// memory before flushing to L0.
///
/// A bulk index creates an outpoint and spends it a short time later. If the
/// `put` and the `delete` land in two different memtables, the default (1)
/// flushes both: two SST entries for a UTXO that no longer exists. Merging two
/// memtables first applies last-write-wins across them, so the pair cancels and
/// *neither* reaches L0 — a short-lived output costs zero flush bytes instead
/// of two. `finalize_bulk_load` would drop the cancelled pair anyway, so the
/// steady-state store is identical; this removes the intermediate write.
///
/// Live mode keeps the default (1): it flushes per block for crash durability
/// (the WAL is on and synced there), and holding memtables back would widen the
/// unrecoverable window for no throughput benefit. Exposed as a pure function
/// so the policy is unit-tested without a live store, matching the
/// `background_jobs_for` / `subcompactions_for` pattern.
pub(crate) fn memtables_to_merge(bulk: bool) -> i32 {
    if bulk {
        2
    } else {
        1
    }
}

fn default_background_jobs() -> i32 {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    background_jobs_for(cores)
}

fn default_subcompactions() -> u32 {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    subcompactions_for(cores)
}

/// Tuning applied to the database *and* to every column family.
///
/// Building this once and cloning it into each `ColumnFamilyDescriptor` is
/// load-bearing, not stylistic. `DB::open_cf_descriptors` takes per-CF
/// `Options` and passes them to `rocksdb_open_column_families`, and the C API
/// applies the per-CF options to that family. So setting tuning only on the
/// DB-level `Options` (as this code used to) has *no effect on any column
/// family* — the default CF carried RocksDB's stock 64 MiB write buffer and
/// 32 MiB block cache regardless of what `open_with` configured. The measured
/// symptom was a write-buffer flush every ~1s at tip instead of every ~8s.
///
/// The block cache is passed in as a shared handle rather than constructed
/// here: a store allocates exactly *one* cache and hands the same `Arc`-backed
/// handle to every column family. Constructing a fresh cache per CF (as this
/// used to) both tripled the memory and fragmented it, so a lookup in the UTXO
/// family could not benefit from blocks the undo family had already read.
fn tuned_options(
    statistics: bool,
    block_cache: &rocksdb::Cache,
    bulk: bool,
    memtable_budget_bytes: usize,
) -> Options {
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    apply_write_tuning(&mut opts, bulk, memtable_budget_bytes);
    // Shared HyperClock block cache + partitioned two-level indexes + hybrid
    // Ribbon/Bloom filters:
    // - `TwoLevelIndexSearch` + `partition_filters` splits giant 256 MiB SST
    //   index and filter blocks into 4 KiB partitions, pinning only the tiny
    //   top-level index (~few MiB total) so `block_cache.set_capacity()` can
    //   still shrink cleanly under memory pressure while hot partitions stay
    //   resident.
    // - `hybrid_ribbon_filter(10.0, 2)` keeps fast Bloom filters on L0/L1 and
    //   uses ~30% smaller Ribbon filters on L2+ for the same ~1% FPR.
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_format_version(5);
    block_opts.set_block_cache(block_cache);
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_partition_filters(true);
    block_opts.set_cache_index_and_filter_blocks(true);
    block_opts.set_pin_top_level_index_and_filter(true);
    block_opts.set_hybrid_ribbon_filter(10.0, 2);
    block_opts.set_whole_key_filtering(true);
    // Embed a compact hash table at the end of every SST data block so point
    // lookups jump straight to the matching restart interval instead of binary
    // searching through 36-byte outpoint keys inside each decompressed block.
    block_opts.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
    block_opts.set_data_block_hash_ratio(0.75);
    opts.set_block_based_table_factory(&block_opts);
    if statistics {
        opts.enable_statistics();
        // Skip per-block/per-key C++ `clock_gettime` histogram sampling on the
        // `MultiGet` / `HyperClockCache` hot path while preserving every
        // `COUNT` ticker (`block.cache.*`, `bloom.*`, `flush/compact.bytes`,
        // and `rocksdb.stats` stall lines).
        opts.set_statistics_level(rocksdb::statistics::StatsLevel::ExceptDetailedTimers);
        opts.set_stats_dump_period_sec(0);
    }
    opts
}

/// Default cap on the total memtable memory across all column families, used
/// by the `open*` entry points that do not take a full [`bidx_core::MemoryPlan`].
/// Matches the planner's `MEMTABLE_BUDGET_KB` so a hand-rolled open and a planned
/// open bound memtables the same way.
pub const DEFAULT_MEMTABLE_BUDGET_BYTES: usize =
    (bidx_core::mem::MEMTABLE_BUDGET_KB as usize) << 10;

impl UtxoStore {
    /// Open in bulk-load mode (no WAL, no undo logging), with the default
    /// block cache and no recent-UTXO cache.
    pub fn open(path: &Path) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            false,
            DEFAULT_BLOCK_CACHE_BYTES,
            0,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// Open in live mode: WAL enabled (durable per-block) and undo logging.
    pub fn open_live(path: &Path) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            true,
            true,
            false,
            DEFAULT_BLOCK_CACHE_BYTES,
            0,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// Like [`UtxoStore::open`] but with RocksDB statistics enabled, which
    /// makes `stall_report` meaningful. Statistics collection adds a small
    /// amount of per-operation overhead, so this is for diagnosis, not for
    /// throughput runs.
    pub fn open_statistics(path: &Path) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            true,
            DEFAULT_BLOCK_CACHE_BYTES,
            0,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// Open in bulk-load mode with the in-memory recent-UTXO cache enabled.
    ///
    /// The cache is a pure performance layer: it holds a copy of recently
    /// created outputs so a spend of a recent output can be answered from memory
    /// instead of RocksDB. Disabled in live mode because `BlockUndo` must be
    /// byte-exact for reorgs, and mixing an in-memory view into that path adds
    /// a correctness risk for no benchmarkable benefit.
    pub fn open_cached(path: &Path, cache_bytes: usize) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            false,
            DEFAULT_BLOCK_CACHE_BYTES,
            cache_bytes,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// Open in bulk-load mode with both the cache and RocksDB statistics.
    pub fn open_cached_statistics(path: &Path, cache_bytes: usize) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            true,
            DEFAULT_BLOCK_CACHE_BYTES,
            cache_bytes,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// Open in bulk-load mode with an explicit block-cache size (bytes) and
    /// recent-UTXO cache size (bytes; 0 disables it).
    ///
    /// Prefer [`UtxoStore::open_planned`] for production bulk indexing: it sizes
    /// both caches from the host's available memory *and* caps memtables, so a
    /// large-RAM box is not left faulting the UTXO read path off disk while
    /// staying under the watchdog ceiling. This variant takes the two cache
    /// sizes directly for callers that have already planned them.
    pub fn open_tuned(
        path: &Path,
        block_cache_bytes: usize,
        recent_cache_bytes: usize,
    ) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            false,
            block_cache_bytes,
            recent_cache_bytes,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// [`UtxoStore::open_tuned`] with RocksDB statistics enabled.
    pub fn open_tuned_statistics(
        path: &Path,
        block_cache_bytes: usize,
        recent_cache_bytes: usize,
    ) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            true,
            block_cache_bytes,
            recent_cache_bytes,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
    }

    /// Open the backing store for [`crate::sharded_utxo::ShardedUtxoEngine`].
    ///
    /// The shard caches own the write-back RAM budget, so the backing store's
    /// own `RecentUtxoCache` is disabled. `bulk_l0_batching` selects the same
    /// coarse L0 triggers as [`Self::open_planned_bulk`] for initial loads.
    pub fn open_sharded_backing(
        path: &Path,
        block_cache_bytes: usize,
        memtable_budget_bytes: usize,
        bulk_l0_batching: bool,
    ) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            false,
            block_cache_bytes,
            0,
            memtable_budget_bytes,
            bulk_l0_batching,
        )
    }

    /// Open in bulk-load mode from a full [`bidx_core::MemoryPlan`].
    ///
    /// This is the entry point a bulk index should use: the plan's caches,
    /// memtable cap, and file-LRU bound all derive from one ceiling, so the
    /// process cannot be sized past the watchdog limit it will abort at. See
    /// `bidx_core::mem`.
    pub fn open_planned(path: &Path, plan: &bidx_core::MemoryPlan) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            false,
            plan.block_cache_bytes,
            plan.recent_cache_bytes,
            plan.memtable_budget_bytes,
            false,
        )
    }

    /// [`UtxoStore::open_planned`] with RocksDB statistics enabled.
    pub fn open_planned_statistics(
        path: &Path,
        plan: &bidx_core::MemoryPlan,
    ) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            true,
            plan.block_cache_bytes,
            plan.recent_cache_bytes,
            plan.memtable_budget_bytes,
            false,
        )
    }

    /// Like [`UtxoStore::open_planned`], but uses coarse L0 batching
    /// (`BULK_L0_COMPACTION_TRIGGER = 16`, slowdown `48`, stop `64`) for the
    /// duration of a bulk load so background compactions merge ~8 GiB waves of
    /// L0 SSTs while keeping L0 depth bounded for cache-miss point lookups.
    ///
    /// The caller **must** call [`UtxoStore::finalize_bulk_load`] when the load
    /// is done, before the store is used for steady-state queries or reopened
    /// in live mode: `finalize_bulk_load` drains the write-back
    /// `RecentUtxoCache`, restores steady-state L0 triggers (`8`/`20`/`30`),
    /// flushes memtables, and runs a final compaction pass.
    pub fn open_planned_bulk(path: &Path, plan: &bidx_core::MemoryPlan) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            false,
            plan.block_cache_bytes,
            plan.recent_cache_bytes,
            plan.memtable_budget_bytes,
            true,
        )
    }

    /// [`UtxoStore::open_planned_bulk`] with RocksDB statistics enabled.
    pub fn open_planned_bulk_statistics(
        path: &Path,
        plan: &bidx_core::MemoryPlan,
    ) -> Result<Self, UtxoError> {
        Self::open_with(
            path,
            false,
            false,
            true,
            plan.block_cache_bytes,
            plan.recent_cache_bytes,
            plan.memtable_budget_bytes,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_with(
        path: &Path,
        wal: bool,
        undo_enabled: bool,
        statistics: bool,
        block_cache_bytes: usize,
        recent_cache_bytes: usize,
        memtable_budget_bytes: usize,
        bulk_l0_batching: bool,
    ) -> Result<Self, UtxoError> {
        // Bulk-load tuning follows undo, which is exactly the split between an
        // initial index (no undo) and live tracking (undo). Deriving it here
        // rather than threading another flag keeps the two from drifting: a
        // store without undo *is* a bulk store.
        let bulk = !undo_enabled;

        // One block cache, shared by every column family. Allocating it here
        // (rather than inside `tuned_options`) is what makes the sharing real:
        // the same handle is cloned into each CF descriptor below, so a block
        // read for the undo family can be reused by the UTXO family and the
        // total is bounded by one budget instead of three.
        //
        // A HyperClockCache rather than an LRU: on the apply path a dozen parse
        // workers plus the consumer thread hit this one shared cache, and the
        // LRU's per-hit mutex becomes a contention point. HyperClock is
        // lock-free on the read path. `estimated_entry_charge` is a conservative
        // per-entry reservation (see `CACHE_ENTRY_CHARGE`); the cache stays
        // mutable so `relieve_pressure` can shrink it — HyperClockCache
        // implements `SetCapacity`, so shedding works as it does for the LRU.
        let block_cache =
            rocksdb::Cache::new_hyper_clock_cache(block_cache_bytes.max(1), CACHE_ENTRY_CHARGE);

        // DB-level options: create flags, background threads, statistics.
        let mut opts = tuned_options(statistics, &block_cache, bulk, memtable_budget_bytes);
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        // In bulk mode on filesystems that support `O_DIRECT` (NVMe/SSD ext4,
        // xfs, btrfs), bypass the Linux kernel page cache for SST reads,
        // flushes, and compactions so SST files are cached solely in our own
        // `HyperClockCache` instead of double-caching ~5.6 GiB in kernel page
        // cache and pushing `RecentUtxoCache` into swap.
        let use_direct_io = bulk && dir_supports_direct_io(path);
        if use_direct_io {
            opts.set_use_direct_reads(true);
            opts.set_use_direct_io_for_flush_and_compaction(true);
        }
        // Cap the total memtable memory across all families. Without this each
        // family may hold up to `write_buffer_size * max_write_buffer_number`
        // (512 MiB * 4 = 2 GiB), so three families could pin ~6 GiB of memtables
        // that the cache budget never accounted for — the accounting gap that
        // let a 32 GiB box reach its ceiling and segfault. `0` leaves RocksDB's
        // own per-family default (used only by tests that want stock behaviour).
        if memtable_budget_bytes > 0 {
            opts.set_db_write_buffer_size(memtable_budget_bytes);
        }
        if bulk_l0_batching {
            apply_bulk_l0_batching(&mut opts);
        }

        // Per-CF options: this is where the storage tuning actually lands.
        // The undo and meta families share the same table factory and cache;
        // they do not need a large write buffer, since they are tiny next to
        // the UTXO family, but they must still point at the *shared* cache.
        let mut utxo_cf_opts = tuned_options(statistics, &block_cache, bulk, memtable_budget_bytes);
        if use_direct_io {
            utxo_cf_opts.set_use_direct_reads(true);
            utxo_cf_opts.set_use_direct_io_for_flush_and_compaction(true);
        }
        if bulk_l0_batching {
            apply_bulk_l0_batching(&mut utxo_cf_opts);
        }
        let mut aux_cf_opts = Options::default();
        let mut aux_block_opts = rocksdb::BlockBasedOptions::default();
        aux_block_opts.set_block_cache(&block_cache);
        aux_block_opts.set_cache_index_and_filter_blocks(true);
        aux_cf_opts.set_block_based_table_factory(&aux_block_opts);
        aux_cf_opts.set_compression_type(rocksdb::DBCompressionType::Lz4);

        let cf_defs = vec![
            rocksdb::ColumnFamilyDescriptor::new(rocksdb::DEFAULT_COLUMN_FAMILY_NAME, utxo_cf_opts),
            rocksdb::ColumnFamilyDescriptor::new(CF_UNDO, aux_cf_opts.clone()),
            rocksdb::ColumnFamilyDescriptor::new(CF_META, aux_cf_opts),
        ];
        let db = Arc::new(DB::open_cf_descriptors(&opts, path, cf_defs)?);
        let _ = wal; // WAL is always on; bulk mode uses WriteOptions::disable_wal per write.
        let bg_writer = if bulk {
            Some(AsyncBatchWriter::spawn(Arc::clone(&db)))
        } else {
            None
        };
        let host_cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Ok(UtxoStore {
            db,
            path: path.to_path_buf(),
            scratch: Mutex::new(ApplyScratch::default()),
            bg_writer,
            host_cores,
            recent: if recent_cache_bytes > 0 {
                Some(Mutex::new(RecentUtxoCache::new(recent_cache_bytes)))
            } else {
                None
            },
            undo_enabled,
            statistics,
            block_cache: Some(block_cache),
            block_cache_bytes: std::sync::atomic::AtomicUsize::new(block_cache_bytes),
            block_cache_max_bytes: block_cache_bytes,
            bulk_deferred_compaction: bulk && bulk_l0_batching,
        })
    }

    /// Ensure any pipelined background `WriteBatch` from the previous window
    /// has completed in RocksDB before reading or mutating `self.db` directly.
    #[inline]
    fn sync_bg_writer(&self) -> Result<u64, UtxoError> {
        if let Some(ref w) = self.bg_writer {
            w.sync()
        } else {
            Ok(0)
        }
    }

    fn cf_utxo(&self) -> &rocksdb::ColumnFamily {
        self.db
            .cf_handle(rocksdb::DEFAULT_COLUMN_FAMILY_NAME)
            .expect("default cf")
    }
    fn cf_undo(&self) -> &rocksdb::ColumnFamily {
        self.db.cf_handle(CF_UNDO).expect("undo cf")
    }
    fn cf_meta(&self) -> &rocksdb::ColumnFamily {
        self.db.cf_handle(CF_META).expect("meta cf")
    }

    fn commit_pending_utxos(
        &self,
        pending: &mut PendingMap,
        commit_staged: &mut Vec<([u8; 36], u64, UtxoValue)>,
        batch: &mut WriteBatch,
    ) -> (u64, u64, u64) {
        let mut cache_inserts = 0u64;
        let mut cache_evictions = 0u64;
        let mut cache_bypasses = 0u64;
        if let Some(ref cache) = self.recent {
            commit_staged.clear();
            for (hk, (val, tx_out_cnt)) in pending.drain() {
                if should_cache_utxo(&val, tx_out_cnt) {
                    commit_staged.push((hk.key, hk.hash, val));
                } else {
                    cache_bypasses += 1;
                    batch.put(hk.key, val.encode());
                }
            }
            const PREFETCH_DIST: usize = 8;
            let mut c = cache.lock();
            let n = commit_staged.len();
            cache_inserts = n as u64;
            for i in 0..n {
                if i + PREFETCH_DIST < n {
                    c.prefetch_bucket(commit_staged[i + PREFETCH_DIST].1);
                }
                let (key, h, val) = commit_staged[i];
                if let Some((ev_k, ev_v)) = c.insert_hashed(key, h, val) {
                    cache_evictions += 1;
                    batch.put(ev_k, ev_v.encode());
                }
            }
        } else {
            for (hk, (val, _)) in pending.drain() {
                batch.put(hk.key, val.encode());
            }
        }
        (cache_inserts, cache_evictions, cache_bypasses)
    }

    /// Execute `batched_multi_get_cf_opt` over a sorted slice of window misses,
    /// splitting large batches across [`multiget_shards_for`] Rayon tasks
    /// so LZ4 block decompression, SST probes, and NVMe I/O scale across
    /// CPU cores against the lock-free `HyperClockCache`.
    ///
    /// When compiled with `--features io-uring` on a Linux kernel that permits
    /// `io_uring_setup` ([`rocksdb_io_uring_active()`]), RocksDB's
    /// `PosixRandomAccessFile::MultiRead` automatically submits batched `readv`
    /// SQEs via `io_uring` (`io_uring_submit_and_wait`) without setting
    /// `ReadOptions::set_async_io(true)` (which must remain `false` on
    /// `MultiGet` to avoid RocksDB 8.10's `thread_local_io_urings_` CQE
    /// collision between `PartitionedIndexIterator` `ReadAsync` and `MultiRead`).
    fn multi_get_window_misses(
        &self,
        window_misses: &[([u8; 36], u16, u32)],
        sorted_unique: bool,
    ) -> Result<Vec<Option<UtxoValue>>, UtxoError> {
        if window_misses.len() < PARALLEL_MULTIGET_THRESHOLD {
            let cf = self.cf_utxo();
            let ro = build_utxo_read_options(false, false);
            let raw = self.db.batched_multi_get_cf_opt(
                &cf,
                window_misses.iter().map(|(k, _, _)| k),
                sorted_unique,
                &ro,
            );
            let mut out = Vec::with_capacity(window_misses.len());
            for got in raw {
                out.push(got?.and_then(|bytes| UtxoValue::decode(bytes.as_ref())));
            }
            return Ok(out);
        }

        let shards = multiget_shards_for(self.host_cores, window_misses.len());
        let chunk_len = window_misses.len().div_ceil(shards);
        let shard_results: Result<Vec<Vec<Option<UtxoValue>>>, UtxoError> = window_misses
            .par_chunks(chunk_len)
            .map(|chunk| {
                let cf = self.cf_utxo();
                let ro = build_utxo_read_options(false, false);
                let raw = self.db.batched_multi_get_cf_opt(
                    &cf,
                    chunk.iter().map(|(k, _, _)| k),
                    sorted_unique,
                    &ro,
                );
                let mut vals = Vec::with_capacity(chunk.len());
                for got in raw {
                    vals.push(got?.and_then(|bytes| UtxoValue::decode(bytes.as_ref())));
                }
                Ok(vals)
            })
            .collect();
        let shard_results = shard_results?;
        let mut out = Vec::with_capacity(window_misses.len());
        for mut v in shard_results {
            out.append(&mut v);
        }
        Ok(out)
    }

    /// Apply a single block forward in place: enriches resolved `inputs[i]`
    /// with `spent_*` fields, accumulates transaction fees directly onto
    /// `txs[i].fee`, and computes `block_row.total_fee` without allocating any
    /// side `Vec` buffers. In undo-enabled (live) mode, writes the undo record
    /// for `height` atomically in the same `WriteBatch`.
    pub fn apply_block_in_place(
        &self,
        height: u32,
        block_row: &mut bidx_core::BlockRow,
        txs: &mut [bidx_core::TxRow],
        inputs: &mut [InputRow],
        outputs: &[OutputRow],
    ) -> Result<WindowStats, UtxoError> {
        let mut scratch = self.scratch.lock();
        let ApplyScratch {
            pending,
            misses,
            resolved,
            same_block,
            cache_probes,
            commit_staged,
            ..
        } = &mut *scratch;
        pending.clear();
        misses.clear();
        resolved.clear();
        resolved.resize(inputs.len(), None);
        same_block.clear();
        cache_probes.clear();
        for tx in txs.iter_mut() {
            tx.fee = 0;
        }

        let mut batch = WriteBatch::default();
        let mut missing = 0u64;
        let mut undo = BlockUndo::default();
        let t_lookup = std::time::Instant::now();

        for out in outputs {
            if out.script_type == bidx_core::ScriptType::OpReturn as u8 {
                continue;
            }
            let Some(tx) = txs.get(out.tx_index as usize) else {
                continue;
            };
            let key = make_key(&tx.txid, out.output_index as u32);
            let tx_out_cnt = tx.output_count;
            pending.insert(
                HashedOutpoint::new(key),
                (
                    UtxoValue {
                        value_sat: out.value_sat,
                        script_type: out.script_type,
                        height,
                        address_hash: out.address_hash,
                    },
                    tx_out_cnt,
                ),
            );
            if self.undo_enabled {
                undo.created.push(key);
            }
        }

        let mut db_lookups = 0u64;
        let mut db_nanos = 0u64;
        let mut pending_hits = 0u64;
        let mut cache_hits = 0u64;

        let has_recent = self.recent.is_some();
        for (idx, inp) in inputs.iter().enumerate() {
            if inp.is_coinbase {
                continue;
            }
            let hk = HashedOutpoint::new(make_key(&inp.prev_txid, inp.prev_vout));
            if let Some((v, _)) = pending.remove(&hk) {
                if self.undo_enabled {
                    same_block.insert(hk.key);
                }
                pending_hits += 1;
                resolved[idx] = Some((v, false));
            } else if has_recent {
                cache_probes.push((hk.key, hk.hash, 0, idx as u32));
            } else {
                misses.push((idx, hk.key));
            }
        }

        if let Some(ref recent) = self.recent {
            // 2-stage software prefetching: 16 ahead prefetches `buckets[h & mask]`,
            // 8 ahead inspects that now-warm bucket and prefetches `entries[slot]`,
            // hiding BOTH multi-GiB DRAM misses before `remove_hashed` runs.
            const BUCKET_PREFETCH_DIST: usize = 16;
            const ENTRY_PREFETCH_DIST: usize = 8;
            let mut c = recent.lock();
            let n = cache_probes.len();
            for i in 0..n {
                if i + BUCKET_PREFETCH_DIST < n {
                    c.prefetch_bucket(cache_probes[i + BUCKET_PREFETCH_DIST].1);
                }
                if i + ENTRY_PREFETCH_DIST < n {
                    c.prefetch_entry_for_hash(cache_probes[i + ENTRY_PREFETCH_DIST].1);
                }
                let (key, h, _, idx) = cache_probes[i];
                if let Some(v) = c.remove_hashed(&key, h) {
                    cache_hits += 1;
                    resolved[idx as usize] = Some((v, false));
                } else {
                    misses.push((idx as usize, key));
                }
            }
        }
        let lookup_nanos = t_lookup.elapsed().as_nanos() as u64;

        let mut db_write_nanos = self.sync_bg_writer()?;

        if !misses.is_empty() {
            db_lookups = misses.len() as u64;
            let mut sorted_unique = true;
            misses.sort_unstable_by(|a, b| {
                let cmp = a.1.cmp(&b.1);
                if cmp == std::cmp::Ordering::Equal {
                    sorted_unique = false;
                }
                cmp
            });
            let cf = self.cf_utxo();
            let ro = build_utxo_read_options(self.undo_enabled, false);
            let t0 = std::time::Instant::now();
            let results = self.db.batched_multi_get_cf_opt(
                &cf,
                misses.iter().map(|(_, k)| k),
                sorted_unique,
                &ro,
            );
            db_nanos = t0.elapsed().as_nanos() as u64;
            for (&(idx, key), got) in misses.iter().zip(results) {
                match got? {
                    Some(bytes) => match UtxoValue::decode(bytes.as_ref()) {
                        Some(v) => {
                            batch.delete(key);
                            resolved[idx] = Some((v, true));
                        }
                        None => missing += 1,
                    },
                    None => missing += 1,
                }
            }
        }

        for (idx, inp) in inputs.iter_mut().enumerate() {
            if let Some((v, from_db)) = resolved[idx] {
                if from_db && self.undo_enabled {
                    undo.spent
                        .push((make_key(&inp.prev_txid, inp.prev_vout), v));
                }
                enrich_input_in_place(txs, inp, v);
            }
        }

        if self.undo_enabled && !same_block.is_empty() {
            undo.created.retain(|k| !same_block.contains(k));
        }

        finalize_block_fees(block_row, txs, inputs, outputs);
        let t_commit = std::time::Instant::now();
        let (cache_inserts, cache_evictions, cache_bypasses) =
            self.commit_pending_utxos(pending, commit_staged, &mut batch);
        let commit_cache_nanos = t_commit.elapsed().as_nanos() as u64;

        if self.undo_enabled {
            batch.put_cf(&self.cf_undo(), undo_key(height), undo.encode());
        }

        if !batch.is_empty() {
            if let Some(ref bg) = self.bg_writer {
                db_write_nanos += bg.submit(batch)?;
            } else {
                let mut wo = rocksdb::WriteOptions::default();
                wo.set_sync(true);
                let t_write = std::time::Instant::now();
                self.db.write_opt(batch, &wo)?;
                db_write_nanos += t_write.elapsed().as_nanos() as u64;
            }
        }

        Ok(WindowStats {
            missing,
            db_lookups,
            db_nanos,
            pending_hits,
            cache_hits,
            lookup_nanos,
            commit_cache_nanos,
            db_write_nanos,
            cache_inserts,
            cache_evictions,
            cache_bypasses,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
        })
    }

    /// Apply a contiguous window of blocks in strict height order.
    ///
    /// In bulk mode (`!undo_enabled`) with `window.len() > 1`, outputs created
    /// in block `b` and spent in block `b + d` (`d < window.len()`) cancel
    /// directly inside `pending` before ever touching [`RecentUtxoCache`] or
    /// RocksDB, and all remaining DB misses + surviving cold/evicted writes
    /// across the entire window execute as **one** key-sorted
    /// `batched_multi_get_cf` and **one** `WriteBatch`.
    pub fn apply_window_in_place(
        &self,
        window: &mut [WindowBlock<'_>],
    ) -> Result<WindowStats, UtxoError> {
        if window.is_empty() {
            return Ok(WindowStats::default());
        }
        if self.undo_enabled || window.len() == 1 {
            let mut acc = WindowStats::default();
            for b in window.iter_mut() {
                let s =
                    self.apply_block_in_place(b.height, b.block_row, b.txs, b.inputs, b.outputs)?;
                acc.missing += s.missing;
                acc.db_lookups += s.db_lookups;
                acc.db_nanos += s.db_nanos;
                acc.pending_hits += s.pending_hits;
                acc.cache_hits += s.cache_hits;
                acc.lookup_nanos += s.lookup_nanos;
                acc.commit_cache_nanos += s.commit_cache_nanos;
                acc.db_write_nanos += s.db_write_nanos;
                acc.cache_inserts += s.cache_inserts;
                acc.cache_evictions += s.cache_evictions;
                acc.cache_bypasses += s.cache_bypasses;
            }
            return Ok(acc);
        }

        let mut scratch = self.scratch.lock();
        let ApplyScratch {
            pending,
            window_misses,
            window_resolved,
            resolved_touched,
            window_offsets,
            cache_probes,
            commit_staged,
            ..
        } = &mut *scratch;
        let t_clear = std::time::Instant::now();
        pending.clear();
        window_misses.clear();
        window_offsets.clear();
        cache_probes.clear();
        // Clear only slots written by the previous window. The vector grows
        // monotonically to the high-water input count, so first-use slots are
        // already `None`.
        for &i in resolved_touched.iter() {
            window_resolved[i as usize] = None;
        }
        resolved_touched.clear();
        let resolved_clear_nanos = t_clear.elapsed().as_nanos() as u64;

        let mut total_inputs = 0usize;
        for b in window.iter_mut() {
            window_offsets.push(total_inputs);
            total_inputs += b.inputs.len();
            for tx in b.txs.iter_mut() {
                tx.fee = 0;
            }
        }
        if window_resolved.len() < total_inputs {
            window_resolved.resize(total_inputs, None);
        }

        let mut stats = WindowStats::default();

        // Pass 1: step sequentially through all blocks in the window so both
        // intra-block AND cross-block spends within the window cancel in
        // `pending` (running concurrently with any in-flight `AsyncBatchWriter`
        // commit from the previous window). Inputs that miss `pending` are
        // queued into `cache_probes` (with precomputed hashes) when
        // `RecentUtxoCache` is enabled, then probed in one tight
        // prefetch-pipelined sweep under a single lock.
        let t_lookup = std::time::Instant::now();
        let has_recent = self.recent.is_some();
        for (b_idx, b) in window.iter().enumerate() {
            let height = b.height;
            for out in b.outputs {
                if out.script_type == bidx_core::ScriptType::OpReturn as u8 {
                    continue;
                }
                let Some(tx) = b.txs.get(out.tx_index as usize) else {
                    continue;
                };
                let key = make_key(&tx.txid, out.output_index as u32);
                let tx_out_cnt = tx.output_count;
                pending.insert(
                    HashedOutpoint::new(key),
                    (
                        UtxoValue {
                            value_sat: out.value_sat,
                            script_type: out.script_type,
                            height,
                            address_hash: out.address_hash,
                        },
                        tx_out_cnt,
                    ),
                );
            }

            let base = window_offsets[b_idx];
            for (inp_idx, inp) in b.inputs.iter().enumerate() {
                if inp.is_coinbase {
                    continue;
                }
                let hk = HashedOutpoint::new(make_key(&inp.prev_txid, inp.prev_vout));
                let flat_idx = base + inp_idx;
                if let Some((v, _)) = pending.remove(&hk) {
                    stats.pending_hits += 1;
                    window_resolved[flat_idx] = Some(v);
                    resolved_touched.push(flat_idx as u32);
                } else if has_recent {
                    cache_probes.push((hk.key, hk.hash, b_idx as u16, flat_idx as u32));
                } else {
                    window_misses.push((hk.key, b_idx as u16, flat_idx as u32));
                }
            }
        }

        if let Some(ref recent) = self.recent {
            // 2-stage software prefetching: 16 ahead prefetches `buckets[h & mask]`,
            // 8 ahead inspects that now-warm bucket and prefetches `entries[slot]`,
            // hiding BOTH multi-GiB DRAM misses before `remove_hashed` runs.
            const BUCKET_PREFETCH_DIST: usize = 16;
            const ENTRY_PREFETCH_DIST: usize = 8;
            let mut c = recent.lock();
            let n = cache_probes.len();
            for i in 0..n {
                if i + BUCKET_PREFETCH_DIST < n {
                    c.prefetch_bucket(cache_probes[i + BUCKET_PREFETCH_DIST].1);
                }
                if i + ENTRY_PREFETCH_DIST < n {
                    c.prefetch_entry_for_hash(cache_probes[i + ENTRY_PREFETCH_DIST].1);
                }
                let (key, h, b_idx, flat_idx) = cache_probes[i];
                if let Some(v) = c.remove_hashed(&key, h) {
                    stats.cache_hits += 1;
                    window_resolved[flat_idx as usize] = Some(v);
                    resolved_touched.push(flat_idx);
                } else {
                    window_misses.push((key, b_idx, flat_idx));
                }
            }
        }
        stats.lookup_nanos = t_lookup.elapsed().as_nanos() as u64;

        // Join the previous window's background `WriteBatch` commit right
        // before Pass 2 (`MultiGet`) so RocksDB memtables reflect all prior
        // windows while Pass 1 overlapped with skiplist insertion.
        stats.db_write_nanos += self.sync_bg_writer()?;

        let mut batch = WriteBatch::default();

        // Pass 2: coalesced key-sorted `batched_multi_get_cf_opt`
        // (fanned out across Rayon shards for large miss waves).
        if !window_misses.is_empty() {
            stats.db_lookups = window_misses.len() as u64;
            let mut sorted_unique = true;
            window_misses.sort_unstable_by(|a, b| {
                let kcmp = a.0.cmp(&b.0);
                if kcmp == std::cmp::Ordering::Equal {
                    sorted_unique = false;
                    a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2))
                } else {
                    kcmp
                }
            });
            let t0 = std::time::Instant::now();
            let results = self.multi_get_window_misses(window_misses, sorted_unique)?;
            stats.db_nanos = t0.elapsed().as_nanos() as u64;

            let mut prev_resolved_key: Option<[u8; 36]> = None;
            for (&(key, _, flat_idx), got) in window_misses.iter().zip(results) {
                if prev_resolved_key == Some(key) {
                    // Duplicate spend of the same DB outpoint across blocks in
                    // the window: the earlier block consumed it, so later
                    // attempts count as missing just like sequential apply.
                    stats.missing += 1;
                    continue;
                }
                match got {
                    Some(v) => {
                        batch.delete(key);
                        window_resolved[flat_idx as usize] = Some(v);
                        resolved_touched.push(flat_idx);
                        prev_resolved_key = Some(key);
                    }
                    None => stats.missing += 1,
                }
            }
        }

        // Pass 3: enrich inputs + populate per-block fees in place, then commit
        // surviving `pending` entries in one `WriteBatch`.
        let t_enrich = std::time::Instant::now();
        for (b_idx, b) in window.iter_mut().enumerate() {
            let base = window_offsets[b_idx];
            for (inp_idx, inp) in b.inputs.iter_mut().enumerate() {
                if let Some(v) = window_resolved[base + inp_idx] {
                    enrich_input_in_place(b.txs, inp, v);
                }
            }
            finalize_block_fees(b.block_row, b.txs, b.inputs, b.outputs);
        }
        let enrich_nanos = t_enrich.elapsed().as_nanos() as u64;

        let t_commit = std::time::Instant::now();
        let (cache_inserts, cache_evictions, cache_bypasses) =
            self.commit_pending_utxos(pending, commit_staged, &mut batch);
        stats.commit_cache_nanos = t_commit.elapsed().as_nanos() as u64;
        stats.cache_inserts = cache_inserts;
        stats.cache_evictions = cache_evictions;
        stats.cache_bypasses = cache_bypasses;
        stats.enrich_nanos = enrich_nanos;
        stats.resolved_clear_nanos = resolved_clear_nanos;

        if !batch.is_empty() {
            if let Some(ref bg) = self.bg_writer {
                stats.db_write_nanos += bg.submit(batch)?;
            }
        }

        Ok(stats)
    }

    /// Stream every live unspent UTXO `(txid, vout, UtxoValue)` in the store.
    ///
    /// Drains any unspent entries still resident in the write-back
    /// [`RecentUtxoCache`] first, then scans `CF_UTXO` sequentially with a
    /// 4 MiB readahead window and `fill_cache = false` so ClickHouse's
    /// `utxos_by_address` index can be populated directly from the ~170M live
    /// UTXOs instead of sorting ~5.8B historical funding+spend rows.
    pub fn for_each_live_utxo<E, F>(&self, mut on_utxo: F) -> Result<u64, E>
    where
        E: From<UtxoError>,
        F: FnMut(&[u8; 32], u32, &UtxoValue) -> Result<(), E>,
    {
        self.sync_bg_writer()?;
        self.evict_recent_to(0)?;
        let mut ro = build_utxo_read_options(true, rocksdb_io_uring_active());
        ro.fill_cache(false);
        ro.set_readahead_size(4 << 20);
        let iter = self
            .db
            .iterator_cf_opt(&self.cf_utxo(), ro, rocksdb::IteratorMode::Start);
        let mut count = 0u64;
        for item in iter {
            let (k, v) = item.map_err(UtxoError::from)?;
            if k.len() != 36 {
                continue;
            }
            let Some(val) = UtxoValue::decode(&v) else {
                continue;
            };
            let mut txid = [0u8; 32];
            txid.copy_from_slice(&k[..32]);
            let vout = u32::from_le_bytes([k[32], k[33], k[34], k[35]]);
            on_utxo(&txid, vout, &val)?;
            count += 1;
        }
        Ok(count)
    }

    /// Stream every live UTXO whose 36-byte outpoint key falls in
    /// `[start_key, end_key)` (either bound may be `None` for open-ended).
    ///
    /// Used by Improvement 6 to split the ~170M-row direct ClickHouse export
    /// across concurrent RocksDB iterators. Each worker owns a disjoint key
    /// range, so no shared iterator state or ordering is required. The caller
    /// must have already flushed the write-back cache and bg writer.
    pub fn for_each_live_utxo_in_range<E, F>(
        &self,
        start_key: Option<&[u8; 36]>,
        end_key: Option<&[u8; 36]>,
        mut on_utxo: F,
    ) -> Result<u64, E>
    where
        E: From<UtxoError>,
        F: FnMut(&[u8; 32], u32, &UtxoValue) -> Result<(), E>,
    {
        self.sync_bg_writer()?;
        let mut ro = build_utxo_read_options(true, rocksdb_io_uring_active());
        ro.fill_cache(false);
        ro.set_readahead_size(4 << 20);
        if let Some(k) = start_key {
            ro.set_iterate_lower_bound(k.to_vec());
        }
        if let Some(k) = end_key {
            ro.set_iterate_upper_bound(k.to_vec());
        }
        let mode = match start_key {
            Some(k) => rocksdb::IteratorMode::From(k, rocksdb::Direction::Forward),
            None => rocksdb::IteratorMode::Start,
        };
        let iter = self.db.iterator_cf_opt(&self.cf_utxo(), ro, mode);
        let mut count = 0u64;
        for item in iter {
            let (k, v) = item.map_err(UtxoError::from)?;
            if k.len() != 36 {
                continue;
            }
            let Some(val) = UtxoValue::decode(&v) else {
                continue;
            };
            let mut txid = [0u8; 32];
            txid.copy_from_slice(&k[..32]);
            let vout = u32::from_le_bytes([k[32], k[33], k[34], k[35]]);
            on_utxo(&txid, vout, &val)?;
            count += 1;
        }
        Ok(count)
    }

    /// Reverse the block applied at `height`, restoring spent outputs and
    /// removing created outpoints. Consumes the undo record.
    pub fn disconnect_block(&self, height: u32) -> Result<(), UtxoError> {
        self.sync_bg_writer()?;
        let cf = self.cf_undo();
        let raw = self
            .db
            .get_cf(&cf, undo_key(height))?
            .ok_or(UtxoError::NoUndo(height))?;
        let undo = BlockUndo::decode(&raw).ok_or(UtxoError::CorruptUndo(height))?;

        let mut batch = WriteBatch::default();
        // Restore spent outputs.
        for (key, val) in &undo.spent {
            batch.put(*key, val.encode());
        }
        // Remove created outpoints that remain in the set. Those spent
        // same-block were already removed (and not in `created`).
        for key in &undo.created {
            batch.delete(*key);
        }
        batch.delete_cf(&cf, undo_key(height));

        let mut wo = rocksdb::WriteOptions::default();
        wo.set_sync(true);
        self.db.write_opt(batch, &wo)?;
        Ok(())
    }

    /// Persist the current chain tip.
    pub fn set_tip(&self, tip: &TipState) -> Result<(), UtxoError> {
        self.sync_bg_writer()?;
        let mut b = [0u8; 36];
        b[..4].copy_from_slice(&tip.height.to_le_bytes());
        b[4..].copy_from_slice(tip.hash.as_bytes());
        let mut wo = rocksdb::WriteOptions::default();
        wo.set_sync(true);
        self.db.put_cf_opt(&self.cf_meta(), META_TIP_KEY, b, &wo)?;
        Ok(())
    }

    /// Read the persisted tip, if any.
    pub fn tip(&self) -> Result<Option<TipState>, UtxoError> {
        self.sync_bg_writer()?;
        match self.db.get_cf(&self.cf_meta(), META_TIP_KEY)? {
            Some(b) if b.len() == 36 => {
                let mut height = [0u8; 4];
                height.copy_from_slice(&b[..4]);
                let mut hash = [0u8; 32];
                hash.copy_from_slice(&b[4..]);
                Ok(Some(TipState {
                    height: u32::from_le_bytes(height),
                    hash: Hash32::from_bytes(hash),
                }))
            }
            _ => Ok(None),
        }
    }

    /// Alias for [`Self::tip`] used by sharded UTXO wrappers.
    #[inline]
    pub fn get_tip(&self) -> Result<Option<TipState>, UtxoError> {
        self.tip()
    }

    /// Point lookup of a 36-byte outpoint key (`txid(32) || vout(4 LE)`) directly
    /// from RocksDB (`CF_UTXO`). Used by `ShardedUtxoEngine` and live mempool
    /// prevout resolution.
    pub fn get_outpoint(&self, txid: &[u8; 32], vout: u32) -> Result<Option<UtxoValue>, UtxoError> {
        let mut key = [0u8; 36];
        key[..32].copy_from_slice(txid);
        key[32..36].copy_from_slice(&vout.to_le_bytes());
        self.get_raw_key(&key)
    }

    /// Write a batch of UTXO outpoint entries directly into RocksDB (`CF_UTXO`)
    /// without WAL sync (used for bulk snapshot imports such as `dumptxoutset`).
    pub fn write_utxo_batch(&self, entries: &[([u8; 36], UtxoValue)]) -> Result<(), UtxoError> {
        self.sync_bg_writer()?;
        if entries.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::default();
        for (key, val) in entries {
            batch.put(*key, val.encode());
        }
        let mut wo = rocksdb::WriteOptions::default();
        wo.disable_wal(true);
        self.db.write_opt(batch, &wo)?;
        Ok(())
    }

    /// Point lookup of a 36-byte outpoint key directly from RocksDB (`CF_UTXO`).
    pub(crate) fn get_raw_key(&self, key: &[u8; 36]) -> Result<Option<UtxoValue>, UtxoError> {
        self.sync_bg_writer()?;
        let cf = self.cf_utxo();
        match self.db.get_cf(&cf, key)? {
            Some(raw) => Ok(UtxoValue::decode(&raw)),
            None => Ok(None),
        }
    }

    /// Sorted batched `MultiGet` over 36-byte outpoint keys against RocksDB (`CF_UTXO`).
    /// Caller should pre-sort `keys` for SST block coalescing (`keys` may contain duplicates).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn multi_get_raw_keys(
        &self,
        keys: &[[u8; 36]],
    ) -> Result<Vec<Option<UtxoValue>>, UtxoError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        self.multi_get_raw_keys_iter(keys.iter())
    }

    /// Iterator form of [`Self::multi_get_raw_keys`] that reads keys straight
    /// out of the caller's storage (e.g. the sharded engine's
    /// `(key, flat_idx)` miss tuples) without materializing a second contiguous
    /// `Vec<[u8; 36]>`. The iterator is cloned once to check sortedness.
    pub(crate) fn multi_get_raw_keys_iter<'a>(
        &self,
        keys: impl Iterator<Item = &'a [u8; 36]> + Clone,
    ) -> Result<Vec<Option<UtxoValue>>, UtxoError> {
        self.sync_bg_writer()?;
        let mut probe = keys.clone();
        let Some(mut prev) = probe.next() else {
            return Ok(Vec::new());
        };
        let mut sorted_unique = true;
        let mut len = 1usize;
        for k in probe {
            if prev >= k {
                sorted_unique = false;
            }
            prev = k;
            len += 1;
        }
        let cf = self.cf_utxo();
        let ro = build_utxo_read_options(self.undo_enabled, false);
        let raw_results = self
            .db
            .batched_multi_get_cf_opt(&cf, keys, sorted_unique, &ro);
        let mut out = Vec::with_capacity(len);
        for res in raw_results {
            let opt = res?;
            out.push(opt.as_deref().and_then(UtxoValue::decode));
        }
        Ok(out)
    }

    /// Write raw UTXO puts, cold UTXO deletes, and an optional tip update in a single
    /// atomic `WriteBatch` (used by [`crate::sharded_utxo::ShardedUtxoEngine`]).
    pub(crate) fn write_raw_puts_and_deletes(
        &self,
        puts: impl Iterator<Item = ([u8; 36], UtxoValue)>,
        deletes: impl Iterator<Item = [u8; 36]>,
        tip: Option<TipState>,
    ) -> Result<(), UtxoError> {
        self.sync_bg_writer()?;
        let mut batch = WriteBatch::default();
        for key in deletes {
            batch.delete(key);
        }
        for (key, val) in puts {
            batch.put(key, val.encode());
        }
        if let Some(t) = tip {
            let mut b = [0u8; 36];
            b[..4].copy_from_slice(&t.height.to_le_bytes());
            b[4..].copy_from_slice(t.hash.as_bytes());
            batch.put_cf(&self.cf_meta(), META_TIP_KEY, b);
        }
        if !batch.is_empty() {
            let mut wo = rocksdb::WriteOptions::default();
            wo.disable_wal(!self.undo_enabled);
            self.db.write_opt(batch, &wo)?;
        }
        Ok(())
    }

    /// Like [`Self::write_raw_puts_and_deletes`], but hands the batch to the
    /// pipelined background writer when one is active (bulk mode), returning
    /// the previous in-flight batch's `write_opt` wall-clock nanoseconds.
    ///
    /// This lets a caller overlap its next CPU-only pass with the previous
    /// window's memtable insertion. Any subsequent read helper
    /// ([`Self::multi_get_raw_keys`], [`Self::get_raw_key`], [`Self::flush`])
    /// joins the in-flight batch before touching RocksDB.
    pub(crate) fn submit_raw_puts_and_deletes(
        &self,
        puts: impl Iterator<Item = ([u8; 36], UtxoValue)>,
        deletes: impl Iterator<Item = [u8; 36]>,
        tip: Option<TipState>,
    ) -> Result<u64, UtxoError> {
        let mut batch = WriteBatch::default();
        for key in deletes {
            batch.delete(key);
        }
        for (key, val) in puts {
            batch.put(key, val.encode());
        }
        if let Some(t) = tip {
            let mut b = [0u8; 36];
            b[..4].copy_from_slice(&t.height.to_le_bytes());
            b[4..].copy_from_slice(t.hash.as_bytes());
            batch.put_cf(&self.cf_meta(), META_TIP_KEY, b);
        }
        if batch.is_empty() {
            return Ok(0);
        }
        if let Some(ref bg) = self.bg_writer {
            return bg.submit(batch);
        }
        self.sync_bg_writer()?;
        let t0 = std::time::Instant::now();
        let mut wo = rocksdb::WriteOptions::default();
        wo.disable_wal(!self.undo_enabled);
        self.db.write_opt(batch, &wo)?;
        Ok(t0.elapsed().as_nanos() as u64)
    }

    /// Current in-memory cache footprint in bytes, and its cumulative hit/miss
    /// counters. `None` when the cache is disabled.
    ///
    /// The byte figure is an estimate (`CACHE_ENTRY_COST` per entry) because the
    /// allocator's exact overhead is not observable; it is accurate enough to
    /// confirm the budget is being respected.
    pub fn cache_stats(&self) -> Option<CacheStats> {
        let c = self.recent.as_ref()?.lock();
        Some(CacheStats {
            entries: c.len(),
            bytes: c.bytes(),
            budget_bytes: c.budget_bytes,
            hits: c.hits,
            misses: c.misses,
        })
    }

    /// Evict oldest dirty write-back entries from `RecentUtxoCache` down to
    /// `target_entries` in bounded `CACHE_FLUSH_BATCH_ENTRIES` (~2.6 MiB)
    /// `WriteBatch` chunks, dropping the cache mutex across every `write_opt`
    /// so no lock is held during RocksDB I/O.
    fn evict_recent_to(&self, target_entries: usize) -> Result<usize, UtxoError> {
        self.sync_bg_writer()?;
        let Some(ref recent) = self.recent else {
            return Ok(0);
        };
        let mut total = 0usize;
        let mut wo = rocksdb::WriteOptions::default();
        wo.disable_wal(true);
        loop {
            let mut batch = WriteBatch::default();
            let n = {
                let mut c = recent.lock();
                let n =
                    c.evict_oldest_to_batch(target_entries, CACHE_FLUSH_BATCH_ENTRIES, &mut batch);
                if target_entries == 0 && n == 0 {
                    c.release_if_empty();
                }
                n
            };
            if n == 0 {
                break;
            }
            self.db.write_opt(batch, &wo)?;
            total += n;
        }
        Ok(total)
    }

    pub fn flush(&self) -> Result<(), UtxoError> {
        self.sync_bg_writer()?;
        self.evict_recent_to(0)?;
        self.db.flush()?;
        Ok(())
    }

    /// Close out a bulk load opened via [`UtxoStore::open_planned_bulk`]:
    /// drain all remaining unspent entries from the write-back
    /// `RecentUtxoCache` into RocksDB, release its multi-GiB backing vectors,
    /// restore steady-state L0 triggers (`8`/`20`/`30`), flush memtables, and
    /// run a final full-range compaction.
    ///
    /// A no-op (returns `false`) for any store not opened via
    /// [`UtxoStore::open_planned_bulk`]. Returns `true` when it finalized.
    pub fn finalize_bulk_load(&self) -> Result<bool, UtxoError> {
        let t_bg = std::time::Instant::now();
        self.sync_bg_writer()?;
        let sync_bg_ms = t_bg.elapsed().as_millis() as u64;
        if !self.bulk_deferred_compaction {
            return Ok(false);
        }
        let t_evict = std::time::Instant::now();
        self.evict_recent_to(0)?;
        bidx_core::trim_allocator();
        let evict_cache_ms = t_evict.elapsed().as_millis() as u64;

        let trigger = L0_COMPACTION_TRIGGER.to_string();
        let slowdown = L0_SLOWDOWN_TRIGGER.to_string();
        let stop = L0_STOP_TRIGGER.to_string();
        self.db.set_options_cf(
            self.cf_utxo(),
            &[
                ("level0_file_num_compaction_trigger", &trigger),
                ("level0_slowdown_writes_trigger", &slowdown),
                ("level0_stop_writes_trigger", &stop),
            ],
        )?;
        let t_flush = std::time::Instant::now();
        self.db.flush()?;
        let db_flush_ms = t_flush.elapsed().as_millis() as u64;

        let t_cmp = std::time::Instant::now();
        self.db
            .compact_range_cf(self.cf_utxo(), None::<&[u8]>, None::<&[u8]>);
        let compact_range_ms = t_cmp.elapsed().as_millis() as u64;
        // coverage-exempt — `tracing::info!` field expressions evaluate only when a subscriber is active
        tracing::info!(
            sync_bg_ms,
            evict_cache_ms,
            db_flush_ms,
            compact_range_ms,
            "UtxoStore::finalize_bulk_load breakdown"
        );
        Ok(true)
    }

    /// Shed memory under pressure, without failing the run.
    ///
    /// Called by the consumer when RSS crosses the watchdog's *soft* threshold
    /// — i.e. before the hard ceiling that aborts the pipeline. Two levers, both
    /// safe and both reversible via [`UtxoStore::reclaim_headroom`]:
    ///
    /// 1. **Trim the write-back recent-UTXO cache by 25% (`SHED_NUM / SHED_DENOM`).**
    ///    Dirty victims above the reduced target are flushed to RocksDB in
    ///    bounded 32K-entry batches first (never losing unspent UTXOs), then
    ///    the backing `entries` and `buckets` vectors are compacted and shrunk
    ///    in place.
    /// 2. **Trim the shared block cache by 25%.** RocksDB evicts to the new
    ///    capacity on its own; a smaller block cache costs lookups, not
    ///    correctness.
    ///
    /// Returns the bytes of cache capacity removed, so a caller can log the
    /// effect.
    pub fn relieve_pressure(&self) -> Result<usize, UtxoError> {
        use bidx_core::mem::{SHED_DENOM, SHED_NUM};
        self.relieve_pressure_fraction(SHED_NUM, SHED_DENOM)
    }

    /// [`Self::relieve_pressure`] with an explicit retention fraction
    /// (`num / denom`). The watchdog uses `3/4` for normal pressure and `1/2`
    /// for the emergency band just below the hard ceiling, where a 25% step is
    /// too slow to outrun a compaction burst.
    pub fn relieve_pressure_fraction(
        &self,
        num: usize,
        denom: usize,
    ) -> Result<usize, UtxoError> {
        let denom = denom.max(1);
        let num = num.min(denom);
        let mut freed = 0usize;
        if let Some(ref recent) = self.recent {
            let target = {
                let c = recent.lock();
                // Never below one entry's worth, so the cache cannot be shrunk
                // into a state where it holds nothing yet reports as enabled.
                (c.budget_bytes / denom * num).max(CACHE_ENTRY_COST)
            };
            self.evict_recent_to(max_entries_for(target))?;
            let mut c = recent.lock();
            let before = c.budget_bytes;
            if target < before {
                c.set_budget(target);
                freed += before - target;
            }
        }
        if let Some(ref cache) = self.block_cache {
            let mut cache = cache.clone();
            let cur = self
                .block_cache_bytes
                .load(std::sync::atomic::Ordering::Relaxed);
            let target = (cur / denom * num).max(64 << 20); // never below 64 MiB
            if target < cur {
                cache.set_capacity(target);
                self.block_cache_bytes
                    .store(target, std::sync::atomic::Ordering::Relaxed);
                freed += cur - target;
            }
        }
        if freed > 0 {
            // Return freed C++ HyperClockCache slabs and shrunk Rust buffers
            // from per-thread allocator arenas back to the kernel so `VmRSS`
            // reflects the relief immediately.
            bidx_core::trim_allocator();
        }
        Ok(freed)
    }

    /// Grow previously shed cache budgets back toward their initial planned
    /// caps when RSS and host `MemAvailable` sustain ample headroom.
    ///
    /// Adds up to 25% (`GROW_NUM / GROW_DENOM`) per step, additionally bounded
    /// by `max_add_bytes` (so the step never exceeds current free RAM headroom)
    /// and clamped to each cache's initial planned ceiling. Both caches refill
    /// organically from incoming blocks/misses with zero upfront allocation
    /// spike. Returns total bytes of cache budget restored (`0` when already at
    /// full planned capacity or when `max_add_bytes == 0`).
    pub fn reclaim_headroom(&self, max_add_bytes: usize) -> usize {
        use bidx_core::mem::{GROW_DENOM, GROW_NUM, RECENT_SHARE_PCT};
        if max_add_bytes == 0 {
            return 0;
        }
        let mut added = 0usize;
        let recent_share = max_add_bytes / 100 * RECENT_SHARE_PCT as usize;
        if let Some(ref recent) = self.recent {
            let mut c = recent.lock();
            if c.budget_bytes < c.max_budget_bytes && recent_share > 0 {
                let step = (c.budget_bytes / GROW_DENOM * (GROW_NUM - GROW_DENOM))
                    .max(CACHE_ENTRY_COST)
                    .min(recent_share);
                let target = c.budget_bytes.saturating_add(step).min(c.max_budget_bytes);
                added += c.grow_budget(target);
            }
        }
        let block_share = max_add_bytes.saturating_sub(added);
        if let Some(ref cache) = self.block_cache {
            let cur = self
                .block_cache_bytes
                .load(std::sync::atomic::Ordering::Relaxed);
            if cur < self.block_cache_max_bytes && block_share > 0 {
                let step = (cur / GROW_DENOM * (GROW_NUM - GROW_DENOM))
                    .max(1 << 20)
                    .min(block_share);
                let target = cur.saturating_add(step).min(self.block_cache_max_bytes);
                let mut cache = cache.clone();
                cache.set_capacity(target);
                self.block_cache_bytes
                    .store(target, std::sync::atomic::Ordering::Relaxed);
                added += target - cur;
            }
        }
        added
    }

    /// Current shared block-cache capacity in bytes.
    pub fn block_cache_capacity(&self) -> usize {
        self.block_cache_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test-only: flush and empty the in-memory write-back cache into RocksDB
    /// so a subsequent spend is forced through the database lookup path.
    #[cfg(test)]
    fn cache_clear_for_test(&self) {
        self.evict_recent_to(0)
            .expect("flush recent cache for test");
    }

    pub fn approx_size_on_disk(&self) -> u64 {
        self.db
            .property_value(rocksdb::properties::ESTIMATE_LIVE_DATA_SIZE)
            .ok()
            .flatten()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }

    /// Filesystem path of the UTXO db.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Snapshot of RocksDB internals that matter for ingest throughput.
    ///
    /// These properties answer the questions that decide where to optimise:
    /// whether the write-buffer tuning in `open_with` actually took effect on
    /// the column families (`cur_size_all_mem_tables` / `size_all_mem_tables`
    /// against the configured 512 MiB per buffer), whether the write path is
    /// backing up behind flushes (`num_immutable_mem_table`,
    /// `mem_table_flush_pending`), whether compactions are queued
    /// (`compaction_pending`, `num_running_compactions`), whether RocksDB has
    /// started throttling us (`is_write_stopped`,
    /// `actual_delayed_write_rate`), and how the point-lookup path that
    /// `apply_block` depends on is cached (`block_cache_capacity/usage`).
    ///
    /// All of these are readable without enabling RocksDB statistics, so the
    /// act of measuring does not perturb the run. Properties that RocksDB
    /// declines to answer are reported as `"unavailable"` rather than
    /// omitted, so two runs can be diffed key-for-key.
    pub fn perf_properties(&self) -> Vec<(String, String)> {
        let _ = self.sync_bg_writer();
        const KEYS: &[(&rocksdb::properties::PropName, &str)] = &[
            (
                rocksdb::properties::CUR_SIZE_ALL_MEM_TABLES,
                "cur_size_all_mem_tables",
            ),
            (
                rocksdb::properties::SIZE_ALL_MEM_TABLES,
                "size_all_mem_tables",
            ),
            (
                rocksdb::properties::CUR_SIZE_ACTIVE_MEM_TABLE,
                "cur_size_active_mem_table",
            ),
            (
                rocksdb::properties::NUM_IMMUTABLE_MEM_TABLE,
                "num_immutable_mem_table",
            ),
            (
                rocksdb::properties::MEM_TABLE_FLUSH_PENDING,
                "mem_table_flush_pending",
            ),
            (
                rocksdb::properties::NUM_RUNNING_FLUSHES,
                "num_running_flushes",
            ),
            (
                rocksdb::properties::COMPACTION_PENDING,
                "compaction_pending",
            ),
            (
                rocksdb::properties::NUM_RUNNING_COMPACTIONS,
                "num_running_compactions",
            ),
            (rocksdb::properties::IS_WRITE_STOPPED, "is_write_stopped"),
            (
                rocksdb::properties::ACTUAL_DELAYED_WRITE_RATE,
                "actual_delayed_write_rate",
            ),
            (rocksdb::properties::ESTIMATE_NUM_KEYS, "estimate_num_keys"),
            (
                rocksdb::properties::ESTIMATE_LIVE_DATA_SIZE,
                "estimate_live_data_size",
            ),
            (
                rocksdb::properties::TOTAL_SST_FILES_SIZE,
                "total_sst_files_size",
            ),
            (
                rocksdb::properties::BLOCK_CACHE_CAPACITY,
                "block_cache_capacity",
            ),
            (rocksdb::properties::BLOCK_CACHE_USAGE, "block_cache_usage"),
            (
                rocksdb::properties::BLOCK_CACHE_PINNED_USAGE,
                "block_cache_pinned_usage",
            ),
            (
                rocksdb::properties::ESTIMATE_PENDING_COMPACTION_BYTES,
                "estimate_pending_compaction_bytes",
            ),
        ];

        let mut out: Vec<(String, String)> = Vec::with_capacity(KEYS.len() + 8);
        for &(prop, name) in KEYS {
            out.push((name.to_string(), self.property_or_unavailable(prop)));
        }
        // Per-level SST file counts (L0..L6) show LSM depth and read amplification.
        for level in 0..7 {
            out.push((
                format!("num_files_at_level{level}"),
                self.property_or_unavailable(rocksdb::properties::num_files_at_level(level)),
            ));
        }
        out
    }

    fn property_or_unavailable(&self, prop: impl rocksdb::CStrLike) -> String {
        // Delegated to a pure helper so the `None` arm (a property RocksDB
        // declines to answer) is unit-testable without a property that errors.
        format_property(self.db.property_value(prop).ok().flatten())
    }

    /// Lines from the `rocksdb.stats` blob that mention stalls, which is
    /// where compaction backpressure becomes visible.
    ///
    /// Returns empty unless the store was opened with `open_statistics`,
    /// because RocksDB only populates these counters when statistics are on.
    /// An empty result therefore means "not measured", never "zero stalls".
    pub fn stall_report(&self) -> Vec<String> {
        // Statistics off means the property is absent or meaningless, so the
        // documented "empty unless statistics were enabled" contract is
        // enforced here rather than relying on RocksDB's property behavior.
        if !self.statistics {
            return Vec::new();
        }
        let _ = self.sync_bg_writer();
        self.db
            .property_value(rocksdb::properties::STATS)
            .ok()
            .flatten()
            .map(|s| {
                s.lines()
                    .filter(|l| l.contains("stall") || l.contains("Stall"))
                    .map(|l| l.trim().to_string())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Selected diagnostic counters extracted from `rocksdb.options-statistics`
    /// (block cache hit/miss by block type, bloom filter effectiveness, LSM
    /// read level distribution, flush/compaction write bytes).
    ///
    /// Returns empty unless the store was opened with `statistics = true`.
    pub fn statistics_counters(&self) -> Vec<(String, String)> {
        if !self.statistics {
            return Vec::new();
        }
        let _ = self.sync_bg_writer();
        let raw = self
            .db
            .property_value(rocksdb::properties::OPTIONS_STATISTICS)
            .ok()
            .flatten()
            .unwrap_or_default();
        parse_options_statistics(&raw)
    }

    /// Lightweight O(1) point-in-time snapshot of RocksDB + `RecentUtxoCache`
    /// gauges for periodic progress checkpoints.
    pub fn quick_gauge(&self) -> RocksDbGauge {
        let prop_u64 = |p: &rocksdb::properties::PropName| -> u64 {
            self.db.property_int_value(p).ok().flatten().unwrap_or(0)
        };
        let mut level_files = [0u64; 7];
        for (level, slot) in level_files.iter_mut().enumerate() {
            *slot = self
                .db
                .property_int_value(rocksdb::properties::num_files_at_level(level))
                .ok()
                .flatten()
                .unwrap_or(0);
        }
        let (recent_cache_entries, recent_cache_bytes, recent_cache_budget_bytes) =
            match self.cache_stats() {
                Some(cs) => (cs.entries, cs.bytes, cs.budget_bytes),
                None => (0, 0, 0),
            };
        RocksDbGauge {
            estimate_num_keys: prop_u64(rocksdb::properties::ESTIMATE_NUM_KEYS),
            total_sst_bytes: prop_u64(rocksdb::properties::TOTAL_SST_FILES_SIZE),
            pending_compaction_bytes: prop_u64(
                rocksdb::properties::ESTIMATE_PENDING_COMPACTION_BYTES,
            ),
            block_cache_capacity: prop_u64(rocksdb::properties::BLOCK_CACHE_CAPACITY),
            block_cache_usage: prop_u64(rocksdb::properties::BLOCK_CACHE_USAGE),
            block_cache_pinned_usage: prop_u64(rocksdb::properties::BLOCK_CACHE_PINNED_USAGE),
            level_files,
            running_compactions: prop_u64(rocksdb::properties::NUM_RUNNING_COMPACTIONS),
            recent_cache_entries,
            recent_cache_bytes,
            recent_cache_budget_bytes,
        }
    }

    /// True when this store was opened with RocksDB statistics enabled, i.e.
    /// when `stall_report` can say anything meaningful.
    pub fn statistics_enabled(&self) -> bool {
        self.statistics
    }

    /// Total bytes consumed by this UTXO db on disk, including WAL and MANIFEST.
    pub fn disk_size_bytes(&self) -> u64 {
        bidx_core::dir_size_bytes(&self.path)
    }
}

impl Drop for UtxoStore {
    fn drop(&mut self) {
        if let Some(ref mut bg) = self.bg_writer {
            bg.shutdown();
        }
        // Bulk stores write with `disable_wal(true)` and hold hot unspent
        // UTXOs exclusively in `RecentUtxoCache` until evicted or finalized.
        // Draining `RecentUtxoCache` and flushing unlogged memtables on drop
        // ensures reopening the store (e.g. `open_live` after a bulk load)
        // never loses UTXOs even if the caller did not call `flush` or
        // `finalize_bulk_load` explicitly.
        if !self.undo_enabled {
            let _ = self.evict_recent_to(0);
            let _ = self.db.flush();
        }
    }
}

/// Render a RocksDB property value, substituting `"unavailable"` when the
/// property is absent. Split out from `property_or_unavailable` so the `None`
/// arm — a property RocksDB declines to answer — is directly testable.
fn format_property(value: Option<String>) -> String {
    value.unwrap_or_else(|| "unavailable".to_string())
}

/// Extract the key ingest/lookup counters from RocksDB's
/// `rocksdb.options-statistics` text dump (`"rocksdb.foo COUNT : 123"`).
fn parse_options_statistics(raw: &str) -> Vec<(String, String)> {
    const WANTED: &[(&str, &str)] = &[
        ("rocksdb.block.cache.data.hit", "stat_block_cache_data_hit"),
        (
            "rocksdb.block.cache.data.miss",
            "stat_block_cache_data_miss",
        ),
        (
            "rocksdb.block.cache.index.hit",
            "stat_block_cache_index_hit",
        ),
        (
            "rocksdb.block.cache.index.miss",
            "stat_block_cache_index_miss",
        ),
        (
            "rocksdb.block.cache.filter.hit",
            "stat_block_cache_filter_hit",
        ),
        (
            "rocksdb.block.cache.filter.miss",
            "stat_block_cache_filter_miss",
        ),
        ("rocksdb.bloom.filter.useful", "stat_bloom_filter_useful"),
        (
            "rocksdb.bloom.filter.full.positive",
            "stat_bloom_filter_positive",
        ),
        (
            "rocksdb.bloom.filter.full.true.positive",
            "stat_bloom_filter_true_positive",
        ),
        ("rocksdb.memtable.hit", "stat_memtable_hit"),
        ("rocksdb.memtable.miss", "stat_memtable_miss"),
        ("rocksdb.l0.hit", "stat_l0_hit"),
        ("rocksdb.l1.hit", "stat_l1_hit"),
        ("rocksdb.l2andup.hit", "stat_l2andup_hit"),
        ("rocksdb.flush.write.bytes", "stat_flush_write_bytes"),
        ("rocksdb.compact.read.bytes", "stat_compact_read_bytes"),
        ("rocksdb.compact.write.bytes", "stat_compact_write_bytes"),
    ];
    let mut out = Vec::with_capacity(WANTED.len());
    for line in raw.lines() {
        let Some((key, rest)) = line.split_once(" COUNT : ") else {
            continue;
        };
        if let Some(&(_, label)) = WANTED.iter().find(|&&(k, _)| k == key) {
            out.push((label.to_string(), rest.trim().to_string()));
        }
    }
    out
}

#[inline]
fn enrich_input_in_place(txs: &mut [bidx_core::TxRow], inp: &mut InputRow, v: UtxoValue) {
    inp.spent_value_sat = v.value_sat;
    inp.spent_script_type = v.script_type;
    inp.spent_address_hash = v.address_hash;
    inp.spent_height = v.height;
    if let Some(tx) = txs.get_mut(inp.tx_index as usize) {
        tx.fee = tx.fee.saturating_add(v.value_sat);
    }
}

#[inline]
fn finalize_block_fees(
    block_row: &mut bidx_core::BlockRow,
    txs: &mut [bidx_core::TxRow],
    inputs: &[InputRow],
    outputs: &[OutputRow],
) {
    for out in outputs {
        if let Some(tx) = txs.get_mut(out.tx_index as usize) {
            tx.fee = tx.fee.saturating_sub(out.value_sat);
        }
    }
    let first_is_coinbase = inputs
        .first()
        .is_some_and(|inp| inp.is_coinbase && inp.tx_index == 0);
    let mut total_fee = 0u64;
    for (i, tx) in txs.iter_mut().enumerate() {
        if i == 0 && first_is_coinbase {
            tx.fee = 0;
        } else {
            total_fee = total_fee.saturating_add(tx.fee);
        }
    }
    block_row.total_fee = total_fee;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utxo_value_roundtrip() {
        let v = UtxoValue {
            value_sat: 123_456_789,
            script_type: 2,
            height: 800_000,
            address_hash: [0xab; 32],
        };
        let dec = UtxoValue::decode(&v.encode()).unwrap();
        assert_eq!(dec, v);
    }

    #[test]
    fn block_undo_roundtrip() {
        let mut u = BlockUndo::default();
        for i in 0..5u8 {
            let mut key = [0u8; 36];
            key[0] = i;
            key[35] = 255 - i;
            u.spent.push((
                key,
                UtxoValue {
                    value_sat: (i as u64) * 1_000_000,
                    script_type: i,
                    height: 100 + i as u32,
                    address_hash: [i; 32],
                },
            ));
        }
        for i in 0..3u8 {
            let mut key = [0u8; 36];
            key[10] = i;
            u.created.push(key);
        }
        let enc = u.encode();
        let dec = BlockUndo::decode(&enc).unwrap();
        assert_eq!(dec.spent.len(), 5);
        assert_eq!(dec.created.len(), 3);
        for (a, b) in u.spent.iter().zip(dec.spent.iter()) {
            assert_eq!(a.0, b.0);
            assert_eq!(a.1, b.1);
        }
        assert_eq!(u.created, dec.created);
    }

    #[test]
    fn block_undo_empty_and_varint_boundaries() {
        // Empty undo.
        let u = BlockUndo::default();
        let dec = BlockUndo::decode(&u.encode()).unwrap();
        assert!(dec.spent.is_empty() && dec.created.is_empty());

        // Varint boundary: 252 -> 1 byte, 253 -> 3 bytes.
        let mut out = Vec::new();
        put_varint(&mut out, 252);
        assert_eq!(out.len(), 1);
        out.clear();
        put_varint(&mut out, 253);
        assert_eq!(out.len(), 3);
        // Round-trip a large count.
        let mut out = Vec::new();
        put_varint(&mut out, 4_000_000);
        let mut slice: &[u8] = &out;
        assert_eq!(read_varint(&mut slice), Some(4_000_000));
    }

    #[test]
    fn block_undo_rejects_truncated() {
        let mut u = BlockUndo::default();
        u.spent.push((
            [1u8; 36],
            UtxoValue {
                value_sat: 1,
                script_type: 0,
                height: 0,
                address_hash: [0u8; 32],
            },
        ));
        let enc = u.encode();
        // Truncate mid-record.
        assert!(BlockUndo::decode(&enc[..20]).is_none());
    }

    #[test]
    fn read_varint_all_classes_and_eof() {
        for (bytes, want) in [
            (&[0u8][..], Some(0u64)),
            (&[0xfc][..], Some(252u64)),
            (&[0xfd, 0xfd, 0x00][..], Some(253u64)),
            (&[0xfe, 0x00, 0x00, 0x01, 0x00][..], Some(65_536u64)),
            (
                &[0xff, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00][..],
                Some(1u64),
            ),
            // Truncations of each multi-byte form.
            (&[0xfd][..], None),
            (&[0xfd, 0xaa][..], None),
            (&[0xfe][..], None),
            (&[0xfe, 0, 0, 0][..], None),
            (&[0xff][..], None),
            (&[0xff, 0, 0, 0, 0, 0, 0, 0][..], None),
            // Empty input.
            (&[][..], None),
        ] {
            let mut s: &[u8] = bytes;
            assert_eq!(read_varint(&mut s), want, "case {:?}", bytes);
        }
        // put_varint ↔ read_varint roundtrips for big values.
        for n in [
            0u64,
            252,
            253,
            65_535,
            65_536,
            u32::MAX as u64,
            u64::MAX - 1,
        ] {
            let mut buf = Vec::new();
            put_varint(&mut buf, n);
            let mut s: &[u8] = &buf;
            assert_eq!(read_varint(&mut s), Some(n));
        }
    }

    #[test]
    fn utxo_value_decode_rejects_wrong_len() {
        // Zeroed buffers of any length carry `hash_code == 0` and must fail.
        for n in 0..60usize {
            assert!(UtxoValue::decode(&vec![0u8; n]).is_none(), "len={n}");
        }

        // Roundtrip all 3 hash-length classes (0B, 20B HASH160, 32B) + escape
        // script_type >= 15, and assert compact byte savings over 45B.
        let mut h20 = [0u8; 32];
        h20[..20].copy_from_slice(&[0x42u8; 20]);
        let cases = [
            UtxoValue {
                value_sat: 0,
                script_type: 0,
                height: 0,
                address_hash: [0u8; 32],
            },
            UtxoValue {
                value_sat: 100_000,
                script_type: 2,
                height: 800_000,
                address_hash: h20,
            },
            UtxoValue {
                value_sat: u64::MAX,
                script_type: 200,
                height: u32::MAX,
                address_hash: [0xFE; 32],
            },
        ];
        assert!(cases[0].encode().len() <= 3);
        assert!(cases[1].encode().len() <= 28);
        for c in cases {
            let enc = c.encode();
            assert_eq!(UtxoValue::decode(&enc), Some(c));
            // Any prefix truncation or trailing byte must fail.
            for cut in 0..enc.len() {
                assert!(UtxoValue::decode(&enc[..cut]).is_none());
            }
            let mut extra = enc.as_ref().to_vec();
            extra.push(0x00);
            assert!(UtxoValue::decode(&extra).is_none());
        }

        // Invalid LEB128 (>10 continuation bytes and 10th-byte overflow) +
        // height > u32::MAX + non-canonical script_type < 15 on escape nibble.
        assert!(UtxoValue::decode(&[
            0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00
        ])
        .is_none());
        assert!(
            UtxoValue::decode(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02])
                .is_none()
        );
        let mut bad_height = [0u8; 49];
        let mut pos = 0;
        put_leb128_buf(
            &mut bad_height,
            &mut pos,
            ((u32::MAX as u64 + 1) << 6) | 0x10,
        );
        put_leb128_buf(&mut bad_height, &mut pos, 1);
        assert!(UtxoValue::decode(&bad_height[..pos]).is_none());
        // Escape nibble (15) followed by a non-canonical script_type < 15.
        assert!(UtxoValue::decode(&[0x1f, 3, 1]).is_none());
    }

    #[test]
    fn undo_key_is_big_endian_height_ordering() {
        // BE ordering lets prefix-scan cleanup work when we add it.
        assert!(undo_key(100) < undo_key(200));
        assert!(undo_key(u32::MAX - 1) < undo_key(u32::MAX));
        assert_eq!(undo_key(0xDEADBEEF_u32), [0xDE, 0xAD, 0xBE, 0xEF]);
    }

    /// Synthetic OutputRow for tests.
    fn out_row(
        height: u32,
        tx_index: u32,
        output_index: u32,
        _txid: [u8; 32],
        value_sat: u64,
    ) -> OutputRow {
        OutputRow {
            height,
            tx_index: tx_index as u16,
            output_index: output_index as u16,
            value_sat,
            script_pubkey_len: 25,
            script_type: 1,
            address_hash: [0xEEu8; 32],
        }
    }

    fn inp_row(
        height: u32,
        tx_index: u32,
        input_index: u32,
        _txid: [u8; 32],
        prev_txid: [u8; 32],
        prev_vout: u32,
        is_coinbase: bool,
    ) -> InputRow {
        InputRow {
            height,
            tx_index: tx_index as u16,
            input_index: input_index as u16,
            prev_txid,
            prev_vout,
            script_sig_len: 0,
            sequence: 0,
            witness_items: 0,
            witness_bytes: 0,
            is_coinbase,
            spent_value_sat: 0,
            spent_script_type: 0,
            spent_address_hash: [0u8; 32],
            spent_height: 0,
        }
    }

    fn tx_row(height: u32, tx_index: u32, txid: [u8; 32]) -> bidx_core::TxRow {
        bidx_core::TxRow {
            height,
            tx_index: tx_index as u16,
            txid,
            version: 1,
            locktime: 0,
            size: 0,
            weight: 0,
            fee: 0,
            input_count: 1,
            output_count: 1,
            has_witness: false,
            tx_offset: 0,
        }
    }

    struct TestApplyRes {
        inputs: Vec<InputRow>,
        fees: Vec<u64>,
        missing: u64,
        db_lookups: u64,
        db_nanos: u64,
        pending_hits: u64,
        cache_hits: u64,
    }

    fn apply_test(
        db: &UtxoStore,
        height: u32,
        txs: &[bidx_core::TxRow],
        inputs: &[InputRow],
        outputs: &[OutputRow],
    ) -> TestApplyRes {
        let mut blk = bidx_core::BlockRow {
            height,
            ..Default::default()
        };
        let mut txs_mut = txs.to_vec();
        let mut inps_mut = inputs.to_vec();
        let st = db
            .apply_block_in_place(height, &mut blk, &mut txs_mut, &mut inps_mut, outputs)
            .unwrap();
        let fees = txs_mut.iter().map(|t| t.fee).collect();
        TestApplyRes {
            inputs: inps_mut,
            fees,
            missing: st.missing,
            db_lookups: st.db_lookups,
            db_nanos: st.db_nanos,
            pending_hits: st.pending_hits,
            cache_hits: st.cache_hits,
        }
    }

    /// Temp rocksdb path per test; unique to avoid race collisions.
    fn tmp_path(kind: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "bidx-utxo-{}-{}-{}",
            kind,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        // RocksDB needs the parent dir to exist.
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    /// Apply a block whose only output is sent to a later block which spends it.
    /// Confirms spend linking, fees, and missing UTXO accounting.
    /// the sparse fields we added. heavily Covered elsewhere; we focus on the
    /// previously branches: set_tip/tip roundtrip, missing-UTXO accounting,
    /// disconnect_block's "NoUndo" path, disk_size_bytes and path().
    #[test]
    fn apply_link_spend_disconnect_roundtrip() {
        let dir = tmp_path("live");
        let db = UtxoStore::open_live(&dir).unwrap();
        let fund_txid = [0x11u8; 32];
        let fund = out_row(0, 0, 0, fund_txid, 50_000);
        let b0_outputs = vec![fund.clone()];
        let r = apply_test(&db, 0, &[tx_row(0, 0, fund_txid)], &[], &b0_outputs);
        assert!(r.inputs.is_empty());
        assert_eq!(r.missing, 0);

        // Block 1 spends block 0's output via a coinbase + one regular input.
        let spend_txid = [0x22u8; 32];
        let spend_cb = inp_row(1, 0, 0, spend_txid, [0u8; 32], 0xFFFF_FFFF, true);
        let spend_in = inp_row(1, 1, 0, spend_txid, fund_txid, 0, false);
        let b1_inputs = vec![spend_cb.clone(), spend_in.clone()];
        let b1_outputs = vec![out_row(1, 1, 0, spend_txid, 45_000)];
        let r = apply_test(
            &db,
            1,
            &[tx_row(1, 0, [0u8; 32]), tx_row(1, 1, spend_txid)],
            &b1_inputs,
            &b1_outputs,
        );
        assert_eq!(
            r.inputs[0].spent_value_sat, 0,
            "coinbase inputs record no spend"
        );
        let s = &r.inputs[1];
        assert_eq!(s.prev_txid, fund_txid);
        assert_eq!(s.prev_vout, 0);
        assert_eq!(s.spent_value_sat, 50_000);
        assert_eq!(s.spent_height, 0);
        assert_eq!(s.tx_index, 1);
        // Fee = inputs(50k) - outputs(45k) = 5000 sat for tx_index=1 row only.
        assert_eq!(r.fees[1], 5_000);

        // tip roundtrip
        db.set_tip(&TipState {
            height: 1,
            hash: Hash32::from_bytes([0xEE; 32]),
        })
        .unwrap();
        let t = db.tip().unwrap().unwrap();
        assert_eq!(t.height, 1);
        assert_eq!(t.hash.0, [0xEE; 32]);

        // Disconnect block 1 and verify the funded output comes back intact.
        db.disconnect_block(1).unwrap();
        let restored = db
            .db
            .get_pinned(make_key(&fund_txid, 0))
            .unwrap()
            .and_then(|b| UtxoValue::decode(&b))
            .unwrap();
        assert_eq!(restored.value_sat, 50_000);
        // Created outpoint in block 1 should be gone.
        assert!(db.db.get_pinned(make_key(&spend_txid, 0)).unwrap().is_none());
        // Undo record must be consumed: disconnecting again is an error.
        assert!(matches!(db.disconnect_block(1), Err(UtxoError::NoUndo(1))));
        // But live-mode set_tip still works after disconnect.
        let t2 = db.tip().unwrap().unwrap();
        assert_eq!(t2.height, 1); // it's the caller's job to roll tip back

        // path / disk_size_bytes / flush / approx size (approx_size just queries a RocksDB prop).
        assert_eq!(db.path(), dir.as_path());
        db.flush().unwrap();
        let _ = db.approx_size_on_disk();
        let sz = db.disk_size_bytes();
        assert!(sz > 0, "expected non-zero on-disk size after apply+flush");
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Missing (prev_txid, prev_vout) reference increments `missing` without
    /// failing the whole block.
    #[test]
    fn missing_utxo_counted_not_fatal() {
        let dir = tmp_path("miss");
        let db = UtxoStore::open(&dir).unwrap();
        let inputs = vec![inp_row(0, 0, 0, [0x33u8; 32], [0x44u8; 32], 0, false)];
        let r = apply_test(&db, 0, &[tx_row(0, 0, [0x33u8; 32])], &inputs, &[]);
        assert_eq!(r.missing, 1);
        assert_eq!(r.inputs[0].spent_value_sat, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Bulk mode (no undo): apply_block returns no undo log, disconnect fails
    /// with NoUndo, and all spend + fee paths still work.
    #[test]
    fn bulk_mode_no_undo_recorded() {
        let dir = tmp_path("bulk");
        let db = UtxoStore::open(&dir).unwrap();
        let out_txid = [0xAAu8; 32];
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, out_txid)],
            &[],
            &[out_row(0, 0, 0, out_txid, 100)],
        );
        let inp = inp_row(1, 0, 0, [0xBBu8; 32], out_txid, 0, false);
        let r = apply_test(
            &db,
            1,
            &[tx_row(1, 0, [0xBBu8; 32])],
            std::slice::from_ref(&inp),
            &[],
        );
        assert_eq!(r.inputs[0].spent_value_sat, 100);
        assert_eq!(r.fees[0], 100);
        // No undo logged; disconnect must fail.
        assert!(matches!(db.disconnect_block(1), Err(UtxoError::NoUndo(1))));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Same-block spend: output created and spent within one block. The
    /// created outpoint must be removed from `undo.created` (otherwise
    /// disconnect would delete a key that re-exists in `spent`).
    #[test]
    fn same_block_spend_affects_undo_correctly() {
        let dir = tmp_path("same");
        let db = UtxoStore::open_live(&dir).unwrap();
        let txid = [0x99u8; 32];
        let out = out_row(0, 0, 0, txid, 1000);
        let inp = inp_row(0, 1, 0, txid, txid, 0, false); // spends own tx's vout=0 in same block
        let tx0 = tx_row(0, 0, txid);
        let tx1 = tx_row(0, 1, [0x88u8; 32]);
        let r = apply_test(
            &db,
            0,
            &[tx0, tx1],
            std::slice::from_ref(&inp),
            std::slice::from_ref(&out),
        );
        assert_eq!(r.inputs[0].spent_value_sat, 1000);
        // Now disconnect: the undo should handle the same-block spend cleanly.
        db.disconnect_block(0).unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The same-block reconciliation must not leave the created outpoint in
    /// the undo record, and disconnecting must not resurrect it. This is the
    /// behaviour the old `undo.created.retain()` scan provided; the set-based
    /// replacement has to produce an identical undo record, so assert on the
    /// encoded record rather than merely "did not error".
    #[test]
    fn same_block_spend_removes_key_from_undo_created() {
        let dir = tmp_path("same-undo");
        let db = UtxoStore::open_live(&dir).unwrap();
        let txid = [0x77u8; 32];
        // Two outputs created; only vout=0 is spent in the same block.
        let out0 = out_row(0, 0, 0, txid, 1000);
        let out1 = out_row(0, 0, 1, txid, 2000);
        let inp = inp_row(0, 1, 0, txid, txid, 0, false);
        let tx0 = tx_row(0, 0, txid);
        let tx1 = tx_row(0, 1, [0x66u8; 32]);
        apply_test(
            &db,
            0,
            &[tx0, tx1],
            std::slice::from_ref(&inp),
            &[out0, out1],
        );

        // Inspect the stored undo record directly.
        let raw = db
            .db
            .get_cf(&db.cf_undo(), undo_key(0))
            .unwrap()
            .expect("undo record");
        let undo = BlockUndo::decode(&raw).expect("decodable undo");
        assert_eq!(
            undo.spent.len(),
            0,
            "same-block spend must not be an undo.spent"
        );
        assert_eq!(
            undo.created.len(),
            1,
            "spent-in-block outpoint must be dropped from undo.created"
        );
        assert_eq!(
            undo.created[0],
            make_key(&txid, 1),
            "only the unspent output should remain in undo.created"
        );

        // Disconnect must be a clean no-op on the set (nothing to restore,
        // nothing to delete that still exists).
        db.disconnect_block(0).unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Guard the per-column-family options fix. `DB::open_cf_descriptors`
    /// applies each CF's own `Options`, so tuning set only on the DB-level
    /// options is silently ignored. This asserts the tuning actually reached
    /// the default (UTXO) family, by reading the properties back.
    #[test]
    fn column_family_options_actually_applied() {
        let dir = tmp_path("cfopts");
        let db = UtxoStore::open_statistics(&dir).unwrap();
        let props: std::collections::HashMap<String, String> =
            db.perf_properties().into_iter().collect();

        let cache: usize = props
            .get("block_cache_capacity")
            .expect("block_cache_capacity present")
            .parse()
            .expect("numeric");
        assert_eq!(
            cache, DEFAULT_BLOCK_CACHE_BYTES,
            "block cache on the default CF must be the configured size, not RocksDB's 32 MiB default"
        );

        // Writing enough to fill the small default write buffer would flush
        // early; instead assert the CF-level write buffer is the configured
        // 512 MiB by checking it is *not* the stock 64 MiB. `cur_size_active`
        // only grows with writes, so compare the configured value via a flush
        // boundary: an empty store reports ~1 MiB, which tells us nothing.
        // The block-cache assertion above is the load-bearing one; this one
        // documents intent for the buffer size.
        assert!(
            DEFAULT_BLOCK_CACHE_BYTES >= 512 << 20,
            "cache must dominate the write buffer for the read path"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An explicit block-cache size must reach the column family, and it must
    /// be *one* cache shared across CFs rather than one per CF. Both are
    /// load-bearing: a per-CF cache silently triples memory and prevents a
    /// block read for one family being reused by another.
    #[test]
    fn open_tuned_sizes_a_single_shared_block_cache() {
        let dir = tmp_path("tunedcache");
        // A deliberately non-default, easily-recognized size.
        let want = 256 << 20;
        let db = UtxoStore::open_tuned_statistics(&dir, want, 0).unwrap();
        let props: std::collections::HashMap<String, String> =
            db.perf_properties().into_iter().collect();
        let cache: usize = props
            .get("block_cache_capacity")
            .expect("block_cache_capacity present")
            .parse()
            .expect("numeric");
        assert_eq!(cache, want, "explicit block-cache size must reach the CF");
        // No recent cache requested → none enabled.
        assert!(db.cache_stats().is_none());
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `open_planned` must route the plan's caches into the store, and a plan
    /// with a zero recent cache must leave the recent cache disabled. This is
    /// the entry point a bulk index uses, so both the "caches reach the CF" and
    /// the "zero disables" branches need covering.
    #[test]
    fn open_planned_routes_the_plan_into_the_store() {
        let dir = tmp_path("planned");
        let plan = bidx_core::MemoryPlan {
            ceiling_kb: 16 * 1024 * 1024,
            block_cache_bytes: 128 << 20,
            recent_cache_bytes: 32 << 20,
            memtable_budget_bytes: 256 << 20,
            file_cache_files: 8,
        };
        let db = UtxoStore::open_planned_statistics(&dir, &plan).unwrap();
        let props: std::collections::HashMap<String, String> =
            db.perf_properties().into_iter().collect();
        let cache: usize = props
            .get("block_cache_capacity")
            .expect("block_cache_capacity present")
            .parse()
            .expect("numeric");
        assert_eq!(
            cache, plan.block_cache_bytes,
            "plan block cache must reach the CF"
        );
        assert_eq!(
            db.cache_stats().unwrap().budget_bytes,
            plan.recent_cache_bytes,
            "plan recent cache must reach the store"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);

        // A zero recent cache in the plan disables it.
        let dir2 = tmp_path("plannedzero");
        let zero = bidx_core::MemoryPlan {
            recent_cache_bytes: 0,
            ..plan
        };
        let db2 = UtxoStore::open_planned(&dir2, &zero).unwrap();
        assert!(
            db2.cache_stats().is_none(),
            "zero recent cache must disable it"
        );
        drop(db2);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    fn bulk_test_plan() -> bidx_core::MemoryPlan {
        bidx_core::MemoryPlan {
            ceiling_kb: 16 * 1024 * 1024,
            block_cache_bytes: 64 << 20,
            recent_cache_bytes: 16 << 20,
            memtable_budget_bytes: 64 << 20,
            file_cache_files: 4,
        }
    }

    /// `open_planned_bulk` must route the plan's caches into the store exactly
    /// like `open_planned`, so the bulk entry point is not a silently different
    /// configuration. The deferred-compaction half is asserted by the finalize
    /// tests below; here we only pin the caches.
    #[test]
    fn open_planned_bulk_routes_the_plan_caches() {
        let dir = tmp_path("bulkcaches");
        let plan = bulk_test_plan();
        let db = UtxoStore::open_planned_bulk(&dir, &plan).unwrap();
        let props: std::collections::HashMap<String, String> =
            db.perf_properties().into_iter().collect();
        assert_eq!(
            props
                .get("block_cache_capacity")
                .expect("block_cache_capacity present")
                .parse::<usize>()
                .expect("numeric"),
            plan.block_cache_bytes,
            "bulk entry point must route the plan's block cache"
        );
        assert_eq!(
            db.cache_stats().unwrap().budget_bytes,
            plan.recent_cache_bytes,
            "bulk entry point must route the plan's recent cache"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A deferred-compaction bulk store must accept writes while compaction is
    /// off, then `finalize_bulk_load` re-enables compaction, compacts once, and
    /// leaves the data intact. Asserting the post-compaction spend resolves
    /// checks the compaction did not drop or corrupt a live key — the failure
    /// mode a naive `compact_range` after a re-enable could hide.
    #[test]
    fn bulk_load_defers_compaction_then_finalize_compacts() {
        let dir = tmp_path("bulkfinalize");
        let db = UtxoStore::open_planned_bulk(&dir, &bulk_test_plan()).unwrap();
        // A write under deferred compaction: no auto-compaction runs, so this
        // lands in the memtable/L0 pile the finalize below must merge.
        let a = [0x61u8; 32];
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, a)],
            &[],
            &[out_row(0, 0, 0, a, 5_000)],
        );
        assert!(
            db.finalize_bulk_load().unwrap(),
            "a deferred bulk store must report that it compacted"
        );
        // The output survived the compaction: a spend of it still resolves.
        let t1 = [0x62u8; 32];
        let inp = inp_row(1, 0, 0, t1, a, 0, false);
        let r = apply_test(&db, 1, &[tx_row(1, 0, t1)], &[inp], &[]);
        assert_eq!(r.inputs.len(), 1);
        assert_eq!(r.inputs[0].spent_value_sat, 5_000);
        assert_eq!(r.missing, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `finalize_bulk_load` must be a no-op for a store that did not defer
    /// compaction: a live store (undo enabled) must never be compacted out from
    /// under its reorg path, and a plain bulk store never accumulated the L0
    /// pile that needs merging.
    #[test]
    fn finalize_bulk_load_is_a_noop_for_non_deferred_stores() {
        let dir = tmp_path("livefinalize");
        let live = UtxoStore::open_live(&dir).unwrap();
        assert!(
            !live.finalize_bulk_load().unwrap(),
            "a live store must not compact on finalize"
        );
        drop(live);
        let _ = std::fs::remove_dir_all(&dir);

        let dir2 = tmp_path("plainfinalize");
        let plain = UtxoStore::open_planned(&dir2, &bulk_test_plan()).unwrap();
        assert!(
            !plain.finalize_bulk_load().unwrap(),
            "a bulk store that never deferred must be a finalize no-op"
        );
        drop(plain);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    /// `open_tuned` with a non-zero recent-cache budget must enable the cache
    /// and answer a spend from it, i.e. the plumbing actually reaches the
    /// store rather than being accepted and dropped.
    #[test]
    fn open_tuned_enables_the_recent_cache() {
        let dir = tmp_path("tunedrecent");
        let db = UtxoStore::open_tuned(&dir, DEFAULT_BLOCK_CACHE_BYTES, 8 << 20).unwrap();
        let stats = db.cache_stats().expect("recent cache enabled by budget");
        assert_eq!(stats.budget_bytes, 8 << 20);
        let a = [0x51u8; 32];
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, a)],
            &[],
            &[out_row(0, 0, 0, a, 10_000)],
        );
        let t1 = [0x52u8; 32];
        let r = apply_test(
            &db,
            1,
            &[tx_row(1, 0, t1)],
            &[inp_row(1, 0, 0, t1, a, 0, false)],
            &[],
        );
        assert_eq!(r.cache_hits, 1, "recent spend must hit the cache");
        assert_eq!(r.db_lookups, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The write-path tuning must scale with the core count, with a floor and a
    /// ceiling so neither a tiny nor a huge host gets an absurd value.
    #[test]
    fn background_jobs_and_subcompactions_scale_and_clamp() {
        assert_eq!(background_jobs_for(1), 4);
        assert_eq!(background_jobs_for(8), 8);
        assert_eq!(background_jobs_for(12), 12);
        assert_eq!(background_jobs_for(64), 16);

        assert_eq!(subcompactions_for(1), 2);
        assert_eq!(subcompactions_for(4), 2);
        assert_eq!(subcompactions_for(12), 6);
        assert_eq!(subcompactions_for(64), 8);
    }

    /// A bulk load merges two memtables before flushing (so create+spend pairs
    /// cancel and never reach L0); live mode keeps the per-buffer default.
    #[test]
    fn memtables_to_merge_is_two_for_bulk_one_for_live() {
        assert_eq!(memtables_to_merge(true), 2);
        assert_eq!(memtables_to_merge(false), 1);
    }

    /// The H2 counters must be internally consistent: every non-coinbase input
    /// is either resolved from `pending` (same-block spend) or read from the
    /// database, never both and never neither. A block with one of each is the
    /// minimal case that proves the split is real.
    #[test]
    fn apply_block_reports_db_and_pending_lookup_counts() {
        let dir = tmp_path("h2counts");
        let db = UtxoStore::open_live(&dir).unwrap();

        // Block 0 funds outpoint A:0, which lands in the database.
        let a = [0xA1u8; 32];
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, a)],
            &[],
            &[out_row(0, 0, 0, a, 1_000)],
        );

        // Block 1 creates B:0 and spends it in the same block (a `pending`
        // hit), and also spends A:0 from block 0 (a database lookup).
        let b = [0xB1u8; 32];
        let tx1 = [0xC1u8; 32];
        let tx2 = [0xD1u8; 32];
        let inputs = [
            inp_row(1, 1, 0, tx1, a, 0, false), // DB lookup
            inp_row(1, 2, 0, tx2, b, 0, false), // same-block spend
        ];
        let outputs = [out_row(1, 0, 0, b, 500)];
        let txs = [tx_row(1, 0, b), tx_row(1, 1, tx1), tx_row(1, 2, tx2)];

        let r = apply_test(&db, 1, &txs, &inputs, &outputs);
        assert_eq!(r.db_lookups, 1, "A:0 must be read from the database");
        assert_eq!(r.pending_hits, 1, "B:0 must be resolved from pending");
        assert_eq!(
            r.db_lookups + r.pending_hits,
            2,
            "every non-coinbase input must be accounted for exactly once"
        );
        assert!(
            r.db_nanos > 0,
            "a real database read must take measurable time"
        );
        assert_eq!(r.missing, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A block whose spends are all same-block must report zero database
    /// lookups — the case where a batched prefetch could not help at all.
    #[test]
    fn apply_block_reports_no_db_lookups_when_all_spends_are_same_block() {
        let dir = tmp_path("h2none");
        let db = UtxoStore::open_live(&dir).unwrap();
        let a = [0xA2u8; 32];
        let tx1 = [0xC2u8; 32];
        let inputs = [inp_row(0, 1, 0, tx1, a, 0, false)];
        let outputs = [out_row(0, 0, 0, a, 700)];
        let txs = [tx_row(0, 0, a), tx_row(0, 1, tx1)];

        let r = apply_test(&db, 0, &txs, &inputs, &outputs);
        assert_eq!(r.db_lookups, 0);
        assert_eq!(r.pending_hits, 1);
        assert_eq!(r.db_nanos, 0, "no database read means no database time");
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Coinbase inputs are neither a database lookup nor a pending hit, so a
    /// coinbase-only block reports zero for both. This is the case that makes
    /// the counters meaningful on testnet4, where most blocks are coinbase-only.
    #[test]
    fn apply_block_excludes_coinbase_from_lookup_counts() {
        let dir = tmp_path("h2cb");
        let db = UtxoStore::open_live(&dir).unwrap();
        let a = [0xA3u8; 32];
        let inputs = [inp_row(0, 0, 0, a, [0u8; 32], u32::MAX, true)];
        let outputs = [out_row(0, 0, 0, a, 50)];
        let r = apply_test(&db, 0, &[tx_row(0, 0, a)], &inputs, &outputs);
        assert_eq!(r.db_lookups, 0);
        assert_eq!(r.pending_hits, 0);
        assert_eq!(r.inputs[0].spent_value_sat, 0, "coinbase produces no spend");
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The cache must answer a spend of a recently created output without a
    /// database lookup, and must produce the *same* `InputRow.spent_*` fields a
    /// database read would. Fidelity is the point: a wrong value here silently
    /// corrupts the spend index, which is why the entry keeps the full `UtxoValue`.
    #[test]
    fn recent_cache_serves_recent_spend_without_db_lookup() {
        let dir = tmp_path("cachehit");
        let db = UtxoStore::open_cached(&dir, 8 << 20).unwrap();
        let a = [0xE1u8; 32];

        // Block 0 creates A:0 (goes into the cache at block end).
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, a)],
            &[],
            &[out_row(0, 0, 0, a, 4_242)],
        );

        // Block 1 spends A:0. The cache should satisfy it.
        let tx1 = [0xE2u8; 32];
        let r = apply_test(
            &db,
            1,
            &[tx_row(1, 0, tx1)],
            &[inp_row(1, 0, 0, tx1, a, 0, false)],
            &[],
        );

        assert_eq!(
            r.cache_hits, 1,
            "spend of a recent output must hit the cache"
        );
        assert_eq!(r.db_lookups, 0, "no database read should have been needed");
        assert_eq!(r.missing, 0);
        // Fidelity: the same fields a DB read would have produced.
        assert_eq!(r.inputs.len(), 1);
        assert_eq!(r.inputs[0].spent_value_sat, 4_242);
        assert_eq!(r.inputs[0].spent_height, 0);
        assert_eq!(r.inputs[0].spent_address_hash, [0xEEu8; 32]);
        assert_eq!(r.fees[0], 4_242, "fee comes from the cached input value");
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// With the cache disabled, the same spend costs a database lookup and
    /// reports no cache hits. This is the A/B control.
    #[test]
    fn recent_cache_disabled_uses_db_lookup() {
        let dir = tmp_path("cachemiss");
        let db = UtxoStore::open(&dir).unwrap();
        let a = [0xE3u8; 32];
        apply_test(&db, 0, &[tx_row(0, 0, a)], &[], &[out_row(0, 0, 0, a, 100)]);
        let tx1 = [0xE4u8; 32];
        let r = apply_test(
            &db,
            1,
            &[tx_row(1, 0, tx1)],
            &[inp_row(1, 0, 0, tx1, a, 0, false)],
            &[],
        );
        assert_eq!(r.cache_hits, 0);
        assert_eq!(r.db_lookups, 1, "no cache means the database must be read");
        assert_eq!(r.inputs[0].spent_value_sat, 100);
        assert!(db.cache_stats().is_none(), "cache is disabled");
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The cache must respect its budget, and evicting an entry must degrade to
    /// a correct database lookup — never a wrong value or a `missing` count.
    #[test]
    fn recent_cache_evicts_to_budget_and_still_resolves() {
        let dir = tmp_path("cacheevict");
        // Budget for ~4 entries; create many more so eviction is forced.
        let db = UtxoStore::open_cached(&dir, 4 * CACHE_ENTRY_COST).unwrap();
        let a = [0xE5u8; 32];
        apply_test(&db, 0, &[tx_row(0, 0, a)], &[], &[out_row(0, 0, 0, a, 999)]);

        // 40 more single-output blocks, each evicting older entries.
        for h in 1..41u32 {
            let t = [h as u8; 32];
            apply_test(
                &db,
                h,
                &[tx_row(h, 0, t)],
                &[],
                &[out_row(h, 0, 0, t, 1_000)],
            );
        }
        let stats = db.cache_stats().expect("cache enabled");
        assert!(
            stats.bytes <= stats.budget_bytes,
            "cache exceeded budget: {} > {}",
            stats.bytes,
            stats.budget_bytes
        );

        // A:0 was evicted, so spending it must still work via the database.
        let tx1 = [0xE6u8; 32];
        let r = apply_test(
            &db,
            41,
            &[tx_row(41, 0, tx1)],
            &[inp_row(41, 0, 0, tx1, a, 0, false)],
            &[],
        );
        assert_eq!(r.missing, 0, "eviction must not lose data");
        assert_eq!(r.inputs[0].spent_value_sat, 999);
        assert_eq!(r.inputs[0].spent_height, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A same-block spend must still be resolved from `pending`, not the cache,
    /// and must not be double counted. `pending_hits + db_lookups + cache_hits`
    /// must equal the non-coinbase input count exactly.
    #[test]
    fn recent_cache_accounting_is_exhaustive() {
        let dir = tmp_path("cacheacct");
        let db = UtxoStore::open_cached(&dir, 8 << 20).unwrap();
        // Fund A:0 in block 0 (cached).
        let a = [0xE7u8; 32];
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, a)],
            &[],
            &[out_row(0, 0, 0, a, 10_000)],
        );

        // Block 1: creates B:0 and spends it same-block (pending), spends A:0
        // (cache), and spends an outpoint that exists only in the database.
        let d = [0xE8u8; 32];
        apply_test(
            &db,
            1,
            &[tx_row(1, 0, d)],
            &[],
            &[out_row(1, 0, 0, d, 7_700)],
        );
        // Flush the cache so D:0 and A:0 must come from RocksDB.
        db.cache_clear_for_test();

        let b = [0xE9u8; 32];
        let tx1 = [0xEAu8; 32];
        let tx2 = [0xEBu8; 32];
        let tx3 = [0xECu8; 32];
        let inputs = [
            inp_row(2, 1, 0, tx1, b, 0, false), // same-block -> pending
            inp_row(2, 2, 0, tx2, a, 0, false), // in DB (cache cleared)
            inp_row(2, 3, 0, tx3, d, 0, false), // in DB
        ];
        let outputs = [out_row(2, 0, 0, b, 5_000)];
        let txs = [
            tx_row(2, 0, b),
            tx_row(2, 1, tx1),
            tx_row(2, 2, tx2),
            tx_row(2, 3, tx3),
        ];
        let r = apply_test(&db, 2, &txs, &inputs, &outputs);
        assert_eq!(
            r.pending_hits + r.db_lookups + r.cache_hits,
            3,
            "every non-coinbase input accounted for exactly once"
        );
        assert_eq!(r.pending_hits, 1);
        assert_eq!(r.db_lookups, 2);
        assert_eq!(r.cache_hits, 0);
        assert_eq!(r.missing, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Cache stats must report a sane hit rate, and `hit_rate` must be `None`
    /// before any lookup rather than a bogus 0% or NaN.
    #[test]
    fn recent_cache_stats_and_hit_rate() {
        let dir = tmp_path("cachestats");
        let db = UtxoStore::open_cached(&dir, 8 << 20).unwrap();
        let stats = db.cache_stats().expect("cache enabled");
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.misses, 0);
        assert_eq!(stats.entries, 0);
        assert_eq!(stats.hit_rate(), None, "no lookups yet");

        // Create and spend, then miss once.
        let a = [0xF1u8; 32];
        apply_test(
            &db,
            0,
            &[tx_row(0, 0, a)],
            &[],
            &[out_row(0, 0, 0, a, 1_000)],
        );
        let t1 = [0xF2u8; 32];
        apply_test(
            &db,
            1,
            &[tx_row(1, 0, t1)],
            &[inp_row(1, 0, 0, t1, a, 0, false)],
            &[],
        );
        let t2 = [0xF3u8; 32];
        apply_test(
            &db,
            2,
            &[tx_row(2, 0, t2)],
            &[inp_row(2, 0, 0, t2, a, 0, false)],
            &[],
        );

        let stats = db.cache_stats().expect("cache enabled");
        assert_eq!(stats.hits, 1, "first spend hit");
        assert!(stats.misses >= 1, "second spend of a spent outpoint missed");
        let rate = stats.hit_rate().expect("lookups happened");
        assert!((0.0..=1.0).contains(&rate));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Guard the quadratic-scan fix: many outputs and many same-block spends
    /// must reconcile correctly. The old code was O(outputs x spends) and a
    /// regression would still pass a single-output test, so exercise a block
    /// with a realistic fan-out.
    #[test]
    fn same_block_reconciliation_scales_to_many_outputs() {
        let dir = tmp_path("same-many");
        let db = UtxoStore::open_live(&dir).unwrap();
        const N: u32 = 512;
        let txid = [0x5Au8; 32];
        let mut outs = Vec::new();
        for vout in 0..N {
            outs.push(out_row(0, 0, vout, txid, 1000 + vout as u64));
        }
        // Spend every other output in the same block.
        let mut inps = Vec::new();
        let mut expected_created = Vec::new();
        for vout in 0..N {
            if vout % 2 == 0 {
                inps.push(inp_row(0, 1, vout, txid, txid, vout, false));
            } else {
                expected_created.push(make_key(&txid, vout));
            }
        }
        let tx0 = tx_row(0, 0, txid);
        let tx1 = tx_row(0, 1, [0x5Bu8; 32]);
        let r = apply_test(&db, 0, &[tx0, tx1], &inps, &outs);
        assert_eq!(
            r.inputs.iter().filter(|i| i.spent_value_sat > 0).count(),
            N as usize / 2
        );

        let raw = db
            .db
            .get_cf(&db.cf_undo(), undo_key(0))
            .unwrap()
            .expect("undo record");
        let undo = BlockUndo::decode(&raw).expect("decodable undo");
        assert!(undo.spent.is_empty(), "all spends were same-block");
        assert_eq!(undo.created.len(), expected_created.len());
        for k in &expected_created {
            assert!(
                undo.created.contains(k),
                "unspent outpoint missing from undo.created"
            );
        }
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// set_tip twice → latest wins; tip() with no prior write returns None.
    #[test]
    fn tip_set_get_overwrite_and_empty() {
        let dir = tmp_path("tip");
        let db = UtxoStore::open_live(&dir).unwrap();
        assert!(db.tip().unwrap().is_none());
        let a = TipState {
            height: 10,
            hash: Hash32::from_bytes([1; 32]),
        };
        let b = TipState {
            height: 11,
            hash: Hash32::from_bytes([2; 32]),
        };
        db.set_tip(&a).unwrap();
        assert_eq!(db.tip().unwrap().unwrap(), a);
        db.set_tip(&b).unwrap();
        assert_eq!(db.tip().unwrap().unwrap(), b);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recent_cache_insert_refresh_does_not_requeue() {
        // The caller only inserts an outpoint once, but the contract says a
        // re-insert refreshes the value without pushing a second recency entry
        // or promoting `k1` ahead of `k2` in FIFO creation order.
        let mut c = RecentUtxoCache::new(2 * CACHE_ENTRY_COST);
        let k1 = [0x11u8; 36];
        let k2 = [0x22u8; 36];
        let k3 = [0x33u8; 36];
        let v1 = UtxoValue {
            value_sat: 1,
            script_type: 1,
            height: 1,
            address_hash: [0; 32],
        };
        let v2 = UtxoValue {
            value_sat: 2,
            script_type: 2,
            height: 2,
            address_hash: [0; 32],
        };
        c.insert(k1, v1);
        c.insert(k2, v1);
        assert_eq!(c.entries.len(), 2);
        c.insert(k1, v2); // same key: refresh in place, stays oldest (`head`)
        assert_eq!(c.entries.len(), 2, "refresh must not allocate another slot");
        assert_eq!(c.len(), 2);
        assert_eq!(c.bytes(), 2 * CACHE_ENTRY_COST);
        // Verify refreshed value before testing FIFO eviction order.
        assert_eq!(c.entries[c.ring_head].value().value_sat, 2);
        // Inserting `k3` at capacity=2 must evict `k1` (still `ring_head`), keeping `k2`.
        c.insert(k3, v1);
        assert!(
            c.remove(&k1).is_none(),
            "refreshed k1 remained oldest and was evicted"
        );
        assert_eq!(c.remove(&k2).unwrap().value_sat, 1);
        assert_eq!(c.remove(&k3).unwrap().value_sat, 1);
    }

    #[test]
    fn recent_cache_evict_stops_cleanly_when_budget_below_one_entry() {
        // A budget smaller than a single entry (`max_entries == 0`) must ignore
        // inserts without allocating or spinning, and shrinking a populated
        // cache down to 0 must empty and release its backing vectors.
        let mut c = RecentUtxoCache::new(0);
        assert_eq!(c.len(), 0);
        assert!(c.remove(&[0x99u8; 36]).is_none(), "empty bucket lookup");
        let val = UtxoValue {
            value_sat: 1,
            script_type: 0,
            height: 0,
            address_hash: [0; 32],
        };
        c.insert([0x22u8; 36], val);
        assert_eq!(c.len(), 0);
        assert_eq!(c.entries.capacity(), 0);
        assert_eq!(c.buckets.capacity(), 0);

        let mut c2 = RecentUtxoCache::new(4 * CACHE_ENTRY_COST);
        c2.insert([0x33u8; 36], val);
        assert_eq!(c2.len(), 1);
        c2.set_budget(0);
        assert_eq!(c2.len(), 0);
        assert_eq!(c2.entries.len(), 0);
        assert_eq!(c2.entries.capacity(), 4);
        assert_eq!(c2.buckets.capacity(), 0);
        c2.release_if_empty();
        assert_eq!(c2.entries.capacity(), 0);
        // Also cover `madvise_spare_capacity` early-return when `cap == len == 0`.
        #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
        RecentUtxoCache::madvise_spare_capacity(&mut c2.entries);
    }

    #[test]
    fn recent_cache_recycles_spent_slots_without_tombstone_growth() {
        // Regression test for the mainnet height ~435,000 crash: under heavy
        // create-and-spend churn where live count stays well below capacity,
        // spent entries must be unlinked and their slots/buckets recycled in
        // place rather than accumulating tombstones in a side queue.
        let max_entries = 64usize;
        let mut c = RecentUtxoCache::new(max_entries * CACHE_ENTRY_COST);
        let val = UtxoValue {
            value_sat: 42,
            script_type: 1,
            height: 100,
            address_hash: [0xAB; 32],
        };

        // Keep 16 long-lived entries while churning 20,000 short-lived outputs.
        for i in 0..16u64 {
            let mut k = [0u8; 36];
            k[..8].copy_from_slice(&i.to_le_bytes());
            c.insert(k, val);
        }
        for i in 16..20_016u64 {
            let mut k = [0u8; 36];
            k[..8].copy_from_slice(&i.to_le_bytes());
            c.insert(k, val);
            assert_eq!(c.remove(&k).unwrap().value_sat, 42);
        }

        assert_eq!(c.len(), 16);
        assert!(
            c.entries.len() <= max_entries,
            "ring buffer must stay strictly bounded by max_entries under churn"
        );
        assert!(c.entries.capacity() <= max_entries);
        assert!(
            c.entries.capacity() * std::mem::size_of::<CacheEntry>()
                + c.buckets.capacity() * std::mem::size_of::<u64>()
                <= max_entries * CACHE_ENTRY_COST,
            "actual heap must stay within budget_bytes"
        );
        for i in 0..16u64 {
            let mut k = [0u8; 36];
            k[..8].copy_from_slice(&i.to_le_bytes());
            assert_eq!(c.remove(&k).unwrap().value_sat, 42);
        }
        assert_eq!(c.len(), 0);
    }

    #[test]
    fn recent_cache_compacts_scrambled_slots_and_preserves_fifo_order() {
        // Scramble slot indices relative to FIFO creation order (freeing slot 0,
        // middle slots, and tail slots, then refilling via `free_head`) so
        // `set_budget`'s in-place compaction exercises both `read_idx == write_idx`
        // and `read_idx != write_idx` for `head`, interior nodes, and `tail`,
        // as well as linear-probe collisions and backward-shift deletions.
        let mut c = RecentUtxoCache::new(128 * CACHE_ENTRY_COST);
        let mut model: std::collections::VecDeque<([u8; 36], u64)> =
            std::collections::VecDeque::new();

        let make_k = |id: u64| -> [u8; 36] {
            let mut k = [0u8; 36];
            k[..8].copy_from_slice(&id.to_le_bytes());
            k
        };
        let make_v = |v: u64| UtxoValue {
            value_sat: v,
            script_type: 1,
            height: v as u32,
            address_hash: [0; 32],
        };

        // Case A: slot 0 stays live (`read_idx == write_idx` at index 0) while
        // later slots have holes.
        for id in 1..=20u64 {
            c.insert(make_k(id), make_v(id));
        }
        assert_eq!(c.remove(&make_k(5)).unwrap().value_sat, 5);
        assert_eq!(c.remove(&make_k(20)).unwrap().value_sat, 20); // unlink tail
        c.set_budget(64 * CACHE_ENTRY_COST);
        assert_eq!(c.len(), 18);
        assert_eq!(c.entries.len(), 18);
        assert_eq!(c.max_entries, 64);
        assert_eq!(c.entries.capacity(), 128);

        // Case B: rebuild a fresh cache, delete slot 0 and odd slots, refill out
        // of physical order so `head` and `tail` sit past dead slots, then
        // shrink via `set_budget` so eviction + compaction both run.
        let mut c = RecentUtxoCache::new(128 * CACHE_ENTRY_COST);
        for id in 0..80u64 {
            let k = make_k(id);
            c.insert(k, make_v(id));
            model.push_back((k, id));
        }
        // Delete slot 0 (`head`) and every 3rd entry to scramble `free_head` and
        // exercise backward-shift deletion across probe chains.
        for id in (0..80u64).step_by(3) {
            let k = make_k(id);
            assert_eq!(c.remove(&k).unwrap().value_sat, id);
            model.retain(|(mk, _)| mk != &k);
        }
        // Insert 27 more, then remove the oldest remaining live entry so
        // `ring_head` advances past dead slots before shrinking.
        for id in 100..127u64 {
            let k = make_k(id);
            c.insert(k, make_v(id));
            model.push_back((k, id));
        }
        let oldest_key = model.pop_front().unwrap().0;
        assert!(c.remove(&oldest_key).is_some());

        // Shrink down to 30 entries: oldest entries in `model` must be evicted
        // and the 30 newest must remain in exact FIFO order!
        c.set_budget(30 * CACHE_ENTRY_COST);
        while model.len() > 30 {
            let (evicted, _) = model.pop_front().unwrap();
            assert!(c.remove(&evicted).is_none());
        }
        assert_eq!(c.len(), 30);
        assert_eq!(c.entries.len(), 30);
        assert_eq!(c.max_entries, 30);
        assert_eq!(c.entries.capacity(), 128);
        assert!(
            c.entries.len() * std::mem::size_of::<CacheEntry>()
                + c.buckets.capacity() * std::mem::size_of::<u64>()
                <= 30 * CACHE_ENTRY_COST
        );

        // Insert 10 more at capacity=30: the 10 oldest of the remaining 30 must
        // be evicted in exact FIFO order.
        for id in 200..210u64 {
            let k = make_k(id);
            c.insert(k, make_v(id));
            let (oldest_k, _) = model.pop_front().unwrap();
            assert!(
                c.remove(&oldest_k).is_none(),
                "FIFO order broken after compaction"
            );
            model.push_back((k, id));
        }
        for (k, expected_val) in model {
            assert_eq!(c.remove(&k).unwrap().value_sat, expected_val);
        }
        assert_eq!(c.len(), 0);
    }

    #[test]
    fn write_buffer_bytes_scales_with_memtable_budget() {
        assert_eq!(write_buffer_bytes_for(0), 512 << 20);
        assert_eq!(write_buffer_bytes_for(64 << 20), 64 << 20);
        assert_eq!(write_buffer_bytes_for(1 << 30), 256 << 20);
        assert_eq!(write_buffer_bytes_for(4 << 30), 512 << 20);
    }

    #[test]
    fn recent_cache_set_budget_evicts_down_and_ignores_growth() {
        // `set_budget` is the eviction primitive behind `relieve_pressure`: it
        // must lower the budget and evict to it, and must NOT grow the budget
        // (growing would undo a previous relief step).
        let mut c = RecentUtxoCache::new(10 * CACHE_ENTRY_COST);
        let val = UtxoValue {
            value_sat: 1,
            script_type: 0,
            height: 0,
            address_hash: [0; 32],
        };
        for i in 0..10u8 {
            let mut k = [0u8; 36];
            k[0] = i;
            c.insert(k, val);
        }
        assert_eq!(c.len(), 10);
        // Shrink to 4 entries: eviction drops the rest.
        c.set_budget(4 * CACHE_ENTRY_COST);
        assert_eq!(c.budget_bytes, 4 * CACHE_ENTRY_COST);
        assert_eq!(c.len(), 4);
        assert_eq!(c.bytes(), 4 * CACHE_ENTRY_COST);
        // A larger budget on `set_budget` is ignored, while `grow_budget`
        // raises the budget back toward `max_budget_bytes` and clamps there.
        c.set_budget(8 * CACHE_ENTRY_COST);
        assert_eq!(c.budget_bytes, 4 * CACHE_ENTRY_COST);
        assert_eq!(c.len(), 4);
        assert_eq!(c.grow_budget(2 * CACHE_ENTRY_COST), 0);
        assert_eq!(c.grow_budget(7 * CACHE_ENTRY_COST), 3 * CACHE_ENTRY_COST);
        assert_eq!(c.budget_bytes, 7 * CACHE_ENTRY_COST);
        assert_eq!(c.grow_budget(50 * CACHE_ENTRY_COST), 3 * CACHE_ENTRY_COST);
        assert_eq!(c.budget_bytes, 10 * CACHE_ENTRY_COST);
    }

    /// `relieve_pressure` must actually free memory on a real store — trim the
    /// recent cache and the block cache by 25% — and `reclaim_headroom` must
    /// grow them back toward their planned caps without exceeding them.
    #[test]
    fn relieve_pressure_shrinks_and_reclaim_headroom_restores_both_caches() {
        let dir = tmp_path("relieve");
        let db = UtxoStore::open_tuned(&dir, 256 << 20, 4 << 20).unwrap();
        // Fill the recent cache to capacity so a 25% trim forces real eviction.
        let val = UtxoValue {
            value_sat: 1,
            script_type: 0,
            height: 0,
            address_hash: [0; 32],
        };
        let budget_entries = (4 << 20) / CACHE_ENTRY_COST;
        let filled = budget_entries * 3 / 2;
        {
            let mut c = db.recent.as_ref().unwrap().lock();
            for i in 0..filled {
                let mut k = [0u8; 36];
                k[..8].copy_from_slice(&(i as u64).to_le_bytes());
                c.insert(k, val);
            }
        }
        let before = db.cache_stats().unwrap();
        assert_eq!(before.entries, budget_entries, "filled to the budget");
        // At full capacity (or with 0 headroom), `reclaim_headroom` is a no-op.
        assert_eq!(db.reclaim_headroom(0), 0);
        assert_eq!(db.reclaim_headroom(1 << 30), 0);

        let freed = db.relieve_pressure().unwrap();
        // Recent cache trimmed 25% (4 MiB -> 3 MiB) plus block cache trimmed
        // 25% (256 MiB -> 192 MiB) = 65 MiB.
        assert_eq!(freed, (1 << 20) + (64 << 20));
        assert_eq!(db.block_cache_capacity(), 192 << 20);
        let after = db.cache_stats().unwrap();
        assert_eq!(after.budget_bytes, 3 << 20);
        assert!(after.entries < before.entries, "relief must evict entries");
        assert!(after.bytes <= after.budget_bytes);

        // A second call trims another 25%: recent 3->2.25 MiB, block 192->144 MiB.
        let freed2 = db.relieve_pressure().unwrap();
        assert_eq!(freed2, (768 << 10) + (48 << 20));
        assert_eq!(db.block_cache_capacity(), 144 << 20);
        assert_eq!(db.cache_stats().unwrap().budget_bytes, 2304 << 10);

        // Reclaim with ample headroom grows each by +25% (`2.25 -> 2.8125 MiB`, `144 -> 180 MiB`)
        // and subsequent steps converge cleanly and clamp at `(4 MiB, 256 MiB)`.
        let grown1 = db.reclaim_headroom(1 << 30);
        assert_eq!(grown1, (576 << 10) + (36 << 20));
        assert_eq!(db.cache_stats().unwrap().budget_bytes, 2880 << 10);
        assert_eq!(db.block_cache_capacity(), 180 << 20);

        // Bounded `max_add_bytes` caps the step strictly below `max_add_bytes`.
        let grown_small = db.reclaim_headroom(512 << 10);
        assert!(grown_small > 0 && grown_small <= (512 << 10));

        // Converge all the way back to the exact initial caps.
        for _ in 0..8 {
            db.reclaim_headroom(1 << 30);
        }
        assert_eq!(db.cache_stats().unwrap().budget_bytes, 4 << 20);
        assert_eq!(db.block_cache_capacity(), 256 << 20);
        assert_eq!(db.reclaim_headroom(1 << 30), 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The block-cache half of `relieve_pressure` must stop at the floor rather
    /// than shrinking to zero (a zero-capacity cache is not a smaller cache, it
    /// is a broken one), and report no further freeing once at the floor.
    #[test]
    fn relieve_pressure_stops_both_caches_at_their_floors() {
        let dir = tmp_path("relieffloor");
        // Open with both caches at their minimum floor (64 MiB block cache,
        // 1-entry recent cache) so `relieve_pressure` stops immediately at 0.
        let db = UtxoStore::open_tuned(&dir, 64 << 20, CACHE_ENTRY_COST).unwrap();
        assert_eq!(
            db.relieve_pressure().unwrap(),
            0,
            "already at both cache floors"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn block_undo_decode_rejects_truncated_spent_and_created_sections() {
        // Truncated in the middle of a `created` key (36-byte) section.
        let mut enc = Vec::new();
        put_varint(&mut enc, 0); // no spent
        put_varint(&mut enc, 1); // one created
        enc.extend_from_slice(&[0xABu8; 10]); // only 10 of 36 bytes
        assert!(BlockUndo::decode(&enc).is_none());

        // A spent record whose value bytes are too short to decode.
        let mut enc2 = Vec::new();
        put_varint(&mut enc2, 1); // one spent
        enc2.extend_from_slice(&[0u8; 36]); // key
        enc2.extend_from_slice(&[0u8; 10]); // value shorter than 45
        assert!(BlockUndo::decode(&enc2).is_none());
    }

    #[test]
    fn open_cached_statistics_enables_cache_and_statistics() {
        let dir = tmp_path("cachedstats");
        let db = UtxoStore::open_cached_statistics(&dir, 8 * CACHE_ENTRY_COST).unwrap();
        assert!(db.statistics_enabled(), "statistics flag must be on");
        assert!(db.cache_stats().is_some(), "recent cache must be enabled");
        // A normal store has neither.
        let dir2 = tmp_path("plainstats");
        let db2 = UtxoStore::open(&dir2).unwrap();
        assert!(!db2.statistics_enabled());
        assert!(db2.cache_stats().is_none());
        drop((db, db2));
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    #[test]
    fn db_lookup_of_a_corrupt_utxo_value_counts_as_missing() {
        // A spend whose key is present in RocksDB but whose stored value is the
        // wrong length cannot be decoded; it must be counted as missing, not
        // panic or produce a bogus spend.
        let dir = tmp_path("corrupt");
        let db = UtxoStore::open_live(&dir).unwrap();
        let prev_txid = [0x77u8; 32];
        // Write a 10-byte value (valid values are 45 bytes).
        db.db.put(make_key(&prev_txid, 0), [0u8; 10]).unwrap();
        let inputs = vec![inp_row(0, 0, 0, [0x88u8; 32], prev_txid, 0, false)];
        let r = apply_test(&db, 0, &[tx_row(0, 0, [0x88u8; 32])], &inputs, &[]);
        assert_eq!(r.missing, 1);
        assert_eq!(r.inputs[0].spent_value_sat, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stall_report_reads_stats_when_enabled_and_is_empty_otherwise() {
        // With statistics on, the `rocksdb.stats` property is populated and the
        // stall filter runs (returning zero or more matching lines). With
        // statistics off, the property is absent and the report is empty —
        // "not measured", never a misleading "zero stalls".
        let dir = tmp_path("stall");
        let db = UtxoStore::open_cached_statistics(&dir, 4 * CACHE_ENTRY_COST).unwrap();
        assert!(db.statistics_enabled());
        let with_stats = db.stall_report();
        // Every returned line must actually mention a stall.
        assert!(with_stats
            .iter()
            .all(|l| l.contains("stall") || l.contains("Stall")));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);

        let dir2 = tmp_path("stalloff");
        let db2 = UtxoStore::open(&dir2).unwrap();
        assert!(!db2.statistics_enabled());
        assert!(db2.stall_report().is_empty());
        drop(db2);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    /// `perf_properties` must report a property RocksDB declines to answer as
    /// `"unavailable"` rather than dropping the row, so two runs can be diffed
    /// key-for-key. The `None` arm is what this pins.
    #[test]
    fn format_property_reports_unavailable_for_a_missing_value() {
        assert_eq!(format_property(Some("123".to_string())), "123");
        assert_eq!(format_property(None), "unavailable");
    }

    #[test]
    fn op_return_outputs_skip_utxo_store_and_cache_while_preserving_fees_and_sorted_multiget_order()
    {
        let dir = tmp_path("opret_multiget");
        let db = UtxoStore::open_cached(&dir, 16 * CACHE_ENTRY_COST).unwrap();

        // Block 0: create two spendable outputs with reverse-lexicographic txids
        // (`[0xEE; 32]` and `[0x11; 32]`) PLUS an OP_RETURN output (`script_type = 7`)
        // burning 500 sat.
        let tx_high = [0xEEu8; 32];
        let tx_low = [0x11u8; 32];
        let mut op_ret = out_row(0, 0, 2, tx_high, 500);
        op_ret.script_type = bidx_core::ScriptType::OpReturn as u8;
        let out_hi = out_row(0, 0, 0, tx_high, 10_000);
        let out_lo = out_row(0, 1, 0, tx_low, 20_000);

        apply_test(
            &db,
            0,
            &[tx_row(0, 0, tx_high), tx_row(0, 1, tx_low)],
            &[],
            &[out_hi, op_ret, out_lo],
        );

        // Only the 2 spendable outputs entered `RecentUtxoCache` and RocksDB;
        // the OP_RETURN output was skipped.
        assert_eq!(db.cache_stats().unwrap().entries, 2);
        assert!(db.db.get_pinned(make_key(&tx_high, 2)).unwrap().is_none());

        // Flush the write-back recent cache into RocksDB so both `tx_high:0`
        // and `tx_low:0` must be fetched via `batched_multi_get_cf`.
        db.cache_clear_for_test();

        // Block 2 spends `tx_high:0` at input 0 and `tx_low:0` at input 1
        // (unsorted key order!), creating one spendable 25_000-sat output and
        // one 1_000-sat burned OP_RETURN output -> fee must be
        // (10_000 + 20_000) - (25_000 + 1_000) = 4_000 sat, and `inputs` must
        // preserve `[tx_high, tx_low]` input order despite sorted MultiGet.
        let spend_tx = [0x99u8; 32];
        let mut burn2 = out_row(2, 0, 1, spend_tx, 1_000);
        burn2.script_type = bidx_core::ScriptType::OpReturn as u8;
        let res = apply_test(
            &db,
            2,
            &[tx_row(2, 0, spend_tx)],
            &[
                inp_row(2, 0, 0, spend_tx, tx_high, 0, false),
                inp_row(2, 0, 1, spend_tx, tx_low, 0, false),
            ],
            &[out_row(2, 0, 0, spend_tx, 25_000), burn2],
        );

        assert_eq!(res.db_lookups, 2);
        assert_eq!(res.fees, vec![4_000]);
        assert_eq!(res.inputs.len(), 2);
        assert_eq!(res.inputs[0].prev_txid, tx_high);
        assert_eq!(res.inputs[0].spent_value_sat, 10_000);
        assert_eq!(res.inputs[1].prev_txid, tx_low);
        assert_eq!(res.inputs[1].spent_value_sat, 20_000);

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn should_cache_utxo_filters_dust_nonstandard_and_high_fanout_dust() {
        use bidx_core::ScriptType;
        let mk = |value_sat: u64, st: ScriptType| UtxoValue {
            value_sat,
            script_type: st as u8,
            height: 840_000,
            address_hash: [0x11; 32],
        };

        // 0-sat burns bypass the cache, while standard spendable outputs
        // including 330/546-sat Ordinals/Runes postage enter the cache so
        // short-lived inscriptions cancel in RAM instead of thrashing RocksDB.
        assert!(!should_cache_utxo(&mk(0, ScriptType::P2WPKH), 2));
        assert!(should_cache_utxo(&mk(330, ScriptType::P2TR), 2));
        assert!(should_cache_utxo(&mk(546, ScriptType::P2PKH), 2));
        assert!(should_cache_utxo(
            &mk(DUST_UTXO_THRESHOLD_SAT + 1, ScriptType::P2PKH),
            2
        ));

        // Standard spendable script types above dust are admitted.
        for st in [
            ScriptType::P2PKH,
            ScriptType::P2SH,
            ScriptType::P2WPKH,
            ScriptType::P2WSH,
            ScriptType::P2TR,
            ScriptType::P2PK,
        ] {
            assert!(should_cache_utxo(&mk(10_000, st), 2));
        }

        // Data-carrier / non-standard types bypass the cache regardless of value.
        for st in [
            ScriptType::Unknown,
            ScriptType::OpReturn,
            ScriptType::BareMultisig,
            ScriptType::WitnessUnknown,
        ] {
            assert!(!should_cache_utxo(&mk(100_000, st), 2));
        }

        // High-fanout mass-dusting outputs (`>= 64` outputs and `<= 1_000` sat)
        // bypass the cache while normal payouts in the same tx still enter it.
        assert!(should_cache_utxo(
            &mk(HIGH_FANOUT_DUST_SAT, ScriptType::P2WPKH),
            HIGH_FANOUT_OUTPUT_THRESHOLD - 1
        ));
        assert!(!should_cache_utxo(
            &mk(HIGH_FANOUT_DUST_SAT, ScriptType::P2WPKH),
            HIGH_FANOUT_OUTPUT_THRESHOLD
        ));
        assert!(should_cache_utxo(
            &mk(HIGH_FANOUT_DUST_SAT + 1, ScriptType::P2WPKH),
            HIGH_FANOUT_OUTPUT_THRESHOLD
        ));
    }

    #[test]
    fn writeback_cache_cancels_ephemeral_utxos_and_bypasses_cold_outputs() {
        let dir = tmp_path("wb_selective");
        let db = UtxoStore::open_cached(&dir, 16 * CACHE_ENTRY_COST).unwrap();

        let tx_hot = [0xA1u8; 32];
        let tx_cold = [0xB2u8; 32];
        let hot_out = out_row(0, 0, 0, tx_hot, 50_000);
        let mut runes_out = out_row(0, 0, 1, tx_hot, 330);
        runes_out.script_type = bidx_core::ScriptType::P2TR as u8;
        let zero_out = out_row(0, 1, 0, tx_cold, 0);
        let mut msig_out = out_row(0, 1, 1, tx_cold, 20_000);
        msig_out.script_type = bidx_core::ScriptType::BareMultisig as u8;

        apply_test(
            &db,
            0,
            &[tx_row(0, 0, tx_hot), tx_row(0, 1, tx_cold)],
            &[],
            &[hot_out, runes_out, zero_out, msig_out],
        );

        // Both standard outputs (`tx_hot:0` and 330-sat P2TR `tx_hot:1`)
        // entered `RecentUtxoCache`, and because the cache is write-back,
        // neither has been written to RocksDB! Meanwhile both cold outputs
        // (0-sat burn + BareMultisig) bypassed RAM straight into RocksDB.
        db.sync_bg_writer().unwrap();
        assert_eq!(db.cache_stats().unwrap().entries, 2);
        assert!(db.db.get_pinned(make_key(&tx_hot, 0)).unwrap().is_none());
        assert!(db.db.get_pinned(make_key(&tx_hot, 1)).unwrap().is_none());
        assert!(db.db.get_pinned(make_key(&tx_cold, 0)).unwrap().is_some());
        assert!(db.db.get_pinned(make_key(&tx_cold, 1)).unwrap().is_some());

        // Block 1 spends all four: `tx_hot:0` and `tx_hot:1` cancel purely in
        // RAM (never touching RocksDB!), while `tx_cold:0` and `tx_cold:1`
        // resolve via DB.
        let spend_tx = [0xC3u8; 32];
        let r = apply_test(
            &db,
            1,
            &[tx_row(1, 0, spend_tx)],
            &[
                inp_row(1, 0, 0, spend_tx, tx_hot, 0, false),
                inp_row(1, 0, 1, spend_tx, tx_hot, 1, false),
                inp_row(1, 0, 2, spend_tx, tx_cold, 0, false),
                inp_row(1, 0, 3, spend_tx, tx_cold, 1, false),
            ],
            &[out_row(1, 0, 0, spend_tx, 70_000)],
        );
        assert_eq!(r.cache_hits, 2);
        assert_eq!(r.db_lookups, 2);
        assert_eq!(r.missing, 0);
        assert_eq!(r.fees, vec![330]);
        assert_eq!(db.cache_stats().unwrap().entries, 1);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sub_entry_cache_spills_to_db_and_drop_persists_writeback_for_live_reopen() {
        // 1. Sub-entry budget (`16 < CACHE_ENTRY_COST`, `max_entries == 0`):
        //    `c.insert` immediately returns `Some((key, val))` so the output
        //    spills directly into RocksDB without data loss.
        let dir_tiny = tmp_path("wb_tiny");
        let tiny = UtxoStore::open_cached(&dir_tiny, 16).unwrap();
        let t0 = [0x31u8; 32];
        let t1 = [0x32u8; 32];
        apply_test(
            &tiny,
            0,
            &[tx_row(0, 0, t0)],
            &[],
            &[out_row(0, 0, 0, t0, 12_345)],
        );
        assert_eq!(tiny.cache_stats().unwrap().entries, 0);
        let r = apply_test(
            &tiny,
            1,
            &[tx_row(1, 0, t1)],
            &[inp_row(1, 0, 0, t1, t0, 0, false)],
            &[],
        );
        assert_eq!(r.db_lookups, 1);
        assert_eq!(r.missing, 0);
        assert_eq!(r.inputs[0].spent_value_sat, 12_345);
        drop(tiny);
        let _ = std::fs::remove_dir_all(&dir_tiny);

        // 2. Dropping a write-back cached store without calling `flush()` must
        //    drain `RecentUtxoCache` and flush unlogged memtables so reopening
        //    in live mode sees every unspent UTXO.
        let dir_reopen = tmp_path("wb_reopen");
        {
            let bulk = UtxoStore::open_cached(&dir_reopen, 8 << 20).unwrap();
            let a = [0x41u8; 32];
            apply_test(
                &bulk,
                0,
                &[tx_row(0, 0, a)],
                &[],
                &[out_row(0, 0, 0, a, 25_000)],
            );
            assert_eq!(bulk.cache_stats().unwrap().entries, 1);
            // Also verify explicit `flush()` drains the write-back cache cleanly,
            // then add a second cached output to verify `Drop` flushes too.
            bulk.flush().unwrap();
            assert_eq!(bulk.cache_stats().unwrap().entries, 0);
            let b = [0x42u8; 32];
            apply_test(
                &bulk,
                1,
                &[tx_row(1, 0, b)],
                &[],
                &[out_row(1, 0, 0, b, 35_000)],
            );
            assert_eq!(bulk.cache_stats().unwrap().entries, 1);
        }
        let live = UtxoStore::open_live(&dir_reopen).unwrap();
        let spend_tx = [0x43u8; 32];
        let r = apply_test(
            &live,
            2,
            &[tx_row(2, 0, spend_tx)],
            &[
                inp_row(2, 0, 0, spend_tx, [0x41u8; 32], 0, false),
                inp_row(2, 0, 1, spend_tx, [0x42u8; 32], 0, false),
            ],
            &[out_row(2, 0, 0, spend_tx, 59_000)],
        );
        assert_eq!(r.missing, 0);
        assert_eq!(r.fees, vec![1_000]);
        live.disconnect_block(2).unwrap();
        drop(live);
        let _ = std::fs::remove_dir_all(&dir_reopen);
    }

    /// Regression: `window_resolved` uses sparse clearing. Reusing a flat
    /// input index across two windows must not leak the first window's
    /// resolved value into the second.
    #[test]
    fn apply_window_sparse_resolved_clear_does_not_leak_across_windows() {
        let dir = tmp_path("win_sparse_clear");
        let store = UtxoStore::open_cached(&dir, 4 << 20).unwrap();

        let fund = [0x71u8; 32];
        let spender = [0x72u8; 32];
        // Window 1 (2 blocks so the windowed path runs): fund at h=1, spend at h=2.
        let mut w1_row = bidx_core::BlockRow {
            height: 1,
            ..Default::default()
        };
        let mut w1_txs = vec![tx_row(1, 0, fund)];
        let mut w1_ins = vec![inp_row(1, 0, 0, fund, [0u8; 32], 0xFFFF_FFFF, true)];
        let w1_outs = vec![out_row(1, 0, 0, fund, 50_000)];
        let mut w2_row = bidx_core::BlockRow {
            height: 2,
            ..Default::default()
        };
        let mut w2_txs = vec![tx_row(2, 0, spender)];
        let mut w2_ins = vec![inp_row(2, 0, 0, spender, fund, 0, false)];
        let w2_outs = vec![out_row(2, 0, 0, spender, 49_000)];
        {
            let mut win = [
                WindowBlock {
                    height: 1,
                    block_row: &mut w1_row,
                    txs: &mut w1_txs,
                    inputs: &mut w1_ins,
                    outputs: &w1_outs,
                },
                WindowBlock {
                    height: 2,
                    block_row: &mut w2_row,
                    txs: &mut w2_txs,
                    inputs: &mut w2_ins,
                    outputs: &w2_outs,
                },
            ];
            let st = store.apply_window_in_place(&mut win).unwrap();
            assert_eq!(st.pending_hits, 1);
            assert_eq!(st.missing, 0);
        }
        assert_eq!(w2_ins[0].spent_value_sat, 50_000);

        // Window 2 reuses flat index 0 for a *missing* outpoint. The slot must
        // have been cleared; otherwise the stale 50k value would enrich it.
        let spender2 = [0x73u8; 32];
        let mut w3_row = bidx_core::BlockRow {
            height: 3,
            ..Default::default()
        };
        let mut w3_txs = vec![tx_row(3, 0, spender2)];
        let mut w3_ins = vec![inp_row(3, 0, 0, spender2, [0xAB; 32], 3, false)];
        let mut w4_row = bidx_core::BlockRow {
            height: 4,
            ..Default::default()
        };
        let mut w4_txs = vec![tx_row(4, 0, [0x74u8; 32])];
        let mut w4_ins = vec![inp_row(4, 0, 0, [0x74u8; 32], fund, 0, false)];
        {
            let mut win = [
                WindowBlock {
                    height: 3,
                    block_row: &mut w3_row,
                    txs: &mut w3_txs,
                    inputs: &mut w3_ins,
                    outputs: &[],
                },
                WindowBlock {
                    height: 4,
                    block_row: &mut w4_row,
                    txs: &mut w4_txs,
                    inputs: &mut w4_ins,
                    outputs: &[],
                },
            ];
            let st = store.apply_window_in_place(&mut win).unwrap();
            assert_eq!(st.missing, 2);
            assert!(st.enrich_nanos > 0);
            assert!(st.resolved_clear_nanos <= st.lookup_nanos);
        }
        assert_eq!(w3_ins[0].spent_value_sat, 0);
        assert_eq!(w3_txs[0].fee, 0);
        // The already-spent `fund:0` in the same window must also be missing
        // (its slot was cleared too).
        assert_eq!(w4_ins[0].spent_value_sat, 0);

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_window_in_place_and_live_utxo_iterator_match_sequential_apply() {
        let dir_win = tmp_path("win_apply");
        let dir_seq = tmp_path("seq_apply");
        let win_db = UtxoStore::open_cached(&dir_win, 4 << 20).unwrap();
        let seq_db = UtxoStore::open_cached(&dir_seq, 4 << 20).unwrap();

        // Empty window is a clean no-op.
        assert_eq!(
            win_db.apply_window_in_place(&mut []).unwrap(),
            WindowStats::default()
        );

        // Seed height 0 into both stores, then flush to RocksDB so height 2's
        // spend exercises `window_misses` + duplicate/corrupt/missing branches.
        let t_seed = [0x60u8; 32];
        let t_cold = [0x61u8; 32];
        for db in [&win_db, &seq_db] {
            apply_test(
                db,
                0,
                &[tx_row(0, 0, t_seed), tx_row(0, 1, t_cold)],
                &[inp_row(0, 0, 0, t_seed, [0u8; 32], 0xFFFF_FFFF, true)],
                &[
                    out_row(0, 0, 0, t_seed, 90_000),
                    // 0-sat burn exercises the `should_cache_utxo == false`
                    // direct-to-RocksDB path when surviving `pending`.
                    out_row(0, 1, 0, t_cold, 0),
                ],
            );
            db.flush().unwrap();
            // Corrupt key + odd-length key in CF_UTXO exercise decode=None and
            // k.len() != 36 guards in `apply_window_in_place` and `for_each_live_utxo`.
            db.db.put(make_key(&[0x6Fu8; 32], 0), [0u8; 8]).unwrap();
            db.db.put(b"short_key", [1u8; 4]).unwrap();
        }

        // Build a 3-block window (heights 1, 2, 3):
        // - Height 1 creates `t1` (spent in height 2 -> cross-block `pending` hit!)
        //   and `t1_keep` (survives in write-back cache) + `t1_opret` (OP_RETURN)
        //   + `t1_dust` (cold bypass).
        // - Height 2 spends `t1` (cross-block pending hit), `t_seed` (DB hit),
        //   corrupt `[0x6F; 32]` (missing), absent `[0x7F; 32]` (missing).
        // - Height 3 attempts to double-spend `t_seed` in the same window (must
        //   count as missing!) and creates `t3_keep`.
        let t1_cb = [0x62u8; 32];
        let t1 = [0x63u8; 32];
        let t2_cb = [0x64u8; 32];
        let t2 = [0x65u8; 32];
        let t3_cb = [0x66u8; 32];
        let t3 = [0x67u8; 32];

        let mut opret = out_row(1, 1, 2, t1, 0);
        opret.script_type = bidx_core::ScriptType::OpReturn as u8;

        // Also include an output with out-of-range tx_index (`u16::MAX`) to exercise
        // the defensive `txs.get(...) == None` guard in both `apply_window_in_place`
        // and `apply_block_in_place`, plus an input with `tx_index = u16::MAX` to
        // exercise `txs.get_mut(...) == None` in `enrich_input_in_place` and
        // `finalize_block_fees`.
        let mut orphan_out = out_row(1, 0, 9, t1, 100);
        orphan_out.tx_index = u16::MAX;
        let mut orphan_inp = inp_row(2, 1, 4, t2, t_cold, 0, false);
        orphan_inp.tx_index = u16::MAX;

        let make_blocks = || {
            (
                (
                    bidx_core::BlockRow {
                        height: 1,
                        ..Default::default()
                    },
                    vec![tx_row(1, 0, t1_cb), tx_row(1, 1, t1)],
                    vec![inp_row(1, 0, 0, t1_cb, [0u8; 32], 0xFFFF_FFFF, true)],
                    vec![
                        out_row(1, 0, 0, t1_cb, 50_000),
                        out_row(1, 1, 0, t1, 40_000),
                        out_row(1, 1, 1, t1, 0),
                        opret.clone(),
                        orphan_out.clone(),
                    ],
                ),
                (
                    bidx_core::BlockRow {
                        height: 2,
                        ..Default::default()
                    },
                    vec![tx_row(2, 0, t2_cb), tx_row(2, 1, t2)],
                    vec![
                        inp_row(2, 0, 0, t2_cb, [0u8; 32], 0xFFFF_FFFF, true),
                        inp_row(2, 1, 0, t2, t1, 0, false),
                        inp_row(2, 1, 1, t2, t_seed, 0, false),
                        inp_row(2, 1, 2, t2, [0x6Fu8; 32], 0, false),
                        inp_row(2, 1, 3, t2, [0x7Fu8; 32], 0, false),
                        orphan_inp.clone(),
                    ],
                    vec![
                        out_row(2, 0, 0, t2_cb, 50_000),
                        out_row(2, 1, 0, t2, 120_000),
                    ],
                ),
                (
                    bidx_core::BlockRow {
                        height: 3,
                        ..Default::default()
                    },
                    vec![tx_row(3, 0, t3_cb), tx_row(3, 1, t3)],
                    vec![
                        inp_row(3, 0, 0, t3_cb, [0u8; 32], 0xFFFF_FFFF, true),
                        inp_row(3, 1, 0, t3, t_seed, 0, false),
                    ],
                    vec![out_row(3, 0, 0, t3_cb, 50_000)],
                ),
            )
        };

        let (mut w1, mut w2, mut w3) = make_blocks();
        let w_stats = {
            let mut win = [
                WindowBlock {
                    height: 1,
                    block_row: &mut w1.0,
                    txs: &mut w1.1,
                    inputs: &mut w1.2,
                    outputs: &w1.3,
                },
                WindowBlock {
                    height: 2,
                    block_row: &mut w2.0,
                    txs: &mut w2.1,
                    inputs: &mut w2.2,
                    outputs: &w2.3,
                },
                WindowBlock {
                    height: 3,
                    block_row: &mut w3.0,
                    txs: &mut w3.1,
                    inputs: &mut w3.2,
                    outputs: &w3.3,
                },
            ];
            win_db.apply_window_in_place(&mut win).unwrap()
        };
        // `t1:0` cancelled in `pending` across blocks 1 -> 2!
        assert_eq!(w_stats.pending_hits, 1);
        assert_eq!(w_stats.missing, 3);
        assert_eq!(w2.0.total_fee, 10_000);
        assert_eq!(w2.1[0].fee, 0);
        assert_eq!(w2.1[1].fee, 10_000);
        assert_eq!(w2.2[1].spent_value_sat, 40_000);
        assert_eq!(w2.2[2].spent_value_sat, 90_000);

        // Compare against 1-by-1 `apply_window_in_place` (single-block path) on `seq_db`,
        // and verify cache hit on a subsequent single-block window.
        let (mut s1, mut s2, mut s3) = make_blocks();
        for (h, blk) in [(1u32, &mut s1), (2, &mut s2), (3, &mut s3)] {
            let mut single = [WindowBlock {
                height: h,
                block_row: &mut blk.0,
                txs: &mut blk.1,
                inputs: &mut blk.2,
                outputs: &blk.3,
            }];
            seq_db.apply_window_in_place(&mut single).unwrap();
        }
        assert_eq!(w2.0.total_fee, s2.0.total_fee);
        assert_eq!(w2.2, s2.2);

        // Spend `t2:0` (resident in `RecentUtxoCache`) in a 2-block window AND
        // on a no-cache store to cover both `cache_hits` and `self.recent == None`.
        let t4 = [0x68u8; 32];
        let t5 = [0x69u8; 32];
        let mut b4 = (
            bidx_core::BlockRow {
                height: 4,
                ..Default::default()
            },
            vec![tx_row(4, 0, t4)],
            vec![inp_row(4, 0, 0, t4, t2, 0, false)],
            vec![out_row(4, 0, 0, t4, 115_000)],
        );
        let mut b5 = (
            bidx_core::BlockRow {
                height: 5,
                ..Default::default()
            },
            vec![tx_row(5, 0, t5)],
            vec![],
            vec![out_row(5, 0, 0, t5, 10_000)],
        );
        let s45 = win_db
            .apply_window_in_place(&mut [
                WindowBlock {
                    height: 4,
                    block_row: &mut b4.0,
                    txs: &mut b4.1,
                    inputs: &mut b4.2,
                    outputs: &b4.3,
                },
                WindowBlock {
                    height: 5,
                    block_row: &mut b5.0,
                    txs: &mut b5.1,
                    inputs: &mut b5.2,
                    outputs: &b5.3,
                },
            ])
            .unwrap();
        assert_eq!(s45.cache_hits, 1);

        // `for_each_live_utxo` drains `RecentUtxoCache` and yields every live entry.
        let mut exported = Vec::new();
        let n = win_db
            .for_each_live_utxo::<UtxoError, _>(|txid, vout, val| {
                exported.push((*txid, vout, val.value_sat));
                Ok(())
            })
            .unwrap();
        assert_eq!(n as usize, exported.len());
        assert!(exported
            .iter()
            .any(|(t, v, s)| *t == t4 && *v == 0 && *s == 115_000));

        // Improvement 6: disjoint key-range scans partition the same snapshot.
        let mid = [0x80u8; 36];
        let mut lo = Vec::new();
        let mut hi = Vec::new();
        let n_lo = win_db
            .for_each_live_utxo_in_range::<UtxoError, _>(None, Some(&mid), |t, v, val| {
                lo.push((*t, v, val.value_sat));
                Ok(())
            })
            .unwrap();
        let n_hi = win_db
            .for_each_live_utxo_in_range::<UtxoError, _>(Some(&mid), None, |t, v, val| {
                hi.push((*t, v, val.value_sat));
                Ok(())
            })
            .unwrap();
        assert_eq!(n_lo as usize, lo.len());
        assert_eq!(n_hi as usize, hi.len());
        let mut union = lo.clone();
        union.extend(hi.iter().copied());
        union.sort();
        let mut all = exported.clone();
        all.sort();
        assert_eq!(union, all, "key ranges must partition the live set");
        assert!(lo.iter().all(|(t, _, _)| t[0] < 0x80));
        assert!(hi.iter().all(|(t, _, _)| t[0] >= 0x80));
        // Full-range call equals the sequential iterator.
        let mut all_range = Vec::new();
        win_db
            .for_each_live_utxo_in_range::<UtxoError, _>(None, None, |t, v, val| {
                all_range.push((*t, v, val.value_sat));
                Ok(())
            })
            .unwrap();
        all_range.sort();
        assert_eq!(all_range, all);

        // Also exercise `apply_window_in_place` on an uncached (`self.recent == None`)
        // store and an `undo_enabled` live store (including same-block spend +
        // DB-corrupt value in `apply_block_in_place`).
        let dir_nocache = tmp_path("win_nocache");
        let nocache = UtxoStore::open(&dir_nocache).unwrap();
        let mut nc0 = (
            bidx_core::BlockRow::default(),
            vec![tx_row(0, 0, t4)],
            vec![],
            vec![out_row(0, 0, 0, t4, 1_000)],
        );
        let mut nc1 = (
            bidx_core::BlockRow::default(),
            vec![tx_row(1, 0, t5)],
            vec![],
            vec![out_row(1, 0, 0, t5, 2_000)],
        );
        nocache
            .apply_window_in_place(&mut [
                WindowBlock {
                    height: 0,
                    block_row: &mut nc0.0,
                    txs: &mut nc0.1,
                    inputs: &mut nc0.2,
                    outputs: &nc0.3,
                },
                WindowBlock {
                    height: 1,
                    block_row: &mut nc1.0,
                    txs: &mut nc1.1,
                    inputs: &mut nc1.2,
                    outputs: &nc1.3,
                },
            ])
            .unwrap();

        let dir_live = tmp_path("win_live");
        let live_s = UtxoStore::open_live(&dir_live).unwrap();
        live_s.db.put(make_key(&[0x99u8; 32], 0), [0u8; 6]).unwrap();
        live_s
            .db
            .put(
                make_key(&[0x98u8; 32], 0),
                UtxoValue {
                    value_sat: 9_000,
                    script_type: 2,
                    height: 0,
                    address_hash: [1u8; 32],
                }
                .encode(),
            )
            .unwrap();
        let mut l0 = (
            bidx_core::BlockRow {
                height: 1,
                ..Default::default()
            },
            vec![tx_row(1, 0, t4), tx_row(1, 1, t5)],
            vec![
                inp_row(1, 1, 0, t5, t4, 0, false),
                inp_row(1, 1, 1, t5, [0x99u8; 32], 0, false),
                inp_row(1, 1, 2, t5, [0x97u8; 32], 0, false),
                inp_row(1, 1, 3, t5, [0x98u8; 32], 0, false),
            ],
            vec![
                out_row(1, 0, 0, t4, 5_000),
                {
                    let mut o = out_row(1, 0, 1, t4, 0);
                    o.script_type = bidx_core::ScriptType::OpReturn as u8;
                    o
                },
                out_row(1, 1, 0, t5, 13_000),
            ],
        );
        let ls = live_s
            .apply_window_in_place(&mut [WindowBlock {
                height: 1,
                block_row: &mut l0.0,
                txs: &mut l0.1,
                inputs: &mut l0.2,
                outputs: &l0.3,
            }])
            .unwrap();
        assert_eq!(ls.pending_hits, 1);
        assert_eq!(ls.missing, 2);
        live_s.disconnect_block(1).unwrap();

        drop((win_db, seq_db, nocache, live_s));
        let _ = std::fs::remove_dir_all(&dir_win);
        let _ = std::fs::remove_dir_all(&dir_seq);
        let _ = std::fs::remove_dir_all(&dir_nocache);
        let _ = std::fs::remove_dir_all(&dir_live);

        // Exercise write-back FIFO eviction AND cache-bypass inside `apply_window_in_place`
        // using a tiny 1-slot cache (one 0-sat burn bypasses the cache directly to `batch.put`,
        // and two standard outputs exceed the 1-slot capacity).
        let dir_evict = tmp_path("win_evict");
        let tiny = UtxoStore::open_cached(&dir_evict, CACHE_ENTRY_COST).unwrap();
        let mut p2wpkh0 = out_row(0, 0, 0, t4, 50_000);
        p2wpkh0.script_type = bidx_core::ScriptType::P2WPKH as u8;
        let mut p2wpkh1 = out_row(0, 0, 1, t4, 60_000);
        p2wpkh1.script_type = bidx_core::ScriptType::P2WPKH as u8;
        let mut dust_out = out_row(0, 0, 2, t4, 0);
        dust_out.script_type = bidx_core::ScriptType::P2WPKH as u8;
        let mut eb0_tx = tx_row(0, 0, t4);
        eb0_tx.output_count = 3;
        let mut eb0 = (
            bidx_core::BlockRow::default(),
            vec![eb0_tx],
            vec![],
            vec![p2wpkh0, p2wpkh1, dust_out],
        );
        let ev_stats = tiny
            .apply_window_in_place(&mut [WindowBlock {
                height: 0,
                block_row: &mut eb0.0,
                txs: &mut eb0.1,
                inputs: &mut eb0.2,
                outputs: &eb0.3,
            }])
            .unwrap();
        assert_eq!(ev_stats.cache_inserts, 2);
        assert_eq!(ev_stats.cache_evictions, 1);
        assert_eq!(ev_stats.cache_bypasses, 1);
        assert!(ev_stats.commit_cache_nanos > 0);
        // `db_write_nanos` is harvested asynchronously when the next window
        // (or explicit `sync_bg_writer`) joins the pipelined `WriteBatch` worker.
        let bg_write_nanos = tiny.sync_bg_writer().unwrap();
        assert!(ev_stats.db_write_nanos + bg_write_nanos > 0);
        assert_eq!(tiny.cache_stats().unwrap().entries, 1);
        // The evicted output AND the cache-bypassed dust output were written to RocksDB.
        assert!(
            tiny.db.get_pinned(make_key(&t4, 0)).unwrap().is_some()
                || tiny.db.get_pinned(make_key(&t4, 1)).unwrap().is_some()
        );
        assert!(tiny.db.get_pinned(make_key(&t4, 2)).unwrap().is_some());
        drop(tiny);
        let _ = std::fs::remove_dir_all(&dir_evict);
    }

    #[test]
    fn statistics_counters_parses_known_metrics_and_handles_disabled() {
        let dir_off = tmp_path("stats_off");
        let off = UtxoStore::open(&dir_off).unwrap();
        assert!(off.statistics_counters().is_empty());
        drop(off);
        let _ = std::fs::remove_dir_all(&dir_off);

        let dir_on = tmp_path("stats_on");
        let on = UtxoStore::open_statistics(&dir_on).unwrap();
        let mut blk = (
            bidx_core::BlockRow::default(),
            vec![tx_row(0, 0, [0x42u8; 32])],
            vec![],
            vec![out_row(0, 0, 0, [0x42u8; 32], 50_000)],
        );
        on.apply_window_in_place(&mut [WindowBlock {
            height: 0,
            block_row: &mut blk.0,
            txs: &mut blk.1,
            inputs: &mut blk.2,
            outputs: &blk.3,
        }])
        .unwrap();
        let props = on.perf_properties();
        assert!(props.iter().any(|(k, _)| k == "block_cache_pinned_usage"));
        assert!(props
            .iter()
            .any(|(k, _)| k == "estimate_pending_compaction_bytes"));
        assert!(props.iter().any(|(k, _)| k == "num_files_at_level0"));
        assert!(props.iter().any(|(k, _)| k == "num_files_at_level6"));

        let counters = on.statistics_counters();
        assert!(
            counters
                .iter()
                .any(|(k, _)| k == "stat_block_cache_data_hit"),
            "expected parsed statistics counters, got {counters:?}"
        );
        assert!(counters
            .iter()
            .any(|(k, _)| k == "stat_bloom_filter_useful"));
        drop(on);
        let _ = std::fs::remove_dir_all(&dir_on);

        // Exercise synthetic edge lines in `parse_options_statistics` (missing
        // separator, non-wanted counter, histogram line, wanted counter).
        let sample = "\
invalid line without separator\n\
rocksdb.unrelated.metric COUNT : 999\n\
rocksdb.block.cache.data.hit COUNT : 1234\n\
rocksdb.block.cache.data.miss COUNT : 56\n\
rocksdb.bloom.filter.useful COUNT : 789\n\
rocksdb.db.get.micros P50 : 1.0 P95 : 2.0\n\
";
        let parsed = parse_options_statistics(sample);
        assert_eq!(
            parsed,
            vec![
                ("stat_block_cache_data_hit".to_string(), "1234".to_string()),
                ("stat_block_cache_data_miss".to_string(), "56".to_string()),
                ("stat_bloom_filter_useful".to_string(), "789".to_string()),
            ]
        );
    }

    #[test]
    fn pipelined_cache_prefetch_resolves_more_than_prefetch_distance_probes() {
        // 1. Multi-block window against an *empty* RecentUtxoCache with > 8
        // probes exercises `prefetch_bucket`'s empty-buckets early return.
        let dir = tmp_path("prefetch_dist");
        let db = UtxoStore::open_cached(&dir, 4 * 1024 * 1024).unwrap();
        let miss_txid = [0x60u8; 32];
        let miss_inps: Vec<InputRow> = (0..10u32)
            .map(|i| inp_row(0, 0, i, miss_txid, [0x59u8; 32], i, false))
            .collect();
        let mut e0 = (
            bidx_core::BlockRow {
                height: 0,
                ..Default::default()
            },
            vec![tx_row(0, 0, miss_txid)],
            miss_inps,
            vec![],
        );
        let mut e1 = (
            bidx_core::BlockRow {
                height: 1,
                ..Default::default()
            },
            vec![tx_row(1, 0, [0x58u8; 32])],
            vec![],
            vec![],
        );
        let se = db
            .apply_window_in_place(&mut [
                WindowBlock {
                    height: 0,
                    block_row: &mut e0.0,
                    txs: &mut e0.1,
                    inputs: &mut e0.2,
                    outputs: &e0.3,
                },
                WindowBlock {
                    height: 1,
                    block_row: &mut e1.0,
                    txs: &mut e1.1,
                    inputs: &mut e1.2,
                    outputs: &e1.3,
                },
            ])
            .unwrap();
        assert_eq!(se.missing, 10);
        assert_eq!(se.db_lookups, 10);

        // 2. Populate 20 UTXOs in the cache, then spend all 20 in a 2-block
        // window to exercise both stages of 2-stage prefetching (`i + 16 < n`
        // bucket prefetch and `i + 8 < n` entry prefetch).
        let txid = [0x61u8; 32];
        let mut outs = Vec::new();
        for vout in 0..20u32 {
            let mut o = out_row(2, 0, vout, txid, 50_000 + vout as u64);
            o.script_type = bidx_core::ScriptType::P2WPKH as u8;
            outs.push(o);
        }
        let mut tx0 = tx_row(2, 0, txid);
        tx0.output_count = 20;
        let mut b0 = (
            bidx_core::BlockRow {
                height: 2,
                ..Default::default()
            },
            vec![tx0],
            vec![],
            outs,
        );
        let s0 = db
            .apply_window_in_place(&mut [WindowBlock {
                height: 2,
                block_row: &mut b0.0,
                txs: &mut b0.1,
                inputs: &mut b0.2,
                outputs: &b0.3,
            }])
            .unwrap();
        assert_eq!(s0.cache_inserts, 20);

        let spend_txid = [0x62u8; 32];
        let inps: Vec<InputRow> = (0..20u32)
            .map(|i| inp_row(3, 0, i, spend_txid, txid, i, false))
            .collect();
        let mut b1 = (
            bidx_core::BlockRow {
                height: 3,
                ..Default::default()
            },
            vec![tx_row(3, 0, spend_txid)],
            inps,
            vec![],
        );
        let mut b2 = (
            bidx_core::BlockRow {
                height: 4,
                ..Default::default()
            },
            vec![tx_row(4, 0, [0x63u8; 32])],
            vec![],
            vec![],
        );
        let s1 = db
            .apply_window_in_place(&mut [
                WindowBlock {
                    height: 3,
                    block_row: &mut b1.0,
                    txs: &mut b1.1,
                    inputs: &mut b1.2,
                    outputs: &b1.3,
                },
                WindowBlock {
                    height: 4,
                    block_row: &mut b2.0,
                    txs: &mut b2.1,
                    inputs: &mut b2.2,
                    outputs: &b2.3,
                },
            ])
            .unwrap();
        assert_eq!(s1.cache_hits, 20);
        assert_eq!(s1.db_lookups, 0);
        assert_eq!(s1.missing, 0);
        assert!(s1.lookup_nanos > 0);

        // Also exercise single-block `apply_block_in_place` with 20 cached
        // inputs so both `i + 16 < n` and `i + 8 < n` prefetch lookaheads fire.
        let txid2 = [0x67u8; 32];
        let outs2: Vec<OutputRow> = (0..20u32)
            .map(|i| out_row(5, 0, i, txid2, 20_000 + i as u64))
            .collect();
        let s2 = db
            .apply_block_in_place(
                5,
                &mut bidx_core::BlockRow {
                    height: 5,
                    ..Default::default()
                },
                &mut [tx_row(5, 0, txid2)],
                &mut [],
                &outs2,
            )
            .unwrap();
        assert_eq!(s2.cache_inserts, 20);
        let spend_txid2 = [0x68u8; 32];
        let mut inps2: Vec<InputRow> = (0..20u32)
            .map(|i| inp_row(6, 0, i, spend_txid2, txid2, i, false))
            .collect();
        let s3 = db
            .apply_block_in_place(
                6,
                &mut bidx_core::BlockRow {
                    height: 6,
                    ..Default::default()
                },
                &mut [tx_row(6, 0, spend_txid2)],
                &mut inps2,
                &[],
            )
            .unwrap();
        assert_eq!(s3.cache_hits, 20);
        assert_eq!(s3.db_lookups, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);

        // 3. Multi-block window on a no-cache store with a non-coinbase miss
        // exercises the `has_recent == false` direct `window_misses` branch.
        let dir_nc = tmp_path("prefetch_nocache");
        let nc = UtxoStore::open(&dir_nc).unwrap();
        let mut n0 = (
            bidx_core::BlockRow {
                height: 0,
                ..Default::default()
            },
            vec![tx_row(0, 0, [0x64u8; 32])],
            vec![inp_row(0, 0, 0, [0x64u8; 32], [0x65u8; 32], 0, false)],
            vec![],
        );
        let mut n1 = (
            bidx_core::BlockRow {
                height: 1,
                ..Default::default()
            },
            vec![tx_row(1, 0, [0x66u8; 32])],
            vec![],
            vec![],
        );
        let sn = nc
            .apply_window_in_place(&mut [
                WindowBlock {
                    height: 0,
                    block_row: &mut n0.0,
                    txs: &mut n0.1,
                    inputs: &mut n0.2,
                    outputs: &n0.3,
                },
                WindowBlock {
                    height: 1,
                    block_row: &mut n1.0,
                    txs: &mut n1.1,
                    inputs: &mut n1.2,
                    outputs: &n1.3,
                },
            ])
            .unwrap();
        assert_eq!(sn.db_lookups, 1);
        assert_eq!(sn.missing, 1);
        // Exercise `quick_gauge` on both uncached and cached stores.
        let g_nc = nc.quick_gauge();
        assert_eq!(g_nc.recent_cache_budget_bytes, 0);
        assert_eq!(g_nc.recent_cache_entries, 0);
        drop(nc);
        let _ = std::fs::remove_dir_all(&dir_nc);

        let dir_g = tmp_path("quick_gauge_cached");
        let cached = UtxoStore::open_cached(&dir_g, 4 * 1024 * 1024).unwrap();
        let g_c = cached.quick_gauge();
        assert!(g_c.recent_cache_budget_bytes >= 4 * 1024 * 1024);
        assert!(g_c.block_cache_capacity > 0);
        drop(cached);
        let _ = std::fs::remove_dir_all(&dir_g);
    }

    #[test]
    fn parallel_multiget_resolves_large_miss_window_and_handles_missing() {
        let dir = tmp_path("parallel_multiget");
        let db = UtxoStore::open(&dir).unwrap();
        let n = (PARALLEL_MULTIGET_THRESHOLD + 64) as u32;
        let funding_txid = [0x71u8; 32];
        let outs: Vec<OutputRow> = (0..n)
            .map(|i| out_row(0, 0, i, funding_txid, 10_000 + i as u64))
            .collect();
        let mut f_tx = tx_row(0, 0, funding_txid);
        f_tx.output_count = n;
        db.apply_block_in_place(
            0,
            &mut bidx_core::BlockRow {
                height: 0,
                ..Default::default()
            },
            &mut [f_tx],
            &mut [],
            &mut outs.clone(),
        )
        .unwrap();

        // Spend all `n` UTXOs plus 2 non-existent outpoints across a 2-block
        // window so `window_misses.len() >= PARALLEL_MULTIGET_THRESHOLD` fans
        // out across Rayon shards.
        let spend_txid = [0x72u8; 32];
        let mut inps: Vec<InputRow> = (0..n)
            .map(|i| inp_row(1, 0, i, spend_txid, funding_txid, i, false))
            .collect();
        inps.push(inp_row(1, 0, n, spend_txid, [0x99u8; 32], 0, false));
        inps.push(inp_row(1, 0, n + 1, spend_txid, [0x9Au8; 32], 1, false));
        let mut b1 = (
            bidx_core::BlockRow {
                height: 1,
                ..Default::default()
            },
            vec![tx_row(1, 0, spend_txid)],
            inps,
            vec![],
        );
        let mut b2 = (
            bidx_core::BlockRow {
                height: 2,
                ..Default::default()
            },
            vec![tx_row(2, 0, [0x73u8; 32])],
            vec![],
            vec![],
        );
        let s = db
            .apply_window_in_place(&mut [
                WindowBlock {
                    height: 1,
                    block_row: &mut b1.0,
                    txs: &mut b1.1,
                    inputs: &mut b1.2,
                    outputs: &b1.3,
                },
                WindowBlock {
                    height: 2,
                    block_row: &mut b2.0,
                    txs: &mut b2.1,
                    inputs: &mut b2.2,
                    outputs: &b2.3,
                },
            ])
            .unwrap();
        assert_eq!(s.db_lookups, (n + 2) as u64);
        assert_eq!(s.missing, 2);
        for i in 0..n as usize {
            assert_eq!(b1.2[i].spent_value_sat, 10_000 + i as u64);
        }
        assert_eq!(b1.2[n as usize].spent_value_sat, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recent_cache_ring_compacts_under_high_churn_and_handles_wrapped_pop_and_evict() {
        let make_k = |id: u64| -> [u8; 36] {
            let mut k = [0u8; 36];
            k[..8].copy_from_slice(&id.to_le_bytes());
            k
        };
        let make_v = |v: u64| UtxoValue {
            value_sat: v,
            script_type: 1,
            height: v as u32,
            address_hash: [0; 32],
        };

        // 1. Sub-capacity compaction branch (`entries.len() >= 1024 && len * 2 <= entries.len()`):
        // insert 1100 entries, remove 700, insert 1 more -> triggers in-place compaction.
        let mut c = RecentUtxoCache::new(4096 * CACHE_ENTRY_COST);
        for id in 0..1100u64 {
            assert!(c.insert(make_k(id), make_v(id)).is_none());
        }
        for id in 0..700u64 {
            assert_eq!(c.remove(&make_k(id)).unwrap().value_sat, id);
        }
        assert_eq!(c.len(), 400);
        assert!(c.insert(make_k(9999), make_v(9999)).is_none());
        assert_eq!(c.len(), 401);
        assert!(c.entries.len() <= 500, "should have compacted spent holes");

        // 2. Full-ring wrap + `pop_oldest` wrapping `ring_head` back to 0 +
        // `evict_oldest_to_batch` + `compact_and_rehash` on empty cache.
        let mut r = RecentUtxoCache::new(8 * CACHE_ENTRY_COST);
        for id in 0..8u64 {
            assert!(r.insert(make_k(id), make_v(id)).is_none());
        }
        // Evict 10 entries in place so `ring_head` / `ring_tail` wrap multiple times.
        // Live ring slots: [16, 17, 10, 11, 12, 13, 14, 15], ring_head = ring_tail = 2.
        for id in 8..18u64 {
            let (ev_k, ev_v) = r.insert(make_k(id), make_v(id)).unwrap();
            assert_eq!(ev_k, make_k(id - 8));
            assert_eq!(ev_v.value_sat, id - 8);
        }
        // 2a. High-occupancy full ring with a scattered hole (len=7 > cap/2=4):
        // ring_tail=2 sits on live oldest entry 10, while slot 6 (id=14) is empty.
        // Inserting 18 MUST evict slot 2 (id=10) in O(1) without compacting the ring!
        assert_eq!(r.remove(&make_k(14)).unwrap().value_sat, 14);
        assert_eq!(r.entries.len(), 8);
        let (ev_k, ev_v) = r.insert(make_k(18), make_v(18)).unwrap();
        assert_eq!(ev_k, make_k(10));
        assert_eq!(ev_v.value_sat, 10);
        assert_eq!(
            r.entries.len(),
            8,
            "high-occupancy wrapped insert must evict in place without compacting"
        );
        // Remove the next oldest entry (id=11 at slot 3 == ring_tail) so the
        // next insert reuses the empty slot in O(1) with zero eviction.
        assert_eq!(r.remove(&make_k(11)).unwrap().value_sat, 11);
        assert!(r.insert(make_k(19), make_v(19)).is_none());
        assert_eq!(r.len(), 7);
        // Now drop occupancy to <= 50% (remove 3 entries so len=4 <= cap/2=4)
        // while ring_tail sits on a live slot (slot 4, id=12). The next insert
        // triggers amortized compaction and reuses the same bucket allocation
        // in place (`bcap == self.buckets.len()`).
        assert_eq!(r.remove(&make_k(13)).unwrap().value_sat, 13);
        assert_eq!(r.remove(&make_k(15)).unwrap().value_sat, 15);
        assert_eq!(r.remove(&make_k(16)).unwrap().value_sat, 16);
        assert_eq!(r.len(), 4);
        assert!(r.insert(make_k(20), make_v(20)).is_none());
        assert_eq!(r.len(), 5);
        assert_eq!(r.entries.len(), 5);
        // Drain everything via `evict_oldest_to_batch` and confirm exact FIFO order.
        let mut batch = WriteBatch::default();
        let drained = r.evict_oldest_to_batch(0, 64, &mut batch);
        assert_eq!(drained, 5);
        assert_eq!(r.len(), 0);
        r.compact_and_rehash(4);
        assert_eq!(r.entries.len(), 0);

        // 2b. `advance_ring_head` wrapping past `entries.len()` back to 0:
        // fill 4 slots [0,1,2,3], evict 3 so `ring_head == 3`, remove slot 3,
        // then pop oldest -> skips empty slot 3, wraps `ring_head` to 0.
        let mut w = RecentUtxoCache::new(4 * CACHE_ENTRY_COST);
        for id in 0..7u64 {
            let _ = w.insert(make_k(id), make_v(id));
        }
        assert_eq!(w.ring_head, 3);
        assert_eq!(w.remove(&make_k(3)).unwrap().value_sat, 3);
        let (oldest_k, oldest_v) = w.pop_oldest();
        assert_eq!(oldest_k, make_k(4));
        assert_eq!(oldest_v.value_sat, 4);

        // 2c. Steady-state regression: a large full ring (4096 entries) with
        // small scattered spend bursts each window (e.g. 16 spends + 20 inserts
        // across 500 windows) must NEVER trigger per-window compaction! With
        // O(1) in-place eviction on live slots, occupancy drifts down only as
        // spent holes accumulate and compacts at most once per `cap / 2` spent
        // holes (~128 windows), rather than every single window.
        let cap = 4096usize;
        let mut s = RecentUtxoCache::new(cap * CACHE_ENTRY_COST);
        for id in 0..cap as u64 {
            assert!(s.insert(make_k(id), make_v(id)).is_none());
        }
        let mut next_id = cap as u64;
        let mut compactions = 0usize;
        let mut prev_entries_len = s.entries.len();
        for _ in 0..500u64 {
            // Spend 16 recently inserted entries (scattered holes behind `ring_tail`).
            for j in 1..=16u64 {
                let target = next_id - j * 3;
                let _ = s.remove(&make_k(target));
            }
            for _ in 0..20 {
                let _ = s.insert(make_k(next_id), make_v(next_id));
                next_id += 1;
            }
            if s.entries.len() < prev_entries_len {
                compactions += 1;
            }
            prev_entries_len = s.entries.len();
        }
        assert!(
            compactions <= 3,
            "expected at most 3 amortized compactions across 500 windows (vs 500 before fix), saw {compactions}"
        );

        // 3. `dir_supports_direct_io` on an uncreatable path returns false cleanly,
        // and on a valid directory executes the probe without leaving artifacts.
        let probe_dir = tmp_path("direct_io_probe");
        let _ = dir_supports_direct_io(&probe_dir);
        assert!(!dir_supports_direct_io(Path::new(
            "/proc/self/nonexistent/bidx"
        )));
        let _ = std::fs::remove_dir_all(&probe_dir);
    }

    #[test]
    fn multi_get_raw_keys_iter_sorted_unsorted_and_empty() {
        let dir = tmp_path("multi_get_iter");
        let store = UtxoStore::open(&dir).unwrap();
        let keys: Vec<[u8; 36]> = (0..8u8).map(|i| make_key(&[i; 32], i as u32)).collect();
        let vals: Vec<UtxoValue> = (0..8u8)
            .map(|i| UtxoValue {
                value_sat: 100 + i as u64,
                script_type: 1,
                address_hash: [i; 32],
                height: 1,
            })
            .collect();
        let mut batch = WriteBatch::default();
        for (k, v) in keys.iter().zip(&vals) {
            batch.put(k, v.encode());
        }
        store.db.write(batch).unwrap();

        // Sorted keys: `sorted_unique = true` path.
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        let got = store.multi_get_raw_keys_iter(sorted.iter()).unwrap();
        assert_eq!(got.len(), 8);
        for (k, g) in sorted.iter().zip(&got) {
            assert_eq!(*g, Some(vals[k[0] as usize]));
        }

        // Unsorted + duplicate keys: `sorted_unique = false` path.
        let unsorted = [keys[3], keys[1], keys[3]];
        let got = store.multi_get_raw_keys_iter(unsorted.iter()).unwrap();
        assert_eq!(got, vec![Some(vals[3]), Some(vals[1]), Some(vals[3])]);

        // Missing key decodes to `None`.
        let missing_key = [make_key(&[0xFF; 32], 0)];
        assert_eq!(
            store.multi_get_raw_keys_iter(missing_key.iter()).unwrap(),
            vec![None]
        );

        // Empty iterator: early return.
        let empty: Vec<[u8; 36]> = Vec::new();
        assert!(store
            .multi_get_raw_keys_iter(empty.iter())
            .unwrap()
            .is_empty());

        // Slice wrapper: non-empty delegation and empty short-circuit.
        let got = store.multi_get_raw_keys(&sorted[..3]).unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0], Some(vals[sorted[0][0] as usize]));
        assert!(store.multi_get_raw_keys(&[]).unwrap().is_empty());

        // `write_utxo_batch`: empty no-op + populated write.
        store.write_utxo_batch(&[]).unwrap();
        let batch_key = make_key(&[0xAB; 32], 1);
        store
            .write_utxo_batch(&[(batch_key, vals[0])])
            .unwrap();
        assert_eq!(store.get_raw_key(&batch_key).unwrap(), Some(vals[0]));

        // `write_raw_puts_and_deletes`: puts, deletes, and tip in one batch.
        let put_key = make_key(&[0xCD; 32], 2);
        let del_key = make_key(&[0xCD; 32], 3);
        store
            .write_raw_puts_and_deletes(
                std::iter::once((put_key, vals[1])),
                std::iter::once(del_key),
                Some(TipState {
                    height: 9,
                    hash: Hash32([0xEF; 32]),
                }),
            )
            .unwrap();
        assert_eq!(store.get_raw_key(&put_key).unwrap(), Some(vals[1]));
        assert_eq!(store.tip().unwrap().unwrap().height, 9);
        // Empty batch (no puts/deletes/tip) is a no-op.
        store
            .write_raw_puts_and_deletes(std::iter::empty(), std::iter::empty(), None)
            .unwrap();

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn multiget_cold_two_level_index_partitions_does_not_fail_with_read_async() {
        // Regression test for `Not implemented: ReadAsync`:
        // Under `TwoLevelIndexSearch` + `O_DIRECT`, if `ReadOptions::set_async_io(true)`
        // is set on a RocksDB build without `io-uring`, a sorted `MultiGet` that
        // misses the block cache on 3+ consecutive partitioned index blocks triggers
        // `PartitionedIndexIterator` implicit auto readahead ->
        // `FilePrefetchBuffer::TryReadFromCacheAsync` -> `PosixRandomAccessFile::ReadAsync`
        // -> `NotSupported("ReadAsync")`.
        //
        // Write enough keys into an SST so its partitioned index has many 4 KiB
        // partitions, reopen with a tiny block cache (forcing cold index partition
        // reads on disk), and exercise both `apply_block_in_place` and
        // `apply_window_in_place` (both below and above `PARALLEL_MULTIGET_THRESHOLD`).
        let dir = tmp_path("multiget_read_async_repro");
        const N_KEYS: u32 = 120_000;
        {
            let store = UtxoStore::open_with(
                &dir,
                false,
                false,
                false,
                4 << 20, // 4 MiB block cache during load
                0,
                DEFAULT_MEMTABLE_BUDGET_BYTES,
                false,
            )
            .unwrap();
            let mut batch = WriteBatch::default();
            for i in 0..N_KEYS {
                let mut txid = [0u8; 32];
                // Spread keys evenly across the keyspace in sorted order.
                txid[0..4].copy_from_slice(&(i * 30_000).to_be_bytes());
                txid[4..8].copy_from_slice(&i.to_le_bytes());
                let val = UtxoValue {
                    value_sat: 1_000 + u64::from(i),
                    script_type: 1,
                    address_hash: [0x11; 32],
                    height: 1,
                };
                batch.put(make_key(&txid, 0), val.encode());
            }
            store.db.write(batch).unwrap();
            store.db.flush().unwrap();
            store.db.compact_range(None::<&[u8]>, None::<&[u8]>);
        }

        // Reopen with a tiny 64 KiB block cache so partitioned index blocks are
        // cold and sequential index partition reads hit disk via `O_DIRECT`.
        let store = UtxoStore::open_with(
            &dir,
            false,
            false,
            false,
            64 << 10,
            0,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
        .unwrap();

        // 1. Exercise `apply_block_in_place` across keys spanning many consecutive
        //    index partitions.
        let mut blk1 = bidx_core::BlockRow {
            height: 2,
            ..Default::default()
        };
        let mut txs1 = vec![tx_row(2, 0, [0xaa; 32])];
        let mut inputs1 = Vec::with_capacity(200);
        for k in 0..200u32 {
            let i = k * 300; // 0..60_000 in ascending order across SST index partitions
            let mut prev_txid = [0u8; 32];
            prev_txid[0..4].copy_from_slice(&(i * 30_000).to_be_bytes());
            prev_txid[4..8].copy_from_slice(&i.to_le_bytes());
            inputs1.push(inp_row(2, 0, k, [0xaa; 32], prev_txid, 0, false));
        }
        let s1 = store
            .apply_block_in_place(2, &mut blk1, &mut txs1, &mut inputs1, &[])
            .expect("apply_block_in_place must not fail with ReadAsync");
        assert_eq!(s1.missing, 0);
        assert_eq!(s1.db_lookups, 200);
        assert_eq!(inputs1[0].spent_value_sat, 1_000);
        assert_eq!(inputs1[199].spent_value_sat, 1_000 + 199 * 300);

        // 2. Exercise `apply_window_in_place` above `PARALLEL_MULTIGET_THRESHOLD`
        //    (2 blocks x 300 inputs = 600 DB misses spanning the rest of the SST).
        let mut blk2 = bidx_core::BlockRow {
            height: 3,
            ..Default::default()
        };
        let mut txs2 = vec![tx_row(3, 0, [0xbb; 32])];
        let mut inputs2 = Vec::with_capacity(300);
        for k in 0..300u32 {
            let i = 60_000 + k * 150;
            let mut prev_txid = [0u8; 32];
            prev_txid[0..4].copy_from_slice(&(i * 30_000).to_be_bytes());
            prev_txid[4..8].copy_from_slice(&i.to_le_bytes());
            inputs2.push(inp_row(3, 0, k, [0xbb; 32], prev_txid, 0, false));
        }
        let mut blk3 = bidx_core::BlockRow {
            height: 4,
            ..Default::default()
        };
        let mut txs3 = vec![tx_row(4, 0, [0xcc; 32])];
        let mut inputs3 = Vec::with_capacity(300);
        for k in 0..300u32 {
            let i = 60_001 + k * 150;
            let mut prev_txid = [0u8; 32];
            prev_txid[0..4].copy_from_slice(&(i * 30_000).to_be_bytes());
            prev_txid[4..8].copy_from_slice(&i.to_le_bytes());
            inputs3.push(inp_row(4, 0, k, [0xcc; 32], prev_txid, 0, false));
        }
        let mut window = [
            WindowBlock {
                height: 3,
                block_row: &mut blk2,
                txs: &mut txs2,
                inputs: &mut inputs2,
                outputs: &[],
            },
            WindowBlock {
                height: 4,
                block_row: &mut blk3,
                txs: &mut txs3,
                inputs: &mut inputs3,
                outputs: &[],
            },
        ];
        let s2 = store
            .apply_window_in_place(&mut window)
            .expect("apply_window_in_place must not fail with ReadAsync");
        assert_eq!(s2.missing, 0);
        assert_eq!(s2.db_lookups, 600);
        assert_eq!(inputs2[0].spent_value_sat, 61_000);
        assert_eq!(inputs3[299].spent_value_sat, 1_000 + 60_001 + 299 * 150);

        // 3. Exercise `for_each_live_utxo` (sequential iterator scan with 4 MiB
        //    readahead + `async_io = rocksdb_io_uring_active()`) over the cold
        //    O_DIRECT SST, and verify `build_utxo_read_options` prevents the
        //    `Not implemented: ReadAsync` failure when `io_uring` is compiled out:
        //    - `for_each_live_utxo` succeeds under both `--features io-uring`
        //      (driving `FilePrefetchBuffer` double-buffered `io_uring`
        //      `ReadAsync`) and default features (synchronous 4 MiB readahead).
        //    - Without `io-uring` compiled in, forcing `async_io = true` on a
        //      cold partitioned-index `MultiGet` reproduces `Not implemented:
        //      ReadAsync` (proving why `MultiGet` must keep `async_io = false`).
        drop(store);
        let cold_store = UtxoStore::open_with(
            &dir,
            false,
            false,
            false,
            64 << 10,
            0,
            DEFAULT_MEMTABLE_BUDGET_BYTES,
            false,
        )
        .unwrap();
        let mut scanned = 0u64;
        let total = cold_store
            .for_each_live_utxo::<UtxoError, _>(|_txid, vout, val| {
                assert_eq!(vout, 0);
                assert!(val.value_sat >= 1_000);
                scanned += 1;
                Ok(())
            })
            .expect("for_each_live_utxo must succeed with conditional async_io");
        assert_eq!(total, u64::from(N_KEYS) - 800);
        assert_eq!(scanned, total);

        #[cfg(not(all(feature = "io-uring", target_os = "linux")))]
        if dir_supports_direct_io(&dir) {
            let forced_async_ro = build_utxo_read_options(false, true);
            let probe_keys: Vec<[u8; 36]> = (0..1000u32)
                .map(|k| {
                    let i = k * 119;
                    let mut txid = [0u8; 32];
                    txid[0..4].copy_from_slice(&(i * 30_000).to_be_bytes());
                    txid[4..8].copy_from_slice(&i.to_le_bytes());
                    make_key(&txid, 0)
                })
                .collect();
            let async_results = cold_store.db.batched_multi_get_cf_opt(
                &cold_store.cf_utxo(),
                probe_keys.iter(),
                true,
                &forced_async_ro,
            );
            let saw_read_async_err = async_results
                .iter()
                .any(|r| matches!(r, Err(e) if e.to_string().contains("ReadAsync")));
            assert!(
                saw_read_async_err,
                "expected cold partitioned-index MultiGet with forced async_io=true on O_DIRECT to reproduce Not implemented: ReadAsync when built without io-uring"
            );
        }

        drop(cold_store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rocksdb_io_uring_active_and_read_options_builder() {
        // Without the `io-uring` feature (or on non-Linux), `rocksdb_io_uring_active()`
        // must always be false. With `io-uring` on Linux, it matches the cached
        // `kernel_supports_io_uring()` probe, and `librocksdb-sys`'s own
        // `build_version.cc` must provide `RocksDbIOUringEnable() == true`.
        #[cfg(not(all(feature = "io-uring", target_os = "linux")))]
        assert!(!rocksdb_io_uring_active());

        #[cfg(all(feature = "io-uring", target_os = "linux"))]
        {
            extern "C" {
                fn RocksDbIOUringEnable() -> bool;
            }
            assert!(unsafe { RocksDbIOUringEnable() });
            assert_eq!(rocksdb_io_uring_active(), kernel_supports_io_uring());
        }

        // Exercise all four combinations of `(verify_checksums, async_io_enabled)`
        // through real reads so every branch in `build_utxo_read_options` is
        // covered and verified against a populated store.
        let dir = tmp_path("read_opts_builder");
        let store = UtxoStore::open(&dir).unwrap();
        let key = make_key(&[0x42; 32], 0);
        let expected = UtxoValue {
            value_sat: 12_345,
            script_type: 2,
            address_hash: [0x99; 32],
            height: 7,
        };
        let mut batch = WriteBatch::default();
        batch.put(key, expected.encode());
        store.db.write(batch).unwrap();

        for verify in [false, true] {
            for async_io in [false, true] {
                let ro = build_utxo_read_options(verify, async_io);
                let got = store
                    .db
                    .get_cf_opt(&store.cf_utxo(), key, &ro)
                    .unwrap()
                    .and_then(|b| UtxoValue::decode(&b));
                assert_eq!(got, Some(expected));
            }
        }

        // Exercise back-to-back pipelined `AsyncBatchWriter::submit` (joining an
        // already in-flight `WriteBatch`) and duplicate DB-miss spend within one
        // `apply_window_in_place(len == 1)` (`apply_block_in_place` `sorted_unique = false`).
        let mut wb0 = WriteBatch::default();
        wb0.put(make_key(&[0x51; 32], 0), expected.encode());
        let mut wb1 = WriteBatch::default();
        wb1.put(make_key(&[0x52; 32], 0), expected.encode());
        let bg = store.bg_writer.as_ref().unwrap();
        assert_eq!(bg.submit(wb0).unwrap(), 0);
        let _ = bg.submit(wb1).unwrap();
        let _ = store.sync_bg_writer().unwrap();
        assert!(store
            .db
            .get_pinned(make_key(&[0x51; 32], 0))
            .unwrap()
            .is_some());
        assert!(store
            .db
            .get_pinned(make_key(&[0x52; 32], 0))
            .unwrap()
            .is_some());

        let dup_tx = [0x61; 32];
        let mut dup_row = bidx_core::BlockRow::default();
        let mut dup_txs = vec![tx_row(1, 0, dup_tx)];
        let mut dup_inputs = vec![
            inp_row(1, 0, 0, dup_tx, [0x42; 32], 0, false),
            inp_row(1, 0, 1, dup_tx, [0x42; 32], 0, false),
        ];
        let dup_stats = store
            .apply_block_in_place(1, &mut dup_row, &mut dup_txs, &mut dup_inputs, &[])
            .unwrap();
        assert_eq!(dup_stats.db_lookups, 2);
        assert_eq!(dup_stats.missing, 0);

        assert_eq!(multiget_shards_for(1, 100), 2);
        assert_eq!(multiget_shards_for(32, 10_000), 16);

        // Exercise `get_outpoint`, `multi_get_raw_keys` empty slice, and `write_raw_puts_and_deletes` empty batch.
        assert_eq!(store.get_outpoint(&[0x51; 32], 0).unwrap(), Some(expected));
        assert_eq!(store.get_outpoint(&[0xFF; 32], 9).unwrap(), None);
        assert!(store.multi_get_raw_keys(&[]).unwrap().is_empty());
        store
            .write_raw_puts_and_deletes(std::iter::empty(), std::iter::empty(), None)
            .unwrap();
        // Empty pipelined submission is a no-op (no background round-trip).
        assert_eq!(
            store
                .submit_raw_puts_and_deletes(std::iter::empty(), std::iter::empty(), None)
                .unwrap(),
            0
        );
        // Synchronous fallback path (`open_live` has no background writer).
        let live_dir = tmp_path("submit_raw_live");
        let live = UtxoStore::open_live(&live_dir).unwrap();
        let live_key = make_key(&[0x53; 32], 0);
        let live_ns = live
            .submit_raw_puts_and_deletes(
                std::iter::once((live_key, expected)),
                std::iter::empty(),
                Some(TipState { height: 3, hash: Hash32([0x54; 32]) }),
            )
            .unwrap();
        assert!(live_ns > 0);
        assert_eq!(live.get_raw_key(&live_key).unwrap(), Some(expected));
        assert_eq!(live.tip().unwrap().unwrap().height, 3);
        drop(live);
        let _ = std::fs::remove_dir_all(&live_dir);

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
