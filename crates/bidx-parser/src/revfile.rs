//! Bitcoin Core `revNNNNN.dat` undo-file parser and parallel spend resolver.
//!
//! Bitcoin Core writes a sibling `revNNNNN.dat` file alongside every `blkNNNNN.dat`
//! containing the `CBlockUndo` records of each block in identical file-record order.
//! Every `rev*.dat` record has the wire layout:
//! * `4 B` network magic (`0xD9B4BEF9` on mainnet, XOR-obfuscated if `xor.dat` is set);
//! * `4 B` little-endian `payload_len` (`CBlockUndo` serialized byte length);
//! * `payload_len B` `CBlockUndo` (`CompactSize(n_non_coinbase_txs)` followed by one
//!   `CTxUndo` per non-coinbase transaction, each `CompactSize(n_inputs)` of `Coin`s);
//! * `32 B` trailing `CHashWriter` (`SHA256d(prev_block_hash || CBlockUndo_bytes)`) checksum.
//!
//! Each `Coin` uses Bitcoin Core's `TxInUndoFormatter` + `CTxOutCompressor`:
//! * `nCode = VARINT(nHeight * 2 + fCoinBase)` (MSB base-128 big-endian varint with `+1` continuation);
//! * if `nHeight > 0`, a legacy dummy `u8` version byte (`0x00`);
//! * `VARINT(CompressAmount(nValue))` satoshi amount;
//! * `CompressedScript`:
//!   - `0x00`: P2PKH (`20 B` hash160 -> `76 a9 14 <20B> 88 ac`)
//!   - `0x01`: P2SH (`20 B` hash160 -> `a9 14 <20B> 87`)
//!   - `0x02 | 0x03`: compressed P2PK (`33 B` pubkey `02/03 || <32B>` -> `21 <33B> ac`)
//!   - `0x04 | 0x05`: uncompressed P2PK (`x: 32 B` decompressed on secp256k1 \(y^2 = x^3 + 7 \pmod p\),
//!     parity `(nSize - 2) & 1`, `41 04 <x:32B> <y:32B> ac`)
//!   - `>= 0x06`: raw `scriptPubKey` of length `nSize - 6`.
//!
//! Decoding `revNNNNN.dat` in parallel on Rayon worker threads resolves every input's
//! `spent_value_sat`, `spent_script_type`, `spent_address_hash`, and `spent_height` +
//! transaction/block fees at parse time with **zero sequential RocksDB UTXO point-reads**.

use crate::blkfile::{read_xor_key_from_dir, BlkError};
use crate::tx::FullBlock;
use bidx_core::cursor::{Cursor, ParseError};
use bidx_core::script::{classify_script, AddressHash, ScriptType};
use bidx_core::{dsha256, is_known_network_magic, Hash32};
use memmap2::Mmap;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Maximum Bitcoin money supply in satoshis (`21,000,000 BTC`).
const MAX_MONEY: u64 = 21_000_000 * 100_000_000;

/// Errors returned when reading or decoding `revNNNNN.dat` undo records.
#[derive(Debug, Error)]
pub enum RevError {
    #[error(transparent)]
    Blk(#[from] BlkError),
    #[error(transparent)]
    Cursor(#[from] ParseError),
    #[error("corrupt rev{file_id:05}.dat at offset {offset}: {reason}")]
    Corrupt {
        file_id: u32,
        offset: u64,
        reason: String,
    },
    #[error("varint overflow in rev undo stream")]
    VarIntOverflow,
    #[error("invalid compressed secp256k1 x-coordinate in rev undo stream")]
    InvalidPubkeyX,
    #[error("undo count mismatch at height {height}: expected {expected}, got {actual}")]
    CountMismatch {
        height: u32,
        expected: usize,
        actual: usize,
    },
    #[error("undo input sum {input_sum} < output sum {output_sum} at height {height} tx {tx_index}")]
    NegativeFee {
        height: u32,
        tx_index: u32,
        input_sum: u64,
        output_sum: u64,
    },
}

/// Decoded spent prevout metadata from a `CTxUndo` `Coin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevCoin {
    pub height: u32,
    pub is_coinbase: bool,
    pub value_sat: u64,
    pub script_type: ScriptType,
    pub address_hash: AddressHash,
}

/// Byte offset and payload length of one `CBlockUndo` record inside `rev{file_id:05}.dat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevRecordLoc {
    pub file_id: u32,
    /// Offset of the `CBlockUndo` payload (immediately after the 8-byte `magic + len` header).
    pub data_offset: u64,
    /// Byte length of the `CBlockUndo` payload (excluding the 8-byte header and 32-byte trailing checksum).
    pub data_len: u32,
}

enum RevData {
    Mmap { mmap: Mmap, data_end: usize },
    Decoded(Vec<u8>),
}

/// View over a single `revNNNNN.dat` file (plain `mmap` or XOR-decoded buffer).
pub struct RevFile {
    pub file_id: u32,
    pub path: PathBuf,
    backing: RevData,
}

impl RevFile {
    /// Open `rev{file_id:05}.dat` under `blocks_dir`, applying `xor_key` when present.
    pub fn open_in_dir(
        blocks_dir: &Path,
        file_id: u32,
        xor_key: Option<[u8; 8]>,
    ) -> Result<Self, RevError> {
        let path = blocks_dir.join(format!("rev{file_id:05}.dat"));
        Self::open_with_key(&path, file_id, xor_key)
    }

    /// Open `path` as `rev{file_id:05}.dat` with an optional 8-byte `xor.dat` key.
    pub fn open_with_key(
        path: &Path,
        file_id: u32,
        xor_key: Option<[u8; 8]>,
    ) -> Result<Self, RevError> {
        let backing = match xor_key {
            Some(key) => {
                let mut raw = std::fs::read(path).map_err(|source| BlkError::Io {
                    path: path.to_path_buf(),
                    source,
                })?;
                // Walk the *raw* bytes so preallocated zero regions are
                // recognizable. Decoding first turns them into the repeating
                // `xor.dat` key pattern, which looks like corrupt magic.
                let end = walk_rev_records_end(&raw, Some(&key));
                raw.truncate(end);
                xor_decode_slice(&mut raw, &key);
                RevData::Decoded(raw)
            }
            None => {
                let file = File::open(path).map_err(|source| BlkError::Io {
                    path: path.to_path_buf(),
                    source,
                })?;
                // coverage-exempt — `Mmap::map` on an open file only fails on kernel VM exhaustion.
                let mmap = unsafe { Mmap::map(&file) }.map_err(|source| BlkError::Io {
                    path: path.to_path_buf(),
                    source,
                })?;
                #[cfg(unix)]
                let _ = mmap.advise(memmap2::Advice::Sequential);
                let data_end = walk_rev_records_end(&mmap, None);
                RevData::Mmap { mmap, data_end }
            }
        };
        Ok(RevFile {
            file_id,
            path: path.to_path_buf(),
            backing,
        })
    }

    /// Trimmed meaningful bytes of this `rev*.dat` file.
    #[inline]
    pub fn data(&self) -> &[u8] {
        match &self.backing {
            RevData::Decoded(v) => v.as_slice(),
            RevData::Mmap { mmap, data_end } => &mmap[..*data_end],
        }
    }

    /// Scan all `CBlockUndo` record locations in file order.
    pub fn record_locations(&self) -> Result<Vec<RevRecordLoc>, RevError> {
        let data = self.data();
        let mut pos = 0usize;
        let mut out = Vec::new();
        while pos < data.len() {
            if pos + 8 > data.len() {
                return Err(RevError::Corrupt {
                    file_id: self.file_id,
                    offset: pos as u64,
                    reason: "truncated 8-byte rev record header".into(),
                });
            }
            let magic = u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
            if !is_known_network_magic(magic) {
                return Err(RevError::Corrupt {
                    file_id: self.file_id,
                    offset: pos as u64,
                    reason: format!("unknown network magic 0x{magic:08x}"),
                });
            }
            let len =
                u32::from_le_bytes([data[pos + 4], data[pos + 5], data[pos + 6], data[pos + 7]]);
            let next = (pos + 8)
                .checked_add(len as usize)
                .and_then(|p| p.checked_add(32));
            let Some(next_pos) = next.filter(|&n| n <= data.len()) else {
                return Err(RevError::Corrupt {
                    file_id: self.file_id,
                    offset: pos as u64,
                    reason: format!("rev record payload ({len} B + 32 B checksum) overruns file"),
                });
            };
            out.push(RevRecordLoc {
                file_id: self.file_id,
                data_offset: (pos + 8) as u64,
                data_len: len,
            });
            pos = next_pos;
        }
        Ok(out)
    }

    /// Return the raw `CBlockUndo` slice and trailing 32-byte checksum for `loc`.
    pub fn undo_slice(&self, loc: &RevRecordLoc) -> Result<(&[u8], [u8; 32]), RevError> {
        let start = loc.data_offset as usize;
        let end = start
            .checked_add(loc.data_len as usize)
            .filter(|&e| e + 32 <= self.data().len())
            .ok_or_else(|| RevError::Corrupt {
                file_id: self.file_id,
                offset: loc.data_offset,
                reason: "rev record slice out of bounds".into(),
            })?;
        let d = self.data();
        let mut checksum = [0u8; 32];
        checksum.copy_from_slice(&d[end..end + 32]);
        Ok((&d[start..end], checksum))
    }

    /// Verify Bitcoin Core's `SHA256d(prev_block_hash || undo_bytes)` checksum.
    pub fn verify_checksum(prev_block_hash: &Hash32, undo_bytes: &[u8], expected: &[u8; 32]) -> bool {
        let mut h = Sha256::new();
        h.update(prev_block_hash.0);
        h.update(undo_bytes);
        let first = h.finalize();
        let second: [u8; 32] = Sha256::digest(first).into();
        second == *expected
    }
}

fn xor_decode_slice(buf: &mut [u8], key: &[u8; 8]) {
    for (i, b) in buf.iter_mut().enumerate() {
        *b ^= key[i & 7];
    }
}

#[inline]
fn rev_u32_at(data: &[u8], pos: usize, xor_key: Option<&[u8; 8]>) -> u32 {
    let mut bytes = [data[pos], data[pos + 1], data[pos + 2], data[pos + 3]];
    if let Some(key) = xor_key {
        for (i, b) in bytes.iter_mut().enumerate() {
            *b ^= key[(pos + i) & 7];
        }
    }
    u32::from_le_bytes(bytes)
}

/// True when `data[start..]` is Bitcoin Core's preallocated-but-unwritten tail.
///
/// Depending on how the file was extended, that region is either raw zeroes
/// (filesystem preallocation) or zeroes written through the XOR stream (the
/// repeating `xor.dat` key pattern on disk).
fn rev_tail_is_preallocated(data: &[u8], start: usize, xor_key: Option<&[u8; 8]>) -> bool {
    let tail = &data[start..];
    if tail.iter().all(|&b| b == 0) {
        return true;
    }
    match xor_key {
        Some(key) => tail
            .iter()
            .enumerate()
            .all(|(i, &b)| b == key[(start + i) & 7]),
        None => false,
    }
}

/// Find the end of the complete `CBlockUndo` record prefix.
///
/// `xor_key` is applied while reading framing words so preallocation can be
/// recognized in its on-disk form. A trailing partial record or non-zero
/// garbage is preserved (returns the full length) so `record_locations()`
/// reports the real corruption instead of silently dropping records.
fn walk_rev_records_end(data: &[u8], xor_key: Option<&[u8; 8]>) -> usize {
    let mut pos = 0usize;
    let mut end = 0usize;
    while pos + 8 <= data.len() {
        let magic = rev_u32_at(data, pos, xor_key);
        let len = rev_u32_at(data, pos + 4, xor_key) as usize;
        if magic == 0 && len == 0 {
            break;
        }
        if !is_known_network_magic(magic) {
            break;
        }
        match (pos + 8).checked_add(len).and_then(|p| p.checked_add(32)) {
            Some(next) if next <= data.len() => {
                pos = next;
                end = pos;
            }
            _ => break,
        }
    }
    if end == 0 {
        // Empty/preallocated file is valid; a non-zero malformed first record
        // must remain visible to `record_locations()`.
        return if data.is_empty() || rev_tail_is_preallocated(data, 0, xor_key) {
            0
        } else {
            data.len()
        };
    }
    if end < data.len() && !rev_tail_is_preallocated(data, end, xor_key) {
        // Preserve a partial/corrupt trailing record for diagnosis.
        return data.len();
    }
    end
}

/// Discover all `revNNNNN.dat` files in `blocks_dir`, sorted by `file_id`.
pub fn discover_rev_files(blocks_dir: &Path) -> Result<Vec<(u32, PathBuf)>, BlkError> {
    let rd = std::fs::read_dir(blocks_dir).map_err(|source| BlkError::Io {
        path: blocks_dir.to_path_buf(),
        source,
    })?;
    let mut out = Vec::new();
    for entry in rd {
        // coverage-exempt — mid-iteration directory fault.
        let entry = entry.map_err(|source| BlkError::Io {
            path: blocks_dir.to_path_buf(),
            source,
        })?;
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if let Some(stem) = s.strip_prefix("rev").and_then(|x| x.strip_suffix(".dat")) {
            if stem.len() == 5 && stem.bytes().all(|b| b.is_ascii_digit()) {
                if let Ok(id) = stem.parse::<u32>() {
                    out.push((id, entry.path()));
                }
            }
        }
    }
    out.sort_unstable_by_key(|(id, _)| *id);
    Ok(out)
}

/// Build a dense `height -> Option<RevRecordLoc>` index matching `ChainIndex::by_height`.
///
/// `blkNNNNN.dat` records are written in arrival order, but `revNNNNN.dat`
/// undo records are written in connection (height) order. The two cannot be
/// paired by ordinal index. Instead, map canonical heights into rev-append
/// order and, where record counts differ (stale/replaced blocks), use Core's
/// `SHA256d(prev_block_hash || undo)` checksum to identify and skip records
/// that belong to non-canonical blocks.
pub fn build_rev_height_index(
    blocks_dir: &Path,
    chain: &bidx_core::ChainIndex,
) -> Result<Vec<Option<RevRecordLoc>>, RevError> {
    use crate::blkfile::scan_blk_headers;
    use rayon::prelude::*;

    let xor_key = read_xor_key_from_dir(blocks_dir);
    let rev_files = discover_rev_files(blocks_dir)?;
    let rev_by_file: rustc_hash::FxHashMap<u32, PathBuf> = rev_files.into_iter().collect();

    // `ChainIndex::by_height` records which blk file holds each canonical
    // block. Iterating heights leaves each per-file vector sorted, matching
    // Core's rev append (connection) order.
    let mut heights_by_file: rustc_hash::FxHashMap<u32, Vec<u32>> =
        rustc_hash::FxHashMap::default();
    for (h, loc) in chain.by_height.iter().enumerate() {
        heights_by_file
            .entry(loc.file_id)
            .or_default()
            .push(h as u32);
    }
    let mut file_ids: Vec<u32> = heights_by_file.keys().copied().collect();
    file_ids.sort_unstable();

    type FileMapping = Vec<(u32, RevRecordLoc)>;
    let mappings: Vec<FileMapping> = file_ids
        .par_iter()
        .map(|&fid| -> Result<FileMapping, RevError> {
            let Some(rev_path) = rev_by_file.get(&fid) else {
                return Ok(Vec::new());
            };
            let canonical_heights = heights_by_file.get(&fid).cloned().unwrap_or_default();
            let rev_file = RevFile::open_with_key(rev_path, fid, xor_key)?;
            let rev_locs = rev_file.record_locations()?;

            // Fast path. bidx already scans blk record headers for the chain
            // index; scanning them here costs ~88 B/record. If the blk records
            // are exactly the canonical blocks in canonical order, Core cannot
            // have written a stale undo for this file (undo is appended only
            // on connect, keyed by blk file), so count-based mapping is exact
            // and no undo payload is read or hashed.
            let blk_path = blocks_dir.join(format!("blk{fid:05}.dat"));
            let mut blk_hashes: Vec<Hash32> = Vec::new();
            scan_blk_headers(&blk_path, fid, xor_key, |rec| blk_hashes.push(rec.hash))?;
            let canonical_hashes: Vec<Hash32> = canonical_heights
                .iter()
                .map(|&h| chain.block_hashes[h as usize])
                .collect();
            if blk_hashes == canonical_hashes {
                if rev_locs.len() == canonical_heights.len() {
                    // Includes the genesis-undo convention for blk00000.
                    return Ok(canonical_heights.into_iter().zip(rev_locs).collect());
                }
                if fid == 0
                    && canonical_heights.first() == Some(&0)
                    && rev_locs.len() + 1 == canonical_heights.len()
                {
                    // Normal convention: genesis has no undo record.
                    return Ok(canonical_heights[1..]
                        .iter()
                        .copied()
                        .zip(rev_locs)
                        .collect());
                }
                // Missing undo records (e.g. incomplete assumeutxo
                // background sync): let the checksum aligner leave holes.
            }
            align_rev_records(chain, &rev_file, canonical_heights, rev_locs)
        })
        .collect::<Result<Vec<_>, RevError>>()?;

    let mut out: Vec<Option<RevRecordLoc>> = vec![None; chain.by_height.len()];
    for mapping in mappings {
        for (h, rloc) in mapping {
            out[h as usize] = Some(rloc);
        }
    }
    Ok(out)
}

/// Align one file's canonical heights with its rev records.
///
/// Rev records are appended in connection/height order, while `blk*.dat`
/// records are in arrival order, so ordinal pairing is invalid. The common
/// clean case is an exact count match. Otherwise walk both ordered sequences
/// and use Core's `SHA256d(prev_block_hash || undo)` checksum as the identity:
/// skip rev records that belong to stale/replaced blocks, and leave a
/// canonical height unmapped if its undo record is absent.
fn align_rev_records(
    chain: &bidx_core::ChainIndex,
    rev_file: &RevFile,
    canonical_heights: Vec<u32>,
    rev_locs: Vec<RevRecordLoc>,
) -> Result<Vec<(u32, RevRecordLoc)>, RevError> {
    if rev_locs.is_empty() || canonical_heights.is_empty() {
        return Ok(Vec::new());
    }
    let prev_hash_for = |h: u32| -> Hash32 {
        if h == 0 {
            Hash32::ZERO
        } else {
            chain.block_hashes[(h - 1) as usize]
        }
    };
    let record_matches = |h: u32, rloc: &RevRecordLoc| -> Result<bool, RevError> {
        let (undo, checksum) = rev_file.undo_slice(rloc)?;
        Ok(RevFile::verify_checksum(&prev_hash_for(h), undo, &checksum))
    };

    // Fast path: exact count match and every checksum lines up.
    if canonical_heights.len() == rev_locs.len() {
        let mut all_match = true;
        for (&h, rloc) in canonical_heights.iter().zip(rev_locs.iter()) {
            if !record_matches(h, rloc)? {
                all_match = false;
                break;
            }
        }
        if all_match {
            return Ok(canonical_heights.into_iter().zip(rev_locs).collect());
        }
    }

    // General alignment. `rev_idx` is the next unconsumed record. For each
    // canonical height, skip records that do not match; a record that matches
    // the next height is left in place so a missing undo record for `h` does
    // not consume its successor's undo.
    let mut out = Vec::with_capacity(canonical_heights.len());
    let mut rev_idx = 0usize;
    for (i, &h) in canonical_heights.iter().enumerate() {
        while rev_idx < rev_locs.len() {
            if record_matches(h, &rev_locs[rev_idx])? {
                out.push((h, rev_locs[rev_idx]));
                rev_idx += 1;
                break;
            }
            if h == 0 {
                // Genesis normally has no undo record.
                break;
            }
            // If this record belongs to the next canonical height, `h` has
            // no undo record; leave it for the next iteration.
            if i + 1 < canonical_heights.len()
                && record_matches(canonical_heights[i + 1], &rev_locs[rev_idx])?
            {
                break;
            }
            // Otherwise it belongs to a stale/replaced block.
            rev_idx += 1;
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Bitcoin Core VARINT, Amount Compression & Script Compression
// ---------------------------------------------------------------------------

/// Read Bitcoin Core's MSB base-128 `VARINT` (where continuation limbs subtract 1
/// before shifting, giving a bijective variable-length integer encoding).
#[inline]
pub fn read_core_varint(c: &mut Cursor<'_>) -> Result<u64, RevError> {
    let mut n: u64 = 0;
    loop {
        let ch = c.read_u8()?;
        if n > (u64::MAX >> 7) {
            return Err(RevError::VarIntOverflow);
        }
        n = (n << 7) | ((ch & 0x7f) as u64);
        if (ch & 0x80) != 0 {
            n = n.checked_add(1).ok_or(RevError::VarIntOverflow)?;
        } else {
            return Ok(n);
        }
    }
}

/// Encode `n` using Bitcoin Core's MSB base-128 `VARINT` (inverse of [`read_core_varint`]).
pub fn write_core_varint(mut n: u64, out: &mut Vec<u8>) {
    let mut tmp = [0u8; 10];
    let mut len = 0usize;
    loop {
        tmp[len] = ((n & 0x7f) as u8) | if len > 0 { 0x80 } else { 0x00 };
        if n <= 0x7f {
            break;
        }
        n = (n >> 7) - 1;
        len += 1;
    }
    for i in (0..=len).rev() {
        out.push(tmp[i]);
    }
}

/// Decompress Bitcoin Core's `DecompressAmount(x)` (`src/compressor.cpp`) back to satoshis.
#[inline]
pub fn decompress_amount(mut x: u64) -> u64 {
    if x == 0 {
        return 0;
    }
    x -= 1;
    let mut e = (x % 10) as u32;
    x /= 10;
    let mut n = if e < 9 {
        let d = (x % 9) + 1;
        x /= 9;
        x * 10 + d
    } else {
        x + 1
    };
    while e > 0 {
        n = n.saturating_mul(10);
        e -= 1;
    }
    n
}

/// Compress satoshi `n` using Bitcoin Core's `CompressAmount(n)` (`src/compressor.cpp`).
pub fn compress_amount(mut n: u64) -> u64 {
    if n == 0 {
        return 0;
    }
    let mut e = 0u64;
    while n.is_multiple_of(10) && e < 9 {
        n /= 10;
        e += 1;
    }
    if e < 9 {
        let d = n % 10;
        n /= 10;
        1 + (n * 9 + d - 1) * 10 + e
    } else {
        1 + (n - 1) * 10 + 9
    }
}

/// Pure-Rust secp256k1 field decompression for `CTxOutCompressor` cases `0x04` / `0x05`:
/// given big-endian 32-byte `x` and `is_odd_y`, computes big-endian 32-byte `y`
/// satisfying \(y^2 \equiv x^3 + 7 \pmod p\) where \(p = 2^{256} - 2^{32} - 977\).
/// Since \(p \equiv 3 \pmod 4\), \(y = (x^3 + 7)^{(p+1)/4} \bmod p\).
pub fn secp256k1_decompress_y(x_be: &[u8; 32], is_odd_y: bool) -> Result<[u8; 32], RevError> {
    // Field prime p = FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFE FFFFFC2F
    const P: [u64; 4] = [
        0xFFFF_FFFE_FFFF_FC2F,
        0xFFFF_FFFF_FFFF_FFFF,
        0xFFFF_FFFF_FFFF_FFFF,
        0xFFFF_FFFF_FFFF_FFFF,
    ];
    // (p + 1) / 4 = 3FFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF FFFFFFFF BFFFFF0C
    const EXP: [u64; 4] = [
        0xFFFF_FFFF_BFFF_FF0C,
        0xFFFF_FFFF_FFFF_FFFF,
        0xFFFF_FFFF_FFFF_FFFF,
        0x3FFF_FFFF_FFFF_FFFF,
    ];

    let x = u256_from_be(x_be);
    if u256_gte(&x, &P) {
        return Err(RevError::InvalidPubkeyX);
    }
    let x2 = fp_mul(&x, &x, &P);
    let x3 = fp_mul(&x2, &x, &P);
    let seven = [7u64, 0, 0, 0];
    let rhs = fp_add(&x3, &seven, &P);
    let mut y = fp_pow(&rhs, &EXP, &P);
    if fp_mul(&y, &y, &P) != rhs {
        return Err(RevError::InvalidPubkeyX);
    }
    if y == [0, 0, 0, 0] && is_odd_y {
        return Err(RevError::InvalidPubkeyX);
    }
    let y_is_odd = (y[0] & 1) == 1;
    if y_is_odd != is_odd_y {
        y = u256_sub(&P, &y);
    }
    Ok(u256_to_be(&y))
}

fn u256_from_be(b: &[u8; 32]) -> [u64; 4] {
    [
        u64::from_be_bytes(b[24..32].try_into().unwrap()),
        u64::from_be_bytes(b[16..24].try_into().unwrap()),
        u64::from_be_bytes(b[8..16].try_into().unwrap()),
        u64::from_be_bytes(b[0..8].try_into().unwrap()),
    ]
}

fn u256_to_be(a: &[u64; 4]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[0..8].copy_from_slice(&a[3].to_be_bytes());
    out[8..16].copy_from_slice(&a[2].to_be_bytes());
    out[16..24].copy_from_slice(&a[1].to_be_bytes());
    out[24..32].copy_from_slice(&a[0].to_be_bytes());
    out
}

fn u256_gte(a: &[u64; 4], b: &[u64; 4]) -> bool {
    for i in (0..4).rev() {
        if a[i] != b[i] {
            return a[i] > b[i];
        }
    }
    true
}

fn u256_sub(a: &[u64; 4], b: &[u64; 4]) -> [u64; 4] {
    let mut out = [0u64; 4];
    let mut borrow = 0u128;
    for i in 0..4 {
        let diff = (a[i] as u128)
            .wrapping_sub(b[i] as u128)
            .wrapping_sub(borrow);
        out[i] = diff as u64;
        borrow = if diff >> 127 != 0 { 1 } else { 0 };
    }
    out
}

fn fp_add(a: &[u64; 4], b: &[u64; 4], p: &[u64; 4]) -> [u64; 4] {
    let mut out = [0u64; 4];
    let mut carry = 0u128;
    for i in 0..4 {
        let s = (a[i] as u128) + (b[i] as u128) + carry;
        out[i] = s as u64;
        carry = s >> 64;
    }
    if carry != 0 || u256_gte(&out, p) {
        out = u256_sub(&out, p);
    }
    out
}

fn fp_mul(a: &[u64; 4], b: &[u64; 4], p: &[u64; 4]) -> [u64; 4] {
    // Double-and-add modular multiplication over 256 bits (executed only on rare
    // legacy uncompressed P2PK undo records `0x04`/`0x05`, zero heap allocation).
    let mut res = [0u64; 4];
    for limb in (0..4).rev() {
        let word = b[limb];
        for bit in (0..64).rev() {
            res = fp_add(&res, &res, p);
            if ((word >> bit) & 1) == 1 {
                res = fp_add(&res, a, p);
            }
        }
    }
    res
}

fn fp_pow(base: &[u64; 4], exp: &[u64; 4], p: &[u64; 4]) -> [u64; 4] {
    let mut res = [1u64, 0, 0, 0];
    for limb in (0..4).rev() {
        let word = exp[limb];
        for bit in (0..64).rev() {
            res = fp_mul(&res, &res, p);
            if ((word >> bit) & 1) == 1 {
                res = fp_mul(&res, base, p);
            }
        }
    }
    res
}

/// Read one `Coin` from `CTxUndo` and classify its script directly without heap allocation
/// for all standard script types (`0x00..=0x05` and short raw scripts).
pub fn read_rev_coin(c: &mut Cursor<'_>) -> Result<RevCoin, RevError> {
    let code = read_core_varint(c)?;
    let height = (code >> 1) as u32;
    let is_coinbase = (code & 1) != 0;
    if height > 0 {
        // Legacy dummy tx version byte (always 0x00 in Bitcoin Core >= 0.15).
        let _dummy_version = c.read_u8()?;
    }
    let compressed_amt = read_core_varint(c)?;
    let value_sat = decompress_amount(compressed_amt);
    if value_sat > MAX_MONEY {
        return Err(RevError::Corrupt {
            file_id: 0,
            offset: c.pos() as u64,
            reason: format!("decompressed amount {value_sat} exceeds MAX_MONEY"),
        });
    }

    let n_size = read_core_varint(c)?;
    let (script_type, address_hash) = match n_size {
        0 => {
            // P2PKH: 20-byte hash160 directly in stream!
            let h20 = c.read_bytes(20)?;
            let mut pad = [0u8; 32];
            pad[..20].copy_from_slice(h20);
            (ScriptType::P2PKH, pad)
        }
        1 => {
            // P2SH: 20-byte hash160 directly in stream!
            let h20 = c.read_bytes(20)?;
            let mut pad = [0u8; 32];
            pad[..20].copy_from_slice(h20);
            (ScriptType::P2SH, pad)
        }
        2 | 3 => {
            // Compressed P2PK: 33-byte pubkey = [n_size as u8] || 32 bytes.
            let x = c.read_bytes(32)?;
            let mut pk = [0u8; 33];
            pk[0] = n_size as u8;
            pk[1..33].copy_from_slice(x);
            let h20 = bidx_core::hash160(&pk);
            let mut pad = [0u8; 32];
            pad[..20].copy_from_slice(&h20);
            (ScriptType::P2PK, pad)
        }
        4 | 5 => {
            // Uncompressed P2PK compressed to 32-byte x + parity `(n_size - 2) & 1`.
            let x_slice = c.read_bytes(32)?;
            let mut x_be = [0u8; 32];
            x_be.copy_from_slice(x_slice);
            let is_odd = ((n_size - 2) & 1) == 1;
            let y_be = secp256k1_decompress_y(&x_be, is_odd)?;
            let mut pk = [0u8; 65];
            pk[0] = 0x04;
            pk[1..33].copy_from_slice(&x_be);
            pk[33..65].copy_from_slice(&y_be);
            let h20 = bidx_core::hash160(&pk);
            let mut pad = [0u8; 32];
            pad[..20].copy_from_slice(&h20);
            (ScriptType::P2PK, pad)
        }
        raw_code => {
            let script_len = (raw_code - 6) as usize;
            let spk = c.read_bytes(script_len)?;
            classify_script(spk)
        }
    };

    Ok(RevCoin {
        height,
        is_coinbase,
        value_sat,
        script_type,
        address_hash,
    })
}

/// Synthetic spend-input undo entry `(height, is_coinbase, value_sat, script_pubkey)`.
pub type SyntheticInputUndo = (u32, bool, u64, Vec<u8>);

/// Encode a synthetic `CBlockUndo` record (with 8-byte `magic + len` prefix and
/// 32-byte `SHA256d(prev_block_hash || payload)` checksum) for round-trip tests
/// and parity fixtures.
pub fn encode_rev_record(
    magic: u32,
    prev_block_hash: &Hash32,
    tx_undos: &[Vec<SyntheticInputUndo>],
    out: &mut Vec<u8>,
) {
    let mut payload = Vec::new();
    write_compact_size(tx_undos.len() as u64, &mut payload);
    for inputs in tx_undos {
        write_compact_size(inputs.len() as u64, &mut payload);
        for (height, is_coinbase, value_sat, spk) in inputs {
            let code = ((*height as u64) << 1) | (*is_coinbase as u64);
            write_core_varint(code, &mut payload);
            if *height > 0 {
                payload.push(0x00);
            }
            write_core_varint(compress_amount(*value_sat), &mut payload);
            encode_compressed_script(spk, &mut payload);
        }
    }

    let mut h = Sha256::new();
    h.update(prev_block_hash.0);
    h.update(&payload);
    let first = h.finalize();
    let checksum: [u8; 32] = Sha256::digest(first).into();

    out.extend_from_slice(&magic.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    out.extend_from_slice(&checksum);
    let _ = dsha256; // keep import clean
}

fn write_compact_size(n: u64, out: &mut Vec<u8>) {
    if n < 253 {
        out.push(n as u8);
    } else if n <= 0xFFFF {
        out.push(253);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n <= 0xFFFF_FFFF {
        out.push(254);
        out.extend_from_slice(&(n as u32).to_le_bytes());
    } else {
        out.push(255);
        out.extend_from_slice(&n.to_le_bytes());
    }
}

fn encode_compressed_script(spk: &[u8], out: &mut Vec<u8>) {
    if spk.len() == 25
        && spk[0] == 0x76
        && spk[1] == 0xa9
        && spk[2] == 0x14
        && spk[23] == 0x88
        && spk[24] == 0xac
    {
        write_core_varint(0, out);
        out.extend_from_slice(&spk[3..23]);
    } else if spk.len() == 23 && spk[0] == 0xa9 && spk[1] == 0x14 && spk[22] == 0x87 {
        write_core_varint(1, out);
        out.extend_from_slice(&spk[2..22]);
    } else if spk.len() == 35 && spk[0] == 33 && matches!(spk[1], 0x02 | 0x03) && spk[34] == 0xac {
        write_core_varint(spk[1] as u64, out);
        out.extend_from_slice(&spk[2..34]);
    } else if spk.len() == 67 && spk[0] == 65 && spk[1] == 0x04 && spk[66] == 0xac {
        let odd_y = spk[65] & 1;
        write_core_varint((4 + odd_y) as u64, out);
        out.extend_from_slice(&spk[2..34]);
    } else {
        write_core_varint((spk.len() as u64) + 6, out);
        out.extend_from_slice(spk);
    }
}

/// Resolve every non-coinbase input, per-transaction fee, and `block_row.total_fee`
/// on `block` in-place directly from its serialized `CBlockUndo` bytes!
///
/// Called inside Rayon worker threads when `--use-rev-files` is enabled so blocks
/// arrive at the consumer thread completely enriched with zero RocksDB lookups.
pub fn apply_rev_undo_to_block(block: &mut FullBlock, undo_bytes: &[u8]) -> Result<(), RevError> {
    let height = block.block_row.height;
    let non_coinbase_txs = block.txs.len().saturating_sub(1);
    if non_coinbase_txs == 0 {
        if !undo_bytes.is_empty() {
            let mut c = Cursor::new(undo_bytes);
            let n_tx_undo = c.read_count()? as usize;
            if n_tx_undo != 0 {
                return Err(RevError::CountMismatch {
                    height,
                    expected: 0,
                    actual: n_tx_undo,
                });
            }
        }
        block.block_row.total_fee = 0;
        return Ok(());
    }

    let mut c = Cursor::new(undo_bytes);
    let n_tx_undo = c.read_count()? as usize;
    if n_tx_undo != non_coinbase_txs {
        return Err(RevError::CountMismatch {
            height,
            expected: non_coinbase_txs,
            actual: n_tx_undo,
        });
    }

    // Compute output sums per tx_index in one linear pass over `block.outputs`.
    let mut out_sums = vec![0u64; block.txs.len()];
    for o in &block.outputs {
        let idx = o.tx_index as usize;
        if idx < out_sums.len() {
            out_sums[idx] = out_sums[idx].saturating_add(o.value_sat);
        }
    }

    // Advance input cursor past coinbase inputs (`tx_index == 0`).
    let mut inp_cursor = 0usize;
    while inp_cursor < block.inputs.len() && block.inputs[inp_cursor].tx_index == 0 {
        inp_cursor += 1;
    }

    let mut total_block_fee = 0u64;
    for tx_idx in 1..block.txs.len() {
        let expected_inputs = block.txs[tx_idx].input_count as usize;
        let n_in_undo = c.read_count()? as usize;
        if n_in_undo != expected_inputs {
            return Err(RevError::CountMismatch {
                height,
                expected: expected_inputs,
                actual: n_in_undo,
            });
        }
        let mut in_sum = 0u64;
        for _ in 0..n_in_undo {
            let coin = read_rev_coin(&mut c)?;
            let inp = &mut block.inputs[inp_cursor];
            inp.spent_value_sat = coin.value_sat;
            inp.spent_script_type = coin.script_type as u8;
            inp.spent_address_hash = coin.address_hash;
            inp.spent_height = coin.height;
            in_sum = in_sum.saturating_add(coin.value_sat);
            inp_cursor += 1;
        }
        let out_sum = out_sums[tx_idx];
        let fee = in_sum.checked_sub(out_sum).ok_or(RevError::NegativeFee {
            height,
            tx_index: tx_idx as u32,
            input_sum: in_sum,
            output_sum: out_sum,
        })?;
        block.txs[tx_idx].fee = fee;
        total_block_fee = total_block_fee.saturating_add(fee);
    }
    block.block_row.total_fee = total_block_fee;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bidx_core::{BlockRow, InputRow, OutputRow, TxRow};

    #[test]
    fn core_varint_and_amount_compression_roundtrip_all_classes() {
        let values = [
            0u64,
            1,
            127,
            128,
            129,
            255,
            16_511,
            16_512,
            50_0000_0000,
            21_000_000 * 100_000_000,
            u64::MAX / 4,
        ];
        for &v in &values {
            let mut buf = Vec::new();
            write_core_varint(v, &mut buf);
            let mut c = Cursor::new(&buf);
            assert_eq!(read_core_varint(&mut c).unwrap(), v);
        }

        // Overflow on >10 continuation bytes.
        let bad = [0xFFu8; 11];
        let mut c = Cursor::new(&bad);
        assert!(matches!(read_core_varint(&mut c), Err(RevError::VarIntOverflow)));
        // Exact boundary `n == u64::MAX >> 7` with continuation bit triggers `checked_add(1)` overflow.
        let mut edge = Vec::new();
        write_core_varint(u64::MAX, &mut edge);
        // Flip the final byte's MSB to force `+1` overflow on `u64::MAX`.
        let last = edge.len() - 1;
        edge[last] |= 0x80;
        edge.push(0x00);
        let mut c_edge = Cursor::new(&edge);
        assert!(matches!(
            read_core_varint(&mut c_edge),
            Err(RevError::VarIntOverflow)
        ));

        let amounts = [
            0u64,
            1,
            10,
            546,
            1_000,
            123_456_789,
            1_0000_0000,
            50_0000_0000,
            2_100_000_000_000_000,
        ];
        for &amt in &amounts {
            let comp = compress_amount(amt);
            assert_eq!(decompress_amount(comp), amt, "amt={amt} comp={comp}");
        }
    }

    #[test]
    fn secp256k1_decompression_recovers_generator_g_both_parities_and_rejects_invalid() {
        // Generator G of secp256k1:
        // x = 79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798
        // y = 483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8 (even: last byte 0xB8)
        let gx: [u8; 32] = hex::decode(
            "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
        )
        .unwrap()
        .try_into()
        .unwrap();
        let gy_even: [u8; 32] = hex::decode(
            "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8",
        )
        .unwrap()
        .try_into()
        .unwrap();

        assert_eq!(secp256k1_decompress_y(&gx, false).unwrap(), gy_even);
        let gy_odd = secp256k1_decompress_y(&gx, true).unwrap();
        assert_eq!(gy_odd[31] & 1, 1);

        // x >= p must be rejected.
        assert!(matches!(
            secp256k1_decompress_y(&[0xFF; 32], false),
            Err(RevError::InvalidPubkeyX)
        ));
        // x = 5: x^3 + 7 = 132, which is a quadratic non-residue mod secp256k1 prime!
        let mut non_res = [0u8; 32];
        non_res[31] = 5;
        assert!(matches!(
            secp256k1_decompress_y(&non_res, false),
            Err(RevError::InvalidPubkeyX)
        ));
    }

    #[test]
    fn encode_and_decode_all_script_compression_cases_and_apply_to_block() {
        let gx = hex::decode("79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798")
            .unwrap();
        let gy = hex::decode("483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8")
            .unwrap();

        // 1. P2PKH (case 0)
        let mut spk_p2pkh = vec![0x76, 0xa9, 0x14];
        spk_p2pkh.extend_from_slice(&[0x11; 20]);
        spk_p2pkh.extend_from_slice(&[0x88, 0xac]);

        // 2. P2SH (case 1)
        let mut spk_p2sh = vec![0xa9, 0x14];
        spk_p2sh.extend_from_slice(&[0x22; 20]);
        spk_p2sh.push(0x87);

        // 3. Compressed P2PK (case 2)
        let mut spk_p2pk_comp = vec![33, 0x02];
        spk_p2pk_comp.extend_from_slice(&gx);
        spk_p2pk_comp.push(0xac);

        // 4. Uncompressed P2PK (case 4)
        let mut spk_p2pk_uncomp = vec![65, 0x04];
        spk_p2pk_uncomp.extend_from_slice(&gx);
        spk_p2pk_uncomp.extend_from_slice(&gy);
        spk_p2pk_uncomp.push(0xac);

        // 5. Raw SegWit P2WPKH (case >= 6)
        let mut spk_p2wpkh = vec![0x00, 0x14];
        spk_p2wpkh.extend_from_slice(&[0x33; 20]);

        let prev_hash = Hash32([0xAB; 32]);
        let tx_undos = vec![vec![
            (100, true, 50_0000_0000, spk_p2pkh.clone()),
            (0, false, 1_000, spk_p2sh.clone()),
            (101, false, 2_000, spk_p2pk_comp.clone()),
            (102, false, 3_000, spk_p2pk_uncomp.clone()),
            (103, false, 4_000, spk_p2wpkh.clone()),
        ]];

        let mut rev_bytes = Vec::new();
        encode_rev_record(bidx_core::BLOCK_MAGIC, &prev_hash, &tx_undos, &mut rev_bytes);

        let dir = std::env::temp_dir().join(format!("bidx-rev-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let rev_path = dir.join("rev00000.dat");
        let mut padded = rev_bytes.clone();
        padded.extend_from_slice(&[0u8; 64]); // trailing preallocated zero padding
        std::fs::write(&rev_path, &padded).unwrap();

        let rf = RevFile::open_in_dir(&dir, 0, None).unwrap();
        let locs = rf.record_locations().unwrap();
        assert_eq!(locs.len(), 1);
        let (undo_slice, csum) = rf.undo_slice(&locs[0]).unwrap();
        assert!(RevFile::verify_checksum(&prev_hash, undo_slice, &csum));

        let mut block = FullBlock {
            block_row: BlockRow {
                height: 200,
                ..BlockRow::default()
            },
            txs: vec![
                TxRow {
                    height: 200,
                    tx_index: 0,
                    input_count: 1,
                    output_count: 1,
                    ..TxRow::default()
                },
                TxRow {
                    height: 200,
                    tx_index: 1,
                    input_count: 5,
                    output_count: 1,
                    ..TxRow::default()
                },
            ],
            inputs: vec![
                InputRow {
                    height: 200,
                    tx_index: 0,
                    input_index: 0,
                    is_coinbase: true,
                    ..InputRow::default()
                },
                InputRow {
                    height: 200,
                    tx_index: 1,
                    input_index: 0,
                    ..InputRow::default()
                },
                InputRow {
                    height: 200,
                    tx_index: 1,
                    input_index: 1,
                    ..InputRow::default()
                },
                InputRow {
                    height: 200,
                    tx_index: 1,
                    input_index: 2,
                    ..InputRow::default()
                },
                InputRow {
                    height: 200,
                    tx_index: 1,
                    input_index: 3,
                    ..InputRow::default()
                },
                InputRow {
                    height: 200,
                    tx_index: 1,
                    input_index: 4,
                    ..InputRow::default()
                },
            ],
            outputs: vec![
                OutputRow {
                    height: 200,
                    tx_index: 0,
                    output_index: 0,
                    value_sat: 50_0000_5000,
                    ..OutputRow::default()
                },
                OutputRow {
                    height: 200,
                    tx_index: 1,
                    output_index: 0,
                    value_sat: 50_0000_5000,
                    ..OutputRow::default()
                },
            ],
            witnesses: Vec::new(),
        };

        apply_rev_undo_to_block(&mut block, undo_slice).unwrap();
        // Total inputs = 50_0000_0000 + 1000 + 2000 + 3000 + 4000 = 50_0001_0000.
        // Output = 50_0000_5000 -> fee = 5000.
        assert_eq!(block.txs[1].fee, 5_000);
        assert_eq!(block.block_row.total_fee, 5_000);
        assert_eq!(block.inputs[1].spent_script_type, ScriptType::P2PKH as u8);
        assert_eq!(block.inputs[2].spent_script_type, ScriptType::P2SH as u8);
        assert_eq!(block.inputs[3].spent_script_type, ScriptType::P2PK as u8);
        assert_eq!(block.inputs[4].spent_script_type, ScriptType::P2PK as u8);
        assert_eq!(block.inputs[5].spent_script_type, ScriptType::P2WPKH as u8);
        // Verify P2PK uncompressed hash160 matches classify_script!
        assert_eq!(
            block.inputs[4].spent_address_hash,
            classify_script(&spk_p2pk_uncomp).1
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn xor_rev_files_chain_height_mapping_and_corrupt_cases_are_handled() {
        let dir = std::env::temp_dir().join(format!("bidx-rev-xor-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let key: [u8; 8] = [0x12, 0x34, 0x56, 0x78, 0x9A, 0xBC, 0xDE, 0xF0];
        std::fs::write(dir.join("xor.dat"), key).unwrap();

        // Build 2 minimal blocks in blk00000.dat (genesis + block 1) and 1 undo in rev00000.dat.
        let mut h0 = [0u8; 80];
        h0[0] = 1;
        h0[72..76].copy_from_slice(&0x207f_ffffu32.to_le_bytes());
        let hash0 = dsha256(&h0);

        let mut h1 = [0u8; 80];
        h1[0] = 1;
        h1[4..36].copy_from_slice(&hash0.0);
        h1[72..76].copy_from_slice(&0x207f_ffffu32.to_le_bytes());

        let mut blk_raw = Vec::new();
        for hdr in [&h0, &h1] {
            blk_raw.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            blk_raw.extend_from_slice(&81u32.to_le_bytes());
            blk_raw.extend_from_slice(hdr);
            blk_raw.push(0); // 0 txs
        }
        xor_decode_slice(&mut blk_raw, &key);
        std::fs::write(dir.join("blk00000.dat"), &blk_raw).unwrap();

        let mut rev_raw = Vec::new();
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hash0, &[], &mut rev_raw);
        xor_decode_slice(&mut rev_raw, &key);
        std::fs::write(dir.join("rev00000.dat"), &rev_raw).unwrap();

        let (chain, _) = crate::build_chain_index(&dir).unwrap();
        let rev_idx = build_rev_height_index(&dir, &chain).unwrap();
        assert_eq!(rev_idx.len(), 2);
        assert!(rev_idx[0].is_none());
        assert!(rev_idx[1].is_some());

        // Equal record count convention (rev00000.dat also includes an empty genesis record).
        let mut rev_raw2 = Vec::new();
        encode_rev_record(bidx_core::BLOCK_MAGIC, &Hash32::ZERO, &[], &mut rev_raw2);
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hash0, &[], &mut rev_raw2);
        xor_decode_slice(&mut rev_raw2, &key);
        std::fs::write(dir.join("rev00000.dat"), &rev_raw2).unwrap();
        let rev_idx2 = build_rev_height_index(&dir, &chain).unwrap();
        assert!(rev_idx2[1].is_some());

        // Bitcoin Core preallocates the active rev file. Under `-blocksxor=1` the
        // unwritten zero region decodes to the repeating `xor.dat` key pattern,
        // which used to look like corrupt magic and abort the whole rev index.
        let mut rev_raw3 = Vec::new();
        encode_rev_record(bidx_core::BLOCK_MAGIC, &Hash32::ZERO, &[], &mut rev_raw3);
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hash0, &[], &mut rev_raw3);
        let valid_len = rev_raw3.len();
        // Raw on-disk zeroes after the encoded records (filesystem
        // preallocation). These decode to the repeating key pattern.
        let mut preallocated = rev_raw3.clone();
        xor_decode_slice(&mut preallocated, &key);
        preallocated.resize(valid_len + 256 * 1024, 0);
        std::fs::write(dir.join("rev00000.dat"), &preallocated).unwrap();
        let rf_prealloc = RevFile::open_with_key(&dir.join("rev00000.dat"), 0, Some(key)).unwrap();
        assert_eq!(rf_prealloc.data().len(), valid_len);
        assert_eq!(rf_prealloc.record_locations().unwrap().len(), 2);
        let rev_idx3 = build_rev_height_index(&dir, &chain).unwrap();
        assert!(rev_idx3[1].is_some(), "preallocated tail must not abort rev index");

        // Same preallocation written through the XOR stream: raw bytes are the
        // repeating key pattern rather than zeroes.
        let mut xor_preallocated = rev_raw3.clone();
        xor_preallocated.resize(valid_len + 256 * 1024, 0);
        xor_decode_slice(&mut xor_preallocated, &key);
        for (i, b) in xor_preallocated[valid_len..].iter_mut().enumerate() {
            *b = key[(valid_len + i) & 7];
        }
        std::fs::write(dir.join("rev00000.dat"), &xor_preallocated).unwrap();
        let rf_xor_prealloc =
            RevFile::open_with_key(&dir.join("rev00000.dat"), 0, Some(key)).unwrap();
        assert_eq!(rf_xor_prealloc.data().len(), valid_len);
        assert_eq!(rf_xor_prealloc.record_locations().unwrap().len(), 2);

        // A genuinely partial trailing record (non-preallocated) is still
        // diagnosed as corruption rather than silently truncated.
        let mut partial = rev_raw3.clone();
        partial.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        partial.extend_from_slice(&500u32.to_le_bytes());
        partial.extend_from_slice(&[0xCD; 40]);
        xor_decode_slice(&mut partial, &key);
        std::fs::write(dir.join("rev00000.dat"), &partial).unwrap();
        let rf_partial = RevFile::open_with_key(&dir.join("rev00000.dat"), 0, Some(key)).unwrap();
        assert_eq!(rf_partial.data().len(), partial.len());
        assert!(matches!(
            rf_partial.record_locations(),
            Err(RevError::Corrupt { .. })
        ));

        // Missing rev file yields `None` entries cleanly without failing.
        std::fs::remove_file(dir.join("rev00000.dat")).unwrap();
        let rev_idx_missing = build_rev_height_index(&dir, &chain).unwrap();
        assert!(rev_idx_missing[1].is_none());

        // Regression: `blk*.dat` records are in arrival order while
        // `rev*.dat` undo records are in connection/height order. Reproduce
        // the mainnet height-170 failure by writing canonical blocks to the
        // blk file out of order while keeping rev records in height order.
        let dir2 = std::env::temp_dir().join(format!("bidx-rev-order-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir2);
        std::fs::create_dir_all(&dir2).unwrap();
        let mut headers = Vec::new();
        let mut hashes = Vec::new();
        let mut prev = Hash32::ZERO;
        for height in 0..4u8 {
            let mut h = [0u8; 80];
            h[0] = 1;
            h[4..36].copy_from_slice(&prev.0);
            h[72..76].copy_from_slice(&0x207f_ffffu32.to_le_bytes());
            h[76] = height;
            let hash = dsha256(&h);
            headers.push(h);
            hashes.push(hash);
            prev = hash;
        }
        // Arrival order: genesis, height 2, height 1, height 3. Under the old
        // ordinal zip, rev[1] (height 1's undo) would be assigned to height 2.
        let mut blk_raw = Vec::new();
        for idx in [0usize, 2, 1, 3] {
            blk_raw.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            blk_raw.extend_from_slice(&81u32.to_le_bytes());
            blk_raw.extend_from_slice(&headers[idx]);
            blk_raw.push(0);
        }
        xor_decode_slice(&mut blk_raw, &key);
        std::fs::write(dir2.join("blk00000.dat"), &blk_raw).unwrap();
        std::fs::write(dir2.join("xor.dat"), key).unwrap();
        // Rev order is connection order: height 1, 2, 3 (genesis has no undo).
        let mut rev_raw = Vec::new();
        for h in 1..4usize {
            encode_rev_record(
                bidx_core::BLOCK_MAGIC,
                &hashes[h - 1],
                &[],
                &mut rev_raw,
            );
        }
        xor_decode_slice(&mut rev_raw, &key);
        std::fs::write(dir2.join("rev00000.dat"), &rev_raw).unwrap();
        let (chain2, _) = crate::build_chain_index(&dir2).unwrap();
        assert_eq!(chain2.tip_height(), Some(3));
        let rev_idx2 = build_rev_height_index(&dir2, &chain2).unwrap();
        for h in 1..4usize {
            let loc = rev_idx2[h].expect("canonical undo must be mapped");
            let rf = RevFile::open_in_dir(&dir2, 0, Some(key)).unwrap();
            let (undo, csum) = rf.undo_slice(&loc).unwrap();
            assert!(
                RevFile::verify_checksum(&hashes[h - 1], undo, &csum),
                "height {h} mapped to the wrong undo record"
            );
        }
        let _ = std::fs::remove_dir_all(&dir2);

        // A stale (never-canonical) block whose undo was written before a
        // reorg must not shift the mapping. Core writes both the stale blk
        // record and its undo record, so the fixture must include both.
        let dir3 = std::env::temp_dir().join(format!("bidx-rev-stale-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir3);
        std::fs::create_dir_all(&dir3).unwrap();
        let mut stale_hdr = [0u8; 80];
        stale_hdr[0] = 2;
        stale_hdr[4..36].copy_from_slice(&hashes[1].0);
        stale_hdr[72..76].copy_from_slice(&0x207f_ffffu32.to_le_bytes());
        stale_hdr[76] = 9;
        let stale_hash = dsha256(&stale_hdr);
        let mut blk_raw = Vec::new();
        for (i, hdr) in headers.iter().enumerate() {
            blk_raw.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            blk_raw.extend_from_slice(&81u32.to_le_bytes());
            blk_raw.extend_from_slice(hdr);
            blk_raw.push(0);
            if i == 1 {
                blk_raw.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
                blk_raw.extend_from_slice(&81u32.to_le_bytes());
                blk_raw.extend_from_slice(&stale_hdr);
                blk_raw.push(0);
            }
        }
        xor_decode_slice(&mut blk_raw, &key);
        std::fs::write(dir3.join("blk00000.dat"), &blk_raw).unwrap();
        std::fs::write(dir3.join("xor.dat"), key).unwrap();
        // Connection order: height 1, height 2, stale (connected then
        // reorged out), height 3 (connected after the reorg). Undo records
        // follow connection order, not blk arrival order.
        let mut rev_raw = Vec::new();
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hashes[0], &[], &mut rev_raw);
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hashes[1], &[], &mut rev_raw);
        encode_rev_record(bidx_core::BLOCK_MAGIC, &stale_hash, &[], &mut rev_raw);
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hashes[2], &[], &mut rev_raw);
        xor_decode_slice(&mut rev_raw, &key);
        std::fs::write(dir3.join("rev00000.dat"), &rev_raw).unwrap();
        let (chain3, _) = crate::build_chain_index(&dir3).unwrap();
        let rev_idx3 = build_rev_height_index(&dir3, &chain3).unwrap();
        let rf3 = RevFile::open_in_dir(&dir3, 0, Some(key)).unwrap();
        for h in 1..4usize {
            let loc = rev_idx3[h].expect("canonical undo must survive stale record");
            let (undo, csum) = rf3.undo_slice(&loc).unwrap();
            assert!(
                RevFile::verify_checksum(&hashes[h - 1], undo, &csum),
                "height {h} mismatched with a stale record present"
            );
        }
        let _ = std::fs::remove_dir_all(&dir3);

        // If a canonical block has no undo record at all (count differs, but
        // the next record belongs to the *next* height), alignment must leave
        // the current height unmapped without consuming the next height's undo.
        let dir4 = std::env::temp_dir().join(format!("bidx-rev-missing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir4);
        std::fs::create_dir_all(&dir4).unwrap();
        let mut blk_raw = Vec::new();
        for hdr in &headers {
            blk_raw.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            blk_raw.extend_from_slice(&81u32.to_le_bytes());
            blk_raw.extend_from_slice(hdr);
            blk_raw.push(0);
        }
        xor_decode_slice(&mut blk_raw, &key);
        std::fs::write(dir4.join("blk00000.dat"), &blk_raw).unwrap();
        std::fs::write(dir4.join("xor.dat"), key).unwrap();
        // Only heights 1 and 3 have undo records; height 2 is missing.
        let mut rev_raw = Vec::new();
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hashes[0], &[], &mut rev_raw);
        encode_rev_record(bidx_core::BLOCK_MAGIC, &hashes[2], &[], &mut rev_raw);
        xor_decode_slice(&mut rev_raw, &key);
        std::fs::write(dir4.join("rev00000.dat"), &rev_raw).unwrap();
        let (chain4, _) = crate::build_chain_index(&dir4).unwrap();
        let rev_idx4 = build_rev_height_index(&dir4, &chain4).unwrap();
        let rf4 = RevFile::open_in_dir(&dir4, 0, Some(key)).unwrap();
        assert!(rev_idx4[2].is_none(), "height 2 has no undo record");
        for h in [1usize, 3] {
            let loc = rev_idx4[h].expect("present undo must map");
            let (undo, csum) = rf4.undo_slice(&loc).unwrap();
            assert!(RevFile::verify_checksum(&hashes[h - 1], undo, &csum));
        }
        let _ = std::fs::remove_dir_all(&dir4);

        // Corrupt rev file cases: bad magic, truncated header, truncated payload, out-of-bounds slice.
        std::fs::remove_file(dir.join("xor.dat")).unwrap();
        let bad_magic_path = dir.join("rev00001.dat");
        std::fs::write(&bad_magic_path, [0xDE, 0xAD, 0xBE, 0xEF, 0, 0, 0, 0]).unwrap();
        let rf_bad = RevFile::open_with_key(&bad_magic_path, 1, None).unwrap();
        assert!(matches!(
            rf_bad.record_locations(),
            Err(RevError::Corrupt { .. })
        ));

        let trunc_hdr_path = dir.join("rev00002.dat");
        std::fs::write(&trunc_hdr_path, [0xF9, 0xBE, 0xB4]).unwrap();
        let rf_th = RevFile::open_with_key(&trunc_hdr_path, 2, None).unwrap();
        assert!(matches!(
            rf_th.record_locations(),
            Err(RevError::Corrupt { .. })
        ));

        let mut trunc_pay = Vec::new();
        trunc_pay.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        trunc_pay.extend_from_slice(&100u32.to_le_bytes());
        trunc_pay.extend_from_slice(&[0u8; 10]);
        let trunc_pay_path = dir.join("rev00003.dat");
        std::fs::write(&trunc_pay_path, &trunc_pay).unwrap();
        let rf_tp = RevFile::open_with_key(&trunc_pay_path, 3, None).unwrap();
        assert!(matches!(
            rf_tp.record_locations(),
            Err(RevError::Corrupt { .. })
        ));
        assert!(matches!(
            rf_tp.undo_slice(&RevRecordLoc {
                file_id: 3,
                data_offset: 8,
                data_len: 999,
            }),
            Err(RevError::Corrupt { .. })
        ));

        // Write compact_size 253/254/255 helpers + error branches in `apply_rev_undo_to_block`.
        let mut cs_buf = Vec::new();
        write_compact_size(300, &mut cs_buf);
        write_compact_size(70_000, &mut cs_buf);
        write_compact_size(5_000_000_000, &mut cs_buf);
        assert_eq!(cs_buf.len(), 3 + 5 + 9);

        // Coinbase-only block with empty undo & 0-count undo -> Ok; non-zero undo -> CountMismatch.
        let mut cb_block = FullBlock {
            block_row: BlockRow {
                height: 1,
                ..BlockRow::default()
            },
            txs: vec![TxRow {
                tx_index: 0,
                ..TxRow::default()
            }],
            inputs: Vec::new(),
            outputs: Vec::new(),
            witnesses: Vec::new(),
        };
        apply_rev_undo_to_block(&mut cb_block, &[]).unwrap();
        apply_rev_undo_to_block(&mut cb_block, &[0x00]).unwrap();
        assert!(matches!(
            apply_rev_undo_to_block(&mut cb_block, &[0x01]),
            Err(RevError::CountMismatch { .. })
        ));

        // Tx count mismatch, input count mismatch, negative fee, and MAX_MONEY overflow.
        let mut two_tx_block = FullBlock {
            block_row: BlockRow {
                height: 2,
                ..BlockRow::default()
            },
            txs: vec![
                TxRow {
                    tx_index: 0,
                    ..TxRow::default()
                },
                TxRow {
                    tx_index: 1,
                    input_count: 1,
                    output_count: 1,
                    ..TxRow::default()
                },
            ],
            inputs: vec![InputRow {
                tx_index: 1,
                input_index: 0,
                ..InputRow::default()
            }],
            outputs: vec![OutputRow {
                tx_index: 1,
                output_index: 0,
                value_sat: 9_999,
                ..OutputRow::default()
            }],
            witnesses: Vec::new(),
        };
        assert!(matches!(
            apply_rev_undo_to_block(&mut two_tx_block, &[0x02]),
            Err(RevError::CountMismatch { .. })
        ));
        assert!(matches!(
            apply_rev_undo_to_block(&mut two_tx_block, &[0x01, 0x02]),
            Err(RevError::CountMismatch { .. })
        ));

        // Negative fee: input value 100 < output value 9_999.
        let mut neg_undo = Vec::new();
        encode_rev_record(
            bidx_core::BLOCK_MAGIC,
            &hash0,
            &[vec![(1, false, 100, vec![0x6a])]],
            &mut neg_undo,
        );
        let payload_len = u32::from_le_bytes(neg_undo[4..8].try_into().unwrap()) as usize;
        assert!(matches!(
            apply_rev_undo_to_block(&mut two_tx_block, &neg_undo[8..8 + payload_len]),
            Err(RevError::NegativeFee { .. })
        ));

        // Exceeds MAX_MONEY in `read_rev_coin`.
        let mut huge_coin = Vec::new();
        write_core_varint(0, &mut huge_coin); // height=0, coinbase=false
        write_core_varint(compress_amount(MAX_MONEY + 100_000_000), &mut huge_coin);
        write_core_varint(6, &mut huge_coin);
        let mut c_huge = Cursor::new(&huge_coin);
        assert!(matches!(
            read_rev_coin(&mut c_huge),
            Err(RevError::Corrupt { .. })
        ));

        // Missing file open error & missing directory error.
        assert!(RevFile::open_with_key(&dir.join("rev99999.dat"), 99999, None).is_err());
        assert!(discover_rev_files(&dir.join("nonexistent")).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
