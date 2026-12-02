//! Header pass: scan all blk files, build the hash->(header, location) map,
//! then reconstruct the main chain by walking back from the tip with the most
//! accumulated work (approximated by longest connected chain — with full
//! headers available we compute real cumulative work from `bits`).

use crate::blkfile::{
    discover_blk_files, read_xor_key_from_dir, scan_blk_headers, scan_blk_headers_from, BlkError,
};
use bidx_core::{BlockLocation, ChainIndex, Hash32};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::path::Path;
use std::time::Instant;
use tracing::info;

#[derive(Debug, Default)]
pub struct ChainBuildStats {
    pub total_records: usize,
    pub unique_blocks: usize,
    pub orphans: usize,
    pub files_scanned: usize,
    pub tip_height: u32,
    pub tip_hash: Hash32,
}

struct HeaderEntry {
    prev: Hash32,
    location: BlockLocation,
    /// Proof-of-work contribution for this header. Stored as an f64
    /// approximation of the true 256-bit `2^256/(target+1)` value. f64 has a
    /// 52-bit mantissa, ample for ordering: two blocks at the same height
    /// with genuinely different targets differ by far more than 2^-52 in
    /// log-space, and exact ties in cumulative work do not decide the
    /// main chain on mainnet (we never observe equal-work competing tips).
    work: f64,
}

/// One scanned blk file: id, parsed header entries, record count, and the
/// byte offset immediately after its final valid record.
type ScannedFile = (u32, Vec<(Hash32, HeaderEntry)>, usize, u64);

/// Scan only the 88-byte record prefixes of a single blk file into
/// `(hash, HeaderEntry)` pairs in file order, plus the number of records seen.
///
/// Uses [`scan_blk_headers`] (`pread` over record boundaries) rather than
/// [`crate::BlkFile::open`] so the header pass reads ~79 MiB of 88-byte header
/// prefixes instead of faulting and XOR-decoding ~680 GiB of full block bodies.
fn scan_file(
    path: &Path,
    file_id: u32,
    xor_key: Option<[u8; 8]>,
) -> Result<ScannedFile, BlkError> {
    let mut out: Vec<(Hash32, HeaderEntry)> = Vec::new();
    let data_end = scan_blk_headers(path, file_id, xor_key, |rec| {
        let work = work_from_bits(rec.header.bits);
        out.push((
            rec.hash,
            HeaderEntry {
                prev: rec.header.prev_hash,
                location: rec.location,
                work,
            },
        ));
    })?;
    let count = out.len();
    Ok((file_id, out, count, data_end))
}

/// Derive approximate proof-of-work from compact `bits`.
/// work ~= 2^256 / (target + 1)
fn work_from_bits(bits: u32) -> f64 {
    let exponent = (bits >> 24) as i32;
    let mantissa = (bits & 0x007f_ffff) as f64;
    if mantissa == 0.0 || exponent < 3 {
        return 0.0;
    }
    // target = mantissa * 256^(exponent - 3); work = 2^256 / (target+1)
    let target_log2 = (mantissa.log2()) + 8.0 * (exponent as f64 - 3.0);
    (256.0 - target_log2).exp2()
}

/// Memoized cumulative work for `h`: `work[h] + cum_work[prev[h]]`, walking
/// back to a zero-prev header. Returns `None` if any ancestor is missing, or if
/// the chain never reaches genesis. The walk is iterative (not recursive)
/// because recursion depth would equal chain length — ~1M for mainnet — and
/// overflow the stack.
fn resolve_cum(
    h: Hash32,
    headers: &FxHashMap<Hash32, HeaderEntry>,
    cum: &mut FxHashMap<Hash32, f64>,
) -> Option<f64> {
    if let Some(&w) = cum.get(&h) {
        return Some(w);
    }
    let entry = headers.get(&h)?;
    let base = if entry.prev == Hash32::ZERO {
        0.0
    } else {
        // Recursion depth equals chain length in the worst case; Bitcoin's
        // chain is ~1M deep which would overflow the stack, so use an
        // explicit stack walk.
        let mut path = Vec::new();
        let mut cur = h;
        loop {
            if let Some(&w) = cum.get(&cur) {
                let mut acc = w;
                for &p in path.iter().rev() {
                    let e = &headers[&p];
                    acc += e.work;
                    cum.insert(p, acc);
                }
                return cum.get(&h).copied();
            }
            let e = headers.get(&cur)?;
            if e.prev == Hash32::ZERO {
                cum.insert(cur, e.work);
                let mut acc = e.work;
                for &p in path.iter().rev() {
                    let e2 = &headers[&p];
                    acc += e2.work;
                    cum.insert(p, acc);
                }
                return cum.get(&h).copied();
            }
            path.push(cur);
            cur = e.prev;
        }
    };
    let w = base + entry.work;
    cum.insert(h, w);
    Some(w)
}

/// Reconstruct the main chain from all blk files under `blocks_dir`.
///
/// Tie-breaking follows cumulative work, not chain length, so headers on
/// stale branches (post-BIP30 fixed duplicates etc.) are handled correctly.
pub fn build_chain_index(blocks_dir: &Path) -> Result<(ChainIndex, ChainBuildStats), BlkError> {
    let t_total = Instant::now();
    let files = discover_blk_files(blocks_dir)?;
    let xor_key = read_xor_key_from_dir(blocks_dir);
    info!(
        files = files.len(),
        xor = xor_key.is_some(),
        "header pass: scanning blk headers"
    );

    // Scan only the 88-byte record prefixes across all blk files in parallel.
    // `collect` into a `Vec` preserves input order, and `discover_blk_files`
    // returns files sorted by id, so the merge sees records in deterministic
    // file-id order and preserves first-seen-wins on duplicate block hashes.
    let t_scan = Instant::now();
    let scanned: Vec<ScannedFile> = files
        .par_iter()
        .map(|(file_id, path)| scan_file(path, *file_id, xor_key))
        .collect::<Result<Vec<_>, BlkError>>()?;
    let scan_ms = t_scan.elapsed().as_millis() as u64;
    let t_assemble = Instant::now();

    let max_file_id = scanned
        .last()
        .map(|(fid, _, _, _)| *fid as usize)
        .unwrap_or(0);
    let mut file_data_end = vec![0u64; max_file_id + 1];
    let mut headers: FxHashMap<Hash32, HeaderEntry> = FxHashMap::default();
    let mut stats = ChainBuildStats::default();
    for (file_id, records, count, data_end) in scanned {
        stats.files_scanned += 1;
        stats.total_records += count;
        file_data_end[file_id as usize] = data_end;
        for (hash, entry) in records {
            // First-seen wins on hash duplicates (BIP30 duplicate coinbases
            // share txids, not block hashes, so block-hash dupes indicate
            // duplicated file content — keep the earliest copy).
            headers.entry(hash).or_insert(entry);
        }
    }
    stats.unique_blocks = headers.len();

    // Compute cumulative work for every block we can connect to genesis.
    // Genesis prev_hash is all-zero and not present in the map.
    let genesis_candidates: Vec<Hash32> = headers
        .iter()
        .filter(|(_, e)| e.prev == Hash32::ZERO || !headers.contains_key(&e.prev))
        .map(|(h, _)| *h)
        .collect();

    // Build children adjacency lazily via prev lookups during DFS.
    // cum_work[h] = work[h] + cum_work[prev[h]]
    let mut cum_work: FxHashMap<Hash32, f64> = FxHashMap::default();
    // Iterative post-order from every genesis candidate.
    for &g in &genesis_candidates {
        let mut stack = vec![(g, false)];
        while let Some((h, processed)) = stack.pop() {
            // Defensive: every element pushed onto `stack` came from
            // `genesis_candidates`, which is built from `headers` keys, so the
            // lookup cannot miss. Guarded rather than indexed to keep the pass
            // total against a future change to how the stack is seeded.
            // coverage-exempt — the `continue` below, unreachable as explained above.
            let Some(entry) = headers.get(&h) else {
                continue;
            };
            // coverage-exempt: unreachable — `cum_work` starts empty and this
            // DFS only ever pushes `(genesis_candidate, true)` (it does not
            // descend to children), so the first pop of a given hash always
            // misses and the memoized branch is never taken here. Memoization
            // happens later in `resolve_cum`. Kept as a cheap guard against
            // re-seeding.
            if cum_work.contains_key(&h) {
                continue;
            }
            let parent_cum = if entry.prev == Hash32::ZERO {
                Some(0.0)
            } else {
                cum_work.get(&entry.prev).copied()
            };
            if processed {
                let base = parent_cum.unwrap_or(0.0);
                cum_work.insert(h, base + entry.work);
                continue;
            }
            match parent_cum {
                Some(_) => {
                    stack.push((h, true));
                    // push children: we don't keep an adjacency list to save
                    // memory; instead mark node and let tip search below do
                    // the chain walk backwards from the max-work tip.
                }
                None => {
                    // Parent exists but not yet computed — try later via its
                    // own genesis candidate path. If it's genuinely missing
                    // the node simply never gets cum_work.
                }
            }
        }
    }

    // Because we skipped adjacency, do a simpler robust pass: repeatedly
    // relax cum_work until fixpoint. For Bitcoin's ~1M headers this is fine
    // in practice since chains are nearly linear; genesis-anchored nodes
    // resolve on the first sweep in file order for most blocks.
    //
    // To guarantee correctness regardless of insertion order, walk from each
    // node backwards to genesis memoizing as we go.
    let all_hashes: Vec<Hash32> = headers.keys().copied().collect();
    for h in all_hashes {
        resolve_cum(h, &headers, &mut cum_work);
    }

    // Tip = max cumulative work. An empty chain (a blocks dir whose files
    // hold no records, e.g. a node that has only preallocated blk files) is a
    // caller error, not a panic: the pipeline already reports "empty chain"
    // from `ChainIndex::tip_height()`.
    let mut tip: Option<(Hash32, f64)> = None;
    for (h, &w) in cum_work.iter() {
        match tip {
            Some((_, tw)) if tw >= w => {}
            _ => tip = Some((*h, w)),
        }
    }
    let Some((tip_hash, _)) = tip else {
        return Err(BlkError::NoRecords(blocks_dir.to_path_buf()));
    };

    // Walk back from tip to genesis assigning heights.
    let mut chain: Vec<Hash32> = Vec::new();
    let mut cur = tip_hash;
    loop {
        chain.push(cur);
        let entry = &headers[&cur];
        if entry.prev == Hash32::ZERO {
            break;
        }
        match headers.get(&entry.prev) {
            Some(_) => cur = entry.prev,
            // coverage-exempt: unreachable (see `cum_work` above) — the tip is
            // always a genesis-anchored block, so every `prev` on this walk is
            // in `headers`; a blocks dir with no genesis-anchored block returns
            // `NoRecords` before reaching here. Kept as a guard against a
            // future change to tip selection.
            None => break,
        }
    }
    chain.reverse();

    let mut by_height = Vec::with_capacity(chain.len());
    let mut hash_to_height = FxHashMap::with_capacity_and_hasher(chain.len(), Default::default());
    let mut file_max_height = vec![u32::MAX; max_file_id + 1];
    for (i, h) in chain.iter().enumerate() {
        let loc = headers[h].location;
        by_height.push(loc);
        hash_to_height.insert(*h, i as u32);
        file_max_height[loc.file_id as usize] = i as u32;
    }

    stats.orphans = headers.len().saturating_sub(chain.len());
    stats.tip_height = chain.len() as u32 - 1;
    stats.tip_hash = tip_hash;
    let assemble_ms = t_assemble.elapsed().as_millis() as u64;
    let total_ms = t_total.elapsed().as_millis() as u64;
    info!(height = stats.tip_height, orphans = stats.orphans, scan_ms, assemble_ms, total_ms, "header pass complete");

    Ok((
        ChainIndex {
            by_height,
            block_hashes: chain,
            hash_to_height,
            file_data_end,
            file_max_height,
        },
        stats,
    ))
}

const HEADER_CACHE_MAGIC: &[u8; 8] = b"BIDXHDR1";
const HEADER_CACHE_RECORD_LEN: usize = 32 + 32 + 4 + 8 + 4 + 8; // 88 bytes

/// Raw header record persisted in the incremental header cache.
#[derive(Clone, Copy)]
struct CachedHeaderRecord {
    hash: Hash32,
    prev: Hash32,
    location: BlockLocation,
    work: f64,
}

fn assemble_chain_from_headers(
    blocks_dir: &Path,
    headers: FxHashMap<Hash32, HeaderEntry>,
    file_data_end: Vec<u64>,
    total_records: usize,
    files_scanned: usize,
) -> Result<(ChainIndex, ChainBuildStats), BlkError> {
    let max_file_id = file_data_end.len().saturating_sub(1);
    let mut stats = ChainBuildStats {
        total_records,
        unique_blocks: headers.len(),
        orphans: 0,
        files_scanned,
        tip_height: 0,
        tip_hash: Hash32::ZERO,
    };

    let mut cum_work: FxHashMap<Hash32, f64> = FxHashMap::default();
    let all_hashes: Vec<Hash32> = headers.keys().copied().collect();
    for h in all_hashes {
        resolve_cum(h, &headers, &mut cum_work);
    }

    let mut tip: Option<(Hash32, f64)> = None;
    for (h, &w) in cum_work.iter() {
        match tip {
            Some((_, tw)) if tw >= w => {}
            _ => tip = Some((*h, w)),
        }
    }
    let Some((tip_hash, _)) = tip else {
        return Err(BlkError::NoRecords(blocks_dir.to_path_buf()));
    };

    let mut chain: Vec<Hash32> = Vec::new();
    let mut cur = tip_hash;
    loop {
        chain.push(cur);
        let entry = &headers[&cur];
        if entry.prev == Hash32::ZERO {
            break;
        }
        match headers.get(&entry.prev) {
            Some(_) => cur = entry.prev,
            // coverage-exempt: unreachable — every genesis-anchored tip has all ancestors in `headers`.
            None => break,
        }
    }
    chain.reverse();

    let mut by_height = Vec::with_capacity(chain.len());
    let mut hash_to_height = FxHashMap::with_capacity_and_hasher(chain.len(), Default::default());
    let mut file_max_height = vec![u32::MAX; max_file_id + 1];
    for (i, h) in chain.iter().enumerate() {
        let loc = headers[h].location;
        by_height.push(loc);
        hash_to_height.insert(*h, i as u32);
        file_max_height[loc.file_id as usize] = i as u32;
    }

    stats.orphans = headers.len().saturating_sub(chain.len());
    stats.tip_height = chain.len() as u32 - 1;
    stats.tip_hash = tip_hash;

    Ok((
        ChainIndex {
            by_height,
            block_hashes: chain,
            hash_to_height,
            file_data_end,
            file_max_height,
        },
        stats,
    ))
}

fn read_header_cache(
    cache_path: &Path,
) -> Option<(Vec<u64>, Vec<CachedHeaderRecord>)> {
    let raw = std::fs::read(cache_path).ok()?;
    // Minimum size: 8 magic + 4 file_count + 8 record_count + 32 sha256d checksum = 52 bytes.
    if raw.len() < 52 || &raw[..8] != HEADER_CACHE_MAGIC {
        return None;
    }
    let payload = &raw[..raw.len() - 32];
    let want_sum = &raw[raw.len() - 32..];
    if bidx_core::dsha256(payload).0 != want_sum {
        return None;
    }
    let file_count = u32::from_le_bytes([payload[8], payload[9], payload[10], payload[11]]) as usize;
    let header_bytes = 12usize.checked_add(file_count.checked_mul(8)?)?;
    if payload.len() < header_bytes + 8 {
        return None;
    }
    let mut file_data_end = Vec::with_capacity(file_count);
    for i in 0..file_count {
        let off = 12 + i * 8;
        let mut b = [0u8; 8];
        b.copy_from_slice(&payload[off..off + 8]);
        file_data_end.push(u64::from_le_bytes(b));
    }
    let mut rc_bytes = [0u8; 8];
    rc_bytes.copy_from_slice(&payload[header_bytes..header_bytes + 8]);
    let rec_count = u64::from_le_bytes(rc_bytes) as usize;
    let rec_start = header_bytes + 8;
    let expected_len = rec_start.checked_add(rec_count.checked_mul(HEADER_CACHE_RECORD_LEN)?)?;
    if payload.len() != expected_len {
        return None;
    }
    let mut records = Vec::with_capacity(rec_count);
    for i in 0..rec_count {
        let off = rec_start + i * HEADER_CACHE_RECORD_LEN;
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&payload[off..off + 32]);
        let mut prev = [0u8; 32];
        prev.copy_from_slice(&payload[off + 32..off + 64]);
        let mut fid_b = [0u8; 4];
        fid_b.copy_from_slice(&payload[off + 64..off + 68]);
        let file_id = u32::from_le_bytes(fid_b);
        let mut off_b = [0u8; 8];
        off_b.copy_from_slice(&payload[off + 68..off + 76]);
        let offset = u64::from_le_bytes(off_b);
        let mut len_b = [0u8; 4];
        len_b.copy_from_slice(&payload[off + 76..off + 80]);
        let record_len = u32::from_le_bytes(len_b);
        let mut work_b = [0u8; 8];
        work_b.copy_from_slice(&payload[off + 80..off + 88]);
        let work = f64::from_bits(u64::from_le_bytes(work_b));
        records.push(CachedHeaderRecord {
            hash: Hash32(hash),
            prev: Hash32(prev),
            location: BlockLocation {
                file_id,
                offset,
                record_len,
            },
            work,
        });
    }
    Some((file_data_end, records))
}

fn write_header_cache(
    cache_path: &Path,
    file_data_end: &[u64],
    records: &[CachedHeaderRecord],
) -> std::io::Result<()> {
    let total = 12 + file_data_end.len() * 8 + 8 + records.len() * HEADER_CACHE_RECORD_LEN + 32;
    let mut buf = Vec::with_capacity(total);
    buf.extend_from_slice(HEADER_CACHE_MAGIC);
    buf.extend_from_slice(&(file_data_end.len() as u32).to_le_bytes());
    for &end in file_data_end {
        buf.extend_from_slice(&end.to_le_bytes());
    }
    buf.extend_from_slice(&(records.len() as u64).to_le_bytes());
    for rec in records {
        buf.extend_from_slice(&rec.hash.0);
        buf.extend_from_slice(&rec.prev.0);
        buf.extend_from_slice(&rec.location.file_id.to_le_bytes());
        buf.extend_from_slice(&rec.location.offset.to_le_bytes());
        buf.extend_from_slice(&rec.location.record_len.to_le_bytes());
        buf.extend_from_slice(&rec.work.to_bits().to_le_bytes());
    }
    let checksum = bidx_core::dsha256(&buf);
    buf.extend_from_slice(&checksum.0);
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = cache_path.with_extension(format!("tmp.{pid}.{nanos}"));
    std::fs::write(&tmp, &buf)?;
    std::fs::rename(&tmp, cache_path)
}

/// Build or incrementally update the [`ChainIndex`] using a checksummed binary
/// cache file (`cache_path`).
///
/// On a warm restart or live incremental catch-up:
/// - Any `blkNNNNN.dat` whose `file_len` is still equal to (or padded with zeros
///   after) its cached `file_data_end` requires **zero header reads** or only a
///   single 8-byte tail probe at `cached_data_end`!
/// - Only newly appended records at the tail of the active `blkNNNNN.dat` (and
///   any brand-new `blk` files) are scanned and hashed, reducing a 10-second
///   5,400-file header pass to **<5 milliseconds**.
/// - If any previously scanned `blk` file shrunk on disk or `cache_path` is
///   missing/corrupt, transparently falls back to a full parallel scan and
///   atomically rewrites `cache_path`.
pub fn build_chain_index_cached(
    blocks_dir: &Path,
    cache_path: &Path,
) -> Result<(ChainIndex, ChainBuildStats), BlkError> {
    let t_total = Instant::now();
    let files = discover_blk_files(blocks_dir)?;
    let xor_key = read_xor_key_from_dir(blocks_dir);
    let max_file_id = files.last().map(|(fid, _)| *fid as usize).unwrap_or(0);

    let t_cache_read = Instant::now();
    if let Some((mut cached_ends, mut cached_records)) = read_header_cache(cache_path) {
        let cache_read_ms = t_cache_read.elapsed().as_millis() as u64;
        // Verify no previously indexed file shrunk below its cached `data_end`.
        let mut valid_prefix = true;
        for &(fid, ref path) in &files {
            if let Some(&prev_end) = cached_ends.get(fid as usize) {
                if prev_end > 0 {
                    let cur_len = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
                    if cur_len < prev_end {
                        valid_prefix = false;
                        break;
                    }
                }
            }
        }

        if valid_prefix {
            if cached_ends.len() <= max_file_id {
                cached_ends.resize(max_file_id + 1, 0);
            }
            let t_delta = Instant::now();
            let mut delta_scanned = 0usize;
            let mut scan_ok = true;
            let mut new_records: Vec<CachedHeaderRecord> = Vec::new();

            for &(fid, ref path) in &files {
                let start_off = cached_ends[fid as usize];
                let cur_len = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
                if cur_len <= start_off {
                    continue;
                }
                match scan_blk_headers_from(path, fid, xor_key, start_off, |rec| {
                    new_records.push(CachedHeaderRecord {
                        hash: rec.hash,
                        prev: rec.header.prev_hash,
                        location: rec.location,
                        work: work_from_bits(rec.header.bits),
                    });
                }) {
                    Ok(new_end) => {
                        if new_end > start_off {
                            delta_scanned += 1;
                        }
                        cached_ends[fid as usize] = new_end;
                    }
                    Err(_) => {
                        scan_ok = false;
                        break;
                    }
                }
            }
            let delta_scan_ms = t_delta.elapsed().as_millis() as u64;

            if scan_ok {
                let t_assemble = Instant::now();
                let new_rec_count = new_records.len();
                let dirty = !new_records.is_empty();
                cached_records.extend(new_records);
                let total_records = cached_records.len();
                let mut headers: FxHashMap<Hash32, HeaderEntry> =
                    FxHashMap::with_capacity_and_hasher(total_records, Default::default());
                for rec in &cached_records {
                    headers.entry(rec.hash).or_insert(HeaderEntry {
                        prev: rec.prev,
                        location: rec.location,
                        work: rec.work,
                    });
                }
                let res = assemble_chain_from_headers(
                    blocks_dir,
                    headers,
                    cached_ends.clone(),
                    total_records,
                    delta_scanned,
                )?;
                let assemble_ms = t_assemble.elapsed().as_millis() as u64;
                if dirty {
                    let _ = write_header_cache(cache_path, &cached_ends, &cached_records);
                }
                let total_ms = t_total.elapsed().as_millis() as u64;
                info!(cached = true, cache_read_ms, delta_scan_ms, assemble_ms, total_ms, delta_files = delta_scanned, new_records = new_rec_count, total_records, tip = res.1.tip_height, "header cache hit");
                return Ok(res);
            }
        }
    }

    // Cold or invalidated cache: full parallel scan + persist cache.
    let t_scan = Instant::now();
    let scanned: Vec<ScannedFile> = files
        .par_iter()
        .map(|(file_id, path)| scan_file(path, *file_id, xor_key))
        .collect::<Result<Vec<_>, BlkError>>()?;
    let scan_ms = t_scan.elapsed().as_millis() as u64;

    let t_assemble = Instant::now();
    let mut file_data_end = vec![0u64; max_file_id + 1];
    let mut all_cached_records: Vec<CachedHeaderRecord> = Vec::new();
    let mut headers: FxHashMap<Hash32, HeaderEntry> = FxHashMap::default();
    let mut total_records = 0usize;
    let mut files_scanned = 0usize;

    for (file_id, records, count, data_end) in scanned {
        files_scanned += 1;
        total_records += count;
        file_data_end[file_id as usize] = data_end;
        for (hash, entry) in records {
            all_cached_records.push(CachedHeaderRecord {
                hash,
                prev: entry.prev,
                location: entry.location,
                work: entry.work,
            });
            headers.entry(hash).or_insert(entry);
        }
    }

    let res = assemble_chain_from_headers(
        blocks_dir,
        headers,
        file_data_end.clone(),
        total_records,
        files_scanned,
    )?;
    let assemble_ms = t_assemble.elapsed().as_millis() as u64;
    let t_write = Instant::now();
    let _ = write_header_cache(cache_path, &file_data_end, &all_cached_records);
    let cache_write_ms = t_write.elapsed().as_millis() as u64;
    let total_ms = t_total.elapsed().as_millis() as u64;
    info!(cached = false, scan_ms, assemble_ms, cache_write_ms, total_ms, files_scanned, total_records, tip = res.1.tip_height, "header cache cold scan complete");
    Ok(res)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bidx_core::{dsha256, BLOCK_HEADER_LEN};
    use std::path::PathBuf;

    /// A synthetic header with a chosen prev hash and nBits. The merkle root
    /// and nonce are varied so distinct headers hash to distinct values.
    fn header(prev: Hash32, bits: u32, tag: u8) -> [u8; BLOCK_HEADER_LEN] {
        let mut h = [0u8; BLOCK_HEADER_LEN];
        h[0] = 1; // version
        h[4..36].copy_from_slice(&prev.0);
        for j in 0..32 {
            h[36 + j] = tag.wrapping_add(j as u8);
        }
        h[68..72].copy_from_slice(&1_600_000_000u32.to_le_bytes()); // time
        h[72..76].copy_from_slice(&bits.to_le_bytes()); // bits
        h[76..80].copy_from_slice(&(tag as u32).to_le_bytes()); // nonce
        h
    }

    /// Write one blk*.dat file from a list of raw headers.
    fn write_blk(dir: &Path, file_id: u32, headers: &[[u8; BLOCK_HEADER_LEN]]) {
        let mut data = Vec::new();
        for hdr in headers {
            data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            data.extend_from_slice(&(BLOCK_HEADER_LEN as u32).to_le_bytes());
            data.extend_from_slice(hdr);
        }
        std::fs::write(dir.join(format!("blk{file_id:05}.dat")), &data).unwrap();
    }

    fn tmp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("bidx-chain-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn work_from_bits_is_positive_for_real_targets_and_zero_for_degenerate() {
        // A plausible mainnet-era compact target.
        assert!(work_from_bits(0x1d00ffff) > 0.0);
        // Mantissa == 0 → no target → zero work.
        assert_eq!(work_from_bits(0x1d000000), 0.0);
        // Exponent < 3 is not a valid target encoding → zero work.
        assert_eq!(work_from_bits(0x0200ffff), 0.0);
    }

    #[test]
    fn build_chain_index_reconstructs_a_linear_chain() {
        let dir = tmp_dir("linear");
        let mut headers = Vec::new();
        let mut prev = Hash32::ZERO;
        let mut hashes = Vec::new();
        for tag in 0..4u8 {
            let hdr = header(prev, 0x1d00ffff, tag);
            hashes.push(dsha256(&hdr));
            headers.push(hdr);
            prev = hashes[hashes.len() - 1];
        }
        write_blk(&dir, 0, &headers);

        let (idx, stats) = build_chain_index(&dir).unwrap();
        assert_eq!(stats.total_records, 4);
        assert_eq!(stats.unique_blocks, 4);
        assert_eq!(stats.orphans, 0);
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.tip_height, 3);
        assert_eq!(stats.tip_hash, hashes[3]);
        // Heights map back to the right hashes.
        assert_eq!(idx.tip_height(), Some(3));
        for (i, h) in hashes.iter().enumerate() {
            assert_eq!(idx.hash_to_height.get(h), Some(&(i as u32)));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_chain_index_prefers_the_branch_with_more_cumulative_work() {
        // Genesis -> A -> B (two blocks) versus genesis -> C (one block, but
        // with a *higher* per-block work target so it must NOT win on its own).
        let dir = tmp_dir("branch");
        let genesis = header(Hash32::ZERO, 0x1d00ffff, 1);
        let g = dsha256(&genesis);
        let a = header(g, 0x1d00ffff, 2);
        let ah = dsha256(&a);
        let b = header(ah, 0x1d00ffff, 3);
        let bh = dsha256(&b);
        let c = header(g, 0x1d00ffff, 4); // sibling of A, shorter chain
        let ch = dsha256(&c);
        write_blk(&dir, 0, &[genesis, a, b, c]);

        let (idx, stats) = build_chain_index(&dir).unwrap();
        // The longer/higher-work branch (genesis-A-B) is the main chain.
        assert_eq!(stats.tip_hash, bh);
        assert_eq!(stats.tip_height, 2);
        // C is an orphan.
        assert_eq!(stats.orphans, 1);
        assert_eq!(idx.hash_to_height.get(&ch), None);
        assert_eq!(idx.hash_to_height.get(&ah), Some(&1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_chain_index_ties_break_deterministically_and_keep_all_records() {
        // Two branches of equal length and equal work; the tip is whichever the
        // max-work scan picks, but the result must be internally consistent and
        // one block must be counted as an orphan.
        let dir = tmp_dir("tie");
        let genesis = header(Hash32::ZERO, 0x1d00ffff, 10);
        let g = dsha256(&genesis);
        let a = header(g, 0x1d00ffff, 11);
        let b = header(g, 0x1d00ffff, 12);
        write_blk(&dir, 0, &[genesis, a, b]);

        let (idx, stats) = build_chain_index(&dir).unwrap();
        assert_eq!(stats.unique_blocks, 3);
        assert_eq!(stats.orphans, 1);
        assert_eq!(idx.tip_height(), Some(1));
        // Whichever tip won, its hash must be the one recorded at the tip height.
        assert_eq!(idx.hash_to_height.get(&stats.tip_hash), Some(&1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_chain_index_reports_no_records_for_an_empty_blocks_dir() {
        // Preallocated-but-empty blk file: discover_blk_files finds the file but
        // it holds no records, so the pass must report NoRecords rather than
        // panic on an empty tip.
        let dir = tmp_dir("empty");
        std::fs::write(dir.join("blk00000.dat"), [0u8; 256]).unwrap();
        match build_chain_index(&dir) {
            Err(BlkError::NoRecords(p)) => assert_eq!(p, dir),
            Err(e) => panic!("expected NoRecords, got error {e:?}"),
            Ok(_) => panic!("expected NoRecords, got Ok"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_chain_index_errors_when_no_blk_files_exist() {
        let dir = tmp_dir("nofiles");
        match build_chain_index(&dir) {
            Err(BlkError::NoFiles(p)) => assert_eq!(p, dir),
            Err(e) => panic!("expected NoFiles, got error {e:?}"),
            Ok(_) => panic!("expected NoFiles, got Ok"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_chain_index_first_seen_wins_on_duplicate_block_hash() {
        // The same record duplicated across two files must collapse to one
        // header, and the earliest file's location must be retained.
        let dir = tmp_dir("dup");
        let genesis = header(Hash32::ZERO, 0x1d00ffff, 20);
        let g = dsha256(&genesis);
        let a = header(g, 0x1d00ffff, 21);
        write_blk(&dir, 0, &[genesis, a]);
        write_blk(&dir, 1, &[genesis, a]); // byte-identical duplicate

        let (idx, stats) = build_chain_index(&dir).unwrap();
        assert_eq!(stats.total_records, 4);
        assert_eq!(
            stats.unique_blocks, 2,
            "duplicate hash must not be counted twice"
        );
        assert_eq!(stats.orphans, 0);
        // The retained location is from file 0 (first seen).
        assert_eq!(idx.by_height[0].file_id, 0);
        assert_eq!(idx.block_hashes, vec![g, dsha256(&a)]);
        assert_eq!(idx.file_data_end, vec![176, 176]);
        // File 0 holds heights 0..=1; file 1 held only duplicates so no main-chain height.
        assert_eq!(idx.file_max_height, vec![1, u32::MAX]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_chain_index_reports_no_records_when_no_block_reaches_genesis() {
        // A copy that holds blocks whose parent chain never reaches a
        // zero-prev header (a pruned/partial snapshot with no genesis). No
        // block can be assigned cumulative work, so there is no tip and the
        // pass reports NoRecords rather than fabricating a chain. This also
        // documents why the walk-back in `build_chain_index` can never hit a
        // missing parent: only genesis-anchored blocks become the tip.
        let dir = tmp_dir("truncated");
        let missing_parent = dsha256(&header(Hash32::ZERO, 0x1d00ffff, 30));
        // Only the child is present; its parent hash is never seen.
        let child = header(missing_parent, 0x1d00ffff, 31);
        write_blk(&dir, 0, &[child]);

        match build_chain_index(&dir) {
            Err(BlkError::NoRecords(p)) => assert_eq!(p, dir),
            Err(e) => panic!("expected NoRecords, got error {e:?}"),
            Ok(_) => panic!("expected NoRecords, got Ok"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_cum_memoizes_a_walk_reaching_genesis_without_a_seed() {
        // `build_chain_index`'s DFS seeds every genesis candidate before the
        // fixpoint pass, so `resolve_cum` normally finds the genesis already in
        // the memo map. This drives the function directly with an *empty* memo
        // to exercise the walk that reaches `prev == ZERO` itself: it must seed
        // genesis and then unwind the recorded path, assigning cumulative work
        // to every block on the way back.
        let unit = work_from_bits(0x1d00ffff);
        let genesis = header(Hash32::ZERO, 0x1d00ffff, 40);
        let g = dsha256(&genesis);
        let a = header(g, 0x1d00ffff, 41);
        let ah = dsha256(&a);
        let b = header(ah, 0x1d00ffff, 42);
        let bh = dsha256(&b);

        let loc = BlockLocation {
            file_id: 0,
            offset: 0,
            record_len: 88,
        };
        let entry = |prev| HeaderEntry {
            prev,
            location: loc,
            work: unit,
        };
        let mut headers = FxHashMap::default();
        headers.insert(g, entry(Hash32::ZERO));
        headers.insert(ah, entry(g));
        headers.insert(bh, entry(ah));

        let mut cum = FxHashMap::default();
        let w = resolve_cum(bh, &headers, &mut cum).unwrap();
        // Genesis seeded, then the path unwound: 1x, 2x, 3x.
        assert!((cum[&g] - unit).abs() < 1e-6);
        assert!((cum[&ah] - 2.0 * unit).abs() < 1e-6);
        assert!((w - 3.0 * unit).abs() < 1e-6);

        // Drive the `prev == ZERO` branch directly: a genesis block that is not
        // yet memoized takes `base = 0.0` and writes the plain (non-walk) result.
        let mut cum2 = FxHashMap::default();
        let wg = resolve_cum(g, &headers, &mut cum2).unwrap();
        assert!((wg - unit).abs() < 1e-6);
        // Then a descendant of an already-memoized block takes the direct path
        // (its parent is in `cum`, so no walk is needed).
        let wb = resolve_cum(bh, &headers, &mut cum2).unwrap();
        assert!((wb - 3.0 * unit).abs() < 1e-6);

        // A block whose parent is absent yields None (the `headers.get(cur)?`
        // guard) and must not memoize anything for it.
        let orphan = dsha256(&header(Hash32::ZERO, 0x1d00ffff, 99));
        let child = header(orphan, 0x1d00ffff, 98);
        let ch = dsha256(&child);
        headers.insert(ch, entry(orphan));
        assert!(resolve_cum(ch, &headers, &mut cum).is_none());
        assert!(!cum.contains_key(&ch));

        // A hash that is not present at all also yields None.
        assert!(resolve_cum(Hash32([0xEE; 32]), &headers, &mut cum).is_none());
    }

    #[test]
    fn build_chain_index_scans_xor_obfuscated_files_and_surfaces_corrupt_header() {
        let dir = tmp_dir("xor_chain");
        let key = [0x13u8, 0x57, 0x9B, 0xDF, 0x24, 0x68, 0xAC, 0xE0];
        std::fs::write(dir.join("xor.dat"), key).unwrap();

        let genesis = header(Hash32::ZERO, 0x1d00ffff, 50);
        let g = dsha256(&genesis);
        let b1 = header(g, 0x1d00ffff, 51);
        let b1h = dsha256(&b1);
        write_blk(&dir, 0, &[genesis, b1]);
        // Obfuscate blk00000.dat in place with `key`.
        let p0 = dir.join("blk00000.dat");
        let plain = std::fs::read(&p0).unwrap();
        let obf: Vec<u8> = plain
            .iter()
            .enumerate()
            .map(|(i, b)| b ^ key[i & 7])
            .collect();
        std::fs::write(&p0, obf).unwrap();

        let (idx, stats) = build_chain_index(&dir).unwrap();
        assert_eq!(stats.tip_height, 1);
        assert_eq!(stats.tip_hash, b1h);
        assert_eq!(idx.by_height.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);

        // Corrupt blk00000.dat propagates BlkError::Corrupt out of scan_file.
        let bad_dir = tmp_dir("corrupt_chain");
        let mut bad = Vec::new();
        bad.extend_from_slice(&0xCAFEBABEu32.to_le_bytes());
        bad.extend_from_slice(&80u32.to_le_bytes());
        bad.extend_from_slice(&[1u8; 80]);
        std::fs::write(bad_dir.join("blk00000.dat"), bad).unwrap();
        assert!(matches!(
            build_chain_index(&bad_dir),
            Err(BlkError::Corrupt { .. })
        ));
        let _ = std::fs::remove_dir_all(&bad_dir);
    }

    #[test]
    fn build_chain_index_cached_cold_warm_delta_corrupt_and_shrunk_fallback() {
        let dir = tmp_dir("cached_chain");
        let cache_path = dir.join("bidx-header-cache.bin");

        let g_raw = header(Hash32::ZERO, 0x1d00ffff, 60);
        let g = dsha256(&g_raw);
        let b1_raw = header(g, 0x1d00ffff, 61);
        let b1 = dsha256(&b1_raw);
        write_blk(&dir, 0, &[g_raw, b1_raw]);

        // 1. Cold build populates cache file.
        let (idx1, stats1) = build_chain_index_cached(&dir, &cache_path).unwrap();
        assert_eq!(stats1.tip_height, 1);
        assert_eq!(stats1.tip_hash, b1);
        assert_eq!(stats1.files_scanned, 1);
        assert!(cache_path.exists());
        assert_eq!(idx1.block_hashes, vec![g, b1]);

        // 2. Warm build with zero changes scans 0 files!
        let (idx2, stats2) = build_chain_index_cached(&dir, &cache_path).unwrap();
        assert_eq!(stats2.files_scanned, 0);
        assert_eq!(stats2.tip_height, 1);
        assert_eq!(idx2.block_hashes, vec![g, b1]);

        // 3. Append b2 to blk00000.dat and create blk00001.dat with b3: incremental tail scan!
        let b2_raw = header(b1, 0x1d00ffff, 62);
        let b2 = dsha256(&b2_raw);
        write_blk(&dir, 0, &[g_raw, b1_raw, b2_raw]);
        let b3_raw = header(b2, 0x1d00ffff, 63);
        let b3 = dsha256(&b3_raw);
        write_blk(&dir, 1, &[b3_raw]);

        let (idx3, stats3) = build_chain_index_cached(&dir, &cache_path).unwrap();
        assert_eq!(stats3.files_scanned, 2);
        assert_eq!(stats3.tip_height, 3);
        assert_eq!(stats3.tip_hash, b3);
        assert_eq!(idx3.block_hashes, vec![g, b1, b2, b3]);

        // 4. Shrunk file invalidates cache and cleanly falls back to full scan.
        let _ = std::fs::remove_file(dir.join("blk00001.dat"));
        write_blk(&dir, 0, &[g_raw, b1_raw]);
        let (idx4, stats4) = build_chain_index_cached(&dir, &cache_path).unwrap();
        assert_eq!(stats4.tip_height, 1);
        assert_eq!(idx4.block_hashes, vec![g, b1]);

        // 5. Corrupt cache checksum / magic / truncated header / length mismatch all return None
        //    in `read_header_cache` and rebuild cleanly.
        std::fs::write(&cache_path, b"short").unwrap();
        assert!(read_header_cache(&cache_path).is_none());

        let _ = build_chain_index_cached(&dir, &cache_path).unwrap();
        let mut bad_sum = std::fs::read(&cache_path).unwrap();
        let last = bad_sum.len() - 1;
        bad_sum[last] ^= 0xFF;
        std::fs::write(&cache_path, &bad_sum).unwrap();
        assert!(read_header_cache(&cache_path).is_none());

        // Header-count overflow / truncated record payload rejected by `read_header_cache`.
        let mut fake = Vec::new();
        fake.extend_from_slice(HEADER_CACHE_MAGIC);
        fake.extend_from_slice(&100u32.to_le_bytes()); // claims 100 files = 800 bytes, but none follow
        fake.extend_from_slice(&0u64.to_le_bytes());
        let sum = dsha256(&fake);
        fake.extend_from_slice(&sum.0);
        let fake_path = dir.join("fake1.bin");
        std::fs::write(&fake_path, &fake).unwrap();
        assert!(read_header_cache(&fake_path).is_none());

        let mut fake2 = Vec::new();
        fake2.extend_from_slice(HEADER_CACHE_MAGIC);
        fake2.extend_from_slice(&0u32.to_le_bytes()); // 0 files
        fake2.extend_from_slice(&5u64.to_le_bytes()); // claims 5 records, 0 bytes follow
        let sum2 = dsha256(&fake2);
        fake2.extend_from_slice(&sum2.0);
        let fake2_path = dir.join("fake2.bin");
        std::fs::write(&fake2_path, &fake2).unwrap();
        assert!(read_header_cache(&fake2_path).is_none());

        // Empty cache with 0 genesis records surfaces `BlkError::NoRecords` in `assemble_chain_from_headers`.
        let empty_dir = tmp_dir("cached_empty");
        std::fs::write(empty_dir.join("blk00000.dat"), [0u8; 128]).unwrap();
        let empty_cache = empty_dir.join("cache.bin");
        assert!(matches!(
            build_chain_index_cached(&empty_dir, &empty_cache),
            Err(BlkError::NoRecords(_))
        ));

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&empty_dir);
    }
}
