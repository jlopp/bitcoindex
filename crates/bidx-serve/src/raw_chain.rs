//! Zero-RPC local `blkNNNNN.dat` raw block & transaction reader (Project 8).
//!
//! Eliminates `bitcoind -txindex=1` and JSON-RPC round-trips (`getrawtransaction`,
//! `getblock(..., 0)`) when serving `GET /tx/:txid/hex`, `GET /tx/:txid/raw`,
//! `GET /block/:hash/raw`, and Electrum `blockchain.transaction.get`:
//!
//! 1. ClickHouse `blocks` stores `(blk_file_id, blk_data_offset, size)` and
//!    `transactions` stores `(tx_offset, size)`.
//! 2. [`RawChainReader`] holds an LRU pool of open read-only file descriptors
//!    for `blkNNNNN.dat` plus the optional 8-byte `xor.dat` obfuscation key.
//! 3. Each lookup performs a single kernel `pread64` (`FileExt::read_exact_at`)
//!    for the exact byte slice (`[blk_data_offset .. blk_data_offset + size]`
//!    or `[blk_data_offset + tx_offset .. + tx_size]`) and XOR-unwraps in L1
//!    cache using wide 64-bit rotated words.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;

/// Default max open `blkNNNNN.dat` file descriptors cached by [`RawChainReader`].
pub const DEFAULT_MAX_OPEN_BLK_FILES: usize = 64;

#[derive(Debug, Error)]
pub enum RawReadError {
    #[error("blk file id unavailable (block ingested without local blk*.dat location)")]
    NoLocalBlkLocation,
    #[error("failed to read {path} at offset {offset} (len {len}): {source}")]
    Io {
        path: PathBuf,
        offset: u64,
        len: usize,
        #[source]
        source: std::io::Error,
    },
}

/// Thread-safe, zero-RPC `pread` reader over a local Bitcoin Core `blocks/` directory.
pub struct RawChainReader {
    blocks_dir: PathBuf,
    xor_key: Option<[u8; 8]>,
    max_open_files: usize,
    fds: Mutex<(VecDeque<u32>, FxHashMap<u32, Arc<File>>)>,
}

impl RawChainReader {
    /// Create a reader rooted at `blocks_dir`, auto-loading `xor.dat` if present.
    pub fn open(blocks_dir: impl Into<PathBuf>) -> Self {
        Self::open_with_cap(blocks_dir, DEFAULT_MAX_OPEN_BLK_FILES)
    }

    /// Create a reader with an explicit descriptor-LRU cap (`>= 1`).
    pub fn open_with_cap(blocks_dir: impl Into<PathBuf>, max_open_files: usize) -> Self {
        let blocks_dir = blocks_dir.into();
        let xor_key = read_xor_key(&blocks_dir);
        let cap = max_open_files.max(1);
        Self {
            blocks_dir,
            xor_key,
            max_open_files: cap,
            fds: Mutex::new((VecDeque::with_capacity(cap), FxHashMap::default())),
        }
    }

    #[inline]
    pub fn blocks_dir(&self) -> &Path {
        &self.blocks_dir
    }

    #[inline]
    pub fn has_xor_key(&self) -> bool {
        self.xor_key.is_some()
    }

    fn get_fd(&self, file_id: u32) -> Result<(Arc<File>, PathBuf), RawReadError> {
        let path = self.blocks_dir.join(format!("blk{file_id:05}.dat"));
        {
            let g = self.fds.lock();
            if let Some(f) = g.1.get(&file_id) {
                return Ok((Arc::clone(f), path));
            }
        }
        let file = File::open(&path).map_err(|source| RawReadError::Io {
            path: path.clone(),
            offset: 0,
            len: 0,
            source,
        })?;
        let arc = Arc::new(file);
        let mut evicted = Vec::new();
        {
            let mut g = self.fds.lock();
            if let Some(existing) = g.1.get(&file_id) {
                return Ok((Arc::clone(existing), path));
            }
            while g.0.len() >= self.max_open_files {
                if let Some(old_id) = g.0.pop_front() {
                    evicted.extend(g.1.remove(&old_id));
                }
            }
            g.0.push_back(file_id);
            g.1.insert(file_id, Arc::clone(&arc));
        }
        drop(evicted);
        Ok((arc, path))
    }

    /// Read `len` decoded bytes from `blk{file_id:05}.dat` at exact byte `offset`.
    pub fn read_slice(
        &self,
        file_id: u32,
        offset: u64,
        len: u32,
    ) -> Result<Vec<u8>, RawReadError> {
        if file_id == u32::MAX {
            return Err(RawReadError::NoLocalBlkLocation);
        }
        let len_usize = len as usize;
        if len_usize == 0 {
            return Ok(Vec::new());
        }
        let (file, path) = self.get_fd(file_id)?;
        let mut buf = vec![0u8; len_usize];
        read_exact_at(&file, &mut buf, offset).map_err(|source| RawReadError::Io {
            path,
            offset,
            len: len_usize,
            source,
        })?;
        if let Some(ref key) = self.xor_key {
            xor_decode_at_offset(&mut buf, key, offset as usize);
        }
        Ok(buf)
    }

    /// Read a full raw serialized block (`80-byte header + varint + txs`).
    #[inline]
    pub fn read_raw_block(
        &self,
        blk_file_id: u32,
        blk_data_offset: u64,
        block_size: u32,
    ) -> Result<Vec<u8>, RawReadError> {
        self.read_slice(blk_file_id, blk_data_offset, block_size)
    }

    /// Read a standalone raw serialized transaction directly from its block record.
    #[inline]
    pub fn read_raw_tx(
        &self,
        blk_file_id: u32,
        blk_data_offset: u64,
        tx_offset: u32,
        tx_size: u32,
    ) -> Result<Vec<u8>, RawReadError> {
        self.read_slice(blk_file_id, blk_data_offset + tx_offset as u64, tx_size)
    }
}

fn read_xor_key(blocks_dir: &Path) -> Option<[u8; 8]> {
    let raw = std::fs::read(blocks_dir.join("xor.dat")).ok()?;
    let k: [u8; 8] = raw.try_into().ok()?;
    (k != [0u8; 8]).then_some(k)
}

#[inline]
fn xor_decode_at_offset(buf: &mut [u8], key: &[u8; 8], file_offset: usize) {
    let shift = file_offset & 7;
    let k64 = u64::from_le_bytes(*key).rotate_right((shift * 8) as u32);
    let (chunks, rem) = buf.as_chunks_mut::<8>();
    for c in chunks {
        *c = (u64::from_le_bytes(*c) ^ k64).to_le_bytes();
    }
    for (i, b) in rem.iter_mut().enumerate() {
        *b ^= key[(shift + i) & 7];
    }
}

#[cfg(unix)]
#[inline]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at(mut file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("bidx-rawchain-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn raw_chain_reader_preads_plain_and_xor_blocks_and_txs_with_lru_eviction() {
        let dir = tmp_dir("plain_and_xor");
        let key = [0xAAu8, 0x55, 0x12, 0x34, 0x78, 0x9A, 0xBC, 0xDE];

        // Build synthetic blk00000.dat: 8-byte prefix + 80-byte header + 1-byte count + 37-byte tx0 + 53-byte tx1.
        let mut plain0 = Vec::new();
        plain0.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        let blk_size = 80 + 1 + 37 + 53;
        plain0.extend_from_slice(&(blk_size as u32).to_le_bytes());
        let header_bytes: Vec<u8> = (0..80u8).map(|i| i.wrapping_add(1)).collect();
        let tx0_bytes: Vec<u8> = (0..37u8).map(|i| i.wrapping_mul(3)).collect();
        let tx1_bytes: Vec<u8> = (0..53u8).map(|i| i.wrapping_mul(7).wrapping_add(9)).collect();
        plain0.extend_from_slice(&header_bytes);
        plain0.push(2u8); // varint tx_count = 2
        plain0.extend_from_slice(&tx0_bytes);
        plain0.extend_from_slice(&tx1_bytes);
        std::fs::write(dir.join("blk00000.dat"), &plain0).unwrap();

        // Plain reader (no xor.dat)
        let plain_reader = RawChainReader::open_with_cap(&dir, 1);
        assert_eq!(plain_reader.blocks_dir(), dir.as_path());
        assert!(!plain_reader.has_xor_key());
        assert_eq!(plain_reader.read_slice(0, 8, 0).unwrap(), Vec::<u8>::new());

        let got_blk = plain_reader.read_raw_block(0, 8, blk_size as u32).unwrap();
        assert_eq!(got_blk, &plain0[8..]);
        let got_tx0 = plain_reader.read_raw_tx(0, 8, 81, 37).unwrap();
        assert_eq!(got_tx0, tx0_bytes);
        let got_tx1 = plain_reader.read_raw_tx(0, 8, 81 + 37, 53).unwrap();
        assert_eq!(got_tx1, tx1_bytes);

        // Second file blk00001.dat evicts blk00000.dat from cap=1 LRU cleanly, then cache-hits on repeat.
        std::fs::write(dir.join("blk00001.dat"), &plain0).unwrap();
        assert_eq!(plain_reader.read_raw_tx(1, 8, 81, 37).unwrap(), tx0_bytes);
        assert_eq!(plain_reader.read_raw_tx(1, 8, 81, 37).unwrap(), tx0_bytes);
        assert_eq!(plain_reader.read_raw_tx(0, 8, 81, 37).unwrap(), tx0_bytes);

        // Zero xor.dat is treated as no-op.
        std::fs::write(dir.join("xor.dat"), [0u8; 8]).unwrap();
        assert!(!RawChainReader::open(&dir).has_xor_key());

        // Real xor.dat obfuscation across misaligned offsets (`8 + 81 = 89`, `89 + 37 = 126`).
        std::fs::write(dir.join("xor.dat"), key).unwrap();
        let obf0: Vec<u8> = plain0
            .iter()
            .enumerate()
            .map(|(i, b)| b ^ key[i & 7])
            .collect();
        std::fs::write(dir.join("blk00000.dat"), &obf0).unwrap();

        let xor_reader = RawChainReader::open(&dir);
        assert!(xor_reader.has_xor_key());
        assert_eq!(
            xor_reader.read_raw_block(0, 8, blk_size as u32).unwrap(),
            &plain0[8..]
        );
        assert_eq!(xor_reader.read_raw_tx(0, 8, 81, 37).unwrap(), tx0_bytes);
        assert_eq!(xor_reader.read_raw_tx(0, 8, 81 + 37, 53).unwrap(), tx1_bytes);

        // Failure modes: u32::MAX sentinel, missing file, and out-of-bounds read_exact_at EOF.
        assert!(matches!(
            xor_reader.read_raw_block(u32::MAX, 0, 80),
            Err(RawReadError::NoLocalBlkLocation)
        ));
        assert!(xor_reader
            .read_raw_block(u32::MAX, 0, 80)
            .unwrap_err()
            .to_string()
            .contains("unavailable"));
        assert!(matches!(
            xor_reader.read_raw_block(999, 0, 80),
            Err(RawReadError::Io { .. })
        ));
        assert!(matches!(
            xor_reader.read_raw_block(0, 10_000, 80),
            Err(RawReadError::Io { .. })
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
