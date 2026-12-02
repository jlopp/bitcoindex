//! Bitcoin Core `dumptxoutset` (`UTXO\xff` v2) snapshot parser, encoder, and bulk loader.
//!
//! Enables instant bootstrap of `UtxoStore` or `FlatUtxoEngine` right after a zero-RocksDB
//! `--use-rev-files` parallel bulk sync so the node can transition immediately into `bidx live`
//! without replaying 880k blocks through RocksDB.
//!
//! ### Bitcoin Core `UTXO\xff` v2 Binary Format (`src/node/utxo_snapshot.h`, `src/rpc/blockchain.cpp`)
//! - `magic`: `b"utxo\xff"` (5 bytes)
//! - `version`: `u16` little-endian (`2`)
//! - `network_magic`: `[u8; 4]` (e.g. `[0xf9, 0xbe, 0xb4, 0xd9]` for mainnet)
//! - `base_blockhash`: `[u8; 32]` (wire byte order)
//! - `coins_count`: `u64` little-endian (total unspent coins across all txids)
//! - Repeating groups until `coins_count` coins have been decoded:
//!   - `txid`: `[u8; 32]` (wire byte order)
//!   - `coins_per_tx`: CompactSize varint (`1..`)
//!   - `coins_per_tx` entries of:
//!     - `vout`: CompactSize varint (`u32`)
//!     - `Coin`:
//!       - `code`: Core MSB base-128 `VARINT` = `(height << 1) | is_coinbase`
//!         (unlike `CBlockUndo`, v2 `dumptxoutset` `Coin::Serialize` does **not** emit a dummy version byte!)
//!       - `compressed_amount`: Core MSB base-128 `VARINT` (`DecompressAmount`)
//!       - `compressed_script`: `CTxOutCompressor` (`n_size` Core `VARINT` + compressed script payload)

use std::fs::File;
use std::io::{BufReader, Read, Write};
use std::path::Path;
use thiserror::Error;

use bidx_core::script::{classify_script, ScriptType};
use bidx_core::Hash32;
use bidx_parser::revfile::{
    compress_amount, decompress_amount, secp256k1_decompress_y, write_core_varint, RevError,
};

use crate::flat_utxo::FlatUtxoEngine;
use crate::utxo::{TipState, UtxoError, UtxoStore, UtxoValue};

/// 5-byte magic header written by Bitcoin Core's `SnapshotMetadata` (`utxo\xff`).
pub const SNAPSHOT_MAGIC: [u8; 5] = *b"utxo\xff";

/// Supported `SnapshotMetadata` format version (`2`, Bitcoin Core >= 26.0).
pub const SNAPSHOT_VERSION: u16 = 2;

/// Maximum consensus satoshis (`21_000_000 * 100_000_000`).
const MAX_MONEY: u64 = 2_100_000_000_000_000;

/// Batch size of decoded coins buffered before flushing to `UtxoStore` / `FlatUtxoEngine`.
const IMPORT_BATCH_COINS: usize = 65_536;

#[derive(Debug, Error)]
pub enum SnapshotError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("invalid UTXO snapshot magic (expected b\"utxo\\xff\", got {0:?})")]
    BadMagic([u8; 5]),
    #[error("unsupported UTXO snapshot version {0} (expected 2)")]
    UnsupportedVersion(u16),
    #[error("network magic mismatch: snapshot has {got:02x?}, expected {expected:02x?}")]
    NetworkMismatch { expected: [u8; 4], got: [u8; 4] },
    #[error("corrupt UTXO snapshot after {coins_read} coins: {reason}")]
    Corrupt { coins_read: u64, reason: String },
    #[error(transparent)]
    Utxo(#[from] UtxoError),
}

/// Metadata parsed from the 51-byte header of a Bitcoin Core `dumptxoutset` file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotMetadata {
    pub version: u16,
    pub network_magic: [u8; 4],
    pub base_blockhash: Hash32,
    pub coins_count: u64,
}

/// Summary returned after importing a `dumptxoutset` snapshot into a UTXO backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotImportStats {
    pub base_blockhash: Hash32,
    pub base_height: u32,
    pub coins_imported: u64,
    pub txids_seen: u64,
}

/// Synthetic coin fixture entry `(vout, height, is_coinbase, value_sat, script_pubkey)`
/// for roundtrip encoding of `UTXO\xff` v2 snapshots.
pub type SyntheticSnapshotCoin = (u32, u32, bool, u64, Vec<u8>);

#[inline]
fn read_exact_or_corrupt<R: Read>(
    r: &mut R,
    buf: &mut [u8],
    coins_read: u64,
    what: &str,
) -> Result<(), SnapshotError> {
    r.read_exact(buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            SnapshotError::Corrupt {
                coins_read,
                reason: format!("unexpected EOF reading {what}"),
            }
        } else {
            SnapshotError::Io(e)
        }
    })
}

#[inline]
fn read_u8_stream<R: Read>(r: &mut R, coins_read: u64) -> Result<u8, SnapshotError> {
    let mut b = [0u8; 1];
    read_exact_or_corrupt(r, &mut b, coins_read, "byte")?;
    Ok(b[0])
}

/// Read Bitcoin Core's CompactSize varint from a streaming reader.
pub fn read_compact_size<R: Read>(r: &mut R, coins_read: u64) -> Result<u64, SnapshotError> {
    let tag = read_u8_stream(r, coins_read)?;
    match tag {
        0..=0xfc => Ok(tag as u64),
        0xfd => {
            let mut b = [0u8; 2];
            read_exact_or_corrupt(r, &mut b, coins_read, "CompactSize u16")?;
            let v = u16::from_le_bytes(b) as u64;
            if v < 0xfd {
                return Err(SnapshotError::Corrupt {
                    coins_read,
                    reason: format!("non-canonical CompactSize u16: {v}"),
                });
            }
            Ok(v)
        }
        0xfe => {
            let mut b = [0u8; 4];
            read_exact_or_corrupt(r, &mut b, coins_read, "CompactSize u32")?;
            let v = u32::from_le_bytes(b) as u64;
            if v < 0x1_0000 {
                return Err(SnapshotError::Corrupt {
                    coins_read,
                    reason: format!("non-canonical CompactSize u32: {v}"),
                });
            }
            Ok(v)
        }
        0xff => {
            let mut b = [0u8; 8];
            read_exact_or_corrupt(r, &mut b, coins_read, "CompactSize u64")?;
            let v = u64::from_le_bytes(b);
            if v < 0x1_0000_0000 {
                return Err(SnapshotError::Corrupt {
                    coins_read,
                    reason: format!("non-canonical CompactSize u64: {v}"),
                });
            }
            Ok(v)
        }
    }
}

/// Write Bitcoin Core's CompactSize varint into `out`.
pub fn write_compact_size(n: u64, out: &mut Vec<u8>) {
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

/// Read Bitcoin Core's MSB base-128 `VARINT` from a streaming reader.
#[inline]
pub fn read_core_varint_stream<R: Read>(r: &mut R, coins_read: u64) -> Result<u64, SnapshotError> {
    let mut n = 0u64;
    loop {
        let ch = read_u8_stream(r, coins_read)?;
        if n > (u64::MAX >> 7) {
            return Err(SnapshotError::Corrupt {
                coins_read,
                reason: "Core VARINT overflow".into(),
            });
        }
        n = (n << 7) | ((ch & 0x7f) as u64);
        if (ch & 0x80) != 0 {
            n = n.checked_add(1).ok_or_else(|| SnapshotError::Corrupt {
                coins_read,
                reason: "Core VARINT addition overflow".into(),
            })?;
        } else {
            return Ok(n);
        }
    }
}

/// Parse the 51-byte header of a `dumptxoutset` v2 stream.
pub fn read_snapshot_header<R: Read>(
    r: &mut R,
    expected_network_magic: Option<[u8; 4]>,
) -> Result<SnapshotMetadata, SnapshotError> {
    let mut magic = [0u8; 5];
    read_exact_or_corrupt(r, &mut magic, 0, "snapshot magic")?;
    if magic != SNAPSHOT_MAGIC {
        return Err(SnapshotError::BadMagic(magic));
    }
    let mut ver_bytes = [0u8; 2];
    read_exact_or_corrupt(r, &mut ver_bytes, 0, "snapshot version")?;
    let version = u16::from_le_bytes(ver_bytes);
    if version != SNAPSHOT_VERSION {
        return Err(SnapshotError::UnsupportedVersion(version));
    }
    let mut network_magic = [0u8; 4];
    read_exact_or_corrupt(r, &mut network_magic, 0, "network magic")?;
    if let Some(expected) = expected_network_magic {
        if network_magic != expected {
            return Err(SnapshotError::NetworkMismatch {
                expected,
                got: network_magic,
            });
        }
    }
    let mut base_hash = [0u8; 32];
    read_exact_or_corrupt(r, &mut base_hash, 0, "base blockhash")?;
    let mut count_bytes = [0u8; 8];
    read_exact_or_corrupt(r, &mut count_bytes, 0, "coins count")?;
    let coins_count = u64::from_le_bytes(count_bytes);

    Ok(SnapshotMetadata {
        version,
        network_magic,
        base_blockhash: Hash32(base_hash),
        coins_count,
    })
}

/// Read a single `Coin` (`code` + `compressed_amount` + `CTxOutCompressor`) from a v2 snapshot stream.
fn read_snapshot_coin<R: Read>(
    r: &mut R,
    raw_script_scratch: &mut Vec<u8>,
    coins_read: u64,
) -> Result<UtxoValue, SnapshotError> {
    let code = read_core_varint_stream(r, coins_read)?;
    let height = (code >> 1) as u32;
    let compressed_amt = read_core_varint_stream(r, coins_read)?;
    let value_sat = decompress_amount(compressed_amt);
    if value_sat > MAX_MONEY {
        return Err(SnapshotError::Corrupt {
            coins_read,
            reason: format!("decompressed amount {value_sat} exceeds MAX_MONEY"),
        });
    }

    let n_size = read_core_varint_stream(r, coins_read)?;
    let (script_type, address_hash) = match n_size {
        0 => {
            let mut pad = [0u8; 32];
            read_exact_or_corrupt(r, &mut pad[..20], coins_read, "P2PKH hash160")?;
            (ScriptType::P2PKH, pad)
        }
        1 => {
            let mut pad = [0u8; 32];
            read_exact_or_corrupt(r, &mut pad[..20], coins_read, "P2SH hash160")?;
            (ScriptType::P2SH, pad)
        }
        2 | 3 => {
            let mut pk = [0u8; 33];
            pk[0] = n_size as u8;
            read_exact_or_corrupt(r, &mut pk[1..33], coins_read, "compressed P2PK x")?;
            let h20 = bidx_core::hash160(&pk);
            let mut pad = [0u8; 32];
            pad[..20].copy_from_slice(&h20);
            (ScriptType::P2PK, pad)
        }
        4 | 5 => {
            let mut x_be = [0u8; 32];
            read_exact_or_corrupt(r, &mut x_be, coins_read, "uncompressed P2PK x")?;
            let is_odd = ((n_size - 2) & 1) == 1;
            let y_be = secp256k1_decompress_y(&x_be, is_odd).map_err(|e: RevError| {
                SnapshotError::Corrupt {
                    coins_read,
                    reason: format!("invalid secp256k1 compressed pubkey x: {e}"),
                }
            })?;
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
            if script_len > 100_000 {
                return Err(SnapshotError::Corrupt {
                    coins_read,
                    reason: format!("implausible script length {script_len}"),
                });
            }
            raw_script_scratch.resize(script_len, 0);
            read_exact_or_corrupt(r, raw_script_scratch, coins_read, "raw scriptPubKey")?;
            classify_script(raw_script_scratch)
        }
    };

    Ok(UtxoValue {
        value_sat,
        script_type: script_type as u8,
        height,
        address_hash,
    })
}

/// Stream every unspent coin from a `dumptxoutset` v2 reader, invoking `on_coin(txid, vout, val)`.
pub fn stream_snapshot_coins<R, F>(
    mut r: R,
    expected_network_magic: Option<[u8; 4]>,
    mut on_coin: F,
) -> Result<(SnapshotMetadata, u64), SnapshotError>
where
    R: Read,
    F: FnMut(&[u8; 32], u32, UtxoValue) -> Result<(), SnapshotError>,
{
    let meta = read_snapshot_header(&mut r, expected_network_magic)?;
    let mut coins_read = 0u64;
    let mut txids_seen = 0u64;
    let mut script_scratch = Vec::with_capacity(64);

    while coins_read < meta.coins_count {
        let mut txid = [0u8; 32];
        read_exact_or_corrupt(&mut r, &mut txid, coins_read, "txid")?;
        let coins_per_tx = read_compact_size(&mut r, coins_read)?;
        if coins_per_tx == 0 || coins_read.saturating_add(coins_per_tx) > meta.coins_count {
            return Err(SnapshotError::Corrupt {
                coins_read,
                reason: format!(
                    "invalid coins_per_tx={coins_per_tx} with remaining={}",
                    meta.coins_count - coins_read
                ),
            });
        }
        txids_seen += 1;
        for _ in 0..coins_per_tx {
            let vout_u64 = read_compact_size(&mut r, coins_read)?;
            if vout_u64 > u32::MAX as u64 {
                return Err(SnapshotError::Corrupt {
                    coins_read,
                    reason: format!("vout {vout_u64} overflows u32"),
                });
            }
            let val = read_snapshot_coin(&mut r, &mut script_scratch, coins_read)?;
            on_coin(&txid, vout_u64 as u32, val)?;
            coins_read += 1;
        }
    }

    Ok((meta, txids_seen))
}

/// Import a Bitcoin Core `dumptxoutset` v2 file directly into `UtxoStore` (RocksDB),
/// writing 64k-coin `WriteBatch` chunks and setting `TipState { height: base_height, hash }`.
pub fn load_snapshot_into_utxo_store<F>(
    snapshot_path: &Path,
    store: &UtxoStore,
    expected_network_magic: Option<[u8; 4]>,
    resolve_height: F,
) -> Result<SnapshotImportStats, SnapshotError>
where
    F: FnOnce(&Hash32) -> Result<u32, String>,
{
    let file = File::open(snapshot_path)?;
    let mut reader = BufReader::with_capacity(8 << 20, file);
    let meta = read_snapshot_header(&mut reader, expected_network_magic)?;
    let base_height = resolve_height(&meta.base_blockhash).map_err(|reason| {
        SnapshotError::Corrupt {
            coins_read: 0,
            reason,
        }
    })?;

    // Re-open buffered reader from start to run the unified coin streamer.
    let file = File::open(snapshot_path)?;
    let reader = BufReader::with_capacity(8 << 20, file);
    let mut batch: Vec<([u8; 36], UtxoValue)> = Vec::with_capacity(IMPORT_BATCH_COINS);

    let (_, txids_seen) = stream_snapshot_coins(
        reader,
        expected_network_magic,
        |txid, vout, val| {
            let mut key = [0u8; 36];
            key[0..32].copy_from_slice(txid);
            key[32..36].copy_from_slice(&vout.to_le_bytes());
            batch.push((key, val));
            if batch.len() >= IMPORT_BATCH_COINS {
                store.write_utxo_batch(&batch)?;
                batch.clear();
            }
            Ok(())
        },
    )?;
    if !batch.is_empty() {
        store.write_utxo_batch(&batch)?;
        batch.clear();
    }

    store.set_tip(&TipState {
        height: base_height,
        hash: meta.base_blockhash,
    })?;
    store.flush()?;

    Ok(SnapshotImportStats {
        base_blockhash: meta.base_blockhash,
        base_height,
        coins_imported: meta.coins_count,
        txids_seen,
    })
}

/// Import a Bitcoin Core `dumptxoutset` v2 file directly into `FlatUtxoEngine`
/// (64-shard Robin-Hood mmap table), inserting 64k-coin Rayon batches in parallel.
pub fn load_snapshot_into_flat_utxo<F>(
    snapshot_path: &Path,
    engine: &FlatUtxoEngine,
    expected_network_magic: Option<[u8; 4]>,
    resolve_height: F,
) -> Result<SnapshotImportStats, SnapshotError>
where
    F: FnOnce(&Hash32) -> Result<u32, String>,
{
    let file = File::open(snapshot_path)?;
    let mut reader = BufReader::with_capacity(8 << 20, file);
    let meta = read_snapshot_header(&mut reader, expected_network_magic)?;
    let base_height = resolve_height(&meta.base_blockhash).map_err(|reason| {
        SnapshotError::Corrupt {
            coins_read: 0,
            reason,
        }
    })?;

    let file = File::open(snapshot_path)?;
    let reader = BufReader::with_capacity(8 << 20, file);
    let mut batch: Vec<([u8; 32], u32, UtxoValue)> = Vec::with_capacity(IMPORT_BATCH_COINS);

    let (_, txids_seen) = stream_snapshot_coins(
        reader,
        expected_network_magic,
        |txid, vout, val| {
            batch.push((*txid, vout, val));
            if batch.len() >= IMPORT_BATCH_COINS {
                engine.insert_batch(&batch)?;
                batch.clear();
            }
            Ok(())
        },
    )?;
    if !batch.is_empty() {
        engine.insert_batch(&batch)?;
        batch.clear();
    }

    engine.set_tip(&TipState {
        height: base_height,
        hash: meta.base_blockhash,
    })?;
    engine.flush()?;

    Ok(SnapshotImportStats {
        base_blockhash: meta.base_blockhash,
        base_height,
        coins_imported: meta.coins_count,
        txids_seen,
    })
}

/// Compress a raw `scriptPubKey` using Bitcoin Core's `CTxOutCompressor` rules and append to `out`.
fn write_compressed_script(spk: &[u8], out: &mut Vec<u8>) {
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
    } else if spk.len() == 35 && spk[0] == 0x21 && (spk[1] == 0x02 || spk[1] == 0x03) && spk[34] == 0xac
    {
        write_core_varint(spk[1] as u64, out);
        out.extend_from_slice(&spk[2..34]);
    } else {
        write_core_varint((spk.len() as u64) + 6, out);
        out.extend_from_slice(spk);
    }
}

/// Encode a synthetic Bitcoin Core `UTXO\xff` v2 snapshot buffer for testing and differential fixtures.
pub fn encode_snapshot_v2(
    network_magic: [u8; 4],
    base_blockhash: &Hash32,
    tx_groups: &[([u8; 32], Vec<SyntheticSnapshotCoin>)],
) -> Vec<u8> {
    let total_coins: u64 = tx_groups.iter().map(|(_, c)| c.len() as u64).sum();
    let mut out = Vec::with_capacity(64 + (total_coins as usize) * 40);
    out.extend_from_slice(&SNAPSHOT_MAGIC);
    out.extend_from_slice(&SNAPSHOT_VERSION.to_le_bytes());
    out.extend_from_slice(&network_magic);
    out.extend_from_slice(base_blockhash.as_bytes());
    out.extend_from_slice(&total_coins.to_le_bytes());

    for (txid, coins) in tx_groups {
        if coins.is_empty() {
            continue;
        }
        out.extend_from_slice(txid);
        write_compact_size(coins.len() as u64, &mut out);
        for (vout, height, is_coinbase, value_sat, spk) in coins {
            write_compact_size(*vout as u64, &mut out);
            let code = ((*height as u64) << 1) | u64::from(*is_coinbase);
            write_core_varint(code, &mut out);
            write_core_varint(compress_amount(*value_sat), &mut out);
            write_compressed_script(spk, &mut out);
        }
    }
    let _ = &mut out as &mut dyn Write;
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "bidx_utxo_snap_{}_{}_{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    type ScriptSamples = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);

    fn sample_scripts() -> ScriptSamples {
        // P2PKH
        let mut p2pkh = vec![0x76, 0xa9, 0x14];
        p2pkh.extend_from_slice(&[0x11; 20]);
        p2pkh.extend_from_slice(&[0x88, 0xac]);

        // P2SH
        let mut p2sh = vec![0xa9, 0x14];
        p2sh.extend_from_slice(&[0x22; 20]);
        p2sh.push(0x87);

        // Compressed P2PK (0x02 || 32B || OP_CHECKSIG)
        let mut p2pk_comp = vec![0x21, 0x02];
        p2pk_comp.extend_from_slice(&[0x33; 32]);
        p2pk_comp.push(0xac);

        // P2WPKH (raw code >= 6)
        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x44; 20]);

        // P2TR (34 bytes: OP_1 0x20 <32-byte x-only>)
        let mut p2tr = vec![0x51, 0x20];
        p2tr.extend_from_slice(&[0x55; 32]);

        (p2pkh, p2sh, p2pk_comp, p2wpkh, p2tr)
    }

    #[test]
    fn compact_size_roundtrip_and_non_canonical_rejection() {
        for &val in &[0u64, 1, 252, 253, 65_535, 65_536, 0xffff_ffff, 0x1_0000_0000] {
            let mut buf = Vec::new();
            write_compact_size(val, &mut buf);
            let mut cur = Cursor::new(&buf);
            assert_eq!(read_compact_size(&mut cur, 0).unwrap(), val);
        }

        // Non-canonical u16 (< 0xfd)
        assert!(matches!(
            read_compact_size(&mut Cursor::new(&[0xfd, 0x10, 0x00]), 0),
            Err(SnapshotError::Corrupt { .. })
        ));
        // Non-canonical u32 (< 0x10000)
        assert!(matches!(
            read_compact_size(&mut Cursor::new(&[0xfe, 0xff, 0xff, 0x00, 0x00]), 0),
            Err(SnapshotError::Corrupt { .. })
        ));
        // Non-canonical u64 (< 0x100000000)
        assert!(matches!(
            read_compact_size(
                &mut Cursor::new(&[0xff, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]),
                0
            ),
            Err(SnapshotError::Corrupt { .. })
        ));
        // Truncated EOF
        assert!(matches!(
            read_compact_size(&mut Cursor::new(&[0xfd, 0x01]), 0),
            Err(SnapshotError::Corrupt { .. })
        ));
    }

    #[test]
    fn uncompressed_p2pk_coin_decompression_works() {
        // Generator G x-coordinate on secp256k1 (even y -> code 4)
        let gx: [u8; 32] = [
            0x79, 0xBE, 0x66, 0x7E, 0xF9, 0xDC, 0xBB, 0xAC, 0x55, 0xA0, 0x62, 0x95, 0xCE, 0x87,
            0x0B, 0x07, 0x02, 0x9B, 0xFC, 0xDB, 0x2D, 0xCE, 0x28, 0xD9, 0x59, 0xF2, 0x81, 0x5B,
            0x16, 0xF8, 0x17, 0x98,
        ];
        let mut raw = Vec::new();
        raw.extend_from_slice(&SNAPSHOT_MAGIC);
        raw.extend_from_slice(&2u16.to_le_bytes());
        raw.extend_from_slice(&[0xf9, 0xbe, 0xb4, 0xd9]);
        raw.extend_from_slice(&[0xab; 32]);
        raw.extend_from_slice(&1u64.to_le_bytes());
        // 1 txid, 1 coin, vout 0
        raw.extend_from_slice(&[0xcd; 32]);
        write_compact_size(1, &mut raw);
        write_compact_size(0, &mut raw);
        write_core_varint(100 << 1, &mut raw);
        write_core_varint(compress_amount(5_000_000_000), &mut raw);
        write_core_varint(4, &mut raw); // uncompressed P2PK even-y
        raw.extend_from_slice(&gx);

        let mut decoded = Vec::new();
        let (meta, txids) = stream_snapshot_coins(
            Cursor::new(&raw),
            Some([0xf9, 0xbe, 0xb4, 0xd9]),
            |txid, vout, val| {
                decoded.push((*txid, vout, val));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(meta.coins_count, 1);
        assert_eq!(txids, 1);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].2.script_type, ScriptType::P2PK as u8);
        assert_eq!(decoded[0].2.value_sat, 5_000_000_000);
        assert_eq!(decoded[0].2.height, 100);
    }

    #[test]
    fn roundtrip_into_rocksdb_and_flat_utxo_engines() {
        let dir = temp_dir("both_engines");
        let snap_path = dir.join("utxo_snap.dat");
        let rocks_dir = dir.join("rocks_utxo");
        let flat_dir = dir.join("flat_utxo");

        let (p2pkh, p2sh, p2pk_comp, p2wpkh, p2tr) = sample_scripts();
        let net_magic = bidx_core::Network::Mainnet.magic_bytes();
        let tip_hash = Hash32([0x77; 32]);

        let tx1 = [0x01; 32];
        let tx2 = [0x02; 32];
        let groups = vec![
            (
                tx1,
                vec![
                    (0, 1, true, 5_000_000_000, p2pkh.clone()),
                    (1, 1, false, 123_456, p2sh.clone()),
                    (2, 50, false, 999_000, p2pk_comp.clone()),
                ],
            ),
            (
                tx2,
                vec![
                    (0, 840_000, false, 312_500_000, p2wpkh.clone()),
                    (3, 840_001, false, 546, p2tr.clone()),
                ],
            ),
        ];

        let encoded = encode_snapshot_v2(net_magic, &tip_hash, &groups);
        std::fs::write(&snap_path, &encoded).unwrap();

        // 1. Load into RocksDB UtxoStore
        let store = UtxoStore::open(&rocks_dir).unwrap();
        let r_stats =
            load_snapshot_into_utxo_store(&snap_path, &store, Some(net_magic), |h| {
                assert_eq!(*h, tip_hash);
                Ok(840_001)
            })
            .unwrap();
        assert_eq!(r_stats.coins_imported, 5);
        assert_eq!(r_stats.txids_seen, 2);
        assert_eq!(r_stats.base_height, 840_001);
        assert_eq!(
            store.tip().unwrap(),
            Some(TipState {
                height: 840_001,
                hash: tip_hash
            })
        );

        // 2. Load into FlatUtxoEngine
        let flat = FlatUtxoEngine::open(&flat_dir).unwrap();
        let f_stats =
            load_snapshot_into_flat_utxo(&snap_path, &flat, Some(net_magic), |h| {
                assert_eq!(*h, tip_hash);
                Ok(840_001)
            })
            .unwrap();
        assert_eq!(f_stats.coins_imported, 5);
        assert_eq!(f_stats.txids_seen, 2);
        assert_eq!(flat.len(), 5);
        assert_eq!(
            flat.tip().unwrap(),
            Some(TipState {
                height: 840_001,
                hash: tip_hash
            })
        );

        // Differential parity check: every coin in RocksDB matches FlatUtxoEngine!
        for (txid, coins) in &groups {
            for (vout, height, _, value_sat, spk) in coins {
                let (expected_st, expected_hash) = classify_script(spk);
                let rv = store.get_outpoint(txid, *vout).unwrap().unwrap();
                let fv = flat.get_outpoint(txid, *vout).unwrap().unwrap();
                assert_eq!(rv, fv);
                assert_eq!(rv.value_sat, *value_sat);
                assert_eq!(rv.height, *height);
                assert_eq!(rv.script_type, expected_st as u8);
                assert_eq!(rv.address_hash, expected_hash);
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn header_and_payload_error_branches() {
        // Bad magic
        let mut bad_magic = vec![b'n', b'o', b'p', b'e', 0];
        bad_magic.extend_from_slice(&[0u8; 46]);
        assert!(matches!(
            read_snapshot_header(&mut Cursor::new(&bad_magic), None),
            Err(SnapshotError::BadMagic(_))
        ));

        // Bad version
        let mut bad_ver = Vec::new();
        bad_ver.extend_from_slice(&SNAPSHOT_MAGIC);
        bad_ver.extend_from_slice(&99u16.to_le_bytes());
        bad_ver.extend_from_slice(&[0u8; 44]);
        assert!(matches!(
            read_snapshot_header(&mut Cursor::new(&bad_ver), None),
            Err(SnapshotError::UnsupportedVersion(99))
        ));

        // Network magic mismatch
        let mut bad_net = Vec::new();
        bad_net.extend_from_slice(&SNAPSHOT_MAGIC);
        bad_net.extend_from_slice(&2u16.to_le_bytes());
        bad_net.extend_from_slice(&[1, 2, 3, 4]);
        bad_net.extend_from_slice(&[0u8; 40]);
        assert!(matches!(
            read_snapshot_header(&mut Cursor::new(&bad_net), Some([9, 9, 9, 9])),
            Err(SnapshotError::NetworkMismatch { .. })
        ));

        // Zero coins_per_tx rejected
        let mut zero_cpt = Vec::new();
        zero_cpt.extend_from_slice(&SNAPSHOT_MAGIC);
        zero_cpt.extend_from_slice(&2u16.to_le_bytes());
        zero_cpt.extend_from_slice(&[1, 2, 3, 4]);
        zero_cpt.extend_from_slice(&[0xaa; 32]);
        zero_cpt.extend_from_slice(&1u64.to_le_bytes());
        zero_cpt.extend_from_slice(&[0xbb; 32]);
        write_compact_size(0, &mut zero_cpt);
        assert!(matches!(
            stream_snapshot_coins(Cursor::new(&zero_cpt), None, |_, _, _| Ok(())),
            Err(SnapshotError::Corrupt { .. })
        ));

        // Invalid secp256k1 x coordinate (>= field prime p -> 0xff..ff)
        let mut bad_pk = Vec::new();
        bad_pk.extend_from_slice(&SNAPSHOT_MAGIC);
        bad_pk.extend_from_slice(&2u16.to_le_bytes());
        bad_pk.extend_from_slice(&[1, 2, 3, 4]);
        bad_pk.extend_from_slice(&[0xaa; 32]);
        bad_pk.extend_from_slice(&1u64.to_le_bytes());
        bad_pk.extend_from_slice(&[0xbb; 32]);
        write_compact_size(1, &mut bad_pk);
        write_compact_size(0, &mut bad_pk);
        write_core_varint(2, &mut bad_pk);
        write_core_varint(1, &mut bad_pk);
        write_core_varint(4, &mut bad_pk);
        bad_pk.extend_from_slice(&[0xff; 32]);
        assert!(matches!(
            stream_snapshot_coins(Cursor::new(&bad_pk), None, |_, _, _| Ok(())),
            Err(SnapshotError::Corrupt { .. })
        ));
    }
}
