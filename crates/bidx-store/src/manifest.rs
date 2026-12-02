//! Cross-store crash-recovery checkpoint manifest.
//!
//! The live daemon commits a block to the RocksDB UTXO store and ClickHouse
//! independently. A crash between those commits leaves the stores disagreeing.
//! [`StoreManifest`] is the atomic, checksummed record that both stores reached
//! a given canonical height/hash. It is written **after** both commits are
//! durable and is consulted at startup before the normal UTXO/ClickHouse
//! reconciliation runs.
//!
//! The on-disk format is fixed-size and versioned:
//!
//! ```text
//! magic[8] | version u16 LE | network_magic[4] | utxo_height u32 LE |
//! utxo_hash[32] | ch_height u32 LE | ch_hash[32] | ch_max_base u32 LE |
//! checksum[32]
//! ```
//!
//! `ch_max_base == u32::MAX` encodes `None`. `checksum` is
//! `dsha256(all preceding bytes)`. Writes go to a unique temp file in the same
//! directory, are `fsync`ed, atomically renamed, and then the parent directory
//! is `fsync`ed. A torn temp file therefore never becomes the live manifest.

use bidx_core::{dsha256, Hash32};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// File name used inside the UTXO directory.
pub const MANIFEST_FILE_NAME: &str = "bidx-store.manifest";
const MAGIC: [u8; 8] = *b"BIDXMAN\0";
const VERSION: u16 = 1;
const NONE_HEIGHT: u32 = u32::MAX;
const PAYLOAD_LEN: usize = 8 + 2 + 4 + 4 + 32 + 4 + 32 + 4;
const CHECKSUM_LEN: usize = 32;
const FILE_LEN: usize = PAYLOAD_LEN + CHECKSUM_LEN;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Durable checkpoint shared by the UTXO and ClickHouse stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreManifest {
    /// Bitcoin network magic this checkpoint belongs to.
    pub network_magic: [u8; 4],
    /// Canonical UTXO tip height.
    pub utxo_height: u32,
    /// Wire-order block hash at `utxo_height`.
    pub utxo_hash: Hash32,
    /// ClickHouse `_bidx_sync_state` watermark height.
    pub ch_height: u32,
    /// Wire-order block hash recorded in `_bidx_sync_state`.
    pub ch_hash: Hash32,
    /// Highest base-table height observed in ClickHouse, if any.
    pub ch_max_base: Option<u32>,
}

impl StoreManifest {
    /// Construct a manifest from its logical fields.
    pub fn new(
        network_magic: [u8; 4],
        utxo_height: u32,
        utxo_hash: Hash32,
        ch_height: u32,
        ch_hash: Hash32,
        ch_max_base: Option<u32>,
    ) -> Self {
        Self {
            network_magic,
            utxo_height,
            utxo_hash,
            ch_height,
            ch_hash,
            ch_max_base,
        }
    }

    /// Encode the manifest including its checksum.
    pub fn encode(&self) -> [u8; FILE_LEN] {
        let mut out = [0u8; FILE_LEN];
        out[..8].copy_from_slice(&MAGIC);
        out[8..10].copy_from_slice(&VERSION.to_le_bytes());
        out[10..14].copy_from_slice(&self.network_magic);
        out[14..18].copy_from_slice(&self.utxo_height.to_le_bytes());
        out[18..50].copy_from_slice(self.utxo_hash.as_bytes());
        out[50..54].copy_from_slice(&self.ch_height.to_le_bytes());
        out[54..86].copy_from_slice(self.ch_hash.as_bytes());
        out[86..90].copy_from_slice(&self.ch_max_base.unwrap_or(NONE_HEIGHT).to_le_bytes());
        let checksum = dsha256(&out[..PAYLOAD_LEN]);
        out[PAYLOAD_LEN..].copy_from_slice(checksum.as_bytes());
        out
    }

    /// Decode and verify a complete manifest image.
    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        if bytes.len() != FILE_LEN {
            return Err(ManifestError::Corrupt(format!(
                "manifest length {} != expected {FILE_LEN}",
                bytes.len()
            )));
        }
        if bytes[..8] != MAGIC {
            return Err(ManifestError::Corrupt("bad manifest magic".into()));
        }
        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if version != VERSION {
            return Err(ManifestError::UnsupportedVersion(version));
        }
        let mut expected = [0u8; CHECKSUM_LEN];
        expected.copy_from_slice(&bytes[PAYLOAD_LEN..]);
        let actual = dsha256(&bytes[..PAYLOAD_LEN]);
        if actual.as_bytes() != &expected {
            return Err(ManifestError::Corrupt("manifest checksum mismatch".into()));
        }
        let mut network_magic = [0u8; 4];
        network_magic.copy_from_slice(&bytes[10..14]);
        let mut raw4 = [0u8; 4];
        raw4.copy_from_slice(&bytes[14..18]);
        let utxo_height = u32::from_le_bytes(raw4);
        let mut utxo_hash = [0u8; 32];
        utxo_hash.copy_from_slice(&bytes[18..50]);
        raw4.copy_from_slice(&bytes[50..54]);
        let ch_height = u32::from_le_bytes(raw4);
        let mut ch_hash = [0u8; 32];
        ch_hash.copy_from_slice(&bytes[54..86]);
        raw4.copy_from_slice(&bytes[86..90]);
        let raw_max = u32::from_le_bytes(raw4);
        Ok(Self {
            network_magic,
            utxo_height,
            utxo_hash: Hash32::from_bytes(utxo_hash),
            ch_height,
            ch_hash: Hash32::from_bytes(ch_hash),
            ch_max_base: (raw_max != NONE_HEIGHT).then_some(raw_max),
        })
    }

    /// Atomically write this manifest to `path`, creating parent dirs.
    pub fn write_atomic(&self, path: &Path) -> Result<(), ManifestError> {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let tmp = parent.join(format!(
            ".{}.{}.{}.{}.tmp",
            MANIFEST_FILE_NAME,
            std::process::id(),
            stamp,
            nonce
        ));
        let bytes = self.encode();
        let write_result = (|| -> Result<(), ManifestError> {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp, path)?;
            sync_dir(parent)?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        write_result
    }
}

/// Default manifest path for a UTXO directory.
pub fn manifest_path(utxo_dir: &Path) -> PathBuf {
    utxo_dir.join(MANIFEST_FILE_NAME)
}

/// Result of reading a manifest file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestStatus {
    /// No manifest exists yet (first run or pre-manifest version).
    Missing,
    /// A valid manifest was decoded.
    Valid(StoreManifest),
    /// A file exists but is not a valid manifest image.
    Corrupt(String),
}

/// Read and verify a manifest without failing on missing/corrupt files.
pub fn read_manifest(path: &Path) -> Result<ManifestStatus, ManifestError> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ManifestStatus::Missing),
        Err(e) => return Err(ManifestError::Io(e)),
    };
    match StoreManifest::decode(&bytes) {
        Ok(m) => Ok(ManifestStatus::Valid(m)),
        Err(ManifestError::UnsupportedVersion(v)) => Ok(ManifestStatus::Corrupt(format!(
            "unsupported manifest version {v}"
        ))),
        Err(e) => Ok(ManifestStatus::Corrupt(e.to_string())),
    }
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> Result<(), ManifestError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> Result<(), ManifestError> {
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    #[error("manifest io: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt manifest: {0}")]
    Corrupt(String),
    #[error("unsupported manifest version {0}")]
    UnsupportedVersion(u16),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> StoreManifest {
        StoreManifest::new(
            [0xf9, 0xbe, 0xb4, 0xd9],
            840_000,
            Hash32::from_bytes([0x11; 32]),
            839_999,
            Hash32::from_bytes([0x22; 32]),
            Some(839_999),
        )
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "bidx-manifest-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn roundtrip_encode_decode_both_with_and_without_ch_max() {
        for max in [None, Some(0), Some(123_456)] {
            let mut m = sample();
            m.ch_max_base = max;
            let decoded = StoreManifest::decode(&m.encode()).unwrap();
            assert_eq!(decoded, m);
        }
    }

    #[test]
    fn decode_rejects_truncation_bad_magic_bad_version_and_bad_checksum() {
        let m = sample();
        let bytes = m.encode();
        assert!(matches!(
            StoreManifest::decode(&bytes[..FILE_LEN - 1]),
            Err(ManifestError::Corrupt(_))
        ));
        let mut bad = bytes;
        bad[0] ^= 0xff;
        assert!(matches!(
            StoreManifest::decode(&bad),
            Err(ManifestError::Corrupt(_))
        ));
        let mut bad = bytes;
        bad[8..10].copy_from_slice(&99u16.to_le_bytes());
        assert!(matches!(
            StoreManifest::decode(&bad),
            Err(ManifestError::UnsupportedVersion(99))
        ));
        let mut bad = bytes;
        bad[PAYLOAD_LEN] ^= 1;
        assert!(matches!(
            StoreManifest::decode(&bad),
            Err(ManifestError::Corrupt(_))
        ));
    }

    #[test]
    fn missing_manifest_is_missing_and_corrupt_file_is_reported() {
        let dir = temp_dir("status");
        let path = manifest_path(&dir);
        assert_eq!(read_manifest(&path).unwrap(), ManifestStatus::Missing);
        fs::write(&path, b"partial").unwrap();
        assert!(matches!(
            read_manifest(&path).unwrap(),
            ManifestStatus::Corrupt(_)
        ));
        let mut future = sample().encode();
        future[8..10].copy_from_slice(&2u16.to_le_bytes());
        fs::write(&path, future).unwrap();
        assert!(matches!(
            read_manifest(&path).unwrap(),
            ManifestStatus::Corrupt(msg) if msg.contains("version")
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_write_replaces_existing_and_leaves_no_temp_files() {
        let dir = temp_dir("atomic");
        let path = manifest_path(&dir);
        let m = sample();
        m.write_atomic(&path).unwrap();
        assert_eq!(read_manifest(&path).unwrap(), ManifestStatus::Valid(m));
        let mut newer = m;
        newer.utxo_height += 1;
        newer.utxo_hash = Hash32::from_bytes([0x33; 32]);
        newer.ch_height += 1;
        newer.ch_hash = newer.utxo_hash;
        newer.ch_max_base = Some(newer.ch_height);
        newer.write_atomic(&path).unwrap();
        assert_eq!(read_manifest(&path).unwrap(), ManifestStatus::Valid(newer));
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn write_atomic_creates_missing_parent_dirs() {
        let dir = temp_dir("nested").join("a/b");
        let path = manifest_path(&dir);
        sample().write_atomic(&path).unwrap();
        assert!(path.exists());
        let _ = fs::remove_dir_all(dir.parent().unwrap().parent().unwrap());
    }
}