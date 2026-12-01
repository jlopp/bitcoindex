use crate::hash::Hash32;
use serde::{Deserialize, Serialize};

/// Magic prefix preceding each block record in blk*.dat files (mainnet).
// Magic values are stored as the little-endian u32 read from the wire.
// Bitcoin source lists them in reverse (endianness) order; e.g. testnet4's
// chainparams constant 0x1c163f28 appears on disk as bytes 1c 16 3f 28,
// which u32::from_le_bytes reads as 0x283f161c.
pub const BLOCK_MAGIC: u32 = 0xD9B4_BEF9; // mainnet
pub const BLOCK_MAGIC_TESTNET3: u32 = 0x0709_110B;
pub const BLOCK_MAGIC_SIGNET: u32 = 0x40CF_030A;
pub const BLOCK_MAGIC_TESTNET4: u32 = 0x283F_161C;
pub const BLOCK_MAGIC_REGTEST: u32 = 0xDAB5_BFFA;

/// Returns true if `magic` is the wire magic of any known Bitcoin network.
/// The indexer does not validate consensus, so parsing testnet/signet/regtest
/// files is supported (useful for benchmarking & development).
///
/// Note: nodes running with `-blocksxor=1` (Bitcoin Core v28+) write
/// obfuscated blk files; bidx-parser de-obfuscates at open time, so the
/// values compared here are always post-decode.
pub fn is_known_network_magic(magic: u32) -> bool {
    matches!(
        magic,
        BLOCK_MAGIC
            | BLOCK_MAGIC_TESTNET3
            | BLOCK_MAGIC_SIGNET
            | BLOCK_MAGIC_TESTNET4
            | BLOCK_MAGIC_REGTEST
    )
}
pub const BLOCK_HEADER_LEN: usize = 80;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BlockHeader {
    pub version: i32,
    pub prev_hash: Hash32,
    pub merkle_root: Hash32,
    pub time: u32,
    pub bits: u32,
    pub nonce: u32,
}

impl BlockHeader {
    /// Parse the 80-byte header. `raw` must be exactly the header bytes;
    /// the block hash is computed by the caller as dsha256(raw).
    pub fn parse(raw: &[u8; BLOCK_HEADER_LEN]) -> Self {
        use byteorder::{LittleEndian as LE, ReadBytesExt};
        let mut c = &raw[..];
        let version = c.read_i32::<LE>().unwrap();
        let mut prev = [0u8; 32];
        prev.copy_from_slice(&c[..32]);
        c = &c[32..];
        let mut merkle = [0u8; 32];
        merkle.copy_from_slice(&c[..32]);
        c = &c[32..];
        let time = c.read_u32::<LE>().unwrap();
        let bits = c.read_u32::<LE>().unwrap();
        let nonce = c.read_u32::<LE>().unwrap();
        BlockHeader {
            version,
            prev_hash: Hash32(prev),
            merkle_root: Hash32(merkle),
            time,
            bits,
            nonce,
        }
    }

    #[inline]
    pub fn hash(&self, raw: &[u8; BLOCK_HEADER_LEN]) -> Hash32 {
        crate::hash::dsha256(raw)
    }
}

/// A block's position inside a blk*.dat file. Used for O(1) re-reads
/// during the full-parse pass and for orphan detection.
#[derive(Debug, Clone, Copy)]
pub struct BlockLocation {
    pub file_id: u32,
    /// Offset of the 8-byte record prefix (magic + length).
    pub offset: u64,
    /// Total record length including the 8-byte prefix.
    pub record_len: u32,
}

impl BlockLocation {
    #[inline]
    pub fn data_offset(&self) -> u64 {
        self.offset + 8
    }
}

/// Result of the header pass: main chain assignment plus per-file offsets.
pub struct ChainIndex {
    /// height -> location, dense over the main chain.
    pub by_height: Vec<BlockLocation>,
    /// height -> block hash, dense over the main chain (avoids re-hashing
    /// 80-byte headers during the full-parse stage).
    pub block_hashes: Vec<Hash32>,
    /// hash -> height, main chain only. Bulk parse drops this map via
    /// [`ChainIndex::drop_hash_index`] before spawning workers to reclaim ~64 MiB.
    pub hash_to_height: rustc_hash::FxHashMap<Hash32, u32>,
    /// `file_id` -> trimmed end offset of complete records in `blk{file_id:05}.dat`.
    pub file_data_end: Vec<u64>,
    /// `file_id` -> highest main-chain height stored in `blk{file_id:05}.dat`
    /// (`u32::MAX` when a file holds zero main-chain blocks). Once the ordered
    /// consumer advances past this height, no future block will ever read that
    /// file again and its 128 MiB buffer can be evicted immediately.
    pub file_max_height: Vec<u32>,
}

impl ChainIndex {
    pub fn tip_height(&self) -> Option<u32> {
        self.by_height.len().checked_sub(1).map(|n| n as u32)
    }

    /// Release the `hash -> height` lookup table (reclaiming ~64 MiB on mainnet)
    /// when a caller only needs dense `height -> (location, hash)` indexing.
    pub fn drop_hash_index(&mut self) {
        self.hash_to_height = rustc_hash::FxHashMap::default();
    }

    /// Trimmed record-boundary end offset for `file_id`, if recorded and non-zero.
    #[inline]
    pub fn data_end_for_file(&self, file_id: u32) -> Option<u64> {
        self.file_data_end
            .get(file_id as usize)
            .copied()
            .filter(|&end| end > 0)
    }

    /// True when `height` is the highest main-chain height residing in `file_id`.
    #[inline]
    pub fn is_last_height_in_file(&self, height: u32, file_id: u32) -> bool {
        self.file_max_height.get(file_id as usize).copied() == Some(height)
    }

    /// Raw block payload byte size (excluding the 8-byte `blk*.dat` magic+len
    /// prefix) for `height`, or `0` if `height` is out of range.
    #[inline]
    pub fn block_data_bytes(&self, height: u32) -> u64 {
        self.by_height
            .get(height as usize)
            .map_or(0, |loc| loc.record_len.saturating_sub(8) as u64)
    }

    /// Total raw blockchain data bytes across `[start, end)` (clamped to the
    /// indexed chain length). Used so sync progress and ETA reflect actual
    /// blockchain data volume parsed rather than raw block height.
    pub fn range_data_bytes(&self, start: u32, end: u32) -> u64 {
        let len = self.by_height.len();
        let s = (start as usize).min(len);
        let e = (end as usize).min(len);
        if s >= e {
            return 0;
        }
        self.by_height[s..e]
            .iter()
            .map(|loc| loc.record_len.saturating_sub(8) as u64)
            .sum()
    }
}

/// Canonical transaction identifier: (height, tx_index) is unique even where
/// txids collide (BIP30-era duplicates at heights 91842/91880, 91812/91817).
pub type TxPk = (u32, u32);

// ---- Row types handed off to the Parquet writers ----
// Hashes are kept as raw 32-byte arrays (wire/little-endian order) so the
// Arrow/Parquet layer can store them as FixedSizeBinary(32) directly.

#[derive(Debug, Clone, Default)]
pub struct BlockRow {
    pub height: u32,
    pub hash: [u8; 32],
    pub prev_hash: [u8; 32],
    pub merkle_root: [u8; 32],
    pub time: u32,
    pub bits: u32,
    pub nonce: u32,
    pub version: i32,
    pub tx_count: u32,
    pub size: u32,
    pub weight: u32,
    pub total_fee: u64,
    pub coinbase_value: u64,
    /// `blkNNNNN.dat` file id where this block record resides (`u32::MAX` when
    /// ingested over RPC/ZMQ without local `blk` location).
    pub blk_file_id: u32,
    /// Byte offset of the 80-byte block header (i.e. `record_offset + 8`) inside
    /// `blk{blk_file_id:05}.dat`.
    pub blk_data_offset: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxRow {
    pub height: u32,
    pub tx_index: u16,
    pub txid: [u8; 32],
    pub version: i32,
    pub locktime: u32,
    pub size: u32,
    pub weight: u32,
    pub fee: u64,
    pub input_count: u32,
    pub output_count: u32,
    /// Marker/flag witness presence (BIP144).
    pub has_witness: bool,
    /// Byte offset of this transaction relative to the start of the block's
    /// 80-byte header (`blk_data_offset + tx_offset` gives the exact `pread`
    /// offset in `blk{blk_file_id:05}.dat`).
    pub tx_offset: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputRow {
    pub height: u32,
    pub tx_index: u16,
    pub input_index: u16,
    pub prev_txid: [u8; 32],
    pub prev_vout: u32,
    pub script_sig_len: u32,
    pub sequence: u32,
    pub witness_items: u16,
    pub witness_bytes: u32,
    /// True for coinbase inputs (prev_txid == 0, prev_vout == 0xFFFFFFFF).
    pub is_coinbase: bool,
    /// Value of the spent previous output in satoshis (populated during UTXO
    /// apply; `0` for coinbase or unresolved prevouts).
    pub spent_value_sat: u64,
    /// Script classification of the spent previous output (`0` for coinbase or
    /// unresolved prevouts).
    pub spent_script_type: u8,
    /// 20- or 32-byte address hash of the spent previous output, right-padded
    /// with zeros (`[0u8; 32]` for coinbase or unresolved prevouts).
    pub spent_address_hash: [u8; 32],
    /// Block height at which the spent previous output was created (`0` for
    /// coinbase, genesis prevouts, or unresolved prevouts).
    pub spent_height: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OutputRow {
    pub height: u32,
    pub tx_index: u16,
    pub output_index: u16,
    pub value_sat: u64,
    pub script_pubkey_len: u32,
    pub script_type: u8,
    /// 20- or 32-byte address-relevant hash, right-padded with zeros.
    /// Meaning depends on script_type (see `script::ScriptType`).
    pub address_hash: [u8; 32],
}

/// Optional witness payload for one input of one transaction. Produced only
/// when witness capture is enabled (it is off by default: witness data roughly
/// doubles the on-disk size of a modern block and is not needed for the hot
/// tables, which already carry `witness_items`/`witness_bytes` counts).
///
/// One row per witness *item*, so a multi-item script-path spend produces
/// several rows. `item_bytes` holds the raw stack element, not a hash, so it is
/// variable-length (`Binary` in Parquet, `String` in ClickHouse).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WitnessRow {
    pub height: u32,
    pub tx_index: u16,
    pub input_index: u16,
    /// Position of this item within the input's witness stack.
    pub item_index: u32,
    /// Length of `item_bytes` (stored alongside so a query can filter on item
    /// size without materializing the blob).
    pub item_len: u32,
    /// Raw witness stack element bytes.
    pub item_bytes: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Genesis block header bytes: 01000000 || 32 zero prev || merkle ||
    /// time=1231006505 || bits=0x1d00ffff || nonce=2083236893.
    fn genesis_header_raw() -> [u8; 80] {
        let mut raw = [0u8; 80];
        raw[0] = 1;
        raw[4..36].copy_from_slice(&[0u8; 32]);
        // Genesis merkle root, wire order (little-endian on disk).
        let merkle =
            hex::decode("4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b")
                .unwrap();
        let mut wire = [0u8; 32];
        for i in 0..32 {
            wire[31 - i] = merkle[i];
        }
        raw[36..68].copy_from_slice(&wire);
        raw[68..72].copy_from_slice(&1231006505u32.to_le_bytes());
        raw[72..76].copy_from_slice(&0x1d00ffffu32.to_le_bytes());
        raw[76..80].copy_from_slice(&2083236893u32.to_le_bytes());
        raw
    }

    #[test]
    fn parse_genesis_header_fields() {
        let raw = genesis_header_raw();
        let h = BlockHeader::parse(&raw);
        assert_eq!(h.version, 1);
        assert_eq!(h.time, 1231006505);
        assert_eq!(h.bits, 0x1d00ffff);
        assert_eq!(h.nonce, 2083236893);
        assert_eq!(h.prev_hash.0, [0u8; 32]);
        // Genesis merkle == genesis coinbase txid. Wire order is the
        // little-endian byte-reversed form of the display hex.
        let want = hex::decode("4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b")
            .unwrap();
        let mut want_rev = [0u8; 32];
        for (i, b) in want.iter().enumerate() {
            want_rev[31 - i] = *b;
        }
        assert_eq!(h.merkle_root.0, want_rev);
    }

    #[test]
    fn header_hash_matches_dsha256_of_raw() {
        let raw = genesis_header_raw();
        let h = BlockHeader::parse(&raw);
        let direct = crate::dsha256(&raw);
        assert_eq!(h.hash(&raw), direct);
    }

    #[test]
    fn block_location_data_offset() {
        let l = BlockLocation {
            file_id: 3,
            offset: 42,
            record_len: 100,
        };
        assert_eq!(l.data_offset(), 50);
    }

    #[test]
    fn chain_index_helpers_handle_drop_data_end_and_last_height() {
        let h0 = Hash32([1u8; 32]);
        let mut map = rustc_hash::FxHashMap::default();
        map.insert(h0, 0);
        let mut idx = ChainIndex {
            by_height: vec![BlockLocation {
                file_id: 1,
                offset: 0,
                record_len: 88,
            }],
            block_hashes: vec![h0],
            hash_to_height: map,
            file_data_end: vec![0, 4096],
            file_max_height: vec![u32::MAX, 0],
        };
        assert_eq!(idx.tip_height(), Some(0));
        assert_eq!(idx.data_end_for_file(0), None);
        assert_eq!(idx.data_end_for_file(1), Some(4096));
        assert_eq!(idx.data_end_for_file(99), None);
        assert!(!idx.is_last_height_in_file(0, 0));
        assert!(idx.is_last_height_in_file(0, 1));
        assert!(!idx.is_last_height_in_file(1, 1));
        assert!(!idx.is_last_height_in_file(0, 99));
        assert_eq!(idx.block_data_bytes(0), 80);
        assert_eq!(idx.block_data_bytes(99), 0);
        assert_eq!(idx.range_data_bytes(0, 1), 80);
        assert_eq!(idx.range_data_bytes(0, 99), 80);
        assert_eq!(idx.range_data_bytes(1, 1), 0);
        assert_eq!(idx.range_data_bytes(5, 2), 0);

        idx.drop_hash_index();
        assert!(idx.hash_to_height.is_empty());

        idx.by_height.clear();
        assert_eq!(idx.tip_height(), None);
        assert_eq!(BlockRow::default().height, 0);
        assert_eq!(TxRow::default().height, 0);
        assert_eq!(InputRow::default().height, 0);
        assert_eq!(OutputRow::default().height, 0);
    }
}
