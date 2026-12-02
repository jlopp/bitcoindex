//! Storage layer: RocksDB UTXO store (for spend linking + fees) and
//! Parquet intermediate writers (for ClickHouse bulk load).

pub mod flat_utxo;
pub mod manifest;
pub mod parquet_writers;
pub mod sharded_utxo;
pub mod utxo;
pub mod utxo_snapshot;

pub use flat_utxo::{FlatUtxoEngine, DEFAULT_MAX_UNDO_BLOCKS, FLAT_UTXO_SHARDS};
pub use manifest::{
    manifest_path, read_manifest, ManifestError, ManifestStatus, StoreManifest,
    MANIFEST_FILE_NAME,
};
pub use parquet_writers::{ParquetSink, SinkConfig};
pub use sharded_utxo::{shard_for_key, ShardedUtxoEngine, NUM_UTXO_SHARDS};
pub use utxo::{
    rocksdb_io_uring_active, BlockUndo, CacheStats, RocksDbGauge, TipState, UtxoError, UtxoStore,
    UtxoValue, WindowBlock, WindowStats, DEFAULT_UTXO_WINDOW_BLOCKS,
};
pub use utxo_snapshot::{
    encode_snapshot_v2, load_snapshot_into_flat_utxo, load_snapshot_into_utxo_store,
    read_snapshot_header, stream_snapshot_coins, SnapshotError, SnapshotImportStats,
    SnapshotMetadata, SyntheticSnapshotCoin, SNAPSHOT_MAGIC, SNAPSHOT_VERSION,
};
