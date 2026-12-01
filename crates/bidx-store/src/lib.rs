//! Storage layer: RocksDB UTXO store (for spend linking + fees) and
//! Parquet intermediate writers (for ClickHouse bulk load).

pub mod flat_utxo;
pub mod parquet_writers;
pub mod sharded_utxo;
pub mod utxo;

pub use flat_utxo::{FlatUtxoEngine, DEFAULT_MAX_UNDO_BLOCKS, FLAT_UTXO_SHARDS};
pub use parquet_writers::{ParquetSink, SinkConfig};
pub use sharded_utxo::{shard_for_key, ShardedUtxoEngine, NUM_UTXO_SHARDS};
pub use utxo::{
    rocksdb_io_uring_active, BlockUndo, CacheStats, RocksDbGauge, TipState, UtxoError, UtxoStore,
    UtxoValue, WindowBlock, WindowStats, DEFAULT_UTXO_WINDOW_BLOCKS,
};
