//! Storage layer: RocksDB UTXO store (for spend linking + fees) and
//! Parquet intermediate writers (for ClickHouse bulk load).

pub mod parquet_writers;
pub mod utxo;

pub use parquet_writers::{ParquetSink, SinkConfig};
pub use utxo::{
    rocksdb_io_uring_active, BlockUndo, CacheStats, RocksDbGauge, TipState, UtxoError, UtxoStore,
    UtxoValue, WindowBlock, WindowStats, DEFAULT_UTXO_WINDOW_BLOCKS,
};
