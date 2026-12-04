//! Parse pipeline orchestration.
//!
//! Architecture:
//!   - Height ranges are parsed in parallel by a Rayon pool. Each worker
//!     opens (lazily, cached per-thread) the blk files it needs, seeks
//!     directly to each block's recorded location, and fully parses it.
//!   - Parsed blocks stream through a bounded crossbeam channel that
//!     preserves height order via a reorder buffer (next_expected).
//!   - A single consumer applies UTXO changes (RocksDB) in strict height
//!     order — the only stage that must be sequential — then enriches
//!     transactions with fees, updates the block's total_fee, and pushes
//!     everything into the Parquet sink, rotating part files every
//!     `blocks_per_part` blocks.

use crate::diskguard::{DiskGuardConfig, DiskRecorder, DEFAULT_CHECKPOINT_FILE_NAME};
use crate::interval_stats::IntervalStatsTracker;
use anyhow::{Context, Result};
use bidx_parser::{
    apply_rev_undo_to_block, build_rev_height_index, parse_block_full, parse_block_full_into,
    read_xor_key_from_dir, BlkFile, FullBlock, RevFile, RevRecordLoc,
};
use bidx_store::{
    FlatUtxoEngine, ParquetSink, ShardedUtxoEngine, SinkConfig, UtxoStore, WindowBlock,
    WindowStats, DEFAULT_UTXO_WINDOW_BLOCKS,
};
use crossbeam_channel::{bounded, Receiver, Sender};
use indicatif::{ProgressBar, ProgressStyle};
use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
/// The RSS ceiling `bidx` will abort a run at, based on memory that is actually
/// available, not merely installed.
///
/// This is now a thin view of [`bidx_core::plan_memory_for_host`]'s ceiling, so
/// there is exactly one place the number is derived. The old standalone form
/// computed the ceiling from `MemAvailable` while the cache budget was computed
/// from the same field *independently* — the two could sum past the machine, and
/// the ceiling landed exactly where a RocksDB allocation could fail (which is a
/// segfault, not an error). Deriving both from one plan is the fix; see
/// `bidx_core::mem`.
#[cfg(test)]
pub(crate) fn max_rss_kb() -> u64 {
    bidx_core::plan_memory_for_host().ceiling_kb
}

use std::sync::Arc;
use tracing::{info, warn};

/// Reorder-buffer watermark shared with workers. If the consumer falls
/// more than this many blocks behind, workers spin briefly to give it
/// time to drain — prevents pathological growth when an early height is
/// slow and the ordered consumer can't drain the buffer. Sized at `2 *
/// DEFAULT_UTXO_WINDOW_BLOCKS` (128 blocks) so workers always have enough
/// slack to build full 64-block contiguous UTXO windows even when blocks
/// finish parsing slightly out of order.
///
/// Public so `bidx bench` can sweep it without a rebuild.
pub const REORDER_HIGH: usize = 128;
/// Worker -> consumer channel depth. Bounded tightly (`2 * REORDER_HIGH`) so
/// parsed `FullBlock`s cannot pile up by the hundreds in the channel while the
/// ordered consumer is inside a slow `apply_window` or flush.
pub const CHANNEL_DEPTH: usize = 256;

/// Consumer -> sink channel depth. The sink thread overlaps Parquet I/O with
/// the UTXO apply, so keeping enough slots for a full 64-block apply window
/// lets the consumer hand off an entire window without stalling while the sink
/// thread drains it into its async per-entity Parquet writers.
pub const SINK_CHANNEL_DEPTH: usize = 64;

/// Brief coalesce wait when an incomplete UTXO window encounters a missing
/// height `next + k` while parse workers are still active, preventing partial
/// ~21-block window dispatches caused by minor Rayon completion jitter.
pub(crate) const WINDOW_COALESCE_WAIT: std::time::Duration = std::time::Duration::from_micros(250);

/// Sink -> ClickHouse part-loader channel depth. Bounds the number of completed
/// Parquet parts waiting on disk when `--stream-clickhouse --unlink-loaded-parts`
/// is active so a slow ClickHouse server backpressures the sink cleanly.
pub const PART_CHANNEL_DEPTH: usize = 4;

/// Capacity of the `FullBlock` recycling pool shared between the sink thread
/// and Rayon parse workers so steady-state parsing performs zero `Vec` heap
/// allocations.
pub const RECYCLE_POOL_DEPTH: usize =
    CHANNEL_DEPTH + REORDER_HIGH + SINK_CHANNEL_DEPTH + DEFAULT_UTXO_WINDOW_BLOCKS;

/// Default byte budget for parsed blocks in flight between workers and the
/// ordered consumer. Count-based channel bounds are insufficient because a
/// dense recent block can be ~4 MB while an early block is a few hundred
/// bytes; 512 MiB bounds the worst case while keeping a full 64-block window
/// of large blocks in flight.
pub const INFLIGHT_BYTE_BUDGET: usize = 512 << 20;

/// Shared byte budget for in-flight parse work.
///
/// A worker reserves an estimated block size *before* parsing and carries the
/// permit through the channel. The consumer drops the permit after applying
/// the block, releasing the reservation. This bounds queue memory by bytes
/// even when block sizes vary by orders of magnitude.
#[derive(Debug)]
pub(crate) struct ByteBudget {
    capacity: usize,
    in_use: AtomicUsize,
    /// Cumulative bytes admitted; useful for metrics and tests.
    admitted: AtomicU64,
}

impl ByteBudget {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            in_use: AtomicUsize::new(0),
            admitted: AtomicU64::new(0),
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    #[cfg(test)]
    pub(crate) fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn admitted(&self) -> u64 {
        self.admitted.load(Ordering::Relaxed)
    }

    /// Reserve `bytes`, blocking until the budget has room. A single oversized
    /// request is admitted once the queue is empty so a block larger than the
    /// whole budget cannot deadlock the pipeline.
    #[cfg(test)]
    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> BytePermit {
        self.reserve_inner(bytes, None)
    }

    /// Reserve for the worker holding `height`. The consumer's current
    /// frontier height is always admitted, even over capacity: otherwise
    /// higher, out-of-order workers could consume the whole budget and
    /// deadlock the one block the consumer is waiting for. The frontier is
    /// re-checked after every wait, so a worker that becomes critical while
    /// sleeping is admitted too.
    pub(crate) fn reserve_for(
        self: &Arc<Self>,
        bytes: usize,
        height: u32,
        frontier: &AtomicU32,
    ) -> BytePermit {
        self.reserve_inner(bytes, Some((height, frontier)))
    }

    fn reserve_inner(
        self: &Arc<Self>,
        bytes: usize,
        frontier: Option<(u32, &AtomicU32)>,
    ) -> BytePermit {
        let bytes = bytes.min(self.capacity);
        loop {
            let critical = frontier
                .map(|(height, f)| height == f.load(Ordering::Acquire))
                .unwrap_or(false);
            let cur = self.in_use.load(Ordering::Acquire);
            let fits = cur.saturating_add(bytes) <= self.capacity;
            let empty_oversized = cur == 0 && bytes == self.capacity;
            if fits || empty_oversized || critical {
                if self
                    .in_use
                    .compare_exchange_weak(cur, cur + bytes, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    self.admitted.fetch_add(bytes as u64, Ordering::Relaxed);
                    return BytePermit {
                        budget: Some(Arc::clone(self)),
                        bytes,
                    };
                }
            } else {
                std::thread::park_timeout(std::time::Duration::from_micros(200));
            }
        }
    }

    fn release(&self, bytes: usize) {
        let prev = self.in_use.fetch_sub(bytes, Ordering::AcqRel);
        debug_assert!(prev >= bytes, "byte budget underflow");
        // Wake one waiter; all waiters also poll, so a missed unpark only
        // costs one 200 µs timeout.
    }
}

/// RAII reservation returned by [`ByteBudget::reserve`]. Dropping it returns
/// the bytes to the shared budget.
#[derive(Debug)]
pub(crate) struct BytePermit {
    budget: Option<Arc<ByteBudget>>,
    bytes: usize,
}

impl Drop for BytePermit {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.release(self.bytes);
        }
    }
}

/// Conservative in-memory cost estimate for a parsed block. Raw serialized
/// size is a lower bound; parsed row vectors add fixed overhead per
/// transaction/input/output, so include both.
pub(crate) fn estimated_block_cost(raw_bytes: usize) -> usize {
    // Fixed per-block row overhead plus a parsed-row inflation factor.
    raw_bytes.saturating_add(4096).saturating_mul(3) / 2
}

/// Transport strategy for ClickHouse bulk ingestion during `bidx parse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamChMode {
    /// Write Parquet parts and load via ClickHouse `file(...)`.
    ParquetServerFile { unlink_loaded_parts: bool },
    /// Write Parquet parts and stream over `clickhouse-client` stdin.
    ParquetUpload { unlink_loaded_parts: bool },
    /// Bypass Parquet completely: stream `RowBinary` rows directly into
    /// ClickHouse over persistent 8 MiB-buffered pipes (`--direct-clickhouse`).
    DirectRowBinary,
}

/// Optional pipelined or direct ClickHouse ingestion configuration for `bidx parse`.
pub struct StreamClickHouseConfig {
    pub loader: bidx_loader::ChLoader,
    pub mode: StreamChMode,
    pub profile: bidx_loader::schema::IndexProfile,
}

/// Resolve the two cache sizes from the optional CLI overrides and the
/// host-derived budget. A `Some(mb)` override wins; `None` takes the planned
/// value. Split out so both the override and auto-sized branches are unit
/// testable without a live host.
fn resolve_cache_bytes(
    block_cache_mb: Option<usize>,
    utxo_cache_mb: Option<usize>,
    budget: bidx_core::CacheBudget,
) -> (usize, usize) {
    let block = block_cache_mb
        .map(|mb| mb.saturating_mul(1 << 20))
        .unwrap_or(budget.block_cache_bytes);
    let recent = utxo_cache_mb
        .map(|mb| mb.saturating_mul(1 << 20))
        .unwrap_or(budget.recent_cache_bytes);
    (block, recent)
}

/// Configuration for a parse run.
///
/// Deliberately not `Clone`/`Debug`: it holds a boxed `dyn RpcTransport` (see
/// `rpc_transport`), which is neither.
pub struct ParseConfig {
    pub blocks_dir: PathBuf,
    pub out: PathBuf,
    pub utxo: PathBuf,
    pub start: u32,
    pub end: Option<u32>,
    pub blocks_per_part: u32,
    pub threads: Option<usize>,
    /// If set, run the disk-space pre-flight check before parsing: query the
    /// node's tip over this RPC URL and project the index's final size. See
    /// `diskguard` module. If `None`, skip the check.
    pub rpc_url: Option<String>,
    pub rpc_cookie: Option<PathBuf>,
    /// Allow the user to skip the disk-space guard explicitly.
    pub skip_disk_check: bool,
    /// Skip the *entire* startup pre-flight suite (nofile, memory, directory
    /// writability, RocksDB lock probe, and the disk-space checks) for `bidx
    /// parse`. Intended for containers/CI and for operators who have already
    /// validated the host; production runs should leave this `false`.
    pub skip_preflight: bool,
    /// Override the checkpoint-file path. Defaults to
    /// `<parent-of-utxo>/bidx-disk-checkpoints.txt`.
    pub checkpoint_file: Option<PathBuf>,
    /// Network — auto-detected from the first blk file if `None`.
    pub network: Option<bidx_core::Network>,
    /// Optional set of block hashes that are orphaned (not on the active
    /// chain). Blocks whose hash is in this set are skipped during parse
    /// (their data is not indexed and UTXO state is not mutated).
    pub orphan_blocks: Option<Arc<FxHashSet<bidx_core::Hash32>>>,
    /// Injected RPC transport for the disk pre-flight. Production leaves this
    /// `None`, so the pre-flight builds an HTTP client from `rpc_url`/
    /// `rpc_cookie`; tests set it to a scripted transport to exercise the
    /// pre-flight (projection, orphan filtering, and their log branches)
    /// without a live node.
    pub rpc_transport: Option<Box<dyn bidx_live::RpcTransport>>,
    /// Capture raw witness stack elements into the optional witnesses table.
    pub capture_witness: bool,
    /// RocksDB block-cache size in MiB. `None` (the default) sizes it from the
    /// host's available memory via `bidx_core::plan_memory_for_host`. A larger
    /// cache is the single biggest lever on the apply path, because every spent
    /// input is a point lookup that otherwise faults a data block off disk.
    /// An override does not change the watchdog ceiling; the soft threshold
    /// still sheds the cache if the override turns out too large for the host.
    pub block_cache_mb: Option<usize>,
    /// In-memory recent-UTXO cache size in MiB. `None` (the default) sizes it
    /// from the host's available memory. The cache answers a spend of a
    /// recently created output without a RocksDB lookup at all. Only used in
    /// bulk mode (no undo); live mode ignores it.
    pub utxo_cache_mb: Option<usize>,
    /// Emit a periodic performance & RocksDB snapshot every N blocks (`0`
    /// disables periodic output).
    pub stats_interval: u32,
    /// Optional pipelined ClickHouse part-file loader: drops materialized views
    /// up front, streams each completed Parquet part into ClickHouse while
    /// parsing continues, and rebuilds derived indexes + views at completion.
    pub stream_clickhouse: Option<StreamClickHouseConfig>,
    /// Resolve spent prevouts and fees in parallel on Rayon workers directly
    /// from Bitcoin Core's `revNNNNN.dat` undo files (Project 5), bypassing
    /// RocksDB UTXO lookups and writes completely.
    pub use_rev_files: bool,
    /// Use the 64-shard parallel UTXO engine ([`ShardedUtxoEngine`], Project 4)
    /// during bulk UTXO resolution instead of the single-shard store.
    pub sharded_utxo: bool,
    /// Use the custom pure-Rust 64-shard Robin-Hood mmap UTXO engine ([`FlatUtxoEngine`],
    /// Project 10) with zero RocksDB LSM overhead.
    pub flat_utxo: bool,
    /// Optional concurrent partition worker count for zero-reorder parallel ingestion
    /// when `--use-rev-files` is enabled (`None` auto-selects `min(num_cpus, 8)`, `Some(1)`
    /// forces single-consumer ordered mode).
    pub partition_workers: Option<usize>,
    /// Explicit total memory budget for this bidx process, in MiB. Overrides the
    /// auto co-resident profile (bitcoind + ClickHouse reserve) for operators
    /// who know the host is dedicated or who want a hard cap.
    pub memory_budget_mb: Option<u64>,
    /// Optional prebuilt live UTXO store used for direct `utxos_by_address`
    /// export when `use_rev_files` supplied the ClickHouse rows. The daemon
    /// sets this after snapshot+tail replay so the rev-only path still avoids
    /// the full SQL outputs/inputs collapse. `None` keeps the legacy SQL path.
    pub prebuilt_utxo_export: Option<PathBuf>,
    /// Reuse a `ChainIndex` the caller already built (the daemon builds one
    /// for its handoff decision). Avoids a second header-cache load + chain
    /// assembly — and, in the rev-file path, a second full rev index build.
    /// `None` builds the normal cached chain index inside `run_parse`.
    pub prebuilt_chain_index: Option<Arc<bidx_core::ChainIndex>>,
    /// Reuse the `revNNNNN.dat` height index the caller already built for the
    /// same `ChainIndex`. Only consulted when `use_rev_files` is true.
    pub prebuilt_rev_index: Option<Arc<Vec<Option<RevRecordLoc>>>>,
}

/// Reuse a caller-provided rev-height index or build one from the chain.
fn resolve_rev_index(
    blocks_dir: &Path,
    index: &bidx_core::ChainIndex,
    prebuilt: Option<Arc<Vec<Option<RevRecordLoc>>>>,
) -> Result<Arc<Vec<Option<RevRecordLoc>>>, anyhow::Error> {
    match prebuilt {
        Some(prebuilt) => {
            tracing::info!("reusing caller-provided rev*.dat height index");
            Ok(prebuilt)
        }
        None => Ok(Arc::new(
            build_rev_height_index(blocks_dir, index)
                .context("build rev*.dat height index")?,
        )),
    }
}

/// Drop the `hash -> height` map from a caller-owned `ChainIndex` when this
/// `Arc` is unique, reclaiming ~64 MiB before parse workers start. Returns
/// whether the map is empty after the attempt (always true for unique arcs).
fn drop_chain_hash_index_if_unique(index: &mut Arc<bidx_core::ChainIndex>) -> bool {
    if let Some(owned) = Arc::get_mut(index) {
        owned.drop_hash_index();
    }
    index.hash_to_height.is_empty()
}

/// Strategy for resolving spent inputs (`spent_*` + `fee`) in `consume_ordered`.
pub(crate) enum UtxoBackend {
    /// Standard single-store RocksDB + flat write-back `RecentUtxoCache`.
    Single(Arc<UtxoStore>),
    /// 64-shard Rayon-parallel UTXO engine backed by RocksDB (Project 4).
    Sharded(Arc<ShardedUtxoEngine>),
    /// Custom pure-Rust 64-shard Robin-Hood mmap UTXO engine (Project 10).
    Flat(Arc<FlatUtxoEngine>),
    /// Zero-RocksDB mode: inputs & fees were already resolved on Rayon workers
    /// via `revNNNNN.dat` undo records (Project 5).
    RevResolved,
}

impl UtxoBackend {
    /// Combined RocksDB + write-back-cache gauge for interval telemetry.
    ///
    /// The sharded engine's 64 caches are outside the backing store, so the
    /// plain `UtxoStore::quick_gauge` path would report `ucache 0/0MB`.
    fn quick_gauge(&self) -> Option<bidx_store::RocksDbGauge> {
        match self {
            Self::Single(s) => Some(s.quick_gauge()),
            Self::Sharded(s) => Some(s.quick_gauge()),
            Self::Flat(_) | Self::RevResolved => None,
        }
    }

    /// Cache-bearing backend the adaptive memory controller can shrink.
    ///
    /// `Sharded` owns the 64 write-back shard caches, so it must be the relief
    /// target even though [`Self::as_utxo_store`] exposes its (cache-disabled)
    /// RocksDB backing for interval stats. `Flat` manages its own mmap/WAL
    /// pressure and `RevResolved` has no UTXO cache.
    fn as_pressure_relief(&self) -> Option<&dyn PressureRelief> {
        match self {
            Self::Single(s) => Some(s.as_ref()),
            Self::Sharded(s) => Some(s.as_ref()),
            Self::Flat(_) | Self::RevResolved => None,
        }
    }

    fn apply_window(&self, window: &mut [(u32, FullBlock)]) -> Result<WindowStats> {
        match self {
            Self::Single(utxo) => {
                let mut refs: Vec<WindowBlock<'_>> = window
                    .iter_mut()
                    .map(|(h, blk)| WindowBlock {
                        height: *h,
                        block_row: &mut blk.block_row,
                        txs: &mut blk.txs,
                        inputs: &mut blk.inputs,
                        outputs: &blk.outputs,
                    })
                    .collect();
                Ok(utxo.apply_window_in_place(&mut refs)?)
            }
            Self::Sharded(engine) => {
                let mut refs: Vec<WindowBlock<'_>> = window
                    .iter_mut()
                    .map(|(h, blk)| WindowBlock {
                        height: *h,
                        block_row: &mut blk.block_row,
                        txs: &mut blk.txs,
                        inputs: &mut blk.inputs,
                        outputs: &blk.outputs,
                    })
                    .collect();
                Ok(engine.apply_window_parallel(&mut refs)?)
            }
            Self::Flat(engine) => {
                let mut refs: Vec<WindowBlock<'_>> = window
                    .iter_mut()
                    .map(|(h, blk)| WindowBlock {
                        height: *h,
                        block_row: &mut blk.block_row,
                        txs: &mut blk.txs,
                        inputs: &mut blk.inputs,
                        outputs: &blk.outputs,
                    })
                    .collect();
                Ok(engine.apply_window_parallel(&mut refs)?)
            }
            Self::RevResolved => Ok(WindowStats::default()),
        }
    }

    fn finalize_and_flush(&self) -> Result<()> {
        let t0 = std::time::Instant::now();
        match self {
            Self::Single(utxo) => {
                if utxo.finalize_bulk_load()? {
                    info!(
                        elapsed_ms = t0.elapsed().as_millis() as u64,
                        "finalized bulk load: flushed recent cache and compacted UTXO store"
                    );
                }
                Ok(())
            }
            Self::Sharded(engine) => {
                let t_flush = std::time::Instant::now();
                engine.flush()?;
                let shard_flush_ms = t_flush.elapsed().as_millis() as u64;
                let t_cmp = std::time::Instant::now();
                if engine.backing().finalize_bulk_load()? {
                    info!(
                        shard_flush_ms,
                        compact_ms = t_cmp.elapsed().as_millis() as u64,
                        elapsed_ms = t0.elapsed().as_millis() as u64,
                        "finalized sharded bulk load: flushed shards and compacted UTXO store"
                    );
                }
                Ok(())
            }
            Self::Flat(engine) => {
                engine.flush()?;
                info!(
                    elapsed_ms = t0.elapsed().as_millis() as u64,
                    "finalized flat Robin-Hood UTXO engine"
                );
                Ok(())
            }
            Self::RevResolved => Ok(()),
        }
    }
}

/// Return whether the live UTXO set can be streamed directly into
/// `utxos_by_address` instead of rebuilt through the full SQL collapse.
///
/// `orphan_blocks` does not affect correctness here: skipped stale blocks
/// never mutate the active-chain UTXO backend, so a store built from genesis
/// still contains exactly the active UTXO set. Only `RevResolved` lacks a
/// complete live store to export.
#[inline]
pub(crate) fn should_export_live_utxos(
    start: u32,
    backend: &UtxoBackend,
    _orphan_blocks: Option<&FxHashSet<bidx_core::Hash32>>,
) -> bool {
    start == 0 && !matches!(backend, UtxoBackend::RevResolved)
}

/// A parse-stage message: either a fully-parsed block, or a "skipped"
/// marker for a height whose block hash is in the orphan set (we skip its
/// data but must still advance the ordered consumer past that height).
#[allow(clippy::large_enum_variant)]
pub(crate) enum WorkItem {
    Block { height: u32, block: FullBlock },
    Skipped { height: u32 },
}

/// In-flight byte permits keyed by block height.
///
/// Workers insert a permit before sending the parsed block; the ordered
/// consumer removes it once the block is applied. Keeping permits outside
/// [`WorkItem`] preserves the hot-path enum layout and leaves bench/tests that
/// construct `WorkItem` directly unaffected. The map holds at most the
/// channel-count bound of entries and is only locked for O(1) insert/remove.
pub(crate) type InflightPermits = Arc<parking_lot::Mutex<FxHashMap<u32, BytePermit>>>;

pub(crate) fn new_inflight_permits() -> InflightPermits {
    Arc::new(parking_lot::Mutex::new(FxHashMap::default()))
}

pub fn run_parse(mut cfg: ParseConfig) -> Result<()> {
    let t_run = std::time::Instant::now();
    if (cfg.use_rev_files as u8) + (cfg.sharded_utxo as u8) + (cfg.flat_utxo as u8) > 1 {
        anyhow::bail!("--use-rev-files, --sharded-utxo, and --flat-utxo are mutually exclusive");
    }
    let uses_parquet_out = !matches!(
        cfg.stream_clickhouse.as_ref().map(|s| s.mode),
        Some(StreamChMode::DirectRowBinary)
    ) && !cfg.out.as_os_str().is_empty();
    let preflight_out = if uses_parquet_out {
        cfg.out.as_path()
    } else {
        Path::new("")
    };
    let preflight_utxo = if cfg.use_rev_files && cfg.utxo.as_os_str().is_empty() {
        &cfg.blocks_dir
    } else {
        &cfg.utxo
    };
    if cfg.skip_preflight {
        info!(
            "--skip-preflight: bypassing all startup pre-flight checks \
             (nofile, memory, directory writability, lock probe, disk space)"
        );
    } else {
        let t_pre = std::time::Instant::now();
        crate::preflight::run_parse_preflight(
            &cfg.blocks_dir,
            preflight_utxo,
            preflight_out,
            cfg.skip_disk_check,
            cfg.block_cache_mb,
            cfg.utxo_cache_mb,
            cfg.stream_clickhouse.as_ref().map(|s| &s.loader),
        )?;
        info!(
            elapsed_ms = t_pre.elapsed().as_millis() as u64,
            "preflight checks passed"
        );
    }

    let t_hdr = std::time::Instant::now();
    let mut index = if let Some(prebuilt) = cfg.prebuilt_chain_index.take() {
        info!(?cfg.blocks_dir, "reusing caller-provided chain index");
        prebuilt
    } else {
        info!(?cfg.blocks_dir, "building chain index");
        let header_cache_path = cfg.blocks_dir.join(".bidx-header-cache.bin");
        let (mut built, stats) =
            bidx_parser::build_chain_index_cached(&cfg.blocks_dir, &header_cache_path)?;
        info!(
            tip = stats.tip_height,
            orphans = stats.orphans,
            files_scanned = stats.files_scanned,
            elapsed_ms = t_hdr.elapsed().as_millis() as u64,
            "chain index ready"
        );
        // Free the ~64 MiB header-linking `FxHashMap<Hash32, u32>` before
        // wrapping `ChainIndex` in `Arc`; workers use `by_height` /
        // `block_hashes`.
        built.drop_hash_index();
        Arc::new(built)
    };
    let header_ms = t_hdr.elapsed().as_millis() as u64;
    let tip = index.tip_height().context("empty chain")?;
    // Caller-provided indexes may still carry the hash map (the daemon uses
    // `by_height`/`block_hashes` for rev coverage before handoff). Drop it when
    // we own the only `Arc`; shared callers keep their map.
    let reused = drop_chain_hash_index_if_unique(&mut index);
    info!(
        tip,
        elapsed_ms = header_ms,
        reused,
        "chain index ready"
    );
    let start = cfg.start.min(tip);
    let end = cfg.end.unwrap_or(tip + 1).min(tip + 1);
    if start >= end {
        anyhow::bail!("empty range: start {start} >= end {end}");
    }
    let total = (end - start) as u64;
    let total_bytes = index.range_data_bytes(start, end);
    info!(start, end, total, total_bytes, "starting parse");

    // ---- disk-space pre-flight (only meaningful with --rpc-url) ----
    let network = cfg
        .network
        .or_else(|| bidx_core::Network::detect_from_blocks_dir(&cfg.blocks_dir))
        .context("could not detect network from blocks dir; pass --network")?;
    let parent_of_utxo = preflight_utxo
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from(".")); // coverage-exempt: utxo is a store dir, never "/"
    let checkpoint_file = cfg
        .checkpoint_file
        .clone()
        .unwrap_or_else(|| parent_of_utxo.join(DEFAULT_CHECKPOINT_FILE_NAME));
    let mut tracked_dirs = Vec::new();
    if !cfg.utxo.as_os_str().is_empty() {
        tracked_dirs.push(cfg.utxo.clone());
    }
    if !cfg.out.as_os_str().is_empty() {
        tracked_dirs.push(cfg.out.clone());
    }
    let disk_cfg: DiskGuardConfig = DiskGuardConfig {
        checkpoint_file,
        network,
        index_root: parent_of_utxo.clone(),
        tracked_dirs,
    };

    if !cfg.skip_disk_check && !cfg.skip_preflight {
        if let Some(rpc_url) = &cfg.rpc_url {
            let node = match cfg.rpc_transport.take() {
                // Test/alternate transport injected by the caller.
                Some(t) => bidx_live::NodeClient::with_transport(t),
                None => bidx_live::NodeClient::new(bidx_live::RpcConfig {
                    url: rpc_url.clone(),
                    cookie_path: cfg.rpc_cookie.clone(),
                    user: None,
                    password: None,
                })
                .context("init RPC client for disk pre-flight")?,
            };
            let node_tip = node.get_block_count().context("getblockcount")?;
            let local_tip =
                bidx_core::read_checkpoints(&disk_cfg.checkpoint_file, disk_cfg.network)
                    .last()
                    .map(|c| c.height)
                    .unwrap_or(0);
            if local_tip == 0 && start == 0 {
                tracing::info!(
                    network = network.name(),
                    "no disk checkpoints yet — running without growth projection until \
                     height 100,000 is reached"
                );
            }
            disk_cfg.run_pre_flight(node_tip, local_tip, bidx_core::MIN_FREE_BYTES)?;

            // Fetch the set of orphaned (stale) blocks so the parallel
            // parser can skip them. Failure is non-fatal: proceed without
            // filtering (we log a warning).
            match node.orphan_block_hashes() {
                Ok(set) if !set.is_empty() => {
                    warn!(
                        count = set.len(),
                        "fetched orphan block hashes; they will be skipped"
                    );
                    cfg.orphan_blocks = Some(Arc::new(set));
                }
                Ok(_) => tracing::info!("no orphaned blocks reported by node"),
                Err(e) => warn!("orphan-block fetch failed, continuing without filter: {e}"),
            }
        } else {
            tracing::info!(
                "no --rpc-url given; skipping disk-space projection (use --rpc-url to enable)"
            );
        }
    }

    // `index` is already an `Arc` (built here or reused from the daemon).
    // Group block locations by file so each worker opens each file once.
    // We keep per-thread file caches instead: simpler and lets height order
    // interleave across files naturally.
    //
    // Memory plan. Rev-file mode never opens RocksDB, so it uses a dedicated
    // plan that zeroes the UTXO block/recent caches and memtable reserve and
    // budgets only the decoded file LRUs + fixed runtime. All other modes use
    // the full plan, which is now co-resident aware by default: `bidx run`
    // shares the host with bitcoind and ClickHouse, and treating MemAvailable
    // as if bidx were alone is what let the kernel OOM killer fire.
    let budget = cfg
        .memory_budget_mb
        .map(bidx_core::mem::MemoryBudget::AbsoluteMb)
        .unwrap_or(bidx_core::mem::DEFAULT_MEMORY_BUDGET);
    let mut planned = if cfg.use_rev_files {
        let avail = bidx_core::mem::mem_available_kb();
        let total = bidx_core::mem::mem_total_kb();
        bidx_core::mem::plan_memory_for_rev_files_with_budget(avail, total, budget)
    } else {
        bidx_core::mem::plan_memory_for_host_with_budget(budget)
    };
    let (block_cache_bytes, recent_cache_bytes) =
        resolve_cache_bytes(cfg.block_cache_mb, cfg.utxo_cache_mb, planned.caches());
    // An explicit cache override replaces the plan's cache sizes but *not* its
    // ceiling: the ceiling stays `MemAvailable`-derived, so a too-large
    // `--block-cache-mb` cannot raise it past what the kernel will grant. The
    // overridden caches are the operator's choice; the plan's memtable cap and
    // file-LRU bound stay in force, and the soft watchdog still sheds the
    // overridden caches if they turn out to be too big for the host.
    planned.block_cache_bytes = block_cache_bytes;
    planned.recent_cache_bytes = recent_cache_bytes;
    info!(
        block_cache_mb = block_cache_bytes / (1 << 20),
        recent_cache_mb = recent_cache_bytes / (1 << 20),
        file_cache_files = planned.file_cache_files,
        ceiling_mb = planned.ceiling_kb / 1024,
        "opening UTXO store"
    );
    // If ClickHouse ingestion (`--stream-clickhouse` or `--direct-clickhouse`)
    // is enabled, drop materialized views and base-table projections up front
    // (failing fast before opening RocksDB if ClickHouse is down).
    let sink_cfg = SinkConfig {
        capture_witness: cfg.capture_witness,
        ..SinkConfig::default()
    };

    // Project 12: Zero-reorder parallel partitioned ingestion when `--use-rev-files`
    // is active and multiple partitions exist (`partition_workers > 1`). Each Rayon
    // partition worker processes a disjoint `[p_start .. p_end)` height range in order,
    // resolving spends from `rev*.dat` and writing its own `part-NNNNN.parquet` or
    // independent `LiveChWriter` stream with zero `BTreeMap` reorder buffer and zero
    // single-consumer bottleneck!
    let blocks_per_part = cfg.blocks_per_part.max(1);
    let first_part = start / blocks_per_part;
    let last_part = (end - 1) / blocks_per_part;
    let num_parts = (last_part - first_part + 1) as usize;
    let resolved_part_workers = cfg.partition_workers.unwrap_or_else(|| {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        if cfg.use_rev_files {
            // Auto concurrency is bounded by RAM remaining after the
            // co-resident reserve, not just CPU count. 8 workers each holding
            // blk+rev buffers plus a 17 GiB RocksDB plan was the OOM shape.
            bidx_core::mem::auto_partition_workers(
                bidx_core::mem::mem_available_kb(),
                bidx_core::mem::mem_total_kb(),
                cpus,
            )
        } else {
            cpus.min(8)
        }
    });
    if cfg.use_rev_files && resolved_part_workers > 1 && num_parts > 1 {
        return run_parse_parallel_partitions(
            cfg,
            index,
            start,
            end,
            total_bytes,
            network,
            disk_cfg,
            planned,
            sink_cfg,
            resolved_part_workers.min(num_parts),
        );
    }

    let start_part = start / cfg.blocks_per_part;
    let (sink_backend, mut ch_part_handle, mut ch_direct_finalize) = match cfg
        .stream_clickhouse
        .take()
    {
        Some(stream_ch) => {
            stream_ch
                .loader
                .begin_streaming_load()
                .context("prepare ClickHouse for streaming load")?;
            match stream_ch.mode {
                StreamChMode::DirectRowBinary => {
                    let client_path = stream_ch.loader.client_path();
                    let writer = if client_path.as_os_str().is_empty() {
                        // Native HTTP path: compress + flush on a dedicated
                        // background thread so parsing never waits on zstd/HTTP.
                        bidx_loader::live_insert::LiveChWriter::open_bulk_pipelined(
                            &stream_ch.loader.cfg,
                            stream_ch.loader.transport(),
                            cfg.capture_witness,
                        )
                    } else {
                        bidx_loader::live_insert::LiveChWriter::open_bulk(
                            &stream_ch.loader.cfg,
                            client_path,
                            cfg.capture_witness,
                        )
                    }
                    .context("open ClickHouse RowBinary bulk pipes")?;
                    (
                        SinkBackend::DirectCh(writer),
                        None,
                        Some((stream_ch.loader, stream_ch.profile)),
                    )
                }
                StreamChMode::ParquetServerFile {
                    unlink_loaded_parts,
                }
                | StreamChMode::ParquetUpload {
                    unlink_loaded_parts,
                } => {
                    let load_mode = match stream_ch.mode {
                        StreamChMode::ParquetUpload { .. } => bidx_loader::LoadMode::Upload,
                        _ => bidx_loader::LoadMode::ServerFile,
                    };
                    let (ptx, prx) = bounded::<u32>(PART_CHANNEL_DEPTH);
                    let ch_out = cfg.out.clone();
                    let ch_wit = cfg.capture_witness;
                    let handle = std::thread::spawn(
                            move || -> Result<(bidx_loader::ChLoader, bidx_loader::schema::IndexProfile)> {
                                while let Ok(done_part) = prx.recv() {
                                    stream_ch
                                        .loader
                                        .load_part(
                                            &ch_out,
                                            done_part,
                                            ch_wit,
                                            load_mode,
                                            unlink_loaded_parts,
                                        )
                                        .with_context(|| {
                                            format!(
                                                "ClickHouse load of part {done_part:05} failed"
                                            )
                                        })?;
                                }
                                Ok((stream_ch.loader, stream_ch.profile))
                            },
                        );
                    (
                        SinkBackend::Parquet {
                            out_dir: cfg.out.clone(),
                            blocks_per_part: cfg.blocks_per_part,
                            start_part,
                            sink_cfg,
                            part_tx: Some(ptx),
                        },
                        Some(handle),
                        None,
                    )
                }
            }
        }
        None => (
            SinkBackend::Parquet {
                out_dir: cfg.out.clone(),
                blocks_per_part: cfg.blocks_per_part,
                start_part,
                sink_cfg,
                part_tx: None,
            },
            None,
            None,
        ),
    };

    // Select spend-linking engine:
    //  - `--use-rev-files`: build `revNNNNN.dat` height index up front and resolve
    //    every input & tx fee directly inside Rayon workers with zero RocksDB I/O!
    //  - `--sharded-utxo`: 64-shard parallel UTXO engine (`ShardedUtxoEngine`).
    //  - default: single `UtxoStore` with deferred bulk L0 compaction.
    let t_utxo_open = std::time::Instant::now();
    let (utxo_backend, rev_height_index, rev_cache) = if cfg.use_rev_files {
        let rev_idx = resolve_rev_index(
            &cfg.blocks_dir,
            index.as_ref(),
            cfg.prebuilt_rev_index.take(),
        )?;
        let rcache = ThreadRevCache::new(&cfg.blocks_dir, planned.file_cache_files);
        info!(
            elapsed_ms = t_utxo_open.elapsed().as_millis() as u64,
            "using Bitcoin Core rev*.dat undo files for parallel zero-RocksDB spend resolution"
        );
        (
            Arc::new(UtxoBackend::RevResolved),
            Some(Arc::new(rev_idx)),
            Some(rcache),
        )
    } else if cfg.sharded_utxo {
        let engine = ShardedUtxoEngine::open_planned_bulk(&cfg.utxo, &planned)?;
        info!(
            elapsed_ms = t_utxo_open.elapsed().as_millis() as u64,
            "using 64-shard parallel UTXO engine"
        );
        (Arc::new(UtxoBackend::Sharded(Arc::new(engine))), None, None)
    } else if cfg.flat_utxo {
        let engine = FlatUtxoEngine::open(&cfg.utxo)?;
        info!(
            elapsed_ms = t_utxo_open.elapsed().as_millis() as u64,
            "using 64-shard Robin-Hood mmap flat UTXO engine"
        );
        (Arc::new(UtxoBackend::Flat(Arc::new(engine))), None, None)
    } else {
        let store = UtxoStore::open_planned_bulk(&cfg.utxo, &planned)?;
        info!(
            elapsed_ms = t_utxo_open.elapsed().as_millis() as u64,
            "opened RocksDB bulk UTXO store"
        );
        (Arc::new(UtxoBackend::Single(Arc::new(store))), None, None)
    };

    // Channel carries parsed blocks from workers to the ordered consumer.
    // Bound it to keep memory in check if the consumer (RocksDB) lags.
    let (tx, rx) = bounded::<WorkItem>(CHANNEL_DEPTH);
    let (block_recycle_tx, block_recycle_rx) = bounded::<FullBlock>(RECYCLE_POOL_DEPTH);
    // Bound in-flight parsed data by bytes as well as by channel count. The
    // budget scales with the host memory plan but never drops below a full
    // 64-block window of worst-case 4 MB blocks.
    let inflight_budget = Arc::new(ByteBudget::new(
        (planned.recent_cache_bytes / 4)
            .max(DEFAULT_UTXO_WINDOW_BLOCKS * 4 * 1024 * 1024)
            .min(INFLIGHT_BYTE_BUDGET),
    ));
    let inflight_permits = new_inflight_permits();
    info!(
        inflight_budget_mib = inflight_budget.capacity() / (1 << 20),
        "bounded in-flight parse queue"
    );

    // Progress and ETA are driven by raw blockchain bytes parsed rather than
    // block height so early empty blocks do not wildly underestimate remaining
    // sync time once full SegWit/Taproot blocks arrive.
    let progress = ProgressBar::new(total_bytes);
    progress.set_style(
        ProgressStyle::with_template(
            "{spinner} [{elapsed_precise}] {bar:40} {bytes}/{total_bytes} ({binary_bytes_per_sec}, ETA {eta}) {msg}",
        )
        .unwrap(),
    );

    // Stats
    let parsed = Arc::new(AtomicU64::new(0));
    let missing_utxos = Arc::new(AtomicU64::new(0));

    // Reorder-buffer watermark shared with workers. If the consumer falls
    // more than REORDER_HIGH blocks behind, workers spin briefly to give it
    // time to drain — prevents pathological growth when an early height is
    // slow and the ordered consumer can't drain the buffer.
    let reorder_depth = Arc::new(AtomicUsize::new(0));
    // Height the consumer is waiting for. Workers holding this height are
    // exempt from the watermark, which is what makes the spin loop safe: the
    // one worker that can unblock the consumer is never parked.
    let next_height = Arc::new(AtomicU32::new(start));

    let height_cursor = AtomicU32::new(start);
    let index_for_workers = Arc::clone(&index);
    let orphan_blocks = cfg.orphan_blocks.clone();
    let orphans_skipped = Arc::new(AtomicU64::new(0));
    let reorder_depth_w = Arc::clone(&reorder_depth);

    // Spawn the ordered consumer on its own thread.
    let recorder = Arc::new(DiskRecorder::new(disk_cfg.clone()));
    // The decoded-file LRU is created here, before the consumer, so the
    // consumer can shrink it under memory pressure and proactively evict
    // completed `blkNNNNN.dat` files. Seeded with `index.file_data_end` so
    // opening a `BlkFile` skips the redundant record-walk pass.
    let file_cache = ThreadFileCache::with_capacity_and_hints(
        &cfg.blocks_dir,
        planned.file_cache_files,
        &index.file_data_end,
    );
    // The watchdog must exist before the consumer is spawned so the consumer
    // can poll it. `Arc` because the consumer thread needs its own handle;
    // the original binding keeps it alive for the whole run.
    let watchdog = Arc::new(crate::bench::OomWatchdog::start(planned.ceiling_kb));
    let consumer_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let consumer = std::thread::spawn({
        let progress = progress.clone();
        let parsed = Arc::clone(&parsed);
        let missing_utxos = Arc::clone(&missing_utxos);
        let recorder = Arc::clone(&recorder);
        let reorder_depth = Arc::clone(&reorder_depth_w);
        let next_height = Arc::clone(&next_height);
        let watchdog = Arc::clone(&watchdog);
        let file_cache = file_cache.clone();
        let index_for_consumer = Arc::clone(&index);
        let block_recycle_tx = block_recycle_tx.clone();
        let utxo_backend = Arc::clone(&utxo_backend);
        let rev_cache_c = rev_cache.clone();
        let stats_interval = cfg.stats_interval;
        let consumer_done = Arc::clone(&consumer_done);
        let inflight_permits = Arc::clone(&inflight_permits);
        move || -> Result<()> {
            let _done = DoneGuard(&consumer_done);
            consume_ordered_metered(
                rx,
                start,
                end,
                sink_backend,
                &utxo_backend,
                &progress,
                Some(&parsed),
                &missing_utxos,
                recorder.as_ref(),
                &reorder_depth,
                &next_height,
                Some(watchdog.as_ref()),
                &file_cache,
                rev_cache_c.as_ref(),
                planned.file_cache_files,
                Some(index_for_consumer.as_ref()),
                Some(block_recycle_tx),
                stats_interval,
                &inflight_permits,
            )
        }
    });
    drop(block_recycle_tx);

    // Parallel parse stage. Heights are processed in parallel; each result
    // is sent into the channel tagged with its height for reordering.
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(cfg.threads.unwrap_or(0))
        .build()?;

    let reorder_depth_w = Arc::clone(&reorder_depth);
    let next_height_w = Arc::clone(&next_height);
    let parse_opts = bidx_parser::ParseOptions {
        capture_witness: cfg.capture_witness,
    };
    let watchdog_w = Arc::clone(&watchdog);
    let consumer_done_w = Arc::clone(&consumer_done);
    let inflight_budget_w = Arc::clone(&inflight_budget);
    let inflight_permits_w = Arc::clone(&inflight_permits);

    let num_workers = pool.current_num_threads();
    let worker_wait_nanos = Arc::new(AtomicU64::new(0));
    let worker_io_nanos = Arc::new(AtomicU64::new(0));
    let worker_parse_nanos = Arc::new(AtomicU64::new(0));
    let worker_rev_nanos = Arc::new(AtomicU64::new(0));
    let worker_send_nanos = Arc::new(AtomicU64::new(0));
    let t_stream = std::time::Instant::now();
    let first_worker_err: parking_lot::Mutex<Option<anyhow::Error>> = parking_lot::Mutex::new(None);
    let parse_result: Result<()> = pool.install(|| {
        (0..num_workers)
            .into_par_iter()
            .try_for_each(|_| -> Result<()> {
                let cache = file_cache.clone();
                let rcache = rev_cache.clone();
                let rindex = rev_height_index.clone();
                let tx = tx.clone();
                let recycle_rx = block_recycle_rx.clone();
                let mut local_wait_ns = 0u64;
                let mut local_io_ns = 0u64;
                let mut local_parse_ns = 0u64;
                let mut local_rev_ns = 0u64;
                let mut local_send_ns = 0u64;
                let r = (|| -> Result<()> {
                    loop {
                        let height = height_cursor.fetch_add(1, Ordering::Relaxed);
                        if height >= end {
                            return Ok(());
                        }
                        let tw = std::time::Instant::now();
                        wait_for_consumer(
                            height,
                            REORDER_HIGH,
                            &next_height_w,
                            &reorder_depth_w,
                            &watchdog_w,
                            &consumer_done_w,
                        )?;
                        local_wait_ns += tw.elapsed().as_nanos() as u64;

                        let hash = index_for_workers.block_hashes[height as usize];
                        // Skip orphaned (stale / side-chain) blocks before touching
                        // `BlkFile` I/O — `hash` was already computed in the header pass.
                        if let Some(orphans) = &orphan_blocks {
                            if orphans.contains(&hash) {
                                orphans_skipped.fetch_add(1, Ordering::Relaxed);
                                send_work_item(&tx, WorkItem::Skipped { height }, &watchdog_w)?;
                                continue;
                            }
                        }
                        let loc = &index_for_workers.by_height[height as usize];
                        let tio = std::time::Instant::now();
                        let bytes = cache.block_bytes(loc)?;
                        local_io_ns += tio.elapsed().as_nanos() as u64;

                        // Reserve byte budget before parsing so dense blocks
                        // cannot overfill the channel by count alone.
                        let permit = inflight_budget_w.reserve_for(
                            estimated_block_cost(bytes.len()),
                            height,
                            &next_height_w,
                        );
                        inflight_permits_w.lock().insert(height, permit);
                        let tp = std::time::Instant::now();
                        let mut header_raw = [0u8; 80];
                        header_raw.copy_from_slice(&bytes[..80]);
                        let header = bidx_core::BlockHeader::parse(&header_raw);
                        let mut block = recycle_rx.try_recv().unwrap_or_default();
                        parse_block_full_into(
                            &bytes, height, hash, &header, parse_opts, &mut block,
                        )?;
                        block.block_row.blk_file_id = loc.file_id;
                        block.block_row.blk_data_offset = loc.data_offset();
                        // Release the `Arc<BlkFile>` reference before blocking on
                        // `tx.send` so an evicted 128 MiB file buffer can be freed
                        // immediately rather than lingering across channel backpressure.
                        drop(bytes);
                        local_parse_ns += tp.elapsed().as_nanos() as u64;

                        // Project 5: When `--use-rev-files` is enabled, resolve all
                        // non-coinbase inputs (`spent_*`) and `fee` directly inside
                        // this Rayon worker using the sibling `revNNNNN.dat` undo record!
                        if let (Some(rc), Some(ridx)) = (&rcache, &rindex) {
                            let trev = std::time::Instant::now();
                            resolve_block_from_rev(height, &header.prev_hash, &mut block, rc, ridx)?;
                            local_rev_ns += trev.elapsed().as_nanos() as u64;
                        }

                        let ts = std::time::Instant::now();
                        send_work_item(&tx, WorkItem::Block { height, block }, &watchdog_w)?;
                        local_send_ns += ts.elapsed().as_nanos() as u64;
                    }
                })();
                worker_wait_nanos.fetch_add(local_wait_ns, Ordering::Relaxed);
                worker_io_nanos.fetch_add(local_io_ns, Ordering::Relaxed);
                worker_parse_nanos.fetch_add(local_parse_ns, Ordering::Relaxed);
                worker_rev_nanos.fetch_add(local_rev_ns, Ordering::Relaxed);
                worker_send_nanos.fetch_add(local_send_ns, Ordering::Relaxed);
                match r {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        record_worker_error(&first_worker_err, &consumer_done_w, e);
                        Err(SecondaryWorkerAbort("worker aborted").into())
                    }
                }
            })
    });
    // Close the channel so the consumer can terminate, and ALWAYS join the
    // consumer before surfacing `worker_err` so a secondary worker wakeup
    // ("pipeline aborted while waiting on consumer" / "consumer dropped")
    // never masks the true consumer/sink/ClickHouse root-cause error.
    drop(tx);
    drop(block_recycle_rx);
    let worker_err = if parse_result.is_err() {
        first_worker_err.into_inner()
    } else {
        None
    };

    let consumer_res = consumer
        .join()
        // coverage-exempt: consumer only returns Err by panicking (not in fixtures)
        .map_err(|_| anyhow::anyhow!("consumer panicked"))?;
    let consumer_err = match consumer_res {
        Ok(()) => None,
        Err(ce) => {
            let mut root = ce;
            if let Some(h) = ch_part_handle.take() {
                if let Ok(Err(ch_err)) = h.join() {
                    root = ch_err;
                }
            }
            Some(root)
        }
    };
    if let Some(err) = resolve_pipeline_error(worker_err, consumer_err) {
        return Err(err);
    }

    let stream_secs = t_stream.elapsed().as_secs_f64();
    let parsed_count = parsed.load(Ordering::Relaxed);
    info!(
        blocks = parsed_count,
        workers = num_workers,
        stream_secs = (stream_secs * 100.0).round() / 100.0,
        blocks_per_sec = if stream_secs > 0.0 {
            ((parsed_count as f64 / stream_secs) * 10.0).round() / 10.0
        } else {
            0.0
        },
        mb_per_sec = if stream_secs > 0.0 {
            (((total_bytes as f64 / (1024.0 * 1024.0)) / stream_secs) * 10.0).round() / 10.0
        } else {
            0.0
        },
        worker_io_cpu_ms = worker_io_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_parse_cpu_ms = worker_parse_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_rev_cpu_ms = worker_rev_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_wait_cpu_ms = worker_wait_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_send_cpu_ms = worker_send_nanos.load(Ordering::Relaxed) / 1_000_000,
        "parse and UTXO stream phase complete"
    );

    // Re-enable compaction and compact the UTXO family once, paying the
    // deferred write I/O in a single pass instead of interleaving it with the
    // parse. Runs concurrently with the ClickHouse worker loading the final
    // Parquet part.
    utxo_backend.finalize_and_flush()?;

    let t_ch_wait = std::time::Instant::now();
    let ch_finalize = if let Some(h) = ch_part_handle.take() {
        let joined = h
            .join()
            // coverage-exempt: ClickHouse worker only panics on a fatal runtime abort
            .map_err(|_| anyhow::anyhow!("ClickHouse streaming loader panicked"))??;
        info!(
            wait_ms = t_ch_wait.elapsed().as_millis() as u64,
            "ClickHouse background part loader drained remaining parts"
        );
        Some(joined)
    } else {
        ch_direct_finalize.take()
    };

    if let Some((loader, profile)) = ch_finalize {
        // The daemon's snapshot+tail replay can supply a complete live UTXO
        // store even when ClickHouse rows came from the rev-file parallel path.
        // Export it directly instead of forcing the full SQL collapse.
        let export = if start == 0 && cfg.prebuilt_utxo_export.is_some() {
            Some(LiveUtxoExport::Prebuilt(
                cfg.prebuilt_utxo_export.as_deref().unwrap(),
            ))
        } else if should_export_live_utxos(
            start,
            utxo_backend.as_ref(),
            cfg.orphan_blocks.as_deref(),
        ) {
            live_utxo_export_for_backend(utxo_backend.as_ref())
        } else {
            None
        };
        run_post_load_lanes(&loader, network, profile, export)?;
    }

    progress.finish_with_message("parse complete");
    info!(
        total_ms = t_run.elapsed().as_millis() as u64,
        blocks = parsed_count,
        "run_parse complete"
    );
    println!("parsed {} blocks", parsed.load(Ordering::Relaxed));
    println!("missing utxos: {}", missing_utxos.load(Ordering::Relaxed));
    let skipped = orphans_skipped.load(Ordering::Relaxed);
    if skipped > 0 {
        println!("skipped {} orphaned (stale) blocks", skipped);
    }
    Ok(())
}

/// Parallel partitioned `--use-rev-files` ingestion (Project 12):
/// eliminates the ordered consumer and reorder buffer completely by assigning
/// disjoint `[p_start .. p_end)` height partitions (`part_id`) across concurrent
/// Rayon workers, each writing its own `ParquetSink` or `LiveChWriter` directly.
#[allow(clippy::too_many_arguments)]
fn run_parse_parallel_partitions(
    mut cfg: ParseConfig,
    index: Arc<bidx_core::ChainIndex>,
    start: u32,
    end: u32,
    total_bytes: u64,
    network: bidx_core::Network,
    disk_cfg: DiskGuardConfig,
    planned: bidx_core::MemoryPlan,
    sink_cfg: SinkConfig,
    part_workers: usize,
) -> Result<()> {
    let blocks_per_part = cfg.blocks_per_part.max(1);
    let first_part = start / blocks_per_part;
    let last_part = (end - 1) / blocks_per_part;
    let parts: Vec<u32> = (first_part..=last_part).collect();

    let t_rev_idx = std::time::Instant::now();
    let rev_idx = match cfg.prebuilt_rev_index.take() {
        Some(prebuilt) => {
            info!(
                elapsed_ms = t_rev_idx.elapsed().as_millis() as u64,
                "reusing caller-provided rev*.dat height index for parallel partition ingestion"
            );
            prebuilt
        }
        None => {
            let built = Arc::new(
                build_rev_height_index(&cfg.blocks_dir, index.as_ref())
                    .context("build rev*.dat height index")?,
            );
            info!(
                elapsed_ms = t_rev_idx.elapsed().as_millis() as u64,
                "built rev*.dat height index for parallel partition ingestion"
            );
            built
        }
    };
    // The shared file/rev LRUs are bounded by the plan, not multiplied by
    // worker count. `part_workers * 2` previously meant 8 workers reserved 16
    // blk + 16 rev decoded buffers (~4 GiB) *in addition* to the buffers each
    // worker held while parsing — on top of a 17 GiB RocksDB plan that was the
    // swap-exhaustion shape. Each worker still keeps its in-use file outside
    // the LRU; the shared cache only needs to cover cross-worker reuse.
    let file_cache = ThreadFileCache::with_capacity_and_hints(
        &cfg.blocks_dir,
        planned.file_cache_files,
        &index.file_data_end,
    );
    let rev_cache = ThreadRevCache::new(&cfg.blocks_dir, planned.file_cache_files);
    let watchdog = Arc::new(crate::bench::OomWatchdog::start(planned.ceiling_kb));
    let recorder = Arc::new(DiskRecorder::new(disk_cfg));
    // Shared soft-pressure coordinator. The partition loop has no RocksDB
    // UTXO cache to shed, so it relieves pressure through the blk/rev LRUs and
    // `malloc_trim`, and backs off parsing when the watchdog reports pressure.
    let pressure = Arc::new(parking_lot::Mutex::new(PressureState::with_rev_cache(
        planned.file_cache_files,
        planned.file_cache_files,
    )));

    info!(
        part_workers,
        num_parts = parts.len(),
        blocks_per_part,
        file_cache_files = planned.file_cache_files,
        rev_cache_files = planned.file_cache_files,
        ceiling_mb = planned.ceiling_kb / 1024,
        "starting zero-reorder parallel partition ingestion (--use-rev-files)"
    );

    enum PartSinkSpec {
        ParquetOnly,
        ParquetStream { part_tx: Sender<u32> },
        DirectCh { loader: bidx_loader::ChLoader },
    }

    let (part_sink_spec, mut ch_part_handle, mut ch_direct_finalize) =
        match cfg.stream_clickhouse.take() {
            Some(stream_ch) => {
                stream_ch
                    .loader
                    .begin_streaming_load()
                    .context("prepare ClickHouse for parallel partition streaming load")?;
                match stream_ch.mode {
                    StreamChMode::DirectRowBinary => {
                        let loader_clone = stream_ch.loader.clone();
                        (
                            PartSinkSpec::DirectCh {
                                loader: loader_clone,
                            },
                            None,
                            Some((stream_ch.loader, stream_ch.profile)),
                        )
                    }
                    StreamChMode::ParquetServerFile {
                        unlink_loaded_parts,
                    }
                    | StreamChMode::ParquetUpload {
                        unlink_loaded_parts,
                    } => {
                        let load_mode = match stream_ch.mode {
                            StreamChMode::ParquetUpload { .. } => bidx_loader::LoadMode::Upload,
                            _ => bidx_loader::LoadMode::ServerFile,
                        };
                        let (ptx, prx) = bounded::<u32>(PART_CHANNEL_DEPTH.max(part_workers * 2));
                        let ch_out = cfg.out.clone();
                        let ch_wit = cfg.capture_witness;
                        let handle = std::thread::spawn(
                            move || -> Result<(bidx_loader::ChLoader, bidx_loader::schema::IndexProfile)> {
                                while let Ok(done_part) = prx.recv() {
                                    stream_ch
                                        .loader
                                        .load_part(
                                            &ch_out,
                                            done_part,
                                            ch_wit,
                                            load_mode,
                                            unlink_loaded_parts,
                                        )
                                        .with_context(|| {
                                            format!(
                                                "ClickHouse load of part {done_part:05} failed"
                                            )
                                        })?;
                                }
                                Ok((stream_ch.loader, stream_ch.profile))
                            },
                        );
                        (
                            PartSinkSpec::ParquetStream { part_tx: ptx },
                            Some(handle),
                            None,
                        )
                    }
                }
            }
            None => (PartSinkSpec::ParquetOnly, None, None),
        };

    let progress = ProgressBar::new(total_bytes);
    progress.set_style(
        ProgressStyle::with_template(
            "{spinner} [{elapsed_precise}] {bar:40} {bytes}/{total_bytes} ({binary_bytes_per_sec}, ETA {eta}) {msg}",
        )
        .unwrap(),
    );

    let parsed = AtomicU64::new(0);
    let orphans_skipped = AtomicU64::new(0);
    let part_io_nanos = AtomicU64::new(0);
    let part_parse_nanos = AtomicU64::new(0);
    let part_rev_nanos = AtomicU64::new(0);
    let part_sink_nanos = AtomicU64::new(0);
    // Per-part wall time: exposes LPT/static-partition skew so future runs can
    // decide whether dynamic part scheduling is worth implementing.
    let part_walls: parking_lot::Mutex<Vec<(u32, u64, u64)>> =
        parking_lot::Mutex::new(Vec::new());
    let parse_opts = bidx_parser::ParseOptions {
        capture_witness: cfg.capture_witness,
    };
    let orphan_blocks = cfg.orphan_blocks.clone();
    let out_dir = cfg.out.clone();

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(cfg.threads.unwrap_or(part_workers))
        .build()?;

    let t_part_stream = std::time::Instant::now();
    let part_res: Result<()> = pool.install(|| {
        parts.par_iter().try_for_each(|&part_id| -> Result<()> {
            let t_part = std::time::Instant::now();
            let p_start = (part_id * blocks_per_part).max(start);
            let p_end = ((part_id + 1).saturating_mul(blocks_per_part)).min(end);
            let mut block = FullBlock::default();
            let mut part_bytes = 0u64;
            let mut part_parsed = 0u64;
            let mut local_io_ns = 0u64;
            let mut local_parse_ns = 0u64;
            let mut local_rev_ns = 0u64;
            let mut local_sink_ns = 0u64;

            #[allow(clippy::large_enum_variant)]
            enum ActivePartSink {
                Parquet(ParquetSink, Option<Sender<u32>>),
                Direct(bidx_loader::live_insert::LiveChWriter),
            }

            let mut active_sink = match &part_sink_spec {
                PartSinkSpec::ParquetOnly => {
                    ActivePartSink::Parquet(ParquetSink::create(&out_dir, part_id, sink_cfg)?, None)
                }
                PartSinkSpec::ParquetStream { part_tx } => ActivePartSink::Parquet(
                    ParquetSink::create(&out_dir, part_id, sink_cfg)?,
                    Some(part_tx.clone()),
                ),
                PartSinkSpec::DirectCh { loader } => {
                    let client_path = loader.client_path();
                    let writer = if client_path.as_os_str().is_empty() {
                        bidx_loader::live_insert::LiveChWriter::open_bulk_pipelined(
                            &loader.cfg,
                            loader.transport(),
                            cfg.capture_witness,
                        )
                        .context("open shared-transport ClickHouse RowBinary bulk pipe")?
                    } else {
                        bidx_loader::live_insert::LiveChWriter::open_bulk(
                            &loader.cfg,
                            client_path,
                            cfg.capture_witness,
                        )
                        .context("open CLI ClickHouse RowBinary bulk pipe")?
                    };
                    ActivePartSink::Direct(writer)
                }
            };

            for (local_idx, h) in (p_start..p_end).enumerate() {
                if watchdog.is_tripped() {
                    return Err(watchdog.tripped_error());
                }
                // Soft-pressure relief: the rev path has no RocksDB UTXO
                // cache to shed, so it participates through the shared blk/rev
                // LRUs + allocator trim. Poll every 16 blocks to keep the
                // coordinator lock off the per-block hot path, and whenever
                // the watchdog is already reporting pressure (the 200 ms
                // watchdog thread is the authoritative sampler).
                let pressured = watchdog.is_pressured();
                if pressured || local_idx % 16 == 0 {
                    let mut p = pressure.lock();
                    p.poll_with_rev(
                        pressured,
                        watchdog.headroom_bytes(),
                        watchdog.emergency_rss_kb(),
                        std::time::Instant::now(),
                        None,
                        &file_cache,
                        Some(&rev_cache),
                    )?;
                }
                if pressured {
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
                let hash = index.block_hashes[h as usize];
                if let Some(orphans) = &orphan_blocks {
                    if orphans.contains(&hash) {
                        orphans_skipped.fetch_add(1, Ordering::Relaxed);
                        progress.inc(index.block_data_bytes(h));
                        let _ = recorder.on_block_applied(h)?;
                        continue;
                    }
                }

                let loc = &index.by_height[h as usize];
                let tio = std::time::Instant::now();
                let bytes = file_cache.block_bytes(loc)?;
                local_io_ns += tio.elapsed().as_nanos() as u64;

                let tp = std::time::Instant::now();
                let mut header_raw = [0u8; 80];
                header_raw.copy_from_slice(&bytes[..80]);
                let header = bidx_core::BlockHeader::parse(&header_raw);
                block.clear_keep_capacity();
                parse_block_full_into(&bytes, h, hash, &header, parse_opts, &mut block)?;
                block.block_row.blk_file_id = loc.file_id;
                block.block_row.blk_data_offset = loc.data_offset();
                drop(bytes);
                local_parse_ns += tp.elapsed().as_nanos() as u64;

                let trev = std::time::Instant::now();
                resolve_block_from_rev(h, &header.prev_hash, &mut block, &rev_cache, &rev_idx)?;
                local_rev_ns += trev.elapsed().as_nanos() as u64;

                if index.is_last_height_in_file(h, loc.file_id) {
                    file_cache.evict_file(loc.file_id);
                    rev_cache.evict_file(loc.file_id);
                }

                part_bytes += block.block_row.size as u64;
                part_parsed += 1;

                let tsink = std::time::Instant::now();
                match &mut active_sink {
                    ActivePartSink::Parquet(sink, _) => {
                        sink.push_block_rows(
                            &block.block_row,
                            &block.txs,
                            &block.inputs,
                            &block.outputs,
                            &block.witnesses,
                        )?;
                    }
                    ActivePartSink::Direct(writer) => {
                        writer.write_block(&block.block_row);
                        for r in &block.txs {
                            writer.write_tx(r);
                        }
                        for r in &block.inputs {
                            writer.write_input(r);
                        }
                        for r in &block.outputs {
                            writer.write_output(r);
                        }
                        for r in &block.witnesses {
                            writer.write_witness(r);
                        }
                        writer
                            .flush_if_needed()
                            .context("ClickHouse parallel RowBinary write failed")?;
                    }
                }
                local_sink_ns += tsink.elapsed().as_nanos() as u64;
                let _ = recorder.on_block_applied(h)?;
            }

            let tfin = std::time::Instant::now();
            match active_sink {
                ActivePartSink::Parquet(sink, part_tx) => {
                    sink.finish()?;
                    if let Some(tx) = part_tx {
                        tx.send(part_id).map_err(|_| {
                            anyhow::anyhow!("ClickHouse streaming loader stopped early")
                        })?;
                    }
                }
                ActivePartSink::Direct(writer) => {
                    writer
                        .finish()
                        .context("ClickHouse parallel RowBinary finish failed")?;
                }
            }
            local_sink_ns += tfin.elapsed().as_nanos() as u64;

            part_io_nanos.fetch_add(local_io_ns, Ordering::Relaxed);
            part_parse_nanos.fetch_add(local_parse_ns, Ordering::Relaxed);
            part_rev_nanos.fetch_add(local_rev_ns, Ordering::Relaxed);
            part_sink_nanos.fetch_add(local_sink_ns, Ordering::Relaxed);
            parsed.fetch_add(part_parsed, Ordering::Relaxed);
            part_walls
                .lock()
                .push((
                    part_id,
                    (p_end - p_start) as u64,
                    t_part.elapsed().as_nanos() as u64,
                ));
            progress.inc(part_bytes);
            Ok(())
        })
    });

    // Drop `part_sink_spec` so any `part_tx` sender closes before joining `ch_part_handle`.
    drop(part_sink_spec);

    if let Err(worker_err) = part_res {
        let mut root = worker_err;
        if let Some(h) = ch_part_handle.take() {
            if let Ok(Err(ch_err)) = h.join() {
                root = ch_err;
            }
        }
        return Err(root);
    }

    let part_stream_secs = t_part_stream.elapsed().as_secs_f64();
    let parsed_total = parsed.load(Ordering::Relaxed);
    info!(
        blocks = parsed_total,
        part_workers,
        stream_secs = (part_stream_secs * 100.0).round() / 100.0,
        blocks_per_sec = if part_stream_secs > 0.0 {
            ((parsed_total as f64 / part_stream_secs) * 10.0).round() / 10.0
        } else {
            0.0
        },
        mb_per_sec = if part_stream_secs > 0.0 {
            (((total_bytes as f64 / (1024.0 * 1024.0)) / part_stream_secs) * 10.0).round() / 10.0
        } else {
            0.0
        },
        worker_io_cpu_ms = part_io_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_parse_cpu_ms = part_parse_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_rev_cpu_ms = part_rev_nanos.load(Ordering::Relaxed) / 1_000_000,
        worker_sink_cpu_ms = part_sink_nanos.load(Ordering::Relaxed) / 1_000_000,
        "parallel partition parse phase complete"
    );
    log_part_skew(&part_walls.lock(), part_workers);

    let t_ch_wait = std::time::Instant::now();
    let ch_finalize = if let Some(h) = ch_part_handle.take() {
        let joined = h
            .join()
            .map_err(|_| anyhow::anyhow!("ClickHouse streaming loader panicked"))??;
        info!(
            wait_ms = t_ch_wait.elapsed().as_millis() as u64,
            "ClickHouse background part loader drained remaining parallel parts"
        );
        Some(joined)
    } else {
        ch_direct_finalize.take()
    };

    if let Some((loader, profile)) = ch_finalize {
        let export = if start == 0 {
            cfg.prebuilt_utxo_export
                .as_deref()
                .map(LiveUtxoExport::Prebuilt)
        } else {
            None
        };
        run_post_load_lanes(&loader, network, profile, export)?;
    }

    progress.finish_with_message("parallel partition parse complete");
    println!("parsed {} blocks", parsed.load(Ordering::Relaxed));
    println!("missing utxos: 0");
    let skipped = orphans_skipped.load(Ordering::Relaxed);
    if skipped > 0 {
        println!("skipped {} orphaned (stale) blocks", skipped);
    }
    Ok(())
}

/// Emit one log line summarizing static-partition worker skew.
///
/// `part_walls` is `(part_id, blocks_in_part, wall_nanos)`. A high
/// `max/mean` ratio means the slowest part gates the whole parallel phase and
/// dynamic part scheduling would help; a ratio near 1.0 means LPT/static
/// partitioning is already balanced.
fn log_part_skew(part_walls: &[(u32, u64, u64)], part_workers: usize) {
    if part_walls.is_empty() {
        return;
    }
    let walls: Vec<u64> = part_walls.iter().map(|&(_, _, ns)| ns).collect();
    let total: u64 = walls.iter().sum();
    let mean = total / walls.len() as u64;
    let max = walls.iter().copied().max().unwrap_or(0);
    let min = walls.iter().copied().min().unwrap_or(0);
    let max_part = part_walls
        .iter()
        .max_by_key(|&&(_, _, ns)| ns)
        .map(|&(id, _, _)| id)
        .unwrap_or(0);
    let skew_milli = max
        .saturating_mul(1000)
        .checked_div(mean)
        .unwrap_or(0) as u32;
    info!(
        parts = walls.len(),
        part_workers,
        mean_ms = mean / 1_000_000,
        max_ms = max / 1_000_000,
        min_ms = min / 1_000_000,
        max_part,
        max_over_mean_milli = skew_milli,
        "parallel partition worker skew (max/mean; 1000 = perfectly balanced)"
    );
}

#[derive(Debug)]
enum ExportLiveUtxoErr {
    Utxo(bidx_store::UtxoError),
    Load(bidx_loader::LoadError),
}

impl From<bidx_store::UtxoError> for ExportLiveUtxoErr {
    fn from(e: bidx_store::UtxoError) -> Self {
        Self::Utxo(e)
    }
}

impl From<ExportLiveUtxoErr> for bidx_loader::LoadError {
    fn from(e: ExportLiveUtxoErr) -> Self {
        match e {
            ExportLiveUtxoErr::Load(le) => le,
            ExportLiveUtxoErr::Utxo(ue) => bidx_loader::LoadError::Client(ue.to_string()),
        }
    }
}

/// A live UTXO source for the post-load direct-export lane.
enum LiveUtxoExport<'a> {
    /// Snapshot store produced by the daemon's `dumptxoutset` + tail replay.
    Prebuilt(&'a Path),
    /// Single-store RocksDB backend.
    Single(&'a UtxoStore),
    /// Flushed sharded engine's backing store.
    Sharded(&'a ShardedUtxoEngine),
    /// Flat Robin-Hood mmap engine.
    Flat(&'a FlatUtxoEngine),
}

/// Select the direct-export lane for a UTXO backend, or `None` when the
/// backend has no complete live store (`RevResolved`).
fn live_utxo_export_for_backend(backend: &UtxoBackend) -> Option<LiveUtxoExport<'_>> {
    match backend {
        UtxoBackend::Single(store) => Some(LiveUtxoExport::Single(store.as_ref())),
        UtxoBackend::Sharded(engine) => Some(LiveUtxoExport::Sharded(engine.as_ref())),
        UtxoBackend::Flat(engine) => Some(LiveUtxoExport::Flat(engine.as_ref())),
        UtxoBackend::RevResolved => None,
    }
}

/// Execute one direct-export lane, preserving the context strings each backend
/// historically surfaced.
fn export_live_utxos_lane(
    kind: LiveUtxoExport<'_>,
    loader: &bidx_loader::ChLoader,
) -> Result<usize> {
    let t_exp = std::time::Instant::now();
    match kind {
        LiveUtxoExport::Prebuilt(path) => {
            let store = UtxoStore::open_live(path)
                .context("open prebuilt UTXO store for direct live export")?;
            let n = export_live_utxos(&store, loader)
                .context("export prebuilt live UTXOs to ClickHouse")?;
            info!(
                live_utxos = n,
                elapsed_ms = t_exp.elapsed().as_millis() as u64,
                "exported prebuilt snapshot UTXO set to ClickHouse"
            );
            Ok(n)
        }
        LiveUtxoExport::Single(store) => {
            let n = export_live_utxos(store, loader)
                .context("export live UTXOs from RocksDB to ClickHouse")?;
            info!(
                live_utxos = n,
                elapsed_ms = t_exp.elapsed().as_millis() as u64,
                "exported live UTXO snapshot to ClickHouse"
            );
            Ok(n)
        }
        LiveUtxoExport::Sharded(engine) => {
            let n = export_live_utxos(engine.backing(), loader)
                .context("export live UTXOs from ShardedUtxoEngine to ClickHouse")?;
            info!(
                live_utxos = n,
                elapsed_ms = t_exp.elapsed().as_millis() as u64,
                "exported live UTXO snapshot to ClickHouse"
            );
            Ok(n)
        }
        LiveUtxoExport::Flat(engine) => {
            let n = export_live_utxos_flat(engine, loader)
                .context("export live UTXOs from FlatUtxoEngine to ClickHouse")?;
            info!(
                live_utxos = n,
                elapsed_ms = t_exp.elapsed().as_millis() as u64,
                "exported live flat UTXO snapshot to ClickHouse"
            );
            Ok(n)
        }
    }
}

/// Run the three independent post-load lanes concurrently:
///
/// * direct live-UTXO export (when a complete store exists),
/// * Wave 1 + Wave 2 derived-index construction,
/// * fused `address_prefix` + `scripthash_map` rebuild.
///
/// The lanes touch disjoint tables. Materialized views remain disabled until
/// every lane succeeds, then [`ChLoader::recreate_materialized_views`] enables
/// live fan-out in one final step. Concurrency is bounded to these three lanes;
/// the derived lane itself keeps its `BACKFILL_CONCURRENCY` pool.
fn run_post_load_lanes(
    loader: &bidx_loader::ChLoader,
    network: bidx_core::Network,
    profile: bidx_loader::schema::IndexProfile,
    export: Option<LiveUtxoExport<'_>>,
) -> Result<(usize, usize)> {
    let t_post = std::time::Instant::now();
    let opts = bidx_loader::BulkLoadOptions {
        profile,
        skip_utxos_by_address: export.is_some(),
        // The fused lane below always rebuilds scripthash_map.
        skip_scripthash_map: true,
    };

    let (export_join, derived_join, fused_join) = std::thread::scope(|scope| {
        let export_handle = export.map(|kind| {
            scope.spawn(move || export_live_utxos_lane(kind, loader))
        });
        let derived_handle = scope.spawn(|| {
            loader
                .build_derived_indexes(opts)
                .context("finalize ClickHouse derived indexes and views")
        });
        let fused_handle = scope.spawn(|| {
            loader
                .rebuild_address_and_scripthash_par(
                    |ty, hash| bidx_serve::address::render_address(network, ty, hash),
                    bidx_serve::address::scripthash_of,
                )
                .context("rebuild address_prefix and scripthash_map")
        });
        (
            export_handle.map(|h| h.join()),
            derived_handle.join(),
            fused_handle.join(),
        )
    });

    // Preserve the historical error precedence: export, derived waves, fused
    // rebuild, then MV recreation.
    let live_utxos = match export_join {
        Some(Ok(res)) => res?,
        // coverage-exempt: a panic in a lane thread is a fatal runtime bug, not
        // a recoverable parse outcome; mirrors the consumer-thread join guards.
        Some(Err(_)) => return Err(anyhow::anyhow!("live UTXO export lane panicked")),
        None => 0,
    };
    match derived_join {
        Ok(res) => res?,
        // coverage-exempt: see above.
        Err(_) => return Err(anyhow::anyhow!("derived-index lane panicked")),
    }
    let (addr_n, sh_n) = match fused_join {
        Ok(res) => res?,
        // coverage-exempt: see above.
        Err(_) => return Err(anyhow::anyhow!("address/scripthash lane panicked")),
    };

    loader
        .recreate_materialized_views(profile)
        .context("finalize ClickHouse derived indexes and views")?;
    info!(
        live_utxos,
        address_prefix_rows = addr_n,
        scripthash_map_rows = sh_n,
        post_load_ms = t_post.elapsed().as_millis() as u64,
        "post-load lanes complete"
    );
    Ok((addr_n, sh_n))
}

/// Concurrent RocksDB range scans + ClickHouse RowBinary streams used for the
/// direct live-UTXO export. `BIDX_UTXO_EXPORT_THREADS` overrides the default;
/// `1` forces the legacy single-stream path.
fn utxo_export_workers() -> usize {
    if let Some(n) = std::env::var("BIDX_UTXO_EXPORT_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
    {
        return n.max(1);
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .clamp(1, 8)
}

/// Half-open 36-byte outpoint key range. `None` bounds are open-ended.
type UtxoKeyRange = (Option<[u8; 36]>, Option<[u8; 36]>);

/// Partition the outpoint keyspace into `workers` disjoint contiguous ranges.
///
/// Outpoint keys are `txid(32) || vout_le(4)`; the first txid byte alone gives
/// 256 roughly uniform buckets on mainnet. Adjacent prefix buckets are grouped
/// into `workers` ranges so each worker issues one sequential iterator.
fn utxo_key_ranges(workers: usize) -> Vec<UtxoKeyRange> {
    let workers = workers.clamp(1, 256);
    if workers == 1 {
        return vec![(None, None)];
    }
    let mut ranges = Vec::with_capacity(workers);
    for w in 0..workers {
        let start_byte = (w * 256 / workers) as u8;
        let end_byte = ((w + 1) * 256 / workers) as u16;
        let mut start = [0u8; 36];
        start[0] = start_byte;
        let start_key = (w > 0).then_some(start);
        let end_key = if end_byte >= 256 {
            None
        } else {
            let mut end = [0u8; 36];
            end[0] = end_byte as u8;
            Some(end)
        };
        ranges.push((start_key, end_key));
    }
    ranges
}

fn export_live_utxos(
    utxo: &UtxoStore,
    loader: &bidx_loader::ChLoader,
) -> Result<usize, bidx_loader::LoadError> {
    export_live_utxos_with_workers(utxo, loader, utxo_export_workers())
}

fn export_live_utxos_with_workers(
    utxo: &UtxoStore,
    loader: &bidx_loader::ChLoader,
    workers: usize,
) -> Result<usize, bidx_loader::LoadError> {
    if workers <= 1 {
        return loader.stream_utxos_by_address(|emit| {
            utxo.for_each_live_utxo(|txid, vout, val| {
                emit(
                    txid,
                    vout,
                    val.value_sat,
                    val.script_type,
                    val.height,
                    &val.address_hash,
                )
                .map_err(ExportLiveUtxoErr::Load)
            })
            .map(|_| ())
            .map_err(Into::into)
        });
    }

    // One truncate, then disjoint append streams. Parallelism targets the
    // ~170M-row RocksDB scan + RowBinary encode + HTTP sink bottleneck.
    loader.truncate_utxos_by_address()?;
    let ranges = utxo_key_ranges(workers);
    let range_count = ranges.len();
    let results: Vec<Result<usize, bidx_loader::LoadError>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(range_count);
        for (start, end) in ranges {
            handles.push(scope.spawn(move || {
                loader.stream_utxos_by_address_append(|emit| {
                    utxo.for_each_live_utxo_in_range(start.as_ref(), end.as_ref(), |txid, vout, val| {
                        emit(
                            txid,
                            vout,
                            val.value_sat,
                            val.script_type,
                            val.height,
                            &val.address_hash,
                        )
                        .map_err(ExportLiveUtxoErr::Load)
                    })
                    .map(|_| ())
                    .map_err(Into::into)
                })
            }));
        }
        handles
            .into_iter()
            .map(|h| match h.join() {
                Ok(res) => res,
                // coverage-exempt: a panic in an export worker is a fatal runtime
                // bug, matching the post-load lane join guards.
                Err(_) => Err(bidx_loader::LoadError::Client(
                    "parallel UTXO export worker panicked".into(),
                )),
            })
            .collect()
    });
    let mut total = 0usize;
    for res in results {
        total += res?;
    }
    tracing::info!(
        workers = range_count,
        live_utxos = total,
        "exported live UTXO snapshot via parallel key-range streams"
    );
    Ok(total)
}

fn export_live_utxos_flat(
    utxo: &FlatUtxoEngine,
    loader: &bidx_loader::ChLoader,
) -> Result<usize, bidx_loader::LoadError> {
    loader.stream_utxos_by_address(|emit| {
        utxo.for_each_live_utxo(|txid, vout, val| {
            emit(
                txid,
                vout,
                val.value_sat,
                val.script_type,
                val.height,
                &val.address_hash,
            )
            .map_err(ExportLiveUtxoErr::Load)
        })
        .map(|_| ())
        .map_err(Into::into)
    })
}

/// Default per-process bound on the number of decoded blk files held in the
/// shared LRU, used by the tests and as the fallback when no `MemoryPlan` is
/// supplied.
///
/// Each `BlkFile` is ~128 MiB in memory, so this caps the decoded-file heap at
/// ~2 GiB. Signet uses XOR-obfuscated blk files (Bitcoin Core v28), so each
/// open allocates a 128 MiB decoded `Vec<u8>`; without eviction, 12 workers
/// opening all 149 files share ~149 × 128 MiB ≈ 19 GiB. XOR decode (~150 ms per
/// 128 MiB) only runs on cache miss. Production scales this with the memory
/// ceiling (see `bidx_core::MemoryPlan::file_cache_files`), so the constant is
/// only referenced from tests.
#[cfg(test)]
pub(crate) const MAX_CACHED_FILES: usize = 16;

pub(crate) struct ThreadFileCache {
    blocks_dir: PathBuf,
    inner: Arc<CacheInner>,
}

/// Zero-copy view into a cached [`BlkFile`]'s payload for one block.
///
/// Holds the `Arc<BlkFile>` backing the `Mmap` or decoded `Vec<u8>` alongside
/// the validated `[start..end]` slice bounds, eliminating the per-block heap
/// allocation + multi-megabyte `memcpy` (`Arc::from(slice)`) across ~680 GiB of
/// mainnet block payloads.
pub(crate) struct CachedBlock {
    file: Arc<BlkFile>,
    start: usize,
    end: usize,
}

impl std::ops::Deref for CachedBlock {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        &self.file.data()[self.start..self.end]
    }
}

type InflightLoad = Arc<std::sync::OnceLock<std::result::Result<Arc<BlkFile>, String>>>;

struct CacheInner {
    /// LRU list, oldest at front, most-recently-used at back.
    lru: parking_lot::Mutex<std::collections::VecDeque<u32>>,
    map: parking_lot::RwLock<FxHashMap<u32, Arc<BlkFile>>>,
    /// Per-`file_id` singleflight table so that when 12 workers simultaneously
    /// cross into a new `blkNNNNN.dat`, only one worker reads and XOR-decodes
    /// the 128 MiB file while the others wait on its `OnceLock`.
    inflight: parking_lot::Mutex<FxHashMap<u32, InflightLoad>>,
    /// Most-recently-used `file_id` (`u32::MAX` when empty). Lets ~99.5% of
    /// sequential block hits skip locking `lru` and scanning the `VecDeque`.
    mru_file_id: AtomicU32,
    /// Optional 8-byte `xor.dat` key resolved once for `blocks_dir`.
    xor_key: Option<[u8; 8]>,
    /// Optional per-`file_id` known valid data end byte offsets from the
    /// header pass so `BlkFile::open_with_key_hint` skips re-walking records.
    file_data_end: Arc<[u64]>,
    /// Maximum resident files. A shared `AtomicUsize` so `shrink_to` (called by
    /// the consumer under memory pressure) lowers the bound for every clone —
    /// each worker holds its own `ThreadFileCache` but they share this inner.
    capacity: AtomicUsize,
    #[cfg(test)]
    opens: AtomicUsize,
}

impl Clone for ThreadFileCache {
    fn clone(&self) -> Self {
        ThreadFileCache {
            blocks_dir: self.blocks_dir.clone(),
            inner: Arc::clone(&self.inner),
        }
    }
}

impl ThreadFileCache {
    /// Convenience constructor using [`MAX_CACHED_FILES`]. Test-only because
    /// production always passes the plan's `file_cache_files` to
    /// [`ThreadFileCache::with_capacity`].
    #[cfg(test)]
    pub(crate) fn new(blocks_dir: &Path) -> Self {
        Self::with_capacity(blocks_dir, MAX_CACHED_FILES)
    }

    /// Like [`ThreadFileCache::new`] but with an explicit resident-file bound,
    /// used by unit tests that do not build a full `ChainIndex`.
    #[cfg(test)]
    pub(crate) fn with_capacity(blocks_dir: &Path, capacity: usize) -> Self {
        Self::with_capacity_and_hints(blocks_dir, capacity, &[])
    }

    /// Construct with both an explicit resident-file bound and per-`file_id`
    /// valid byte-end hints from [`bidx_core::ChainIndex::file_data_end`].
    pub(crate) fn with_capacity_and_hints(
        blocks_dir: &Path,
        capacity: usize,
        file_data_end: &[u64],
    ) -> Self {
        let capacity = capacity.max(1);
        let xor_key = read_xor_key_from_dir(blocks_dir);
        ThreadFileCache {
            blocks_dir: blocks_dir.to_path_buf(),
            inner: Arc::new(CacheInner {
                lru: parking_lot::Mutex::new(std::collections::VecDeque::with_capacity(capacity)),
                map: parking_lot::RwLock::new(FxHashMap::default()),
                inflight: parking_lot::Mutex::<FxHashMap<u32, InflightLoad>>::default(),
                mru_file_id: AtomicU32::new(u32::MAX),
                xor_key,
                file_data_end: Arc::from(file_data_end),
                capacity: AtomicUsize::new(capacity),
                #[cfg(test)]
                opens: AtomicUsize::new(0),
            }),
        }
    }

    /// Proactively evict a completed `blkNNNNN.dat` file as soon as the ordered
    /// consumer finishes applying its highest-height main-chain block.
    ///
    /// Lock order is strictly `lru` -> `map` everywhere in [`ThreadFileCache`]
    /// so concurrent worker promotions and consumer evictions can never
    /// ABBA-deadlock, and the evicted 128 MiB buffer is dropped outside both
    /// locks.
    pub(crate) fn evict_file(&self, file_id: u32) {
        let removed = {
            let mut lru = self.inner.lru.lock();
            let removed = self.inner.map.write().remove(&file_id);
            if removed.is_some() {
                lru.retain(|&id| id != file_id);
                if self.inner.mru_file_id.load(Ordering::Relaxed) == file_id {
                    self.inner.mru_file_id.store(u32::MAX, Ordering::Relaxed);
                }
            }
            removed
        };
        drop(removed);
    }

    /// Lower the resident-file bound and evict down to it. Called by the
    /// consumer under memory pressure.
    pub(crate) fn shrink_to(&self, capacity: usize) {
        let capacity = capacity.max(1);
        let cur = self.inner.capacity.load(Ordering::Relaxed);
        if capacity >= cur {
            return;
        }
        self.inner.capacity.store(capacity, Ordering::Relaxed);
        let mut evicted: Vec<Arc<BlkFile>> = Vec::new();
        {
            let mut lru = self.inner.lru.lock();
            Self::evict_excess_locked(&self.inner.map, &mut lru, capacity, &mut evicted);
        }
        drop(evicted);
    }

    /// Raise the resident-file bound back toward the planned cap once memory
    /// pressure clears. Zero immediate allocation: new `BlkFile`s are only
    /// opened on demand by parse workers.
    pub(crate) fn grow_to(&self, capacity: usize) {
        let cur = self.inner.capacity.load(Ordering::Relaxed);
        if capacity > cur {
            self.inner.capacity.store(capacity, Ordering::Relaxed);
        }
    }

    /// Number of `BlkFile`s currently resident in the shared LRU. Used by
    /// `bidx bench --trace-cache` to prove the decoded-file bound actually
    /// holds; a value above the capacity means eviction is broken.
    ///
    /// Exposed for tests: the whole point of the bound is that this never
    /// exceeds it, and an assertion on the count is the only way to catch an
    /// eviction regression that would otherwise only show up as a 19 GiB RSS
    /// spike on a long run.
    #[cfg(test)]
    pub(crate) fn resident(&self) -> usize {
        self.inner.map.read().len()
    }

    fn evict_excess_locked(
        map_lock: &parking_lot::RwLock<FxHashMap<u32, Arc<BlkFile>>>,
        lru: &mut std::collections::VecDeque<u32>,
        capacity: usize,
        evicted: &mut Vec<Arc<BlkFile>>,
    ) {
        if lru.len() <= capacity {
            return;
        }
        let mut map = map_lock.write();
        while lru.len() > capacity {
            if let Some(old) = lru.pop_front() {
                evicted.extend(map.remove(&old));
            }
        }
    }

    /// Promote an already-resident `file_id` to MRU on a cache hit.
    ///
    /// Must only be called *after* releasing `map.read()`. If `file_id` was
    /// concurrently evicted before `lru` was acquired, `position` is `None` and
    /// `lru` is left untouched so a ghost ID is never re-inserted without a
    /// matching `map` entry.
    fn touch_hit(&self, file_id: u32) {
        let capacity = self.inner.capacity.load(Ordering::Relaxed);
        let mut evicted: Vec<Arc<BlkFile>> = Vec::new();
        {
            let mut lru = self.inner.lru.lock();
            if let Some(pos) = lru.iter().position(|&id| id == file_id) {
                lru.remove(pos);
                lru.push_back(file_id);
                self.inner.mru_file_id.store(file_id, Ordering::Relaxed);
                Self::evict_excess_locked(&self.inner.map, &mut lru, capacity, &mut evicted);
            }
        }
        drop(evicted);
    }

    /// Atomically publish a newly opened `BlkFile` into `map`, record it as MRU
    /// in `lru`, and evict any overflow under a single `lru` -> `map.write()`
    /// critical section so no reader can observe `file_id` in `map` before its
    /// LRU state and capacity bound are consistent.
    fn insert_miss(&self, file_id: u32, bf: Arc<BlkFile>) {
        let capacity = self.inner.capacity.load(Ordering::Relaxed);
        let mut evicted: Vec<Arc<BlkFile>> = Vec::new();
        {
            let mut lru = self.inner.lru.lock();
            let prev = self.inner.map.write().insert(file_id, bf);
            evicted.extend(prev);
            lru.retain(|&id| id != file_id);
            lru.push_back(file_id);
            self.inner.mru_file_id.store(file_id, Ordering::Relaxed);
            Self::evict_excess_locked(&self.inner.map, &mut lru, capacity, &mut evicted);
        }
        drop(evicted);
    }

    fn get_file(&self, file_id: u32) -> Result<Arc<BlkFile>> {
        // Bind `cached` in a standalone statement so the `map.read()` guard is
        // dropped *before* entering `if let` (`touch_hit` acquires `lru` and
        // may acquire `map.write()`). In Rust 2021, a temporary in an `if let`
        // scrutinee lives for the entire `if` block, which self-deadlocked when
        // `touch` needed `map.write()` to evict an overflowed file.
        let cached = self.inner.map.read().get(&file_id).cloned();
        if let Some(bf) = cached {
            if self.inner.mru_file_id.load(Ordering::Relaxed) != file_id {
                self.touch_hit(file_id);
            }
            return Ok(bf);
        }

        let slot = {
            let mut inflight = self.inner.inflight.lock();
            Arc::clone(inflight.entry(file_id).or_default())
        };
        let res = slot.get_or_init(|| {
            #[cfg(test)]
            self.inner.opens.fetch_add(1, Ordering::Relaxed);
            let path = self.blocks_dir.join(format!("blk{:05}.dat", file_id));
            let hint = self
                .inner
                .file_data_end
                .get(file_id as usize)
                .copied()
                .filter(|&n| n > 0);
            let bf = Arc::new(
                BlkFile::open_with_key_hint(&path, file_id, self.inner.xor_key, hint)
                    .map_err(|e| e.to_string())?,
            );
            self.insert_miss(file_id, Arc::clone(&bf));
            Ok(bf)
        });
        self.inner.inflight.lock().remove(&file_id);
        match res {
            Ok(bf) => Ok(Arc::clone(bf)),
            Err(msg) => anyhow::bail!("{msg}"),
        }
    }

    pub(crate) fn block_bytes(&self, loc: &bidx_core::BlockLocation) -> Result<CachedBlock> {
        let file = self.get_file(loc.file_id)?;
        let (start, end) = file.block_range(loc)?;
        Ok(CachedBlock { file, start, end })
    }
}

/// Shared LRU of open rev-file handles.
type RevFileLru =
    Arc<parking_lot::Mutex<(std::collections::VecDeque<u32>, FxHashMap<u32, Arc<RevFile>>)>>;

/// Thread-safe shared LRU cache of opened [`RevFile`] instances (`revNNNNN.dat`)
/// for parallel spend resolution when `--use-rev-files` is enabled (Project 5).
///
/// Like [`ThreadFileCache`], its resident-file bound is a shared `AtomicUsize`
/// so the parallel partition coordinator can shrink it under memory pressure
/// and grow it back after headroom returns. Previously the bound was a plain
/// `usize`, so the only memory lever the rev path had was the hard watchdog
/// abort — which fired at the same point RocksDB would have segfaulted.
#[derive(Clone)]
pub(crate) struct ThreadRevCache {
    blocks_dir: PathBuf,
    xor_key: Option<[u8; 8]>,
    capacity: Arc<AtomicUsize>,
    inner: RevFileLru,
}

impl ThreadRevCache {
    pub(crate) fn new(blocks_dir: &Path, capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let xor_key = read_xor_key_from_dir(blocks_dir);
        Self {
            blocks_dir: blocks_dir.to_path_buf(),
            xor_key,
            capacity: Arc::new(AtomicUsize::new(capacity)),
            inner: Arc::new(parking_lot::Mutex::new((
                std::collections::VecDeque::with_capacity(capacity),
                FxHashMap::default(),
            ))),
        }
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    /// Lower the resident-file bound and evict down to it.
    pub(crate) fn shrink_to(&self, capacity: usize) {
        let capacity = capacity.max(1);
        let cur = self.capacity.load(Ordering::Relaxed);
        if capacity >= cur {
            return;
        }
        self.capacity.store(capacity, Ordering::Relaxed);
        let mut evicted = Vec::new();
        {
            let mut g = self.inner.lock();
            while g.0.len() > capacity {
                if let Some(old_id) = g.0.pop_front() {
                    evicted.extend(g.1.remove(&old_id));
                }
            }
        }
        drop(evicted);
    }

    /// Raise the resident-file bound back toward the planned cap.
    pub(crate) fn grow_to(&self, capacity: usize) {
        let cur = self.capacity.load(Ordering::Relaxed);
        if capacity > cur {
            self.capacity.store(capacity, Ordering::Relaxed);
        }
    }

    pub(crate) fn evict_file(&self, file_id: u32) {
        let removed = {
            let mut g = self.inner.lock();
            g.0.retain(|&id| id != file_id);
            g.1.remove(&file_id)
        };
        drop(removed);
    }

    pub(crate) fn get_file(&self, file_id: u32) -> Result<Arc<RevFile>> {
        {
            let g = self.inner.lock();
            if let Some(rf) = g.1.get(&file_id) {
                return Ok(Arc::clone(rf));
            }
        }
        let rf = Arc::new(RevFile::open_in_dir(
            &self.blocks_dir,
            file_id,
            self.xor_key,
        )?);
        let mut evicted = Vec::new();
        {
            let mut g = self.inner.lock();
            if let Some(existing) = g.1.get(&file_id) {
                return Ok(Arc::clone(existing));
            }
            let capacity = self.capacity.load(Ordering::Relaxed);
            while g.0.len() >= capacity {
                if let Some(old_id) = g.0.pop_front() {
                    evicted.extend(g.1.remove(&old_id));
                }
            }
            g.0.push_back(file_id);
            g.1.insert(file_id, Arc::clone(&rf));
        }
        drop(evicted);
        Ok(rf)
    }
}

/// Sets an `AtomicBool` to `true` on drop (both normal return and unwind) so
/// parked sibling workers in [`wait_for_consumer`] always wake on early abort.
pub(crate) struct DoneGuard<'a>(pub(crate) &'a std::sync::atomic::AtomicBool);

impl Drop for DoneGuard<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Error marker returned when a parse worker exits early solely because the
/// ordered consumer (or another worker) already aborted and set `consumer_done`
/// or dropped `rx`. Callers joining both sides use [`is_secondary_worker_abort`]
/// so a sibling wakeup never masks the primary root-cause error.
#[derive(Debug)]
pub(crate) struct SecondaryWorkerAbort(pub(crate) &'static str);

impl std::fmt::Display for SecondaryWorkerAbort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SecondaryWorkerAbort {}

pub(crate) fn is_secondary_worker_abort(err: &anyhow::Error) -> bool {
    err.downcast_ref::<SecondaryWorkerAbort>().is_some()
}

/// Record a worker failure into `slot` while ensuring a primary root-cause
/// worker error (e.g. a corrupt block or `BlkFile` I/O error) is never
/// overwritten by a sibling worker's secondary wakeup abort, and CAN overwrite
/// an earlier secondary abort if two workers raced.
pub(crate) fn record_worker_error(
    slot: &parking_lot::Mutex<Option<anyhow::Error>>,
    consumer_done: &std::sync::atomic::AtomicBool,
    err: anyhow::Error,
) {
    consumer_done.store(true, Ordering::Relaxed);
    let mut guard = slot.lock();
    match &*guard {
        None => {
            *guard = Some(err);
        }
        Some(existing)
            if is_secondary_worker_abort(existing) && !is_secondary_worker_abort(&err) =>
        {
            *guard = Some(err);
        }
        Some(_) => {}
    }
}

/// Prefer a primary worker error over a secondary wakeup abort, and prefer the
/// consumer's root-cause error whenever the worker pool only exited because the
/// consumer stopped (`SecondaryWorkerAbort`).
pub(crate) fn resolve_pipeline_error(
    worker_err: Option<anyhow::Error>,
    consumer_err: Option<anyhow::Error>,
) -> Option<anyhow::Error> {
    match (worker_err, consumer_err) {
        (None, None) => None,
        (Some(w), None) => Some(w),
        (None, Some(c)) => Some(c),
        (Some(w), Some(c)) => {
            if is_secondary_worker_abort(&w) {
                Some(c)
            } else {
                Some(w)
            }
        }
    }
}

/// Park a parse worker when its assigned `height` runs more than
/// `reorder_high` blocks ahead of `next_height` (or when the consumer's
/// reorder buffer is already above `reorder_high`).
///
/// The worker holding `next_height` itself is always exempt (`height ==
/// next_height` short-circuits), keeping the pipeline deadlock-free while
/// bounding in-flight `FullBlock`s across workers, channel, and reorder buffer
/// combined. Also exits immediately when `consumer_done` is set so a mid-run
/// consumer or worker abort never leaves sibling workers parked forever.
pub(crate) fn wait_for_consumer(
    height: u32,
    reorder_high: usize,
    next_height: &AtomicU32,
    reorder_depth: &AtomicUsize,
    watchdog: &crate::bench::OomWatchdog,
    consumer_done: &std::sync::atomic::AtomicBool,
) -> Result<()> {
    while (height.saturating_sub(next_height.load(Ordering::Relaxed)) as usize > reorder_high
        || reorder_depth.load(Ordering::Relaxed) > reorder_high)
        && next_height.load(Ordering::Relaxed) != height
    {
        if watchdog.is_tripped() {
            return Err(watchdog.tripped_error());
        }
        if consumer_done.load(Ordering::Relaxed) {
            return Err(SecondaryWorkerAbort("pipeline aborted while waiting on consumer").into());
        }
        std::thread::sleep(std::time::Duration::from_micros(50));
    }
    Ok(())
}

/// Send a [`WorkItem`] to the ordered consumer, surfacing the RSS watchdog's
/// error rather than a generic `"consumer dropped"` if the consumer aborted on
/// an over-limit trip.
pub(crate) fn send_work_item(
    tx: &crossbeam_channel::Sender<WorkItem>,
    item: WorkItem,
    watchdog: &crate::bench::OomWatchdog,
) -> Result<()> {
    tx.send(item).map_err(|_| {
        if watchdog.is_tripped() {
            watchdog.tripped_error()
        } else {
            SecondaryWorkerAbort("consumer dropped").into()
        }
    })
}

/// Minimum interval between consecutive cache-shedding steps during a single
/// sustained pressure episode. Spans ten 200 ms watchdog polls so `VmRSS`
/// reflects the previous step's `mremap` / `malloc_trim` before deciding
/// whether a further step is required.
pub(crate) const PRESSURE_RELIEF_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(2);

/// Sustained low-RSS / host-headroom dwell interval required before taking
/// each gradual cache-recovery step (`+25%`), preventing sawtooth oscillation
/// across RocksDB flush/compaction waves.
pub(crate) const PRESSURE_GROW_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(10);

/// Cache-bearing UTXO backends the adaptive memory controller can shrink.
///
/// The default `bidx run` path uses [`UtxoBackend::Sharded`], whose 64
/// shard caches own the bulk write-back RAM budget. Before this trait existed,
/// `PressureState` only saw the backing `UtxoStore` (whose recent cache is
/// disabled), so "shedding cache memory" left several GiB pinned in shard
/// caches and the watchdog aborted a healthy run at the hard ceiling.
pub(crate) trait PressureRelief {
    /// Shed cache capacity down to `num/denom` of the current budget, returning
    /// the bytes of capacity removed.
    fn relieve_fraction(&self, num: usize, denom: usize) -> Result<usize>;
    /// Restore previously shed capacity, bounded by `max_add_bytes`.
    fn reclaim_capacity(&self, max_add_bytes: usize) -> usize;
}

impl PressureRelief for UtxoStore {
    fn relieve_fraction(&self, num: usize, denom: usize) -> Result<usize> {
        Ok(self.relieve_pressure_fraction(num, denom)?)
    }
    fn reclaim_capacity(&self, max_add_bytes: usize) -> usize {
        self.reclaim_headroom(max_add_bytes)
    }
}

impl PressureRelief for ShardedUtxoEngine {
    fn relieve_fraction(&self, num: usize, denom: usize) -> Result<usize> {
        Ok(self.relieve_pressure(num, denom)?)
    }
    fn reclaim_capacity(&self, max_add_bytes: usize) -> usize {
        self.reclaim_headroom(max_add_bytes)
    }
}

/// Bidirectional adaptive memory controller shared by `consume_ordered` and
/// `bench::bench_consume`.
///
/// 1. **Under soft pressure (`pressured == true`):**
///    - **Gentle Stage 0 (first rising edge):** shrinks only the decoded
///      `ThreadFileCache` LRU and calls `bidx_core::trim_allocator()` to return
///      idle glibc/C++ thread-arena pages back to Linux *without* touching
///      `RecentUtxoCache` or RocksDB's `HyperClockCache` (avoiding transient
///      dirty-UTXO memtable flushes and L6 data-block thrashing on brief
///      compaction spikes).
///    - **Sustained pressure (if `VmRSS` stays pressured across
///      [`PRESSURE_RELIEF_COOLDOWN`], or `file_cache_bound` is already at its
///      `1`-file floor):** trims the UTXO caches by 25% every cooldown step
///      until RSS recovers or all caches hit their floors.
///    - **Emergency band (`rss > emergency_kb`):** skips the cooldown and
///      sheds 50% per step. A burst this close to the hard ceiling cannot be
///      outrun by 25% steps 2 s apart.
/// 2. **Under sustained headroom (`!pressured && headroom_bytes > 0`):** after
///    [`PRESSURE_GROW_COOLDOWN`] of continuous low RSS + free host RAM, steps
///    previously shed caches back up by 25% (capped by `headroom_bytes` and the
///    initial planned caps) so a transient memory spike never strands the
///    machine below planned capacity.
pub(crate) struct PressureState {
    last_relief: Option<std::time::Instant>,
    headroom_since: Option<std::time::Instant>,
    gentle_step_taken: bool,
    pub(crate) file_cache_bound: usize,
    file_cache_max: usize,
    rev_cache_bound: usize,
    rev_cache_max: usize,
}

impl PressureState {
    pub(crate) fn new(file_cache_start: usize) -> Self {
        Self::with_rev_cache(file_cache_start, 1)
    }

    pub(crate) fn with_rev_cache(file_cache_start: usize, rev_cache_start: usize) -> Self {
        let cap = file_cache_start.max(1);
        let rev_cap = rev_cache_start.max(1);
        Self {
            last_relief: None,
            headroom_since: None,
            gentle_step_taken: false,
            file_cache_bound: cap,
            file_cache_max: cap,
            rev_cache_bound: rev_cap,
            rev_cache_max: rev_cap,
        }
    }

    pub(crate) fn poll(
        &mut self,
        pressured: bool,
        headroom_bytes: usize,
        emergency_kb: u64,
        now: std::time::Instant,
        utxo: Option<&dyn PressureRelief>,
        file_cache: &ThreadFileCache,
    ) -> Result<usize> {
        self.poll_with_rev(pressured, headroom_bytes, emergency_kb, now, utxo, file_cache, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn poll_with_rev(
        &mut self,
        pressured: bool,
        headroom_bytes: usize,
        emergency_kb: u64,
        now: std::time::Instant,
        utxo: Option<&dyn PressureRelief>,
        file_cache: &ThreadFileCache,
        rev_cache: Option<&ThreadRevCache>,
    ) -> Result<usize> {
        if !pressured {
            self.last_relief = None;
            self.gentle_step_taken = false;
            if headroom_bytes == 0 {
                self.headroom_since = None;
                return Ok(0);
            }
            let since = *self.headroom_since.get_or_insert(now);
            if now.saturating_duration_since(since) < PRESSURE_GROW_COOLDOWN {
                return Ok(0);
            }
            self.headroom_since = Some(now);
            let mut grown = 0usize;
            if let Some(u) = utxo {
                grown += u.reclaim_capacity(headroom_bytes);
            }
            let file_step_bytes = (bidx_core::mem::DECODED_FILE_KB as usize) << 10;
            // `spent` tracks all growth (UTXO + file LRUs) against the same
            // headroom snapshot; `grown` remains the UTXO-only byte count used
            // by the caller and telemetry.
            let mut spent = grown;
            let mut grew_files = false;
            if self.file_cache_bound < self.file_cache_max
                && headroom_bytes.saturating_sub(spent) >= file_step_bytes
            {
                let next_bound = (self.file_cache_bound + 1).min(self.file_cache_max);
                file_cache.grow_to(next_bound);
                self.file_cache_bound = next_bound;
                spent = spent.saturating_add(file_step_bytes);
                grew_files = true;
            }
            if let Some(rc) = rev_cache {
                if self.rev_cache_bound < self.rev_cache_max
                    && headroom_bytes.saturating_sub(spent) >= file_step_bytes
                {
                    let next_bound = (self.rev_cache_bound + 1).min(self.rev_cache_max);
                    rc.grow_to(next_bound);
                    self.rev_cache_bound = next_bound;
                    grew_files = true;
                }
            }
            if grown > 0 || grew_files {
                // coverage-exempt: the `tracing::info!` field expressions are only
                // evaluated when a subscriber is installed; the unit tests run
                // without one, so only the macro's target line is instrumented.
                tracing::info!(
                    grown_mb = grown / (1 << 20),
                    file_cache_files = self.file_cache_bound,
                    "watchdog: sustained RAM headroom; restoring cache capacity"
                );
            }
            return Ok(0);
        }

        self.headroom_since = None;
        // Emergency band: one compaction burst from the hard ceiling. Skip the
        // normal cooldown and shed 50% per step — 25% steps 2 s apart cannot
        // outrun an Ordinals-era spike, which is how the 839000 run died.
        let emergency = emergency_kb > 0
            && crate::bench::metrics::ResourceSample::now().rss_kb > emergency_kb;
        if !emergency {
            if let Some(prev) = self.last_relief {
                if now.saturating_duration_since(prev) < PRESSURE_RELIEF_COOLDOWN {
                    return Ok(0);
                }
            }
        }
        self.last_relief = Some(now);

        let (num, denom) = if emergency {
            (1usize, 2usize)
        } else {
            use bidx_core::mem::{SHED_DENOM, SHED_NUM};
            (SHED_NUM, SHED_DENOM)
        };
        let next_bound = {
            if self.file_cache_bound > 1 {
                (self.file_cache_bound * num / denom)
                    .min(self.file_cache_bound - 1)
                    .max(1)
            } else {
                1
            }
        };
        let shrank_files = next_bound < self.file_cache_bound;
        if shrank_files {
            file_cache.shrink_to(next_bound);
            self.file_cache_bound = next_bound;
        }
        // Only track the rev bound when a rev cache is actually supplied. The
        // non-rev `poll` path passes `None`; shrinking the bookkeeping there
        // would make a later-attached rev cache look pre-shrunk and skip
        // relief it still needs.
        let shrank_rev = if let Some(rc) = rev_cache {
            let next_rev = if self.rev_cache_bound > 1 {
                (self.rev_cache_bound * num / denom)
                    .min(self.rev_cache_bound - 1)
                    .max(1)
            } else {
                1
            };
            let shrank = next_rev < self.rev_cache_bound;
            if shrank {
                rc.shrink_to(next_rev);
                self.rev_cache_bound = next_rev;
            }
            shrank
        } else {
            false
        };

        // Stage 0: on the first rising edge when a file bound can shrink, try
        // shrinking the decoded blk/rev LRUs + `malloc_trim(0)` first before
        // evicting dirty UTXOs or dropping warm L6 SST blocks. Never taken in
        // the emergency band — there the cache shrink is the point.
        if !emergency && !self.gentle_step_taken && (shrank_files || shrank_rev) {
            self.gentle_step_taken = true;
            bidx_core::trim_allocator();
            // coverage-exempt: `tracing::warn!` fields only evaluate with a subscriber.
            tracing::warn!(
                file_cache_files = self.file_cache_bound,
                rev_cache_files = self.rev_cache_bound,
                "watchdog: RSS crossed soft threshold; trimmed allocator and file caches first"
            );
            return Ok(0);
        }
        self.gentle_step_taken = true;

        let mut freed = 0;
        if let Some(u) = utxo {
            freed += u
                .relieve_fraction(num, denom)
                .context("flush UTXO cache during memory pressure relief")?;
        }
        if (shrank_files || shrank_rev) && freed == 0 {
            bidx_core::trim_allocator();
        }
        if freed > 0 || shrank_files || shrank_rev {
            // coverage-exempt: the `tracing::warn!` field expressions are only
            // evaluated when a subscriber is installed; the unit tests run
            // without one, so only the macro's target line is instrumented.
            tracing::warn!(
                freed_mb = freed / (1 << 20),
                file_cache_files = self.file_cache_bound,
                rev_cache_files = self.rev_cache_bound,
                emergency,
                "watchdog: RSS over soft threshold; shedding cache memory"
            );
        }
        Ok(freed)
    }
}

/// Sink destination for `consume_ordered`: either local Parquet part files
/// (optionally streamed to ClickHouse per closed part) or direct `RowBinary`
/// pipes into ClickHouse (`--direct-clickhouse`).
#[allow(clippy::large_enum_variant)]
enum SinkBackend {
    Parquet {
        out_dir: PathBuf,
        blocks_per_part: u32,
        start_part: u32,
        sink_cfg: SinkConfig,
        part_tx: Option<Sender<u32>>,
    },
    DirectCh(bidx_loader::live_insert::LiveChWriter),
}

/// Resolve all non-coinbase inputs (`spent_*`) and `fee` on `block` using its
/// sibling `revNNNNN.dat` undo record, verifying Bitcoin Core's 32-byte
/// `SHA256d(prev_block_hash || CBlockUndo)` checksum first.
pub(crate) fn resolve_block_from_rev(
    height: u32,
    prev_hash: &bidx_core::Hash32,
    block: &mut FullBlock,
    rev_cache: &ThreadRevCache,
    rev_index: &[Option<RevRecordLoc>],
) -> Result<()> {
    if block.txs.len() <= 1 {
        block.block_row.total_fee = 0;
        return Ok(());
    }
    let Some(loc) = rev_index.get(height as usize).and_then(|o| *o) else {
        anyhow::bail!(
            "missing rev*.dat undo record for non-empty block at height {height} \
             (cannot resolve inputs with --use-rev-files)"
        );
    };
    let rf = rev_cache.get_file(loc.file_id)?;
    let (undo_bytes, checksum) = rf.undo_slice(&loc)?;
    if !RevFile::verify_checksum(prev_hash, undo_bytes, &checksum) {
        anyhow::bail!(
            "rev{:05}.dat checksum mismatch at height {height} (offset {})",
            loc.file_id,
            loc.data_offset
        );
    }
    apply_rev_undo_to_block(block, undo_bytes)
        .with_context(|| format!("apply rev*.dat undo at height {height}"))
}

/// Receives out-of-order parsed blocks, buffers until contiguous heights
/// arrive, applies UTXO changes in 16-block lookahead windows, and hands each
/// enriched block to a dedicated sink thread (Parquet or direct ClickHouse).
///
/// Test-only convenience wrapper; production uses [`consume_ordered_metered`]
/// so workers and the consumer share the caller's in-flight byte permits.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn consume_ordered(
    rx: Receiver<WorkItem>,
    start: u32,
    end: u32,
    sink_backend: SinkBackend,
    utxo_backend: &UtxoBackend,
    progress: &ProgressBar,
    parsed: Option<&AtomicU64>,
    missing_utxos: &AtomicU64,
    recorder: &DiskRecorder,
    reorder_depth: &AtomicUsize,
    next_height: &AtomicU32,
    watchdog: Option<&crate::bench::OomWatchdog>,
    file_cache: &ThreadFileCache,
    rev_cache: Option<&ThreadRevCache>,
    file_cache_start: usize,
    chain_index: Option<&bidx_core::ChainIndex>,
    block_recycle_tx: Option<Sender<FullBlock>>,
    stats_interval: u32,
) -> Result<()> {
    let permits = new_inflight_permits();
    consume_ordered_metered(
        rx,
        start,
        end,
        sink_backend,
        utxo_backend,
        progress,
        parsed,
        missing_utxos,
        recorder,
        reorder_depth,
        next_height,
        watchdog,
        file_cache,
        rev_cache,
        file_cache_start,
        chain_index,
        block_recycle_tx,
        stats_interval,
        &permits,
    )
}

/// [`consume_ordered`] with the caller's in-flight byte-permit map. `run_parse`
/// uses this so workers and the consumer share reservations; tests and `bidx
/// bench` use the wrapper above, which creates a private map.
#[allow(clippy::too_many_arguments)]
fn consume_ordered_metered(
    rx: Receiver<WorkItem>,
    start: u32,
    end: u32,
    sink_backend: SinkBackend,
    utxo_backend: &UtxoBackend,
    progress: &ProgressBar,
    parsed: Option<&AtomicU64>,
    missing_utxos: &AtomicU64,
    recorder: &DiskRecorder,
    reorder_depth: &AtomicUsize,
    next_height: &AtomicU32,
    watchdog: Option<&crate::bench::OomWatchdog>,
    file_cache: &ThreadFileCache,
    rev_cache: Option<&ThreadRevCache>,
    file_cache_start: usize,
    chain_index: Option<&bidx_core::ChainIndex>,
    block_recycle_tx: Option<Sender<FullBlock>>,
    stats_interval: u32,
    inflight_permits: &InflightPermits,
) -> Result<()> {
    let mut buffer: BTreeMap<u32, FullBlock> = BTreeMap::new();
    let mut skipped_queue: std::collections::BTreeSet<u32> = std::collections::BTreeSet::new();
    let mut next = start;
    next_height.store(next, Ordering::Relaxed);
    let mut pressure = PressureState::new(file_cache_start);
    let mut interval_stats = IntervalStatsTracker::new(start, stats_interval);
    let sink_nanos = Arc::new(AtomicU64::new(0));
    let mut prev_sink_nanos = 0u64;

    let (sink_tx, sink_rx) = bounded::<SinkMsg>(SINK_CHANNEL_DEPTH);
    let sink_nanos_bg = Arc::clone(&sink_nanos);
    let sink_handle = std::thread::spawn(move || -> Result<()> {
        match sink_backend {
            SinkBackend::Parquet {
                out_dir,
                blocks_per_part,
                start_part,
                sink_cfg,
                part_tx,
            } => sink_thread_main(
                sink_rx,
                &out_dir,
                blocks_per_part,
                start_part,
                sink_cfg,
                part_tx,
                block_recycle_tx,
                &sink_nanos_bg,
            ),
            SinkBackend::DirectCh(writer) => {
                direct_sink_thread_main(sink_rx, writer, block_recycle_tx, &sink_nanos_bg)
            }
        }
    });

    let mut window: Vec<(u32, FullBlock)> = Vec::with_capacity(DEFAULT_UTXO_WINDOW_BLOCKS);
    let t_consumer = std::time::Instant::now();
    let mut rx_wait_nanos = 0u64;
    let mut apply_total_nanos = 0u64;
    let mut sink_send_nanos = 0u64;
    let mut windows_applied = 0u64;
    let mut blocks_applied = 0u64;

    'consume: loop {
        let t_rx = std::time::Instant::now();
        let Ok(first_item) = rx.recv() else {
            break;
        };
        rx_wait_nanos += t_rx.elapsed().as_nanos() as u64;
        let mut cur = Some(first_item);
        while let Some(item) = cur.take() {
            match item {
                WorkItem::Block { height, block } => {
                    buffer.insert(height, block);
                    reorder_depth.fetch_add(1, Ordering::Relaxed);
                }
                WorkItem::Skipped { height } => {
                    skipped_queue.insert(height);
                }
            }
            // Drain any additional parsed blocks already queued in the channel
            // before forming the UTXO window so `apply_window_in_place` runs on
            // full contiguous windows instead of 1-block wakes.
            if buffer.len() < DEFAULT_UTXO_WINDOW_BLOCKS * 2 {
                cur = rx.try_recv().ok();
            }
        }

        loop {
            while skipped_queue.remove(&next) {
                tracing::info!(height = next, "skipping orphan block");
                let skipped_bytes = chain_index.map_or(0, |idx| idx.block_data_bytes(next));
                progress.inc(skipped_bytes);
                let _ = recorder.on_block_applied(next)?;
                next += 1;
                next_height.store(next, Ordering::Relaxed);
                if next >= end {
                    break 'consume;
                }
            }

            window.clear();
            while window.len() < DEFAULT_UTXO_WINDOW_BLOCKS && (next + window.len() as u32) < end {
                let target_h = next + window.len() as u32;
                if let Some(block) = buffer.remove(&target_h) {
                    window.push((target_h, block));
                    continue;
                }
                if skipped_queue.contains(&target_h) {
                    break;
                }
                // Anti-starvation coalesce: if we already have at least one
                // block in `window` (or are waiting for `target_h` while
                // out-of-order higher blocks sit in `buffer`), wait briefly on
                // `rx` so straggler parse workers can complete the contiguous
                // 64-block batch instead of prematurely dispatching partial
                // windows.
                if window.is_empty() && buffer.is_empty() {
                    break;
                }
                let t_coal = std::time::Instant::now();
                let coal_res = rx.recv_timeout(WINDOW_COALESCE_WAIT);
                rx_wait_nanos += t_coal.elapsed().as_nanos() as u64;
                match coal_res {
                    Ok(WorkItem::Block { height, block }) => {
                        buffer.insert(height, block);
                        reorder_depth.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(WorkItem::Skipped { height }) => {
                        skipped_queue.insert(height);
                    }
                    Err(_) => break,
                }
            }
            if window.is_empty() {
                break;
            }

            if let Some(w) = watchdog {
                pressure.poll(
                    w.is_pressured(),
                    w.headroom_bytes(),
                    w.emergency_rss_kb(),
                    std::time::Instant::now(),
                    utxo_backend.as_pressure_relief(),
                    file_cache,
                )?;
                if w.is_tripped() {
                    return Err(w.tripped_error());
                }
            }

            let drained_n = window.len();
            reorder_depth.fetch_sub(drained_n, Ordering::Relaxed);

            if let Some(idx) = chain_index {
                for &(h, _) in &window {
                    let loc = &idx.by_height[h as usize];
                    if idx.is_last_height_in_file(h, loc.file_id) {
                        file_cache.evict_file(loc.file_id);
                        if let Some(rc) = rev_cache {
                            rc.evict_file(loc.file_id);
                        }
                    }
                }
            }

            let t_apply = std::time::Instant::now();
            let stats = utxo_backend.apply_window(&mut window)?;
            let apply_dt = t_apply.elapsed().as_nanos() as u64;
            apply_total_nanos += apply_dt;
            windows_applied += 1;
            blocks_applied += drained_n as u64;
            interval_stats.record_apply(&stats, apply_dt);
            missing_utxos.fetch_add(stats.missing, Ordering::Relaxed);
            if let Some(p) = parsed {
                p.fetch_add(drained_n as u64, Ordering::Relaxed);
            }

            let mut window_bytes = 0u64;
            let t_send = std::time::Instant::now();
            for (h, block) in window.drain(..) {
                window_bytes += block.block_row.size as u64;
                if sink_tx.send(SinkMsg::Block { block }).is_err() {
                    return Err(reap_dead_sink(sink_handle));
                }
                let _ = recorder.on_block_applied(h)?;
                // The block is now owned by the sink; release its in-flight
                // byte reservation so workers can admit more parse work.
                inflight_permits.lock().remove(&h);
                next = h + 1;
                next_height.store(next, Ordering::Relaxed);
            }
            sink_send_nanos += t_send.elapsed().as_nanos() as u64;
            progress.inc(window_bytes);
            progress.set_message(format!("h={}/{end}", next.saturating_sub(1)));
            let cur_sink_ns = sink_nanos.load(Ordering::Relaxed);
            let sink_delta = cur_sink_ns.saturating_sub(prev_sink_nanos);
            prev_sink_nanos = cur_sink_ns;
            interval_stats.record_blocks(drained_n as u64, sink_delta);
            interval_stats.maybe_emit_gauge(next, utxo_backend.quick_gauge(), progress);
            if next >= end {
                break 'consume;
            }
        }
    }

    let _ = sink_tx.send(SinkMsg::Finish);
    drop(sink_tx);
    let t_sink_drain = std::time::Instant::now();
    let sink_res = sink_handle
        .join()
        // coverage-exempt: sink only returns Err by panicking (not in fixtures)
        .unwrap_or_else(|_| Err(anyhow::anyhow!("sink thread panicked")));
    let sink_drain_ms = t_sink_drain.elapsed().as_millis() as u64;
    let avg_win_blocks = if windows_applied > 0 {
        ((blocks_applied as f64 / windows_applied as f64) * 10.0).round() / 10.0
    } else {
        0.0
    };
    // coverage-exempt: `tracing::info!` field expressions evaluate only when a subscriber is active.
    info!(
        windows = windows_applied,
        blocks = blocks_applied,
        avg_window_blocks = avg_win_blocks,
        consumer_wall_ms = t_consumer.elapsed().as_millis() as u64,
        rx_wait_ms = rx_wait_nanos / 1_000_000,
        apply_ms = apply_total_nanos / 1_000_000,
        sink_backpressure_ms = sink_send_nanos / 1_000_000,
        sink_bg_cpu_ms = sink_nanos.load(Ordering::Relaxed) / 1_000_000,
        sink_final_drain_ms = sink_drain_ms,
        "ordered consumer finished"
    );

    if next < end {
        sink_res?;
        anyhow::bail!("channel closed early: stopped at height {next}, expected {end}");
    }
    sink_res
}

// coverage-exempt: only reached if the background sink thread died mid-run on an I/O or pipe fault.
fn reap_dead_sink(sink_handle: std::thread::JoinHandle<Result<()>>) -> anyhow::Error {
    let e = sink_handle
        .join()
        .unwrap_or_else(|_| Err(anyhow::anyhow!("sink thread panicked")));
    e.unwrap_err().context("sink thread failed")
}

/// A message from the ordered consumer to the sink thread.
#[allow(clippy::large_enum_variant)]
enum SinkMsg {
    /// An enriched block (fees filled, total_fee set, inputs enriched with spent_*).
    Block { block: FullBlock },
    /// Flush the open part and stop.
    Finish,
}

#[inline]
fn recycle_buffers(mut block: FullBlock, block_recycle_tx: Option<&Sender<FullBlock>>) {
    if let Some(btx) = block_recycle_tx {
        block.clear_keep_capacity();
        let _ = btx.try_send(block);
    }
}

/// The Parquet sink thread body: owns the `ParquetSink`, rotates part files by
/// height, writes every row kind for each block via concrete SoA column
/// builders, recycles `FullBlock` buffers, and notifies the optional ClickHouse
/// streaming loader as each part closes.
#[allow(clippy::too_many_arguments)]
fn sink_thread_main(
    rx: Receiver<SinkMsg>,
    out_dir: &Path,
    blocks_per_part: u32,
    start_part: u32,
    sink_cfg: SinkConfig,
    part_tx: Option<Sender<u32>>,
    block_recycle_tx: Option<Sender<FullBlock>>,
    sink_nanos: &AtomicU64,
) -> Result<()> {
    let mut part_id = start_part;
    let mut sink = ParquetSink::create(out_dir, part_id, sink_cfg)?;
    while let Ok(msg) = rx.recv() {
        match msg {
            SinkMsg::Block { block } => {
                let t0 = std::time::Instant::now();
                // Rotate part file at boundaries.
                let wanted_part = block.block_row.height / blocks_per_part;
                if wanted_part != part_id {
                    sink.finish()?;
                    if let Some(ref tx) = part_tx {
                        tx.send(part_id).map_err(|_| {
                            anyhow::anyhow!("ClickHouse streaming loader stopped early")
                        })?;
                    }
                    part_id = wanted_part;
                    sink = ParquetSink::create(out_dir, part_id, sink_cfg)?;
                }
                sink.push_block_rows(
                    &block.block_row,
                    &block.txs,
                    &block.inputs,
                    &block.outputs,
                    &block.witnesses,
                )?;
                sink_nanos.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
                recycle_buffers(block, block_recycle_tx.as_ref());
            }
            SinkMsg::Finish => break,
        }
    }
    sink.finish()?;
    if let Some(ref tx) = part_tx {
        tx.send(part_id)
            .map_err(|_| anyhow::anyhow!("ClickHouse streaming loader stopped early"))?;
    }
    Ok(())
}

/// Direct ClickHouse `RowBinary` sink thread body (`--direct-clickhouse`):
/// streams base-entity rows into 8 MiB-buffered `clickhouse-client` pipes with
/// zero Parquet intermediate I/O and recycles `FullBlock` buffers back to
/// workers.
fn direct_sink_thread_main(
    rx: Receiver<SinkMsg>,
    mut writer: bidx_loader::live_insert::LiveChWriter,
    block_recycle_tx: Option<Sender<FullBlock>>,
    sink_nanos: &AtomicU64,
) -> Result<()> {
    while let Ok(msg) = rx.recv() {
        match msg {
            SinkMsg::Block { block } => {
                let t0 = std::time::Instant::now();
                writer.write_block(&block.block_row);
                for r in &block.txs {
                    writer.write_tx(r);
                }
                for r in &block.inputs {
                    writer.write_input(r);
                }
                for r in &block.outputs {
                    writer.write_output(r);
                }
                for r in &block.witnesses {
                    writer.write_witness(r);
                }
                writer
                    .flush_if_needed()
                    .context("ClickHouse direct RowBinary write failed")?;
                sink_nanos.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
                recycle_buffers(block, block_recycle_tx.as_ref());
            }
            SinkMsg::Finish => break,
        }
    }
    writer
        .finish()
        .context("ClickHouse direct RowBinary finish failed")
}

/// Debug helper: parse a single block and print its rows as JSON.
pub fn inspect_block(blocks_dir: &Path, height: u32) -> Result<()> {
    let (index, _) = bidx_parser::build_chain_index(blocks_dir)?;
    let loc = index
        .by_height
        .get(height as usize)
        .context("height out of range")?;
    let path = blocks_dir.join(format!("blk{:05}.dat", loc.file_id));
    let bf = BlkFile::open(&path, loc.file_id)?;
    let bytes = bf.block_bytes(loc)?;
    let mut header_raw = [0u8; 80];
    header_raw.copy_from_slice(&bytes[..80]);
    let header = bidx_core::BlockHeader::parse(&header_raw);
    let hash = bidx_core::dsha256(&header_raw);
    let block = parse_block_full(bytes, height, hash, &header)?;

    println!("block {} hash {}", height, hash);
    println!(
        "  txs={} size={} weight={}",
        block.block_row.tx_count, block.block_row.size, block.block_row.weight
    );
    println!(
        "  inputs={} outputs={}",
        block.inputs.len(),
        block.outputs.len()
    );
    for tx in block.txs.iter().take(3) {
        let txid = bidx_core::Hash32::from_bytes(tx.txid);
        println!(
            "  tx[{}] {} in={} out={} witness={}",
            tx.tx_index, txid, tx.input_count, tx.output_count, tx.has_witness
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bidx_core::{BlockLocation, BLOCK_HEADER_LEN};
    use std::fs;

    #[test]
    fn part_skew_reports_balance_and_handles_empty() {
        // Empty partition list is a no-op (no panic, no divide-by-zero).
        log_part_skew(&[], 4);

        // Perfectly balanced parts: max/mean == 1.0 (1000 milli).
        let balanced = [(0u32, 100u64, 1_000_000u64), (1, 100, 1_000_000)];
        log_part_skew(&balanced, 2);

        // Skewed: one part 4x slower than the other.
        let skewed = [(0u32, 100u64, 4_000_000u64), (1, 100, 1_000_000)];
        log_part_skew(&skewed, 2);

        // Zero-duration parts exercise the `mean == 0` guard.
        let zero = [(0u32, 0u64, 0u64)];
        log_part_skew(&zero, 1);
    }

    /// Build a synthetic blocks dir with a single blk file containing N
    /// coinbase-only blocks. Returns (dir, [heights]).
    fn make_chain(n: u32) -> (PathBuf, Vec<bidx_core::Hash32>) {
        let tmp = std::env::temp_dir().join(format!(
            "bidx-pipe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let blk_path = tmp.join("blk00000.dat");

        let mut data = Vec::new();
        let mut prev = bidx_core::Hash32::ZERO;
        let mut hashes = Vec::new();
        for i in 0..n {
            let mut hdr = [0u8; BLOCK_HEADER_LEN];
            hdr[0] = (1 + i) as u8; // version; distinct per height so hashes differ
            hdr[4..36].copy_from_slice(prev.as_bytes());
            for j in 0..32 {
                hdr[36 + j] = (i as u8).wrapping_add(j as u8);
            }
            hdr[68..72].copy_from_slice(&(1000u32 + i).to_le_bytes());
            hdr[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());
            hdr[76..80].copy_from_slice(&i.to_le_bytes()); // nonce = height

            // One coinbase tx per block (same byte layout bidx-parser uses
            // for its own unit tests: version|1in{spk=0,0xffffffff,0} → 1out
            // (value only, empty spk) → locktime).
            let mut tx = Vec::new();
            tx.extend_from_slice(&1i32.to_le_bytes()); // version
            tx.push(1u8); // 1 input
            tx.extend_from_slice(&[0u8; 32]); // prev_txid = zero
            tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // prev_vout = max
            tx.push(0u8); // script_sig_len = 0
            tx.extend_from_slice(&0u32.to_le_bytes()); // sequence
            tx.push(1u8); // 1 output
            tx.extend_from_slice(&100u64.to_le_bytes()); // value
            tx.push(0u8); // spk len 0
                          // Non-zero locktime: `BlkFile::open` trims trailing zero padding,
                          // so a synthetic record ending in 0 would lose its final bytes.
            tx.extend_from_slice(&0x1122_3344u32.to_le_bytes()); // locktime

            let payload_len = (BLOCK_HEADER_LEN + 1 + tx.len()) as u32;
            data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            data.extend_from_slice(&payload_len.to_le_bytes());
            data.extend_from_slice(&hdr);
            data.push(1u8); // tx_count
            data.extend_from_slice(&tx);
            prev = bidx_core::dsha256(&hdr);
            hashes.push(prev);
        }
        fs::write(&blk_path, &data).unwrap();
        (tmp, hashes)
    }

    /// Coinbase-only tx body paying `value` sat to a single output. Non-zero
    /// locktime so the trailing-zero trim cannot swallow the record.
    fn synth_coinbase(value: u64) -> Vec<u8> {
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes()); // version
        tx.push(1u8); // 1 input
        tx.extend_from_slice(&[0u8; 32]); // prev_txid = zero (coinbase)
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // prev_vout = max
        tx.push(0u8); // script_sig_len
        tx.extend_from_slice(&0u32.to_le_bytes()); // sequence
        tx.push(1u8); // 1 output
        tx.extend_from_slice(&value.to_le_bytes());
        tx.push(0u8); // spk len 0
        tx.extend_from_slice(&0x1122_3344u32.to_le_bytes()); // non-zero locktime
        tx
    }

    /// A non-coinbase tx spending `(prev_txid, prev_vout)` and paying `value`
    /// sat to a single output, so the block carries a real fee.
    fn synth_spend(prev_txid: &bidx_core::Hash32, prev_vout: u32, value: u64) -> Vec<u8> {
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes()); // version
        tx.push(1u8); // 1 input
        tx.extend_from_slice(prev_txid.as_bytes()); // real prev txid
        tx.extend_from_slice(&prev_vout.to_le_bytes());
        tx.push(0u8); // script_sig_len
        tx.extend_from_slice(&0u32.to_le_bytes()); // sequence
        tx.push(1u8); // 1 output
        tx.extend_from_slice(&value.to_le_bytes());
        tx.push(0u8); // spk len 0
        tx.extend_from_slice(&0x5566_7788u32.to_le_bytes()); // non-zero locktime
        tx
    }

    /// A segwit coinbase-shaped tx: marker/flag set and one witness item of
    /// two bytes on its single input, so `capture_witness` has a payload to
    /// record. Non-zero locktime keeps the synthetic record from being
    /// trimmed.
    fn synth_segwit_coinbase(value: u64) -> Vec<u8> {
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes()); // version
        tx.push(0x00); // segwit marker
        tx.push(0x01); // segwit flag
        tx.push(1u8); // 1 input
        tx.extend_from_slice(&[0u8; 32]); // prev_txid = zero (coinbase)
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // prev_vout = max
        tx.push(0u8); // script_sig_len
        tx.extend_from_slice(&0u32.to_le_bytes()); // sequence
        tx.push(1u8); // 1 output
        tx.extend_from_slice(&value.to_le_bytes());
        tx.push(0u8); // spk len 0
                      // witness for the single input: 1 item, 2 bytes.
        tx.push(1u8);
        tx.push(2u8);
        tx.push(0xAA);
        tx.push(0xBB);
        tx.extend_from_slice(&0x1122_3344u32.to_le_bytes()); // non-zero locktime
        tx
    }

    /// Single-block chain whose coinbase is a segwit tx with a 2-byte witness
    /// item, for exercising witness capture through the whole pipeline.
    fn make_witness_chain() -> PathBuf {
        let tmp = std::env::temp_dir().join(format!(
            "bidx-wit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let blk_path = tmp.join("blk00000.dat");

        let tx = synth_segwit_coinbase(100);
        let mut hdr = [0u8; BLOCK_HEADER_LEN];
        hdr[0] = 1;
        hdr[68..72].copy_from_slice(&1000u32.to_le_bytes());
        hdr[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());
        hdr[79] = 0x01; // non-zero tail so the record survives the trim

        let mut data = Vec::new();
        data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        data.extend_from_slice(&((BLOCK_HEADER_LEN + 1 + tx.len()) as u32).to_le_bytes());
        data.extend_from_slice(&hdr);
        data.push(1u8); // tx_count
        data.extend_from_slice(&tx);
        fs::write(&blk_path, &data).unwrap();
        tmp
    }

    /// Two blocks: block 0 is a coinbase paying 100 sat; block 1 spends that
    /// coinbase output and pays 60, so block 1 carries a 40-sat fee. Returns
    /// (dir, [hash0, hash1]).
    fn make_spend_chain() -> (PathBuf, Vec<bidx_core::Hash32>) {
        let tmp = std::env::temp_dir().join(format!(
            "bidx-spend-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let blk_path = tmp.join("blk00000.dat");

        let cb0 = synth_coinbase(100);
        let txid0 = bidx_core::dsha256(&cb0);
        let mut hdr0 = [0u8; BLOCK_HEADER_LEN];
        hdr0[0] = 1;
        hdr0[68..72].copy_from_slice(&1000u32.to_le_bytes()); // time
        hdr0[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes()); // bits
        hdr0[79] = 0x01; // non-zero tail so the record survives the trim
        let hash0 = bidx_core::dsha256(&hdr0);

        let mut data = Vec::new();
        data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        data.extend_from_slice(&((BLOCK_HEADER_LEN + 1 + cb0.len()) as u32).to_le_bytes());
        data.extend_from_slice(&hdr0);
        data.push(1u8); // tx_count
        data.extend_from_slice(&cb0);

        let cb1 = synth_coinbase(50);
        let spend = synth_spend(&txid0, 0, 60);
        let mut hdr1 = [0u8; BLOCK_HEADER_LEN];
        hdr1[0] = 2;
        hdr1[4..36].copy_from_slice(hash0.as_bytes());
        hdr1[68..72].copy_from_slice(&1001u32.to_le_bytes()); // time
        hdr1[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes()); // bits
        hdr1[79] = 0x02;
        let hash1 = bidx_core::dsha256(&hdr1);
        data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        data.extend_from_slice(
            &((BLOCK_HEADER_LEN + 1 + cb1.len() + spend.len()) as u32).to_le_bytes(),
        );
        data.extend_from_slice(&hdr1);
        data.push(2u8); // tx_count
        data.extend_from_slice(&cb1);
        data.extend_from_slice(&spend);

        fs::write(&blk_path, &data).unwrap();
        (tmp, vec![hash0, hash1])
    }

    #[test]
    fn resolve_cache_bytes_prefers_overrides_and_falls_back_to_budget() {
        let budget = bidx_core::CacheBudget {
            block_cache_bytes: 3 << 30,
            recent_cache_bytes: 5 << 30,
        };
        // No overrides: the planned values are used verbatim.
        assert_eq!(resolve_cache_bytes(None, None, budget), (3 << 30, 5 << 30));
        // A block-cache override wins; the recent cache still auto-sizes.
        assert_eq!(
            resolve_cache_bytes(Some(2), None, budget),
            (2 << 20, 5 << 30)
        );
        // A recent-cache override wins; the block cache still auto-sizes.
        assert_eq!(
            resolve_cache_bytes(None, Some(7), budget),
            (3 << 30, 7 << 20)
        );
        // An explicit 0 disables the recent cache rather than falling back.
        assert_eq!(resolve_cache_bytes(None, Some(0), budget).1, 0);
    }

    #[test]
    fn byte_budget_bounds_inflight_and_releases_on_drop() {
        let budget = Arc::new(ByteBudget::new(100));
        assert_eq!(budget.capacity(), 100);
        assert_eq!(budget.in_use(), 0);

        // Zero capacity is clamped to 1 so a misconfiguration cannot deadlock.
        assert_eq!(ByteBudget::new(0).capacity(), 1);

        let a = budget.reserve(60);
        assert_eq!(budget.in_use(), 60);
        let b = budget.reserve(40);
        assert_eq!(budget.in_use(), 100);
        assert_eq!(budget.admitted(), 100);

        // A third reservation must block until a permit is dropped.
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = {
            let budget = Arc::clone(&budget);
            std::thread::spawn(move || {
                let permit = budget.reserve(20);
                tx.send(()).unwrap();
                drop(permit);
            })
        };
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(100))
                .is_err(),
            "oversubscribed reserve must block"
        );
        drop(a);
        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("dropping a permit must unblock the waiter");
        waiter.join().unwrap();
        assert_eq!(budget.in_use(), 40);
        drop(b);
        assert_eq!(budget.in_use(), 0);

        // A permit larger than the whole budget is admitted once the queue is
        // empty instead of deadlocking.
        let huge = budget.reserve(usize::MAX);
        assert_eq!(budget.in_use(), 100);
        drop(huge);
        assert_eq!(budget.in_use(), 0);
    }

    #[test]
    fn byte_budget_frontier_height_is_always_admitted() {
        let budget = Arc::new(ByteBudget::new(100));
        let frontier = AtomicU32::new(5);
        // Higher, non-frontier workers fill the whole budget.
        let a = budget.reserve_for(60, 7, &frontier);
        let b = budget.reserve_for(40, 6, &frontier);
        assert_eq!(budget.in_use(), 100);

        // The worker holding the consumer's frontier height must not block,
        // even though the budget is full, and may exceed capacity temporarily.
        let critical = budget.reserve_for(50, 5, &frontier);
        assert_eq!(budget.in_use(), 150);
        drop(critical);
        assert_eq!(budget.in_use(), 100);

        // Once the frontier advances, the next blocked height is admitted.
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = {
            let budget = Arc::clone(&budget);
            let frontier = &frontier as *const AtomicU32 as usize;
            std::thread::spawn(move || {
                // SAFETY: the test joins before `frontier` is dropped.
                let frontier = unsafe { &*(frontier as *const AtomicU32) };
                let permit = budget.reserve_for(30, 6, frontier);
                tx.send(()).unwrap();
                drop(permit);
            })
        };
        assert!(rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err());
        frontier.store(6, Ordering::Release);
        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("frontier advance must admit the waiting worker");
        waiter.join().unwrap();
        drop(a);
        drop(b);
        assert_eq!(budget.in_use(), 0);
    }

    #[test]
    fn estimated_block_cost_grows_with_raw_size() {
        assert_eq!(estimated_block_cost(0), 6144);
        assert!(estimated_block_cost(4 << 20) > 4 << 20);
        assert!(estimated_block_cost(usize::MAX) >= usize::MAX / 2);
    }

    #[test]
    fn inflight_permit_map_starts_empty() {
        assert!(new_inflight_permits().lock().is_empty());
    }

    #[test]
    fn inspect_block_prints_rows_for_existing_height() {
        let (dir, _) = make_chain(4);
        // Should print the block without panicking. We can't easily assert
        // on stdout under `cargo test`, but a successful return + no panic
        // is what we verify.
        inspect_block(&dir, 0).expect("inspect 0");
        inspect_block(&dir, 2).expect("inspect 2");
        inspect_block(&dir, 3).expect("inspect 3");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn inspect_block_out_of_range_returns_err() {
        let (dir, _) = make_chain(2);
        let e = inspect_block(&dir, 99).expect_err("should error");
        assert!(format!("{:#}", e).contains("out of range"), "got {}", e);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_parse_writes_parquet_files_in_range() {
        let (blocks_dir, _) = make_chain(3);
        let out = std::env::temp_dir().join(format!(
            "bidx-pipe-out-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let utxo = std::env::temp_dir().join(format!(
            "bidx-pipe-utxo-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&utxo).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(3),
            blocks_per_part: 2, // forces rotation: part 0 = [0,1], part 1 = [2]
            threads: Some(2),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true, // no real disk-check against /tmp
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: None,
            utxo_cache_mb: None,
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("run_parse");
        // Layout: out/<entity>/part-NNNNN.parquet, one entity dir per kind.
        // With 3 blocks and blocks_per_part=2 we expect part-000000 (b0,b1)
        // and part-000001 (b2) to exist for each of the 4 base kinds.
        let mut walk = Vec::new();
        for entity in ["blocks", "transactions", "inputs", "outputs"] {
            let dir = out.join(entity);
            if dir.exists() {
                for e in std::fs::read_dir(&dir).unwrap().flatten() {
                    walk.push(format!("{}/{}", entity, e.file_name().to_string_lossy()));
                }
            }
        }
        let has_part0 = walk
            .iter()
            .filter(|n| n.contains("part-00000.parquet"))
            .count();
        let has_part1 = walk
            .iter()
            .filter(|n| n.contains("part-00001.parquet"))
            .count();
        assert_eq!(
            has_part0, 4,
            "expected all 4 entities to have part-00000: {:?}",
            walk
        );
        // With blocks_per_part=2 the 3rd block (h=2) lands in part 1.
        assert_eq!(
            has_part1, 4,
            "expected all 4 entities to have part-00001: {:?}",
            walk
        );
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_parse_capture_witness_writes_payload_table() {
        let blocks_dir = make_witness_chain();
        let out = std::env::temp_dir().join(format!(
            "bidx-pipe-wit-out-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let utxo = std::env::temp_dir().join(format!(
            "bidx-pipe-wit-utxo-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&utxo).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: true,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("run_parse with witness capture");

        // The optional witnesses table must be written and carry the 2-byte
        // item from the segwit coinbase.
        let part = out.join("witnesses/part-00000.parquet");
        assert!(part.exists(), "witnesses part must exist: {:?}", part);
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let f = std::fs::File::open(&part).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .build()
            .unwrap();
        let mut rows = 0usize;
        for batch in reader {
            let batch = batch.unwrap();
            rows += batch.num_rows();
            let col = batch
                .column_by_name("item_bytes")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap();
            assert_eq!(col.value(0), &[0xAA, 0xBB]);
        }
        assert_eq!(rows, 1, "one witness stack item expected");

        // And with capture off, no witnesses table is produced.
        let out2 = out.with_extension("no-wit");
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out2.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts2.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("run_parse without witness capture");
        assert!(!out2.join("witnesses").exists());

        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&out2);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_parse_rejects_empty_range() {
        let (blocks_dir, _) = make_chain(3);
        let out = std::env::temp_dir().join(format!("bo-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bu-{}", std::process::id()));
        std::fs::create_dir_all(&utxo).unwrap();
        std::fs::create_dir_all(&out).unwrap();
        // start=10 clamps to tip=2; end=0 stays. Therefore start(2) >= end(0).
        let e = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 10,
            end: Some(0),
            blocks_per_part: 1000,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect_err("should error");
        assert!(format!("{:#}", e).contains("empty range"));
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_parse_skip_preflight_bypasses_the_startup_suite() {
        let (blocks_dir, _) = make_chain(2);
        let out = std::env::temp_dir().join(format!("bidx-nopf-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-nopf-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&out).unwrap();
        std::fs::create_dir_all(&utxo).unwrap();

        // Control: without the bypass, a missing blocks dir is rejected by the
        // pre-flight suite before any parsing begins.
        let missing =
            std::env::temp_dir().join(format!("bidx-nopf-missing-{}", std::process::id()));
        let _ = fs::remove_dir_all(&missing);
        let ctrl = run_parse(ParseConfig {
            blocks_dir: missing,
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: None,
            blocks_per_part: 1000,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c1")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(
            format!("{ctrl:#}").contains("does not exist or is not a directory"),
            "control should fail the pre-flight blocks-dir check: {ctrl:#}"
        );

        // With `--skip-preflight`, the whole suite is bypassed (even with the
        // disk check *enabled*) and the run proceeds to completion.
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: None,
            blocks_per_part: 1000,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: true,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c2")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("skip_preflight run should succeed");

        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    /// Drive the sink thread directly: it must write every row kind for each
    /// block, rotate part files at the boundary, and stop on `Finish`.
    #[test]
    fn sink_thread_writes_rows_and_rotates_on_boundary() {
        use crossbeam_channel::bounded;
        let out = std::env::temp_dir().join(format!(
            "bidx-sink-thread-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let (tx, rx) = bounded::<SinkMsg>(4);
        let (recycle_tx, recycle_rx) = bounded::<FullBlock>(4);
        let out_for_thread = out.clone();
        let handle = std::thread::spawn(move || {
            let sink_ns = AtomicU64::new(0);
            sink_thread_main(
                rx,
                &out_for_thread,
                2,
                0,
                SinkConfig::default(),
                None,
                Some(recycle_tx),
                &sink_ns,
            )
        });

        // Height 0 and 1 -> part 0; height 2 -> part 1 (boundary at 2/2=1).
        for h in 0..3u32 {
            let mut block = synthetic_full_block(h);
            // Add a second tx + input + output + witness so every push path runs.
            block.txs.push(bidx_core::TxRow {
                height: h,
                tx_index: 1,
                txid: [0x22; 32],
                version: 1,
                locktime: 0,
                size: 0,
                weight: 0,
                fee: 0,
                input_count: 1,
                output_count: 1,
                has_witness: false,
                tx_offset: 100,
            });
            block.inputs.push(bidx_core::InputRow {
                height: h,
                tx_index: 1,
                input_index: 0,
                prev_txid: [0xEE; 32],
                prev_vout: 0,
                script_sig_len: 0,
                sequence: 0,
                witness_items: 0,
                witness_bytes: 0,
                is_coinbase: false,
                spent_value_sat: 5,
                spent_script_type: 1,
                spent_address_hash: [0xCC; 32],
                spent_height: 0,
            });
            block.outputs.push(bidx_core::OutputRow {
                height: h,
                tx_index: 1,
                output_index: 0,
                value_sat: 10,
                script_pubkey_len: 0,
                script_type: 1,
                address_hash: [0xBB; 32],
            });
            tx.send(SinkMsg::Block { block }).unwrap();
        }
        tx.send(SinkMsg::Finish).unwrap();
        drop(tx);
        handle.join().unwrap().unwrap();
        assert_eq!(recycle_rx.len(), 3, "all 3 FullBlocks must be recycled");

        for part in ["part-00000.parquet", "part-00001.parquet"] {
            for entity in ["blocks", "transactions", "inputs", "outputs"] {
                let p = out.join(entity).join(part);
                assert!(p.exists(), "missing {:?}", p);
            }
        }
        let _ = fs::remove_dir_all(&out);
    }

    /// A small in-memory `FullBlock` with one coinbase tx/input/output.
    fn synthetic_full_block(height: u32) -> FullBlock {
        let txid = [0x11u8; 32];
        FullBlock {
            block_row: bidx_core::BlockRow {
                height,
                hash: [0xAA; 32],
                prev_hash: [0u8; 32],
                merkle_root: [0u8; 32],
                time: 0,
                bits: 0,
                nonce: 0,
                version: 1,
                tx_count: 1,
                size: 0,
                weight: 0,
                total_fee: 0,
                coinbase_value: 100,
                blk_file_id: 0,
                blk_data_offset: 8,
            },
            txs: vec![bidx_core::TxRow {
                height,
                tx_index: 0,
                txid,
                version: 1,
                locktime: 0,
                size: 0,
                weight: 0,
                fee: 0,
                input_count: 1,
                output_count: 1,
                has_witness: false,
                tx_offset: 81,
            }],
            inputs: vec![bidx_core::InputRow {
                height,
                tx_index: 0,
                input_index: 0,
                prev_txid: [0u8; 32],
                prev_vout: 0xFFFF_FFFF,
                script_sig_len: 0,
                sequence: 0,
                witness_items: 0,
                witness_bytes: 0,
                is_coinbase: true,
                spent_value_sat: 0,
                spent_script_type: 0,
                spent_address_hash: [0u8; 32],
                spent_height: 0,
            }],
            outputs: vec![bidx_core::OutputRow {
                height,
                tx_index: 0,
                output_index: 0,
                value_sat: 100,
                script_pubkey_len: 0,
                script_type: 0,
                address_hash: [0u8; 32],
            }],
            witnesses: vec![],
        }
    }

    #[test]
    fn thread_file_cache_opens_and_caches() {
        let (blocks_dir, _hashes) = make_chain(2);
        // Build a location pointing into blk00000.dat.
        let loc = BlockLocation {
            file_id: 0,
            offset: 0,
            record_len: (BLOCK_HEADER_LEN + 1 + 47 + 8) as u32, // header + cnt + coinbase(50ish) + record prefix
        };
        let cache = ThreadFileCache::new(&blocks_dir);
        let b1 = cache.block_bytes(&loc).expect("first read");
        assert_eq!(b1.len() as u32, loc.record_len - 8);
        // Second call pulls from the per-thread cache.
        let b2 = cache.block_bytes(&loc).expect("second read");
        assert_eq!(b1.len(), b2.len());
        let _ = std::fs::remove_dir_all(&blocks_dir);
    }

    /// Build `n` single-record blk files, each with its own id, so we can drive
    /// the LRU past `MAX_CACHED_FILES` and prove eviction keeps the resident
    /// set bounded. A regression here is exactly what turns a long run into a
    /// multi-gigabyte RSS spike, so it must be asserted rather than assumed.
    fn make_many_blk_files(n: u32) -> PathBuf {
        let tmp = std::env::temp_dir().join(format!(
            "bidx-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        for file_id in 0..n {
            let mut hdr = [0u8; BLOCK_HEADER_LEN];
            hdr[0] = 1;
            hdr[76..80].copy_from_slice(&file_id.to_le_bytes());
            // Coinbase-only body ending in a non-zero locktime so the
            // trailing-zero trim in `BlkFile::open` cannot swallow it.
            let mut tx = Vec::new();
            tx.extend_from_slice(&1i32.to_le_bytes());
            tx.push(1u8);
            tx.extend_from_slice(&[0u8; 32]);
            tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
            tx.push(0u8);
            tx.extend_from_slice(&0u32.to_le_bytes());
            tx.push(1u8);
            tx.extend_from_slice(&100u64.to_le_bytes());
            tx.push(0u8);
            tx.extend_from_slice(&0x1122_3344u32.to_le_bytes());

            let payload_len = (BLOCK_HEADER_LEN + 1 + tx.len()) as u32;
            let mut data = Vec::new();
            data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            data.extend_from_slice(&payload_len.to_le_bytes());
            data.extend_from_slice(&hdr);
            data.push(1u8);
            data.extend_from_slice(&tx);
            fs::write(tmp.join(format!("blk{:05}.dat", file_id)), &data).unwrap();
        }
        tmp
    }

    #[test]
    fn thread_file_cache_evicts_beyond_capacity() {
        // Open more distinct files than the LRU holds; the resident count must
        // never exceed the cap, or decoded 128 MiB buffers accumulate without
        // bound (the 19 GiB failure mode this bound exists to prevent).
        let n = (MAX_CACHED_FILES as u32) + 8;
        let dir = make_many_blk_files(n);
        let cache = ThreadFileCache::new(&dir);
        let loc = |file_id: u32| BlockLocation {
            file_id,
            offset: 0,
            record_len: (BLOCK_HEADER_LEN + 1 + 47 + 8) as u32,
        };
        for file_id in 0..n {
            cache
                .block_bytes(&loc(file_id))
                .unwrap_or_else(|e| panic!("open file {file_id}: {e}"));
            assert!(
                cache.resident() <= MAX_CACHED_FILES,
                "resident {} exceeded cap {} after opening file {}",
                cache.resident(),
                MAX_CACHED_FILES,
                file_id
            );
        }
        // After sweeping past the cap the map must be exactly at capacity,
        // i.e. eviction removed the overflow rather than merely not adding.
        assert_eq!(cache.resident(), MAX_CACHED_FILES);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn thread_file_cache_reuses_within_capacity() {
        // Below the cap nothing should be evicted: re-reading a cached file
        // must not change the resident set, which proves the LRU hit path is
        // taken rather than a reopen.
        let n = (MAX_CACHED_FILES as u32) - 2;
        let dir = make_many_blk_files(n);
        let cache = ThreadFileCache::new(&dir);
        let loc = |file_id: u32| BlockLocation {
            file_id,
            offset: 0,
            record_len: (BLOCK_HEADER_LEN + 1 + 47 + 8) as u32,
        };
        for file_id in 0..n {
            cache.block_bytes(&loc(file_id)).unwrap();
        }
        assert_eq!(cache.resident(), n as usize);
        // Re-read the oldest; it must still be resident.
        cache.block_bytes(&loc(0)).unwrap();
        assert_eq!(cache.resident(), n as usize);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn thread_file_cache_singleflight_mru_fast_path_and_error_cleanup() {
        let dir = make_many_blk_files(3);
        let xor_key = [0x33u8, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA];
        // Obfuscate all 3 files so singleflight also exercises cached xor.dat
        // decoding across concurrent threads.
        fs::write(dir.join("xor.dat"), xor_key).unwrap();
        for file_id in 0..3u32 {
            let p = dir.join(format!("blk{:05}.dat", file_id));
            let plain = fs::read(&p).unwrap();
            let obf: Vec<u8> = plain
                .iter()
                .enumerate()
                .map(|(i, b)| b ^ xor_key[i & 7])
                .collect();
            fs::write(&p, obf).unwrap();
        }

        let cache = ThreadFileCache::with_capacity(&dir, 2);
        let loc = |file_id: u32| BlockLocation {
            file_id,
            offset: 0,
            record_len: (BLOCK_HEADER_LEN + 1 + 47 + 8) as u32,
        };

        // 8 threads simultaneously request file 0 on a cold cache: singleflight
        // must open & XOR-decode file 0 exactly once and return the same Arc.
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let files: Vec<Arc<BlkFile>> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let c = cache.clone();
                    let b = Arc::clone(&barrier);
                    s.spawn(move || {
                        b.wait();
                        let blk = c.block_bytes(&loc(0)).unwrap();
                        assert_eq!(blk.len() as u32, loc(0).record_len - 8);
                        blk.file
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(
            cache.inner.opens.load(Ordering::Relaxed),
            1,
            "singleflight must open cold blk00000.dat exactly once across 8 threads"
        );
        for other in &files[1..] {
            assert!(
                Arc::ptr_eq(&files[0], other),
                "all concurrent callers must share the same Arc<BlkFile>"
            );
        }
        drop(files);

        // MRU fast path (`mru_file_id == 0`) skips `touch` and does not reopen.
        let b_mru = cache.block_bytes(&loc(0)).unwrap();
        assert_eq!(cache.inner.opens.load(Ordering::Relaxed), 1);
        drop(b_mru);

        // Open file 1 (`lru = [0, 1]`, `mru = 1`), then re-read file 0
        // (`mru != 0` triggers `touch`, rotating `lru` to `[1, 0]`, `mru = 0`),
        // then open file 2 at capacity 2 -> must evict file 1 (not file 0!).
        cache.block_bytes(&loc(1)).unwrap();
        cache.block_bytes(&loc(0)).unwrap();
        cache.block_bytes(&loc(2)).unwrap();
        assert_eq!(cache.resident(), 2);
        assert!(cache.inner.map.read().contains_key(&0));
        assert!(cache.inner.map.read().contains_key(&2));
        assert!(!cache.inner.map.read().contains_key(&1));

        // Missing file surfaces error and cleans up its `inflight` slot.
        let err = cache.block_bytes(&loc(9999));
        assert!(err.is_err());
        assert!(cache.inner.inflight.lock().is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn thread_file_cache_concurrent_rollover_shrink_and_evict_never_deadlocks() {
        // Regression test for the height ~455,000 freeze:
        // 1. Holding `map.read()` in an `if let` scrutinee across `touch`
        //    self-deadlocked on `map.write()` whenever `lru.len() > capacity`.
        // 2. Acquiring `map.write()` before `lru.lock()` in `evict_file`
        //    inverted the `lru` -> `map` lock order used by `touch`/`shrink_to`.
        // 3. Inserting into `map` before updating `lru` let concurrent hits
        //    enter `touch` while the cache was transiently over capacity.
        let n_files = 12u32;
        let dir = make_many_blk_files(n_files);
        let cache = ThreadFileCache::with_capacity(&dir, 3);
        let loc = |file_id: u32| BlockLocation {
            file_id,
            offset: 0,
            record_len: (BLOCK_HEADER_LEN + 1 + 47 + 8) as u32,
        };

        // Populate 3 files (`[0, 1, 2]`, `mru = 2`).
        for id in 0..3 {
            cache.block_bytes(&loc(id)).unwrap();
        }
        assert_eq!(cache.resident(), 3);

        // `touch_hit` on a non-resident file (concurrently evicted before `lru`
        // was locked) must be a no-op and never insert a ghost ID into `lru`.
        cache.touch_hit(99);
        assert_eq!(cache.inner.lru.lock().len(), cache.resident());

        // Lower `capacity` atomically, then trigger a `get_file` hit with
        // `mru_file_id != 0`: previously this self-deadlocked trying to acquire
        // `map.write()` inside `touch` while still holding `map.read()`.
        cache.inner.capacity.store(1, Ordering::Relaxed);
        let blk0 = cache.block_bytes(&loc(0)).unwrap();
        assert_eq!(blk0.len() as u32, loc(0).record_len - 8);
        assert_eq!(cache.resident(), 1);
        assert_eq!(cache.inner.lru.lock().len(), 1);
        drop(blk0);

        // Exercise `evict_file` on MRU, non-MRU, and already-evicted files.
        cache.grow_to(3);
        cache.block_bytes(&loc(1)).unwrap();
        cache.block_bytes(&loc(2)).unwrap();
        cache.evict_file(1); // non-MRU resident
        assert_eq!(cache.resident(), 2);
        cache.evict_file(2); // MRU resident -> resets `mru_file_id`
        assert_eq!(cache.inner.mru_file_id.load(Ordering::Relaxed), u32::MAX);
        cache.evict_file(2); // non-resident no-op
        assert_eq!(cache.resident(), 1);

        // Multi-threaded rollover + concurrent `shrink_to` / `grow_to` /
        // `evict_file` contention across 8 parse workers + 1 consumer thread.
        let barrier = Arc::new(std::sync::Barrier::new(9));
        std::thread::scope(|s| {
            for t in 0..8u32 {
                let c = cache.clone();
                let b = Arc::clone(&barrier);
                s.spawn(move || {
                    b.wait();
                    for step in 0..400u32 {
                        let fid = (step + t) % n_files;
                        let blk = c.block_bytes(&loc(fid)).unwrap();
                        assert_eq!(blk.len() as u32, loc(fid).record_len - 8);
                    }
                });
            }
            let c = cache.clone();
            let b = Arc::clone(&barrier);
            s.spawn(move || {
                b.wait();
                for step in 0..200u32 {
                    c.shrink_to(1);
                    c.evict_file(step % n_files);
                    c.grow_to(4);
                }
            });
        });

        let final_cap = cache.inner.capacity.load(Ordering::Relaxed);
        let final_lru_len = cache.inner.lru.lock().len();
        assert_eq!(cache.resident(), final_lru_len);
        assert!(cache.resident() <= final_cap);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn thread_rev_cache_is_bounded_and_dynamically_resizable() {
        let dir = std::env::temp_dir().join(format!(
            "bidx-rev-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        // `RevFile::open_in_dir` only requires the file to exist for the
        // open/caching path; parse validity is exercised elsewhere.
        for file_id in 0..4u32 {
            fs::write(dir.join(format!("rev{file_id:05}.dat")), b"rev").unwrap();
        }
        let cache = ThreadRevCache::new(&dir, 3);
        assert_eq!(cache.capacity(), 3);
        // Opening three distinct files keeps all of them resident.
        for file_id in 0..3u32 {
            let _ = cache.get_file(file_id).unwrap();
        }
        assert_eq!(cache.inner.lock().0.len(), 3);
        // Shrinking evicts the oldest and lowers the shared bound.
        cache.shrink_to(1);
        assert_eq!(cache.capacity(), 1);
        assert_eq!(cache.inner.lock().0.len(), 1);
        // Re-growing only changes the bound; the next open fills it.
        cache.grow_to(4);
        assert_eq!(cache.capacity(), 4);
        let _ = cache.get_file(3).unwrap();
        assert_eq!(cache.inner.lock().0.len(), 2);
        // Explicit eviction removes a specific file.
        cache.evict_file(3);
        assert!(!cache.inner.lock().1.contains_key(&3));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pressure_state_sheds_progressively_and_recovers_toward_planned_caps() {
        // Relief must fire immediately on the rising edge (25% trim), suppress
        // per-block shedding during the 2s cooldown, fire additional steps if
        // pressure persists past cooldown, and — once RSS + host MemAvailable
        // sustain ample headroom for 10s — gradually grow all three cache
        // budgets back up to their initial planned caps without overshooting.
        let dir = tmp_utxo_dir("shed");
        let store = UtxoStore::open_tuned(&dir, 256 << 20, 64 << 20).unwrap();
        let file_dir = make_many_blk_files(8);
        let cache = ThreadFileCache::with_capacity(&file_dir, 8);
        cache.grow_to(4); // no-op when <= current capacity (8)
        let mut state = PressureState::new(8);
        let t0 = std::time::Instant::now();

        // No pressure and zero headroom: nothing changes.
        assert_eq!(state.poll(false, 0, u64::MAX, t0, Some(&store), &cache).unwrap(), 0);
        assert_eq!(state.file_cache_bound, 8);

        // Rising edge (Stage 0 gentle relief): shrinks file bound 8->6 and
        // calls `trim_allocator()` WITHOUT shedding `RecentUtxoCache` or
        // `HyperClockCache` (`freed == 0`).
        assert_eq!(state.poll(true, 0, u64::MAX, t0, Some(&store), &cache).unwrap(), 0);
        assert_eq!(state.file_cache_bound, 6);
        assert_eq!(store.cache_stats().unwrap().budget_bytes, 64 << 20);
        assert_eq!(store.block_cache_capacity(), 256 << 20);

        // Still pressured inside the 2s cooldown: no further shedding yet.
        assert_eq!(
            state
                .poll(
                    true,
                    0,
                    u64::MAX,
                    t0 + std::time::Duration::from_millis(500),
                    Some(&store),
                    &cache,
                )
                .unwrap(),
            0
        );
        assert_eq!(state.file_cache_bound, 6);

        // Sustained pressure past cooldown: first 25% cache-shedding step
        // (Recent 64->48 MiB = 16 MiB, block cache 256->192 MiB = 64 MiB;
        // file bound 6->4).
        let t1 = t0 + PRESSURE_RELIEF_COOLDOWN;
        assert_eq!(
            state.poll(true, 0, u64::MAX, t1, Some(&store), &cache).unwrap(),
            (16 << 20) + (64 << 20)
        );
        assert_eq!(state.file_cache_bound, 4);

        // Sustained pressure past second cooldown: second 25% cache-shedding
        // step (48->36 MiB = 12 MiB, 192->144 MiB = 48 MiB; file bound 4->3).
        let t1b = t1 + PRESSURE_RELIEF_COOLDOWN;
        assert_eq!(
            state.poll(true, 0, u64::MAX, t1b, Some(&store), &cache).unwrap(),
            (12 << 20) + (48 << 20)
        );
        assert_eq!(state.file_cache_bound, 3);

        // Recovery clears `last_relief` AND `gentle_step_taken`: a fresh
        // pressure spike takes Stage 0 gentle relief first (file bound 3->2),
        // then if sustained past cooldown sheds caches (36->27 MiB = 9 MiB,
        // 144->108 MiB = 36 MiB; file bound 2->1).
        assert_eq!(state.poll(false, 0, u64::MAX, t1b, Some(&store), &cache).unwrap(), 0);
        let t2 = t1b + std::time::Duration::from_millis(10);
        assert_eq!(state.poll(true, 0, u64::MAX, t2, Some(&store), &cache).unwrap(), 0);
        assert_eq!(state.file_cache_bound, 2);
        let t2b = t2 + PRESSURE_RELIEF_COOLDOWN;
        assert_eq!(
            state.poll(true, 0, u64::MAX, t2b, Some(&store), &cache).unwrap(),
            (9 << 20) + (36 << 20)
        );
        assert_eq!(state.file_cache_bound, 1);
        // Once `file_cache_bound == 1`, a fresh rising edge after recovery
        // cannot shrink files further so it sheds caches immediately.
        assert_eq!(state.poll(false, 0, u64::MAX, t2b, Some(&store), &cache).unwrap(), 0);
        let t2c = t2b + std::time::Duration::from_millis(10);
        assert_eq!(
            state.poll(true, 0, u64::MAX, t2c, Some(&store), &cache).unwrap(),
            ((27 << 20) - (27 << 20) * 3 / 4) + ((108 << 20) - (108 << 20) * 3 / 4)
        );

        // Headroom appears at `t3`, but dwelling < 10s must NOT grow yet, and
        // dipping headroom to 0 resets the dwell timer.
        let t3 = t2c + std::time::Duration::from_secs(1);
        assert_eq!(
            state
                .poll(false, 2 << 30, u64::MAX, t3, Some(&store), &cache)
                .unwrap(),
            0
        );
        assert_eq!(
            state
                .poll(
                    false,
                    2 << 30,
                    u64::MAX,
                    t3 + std::time::Duration::from_secs(5),
                    Some(&store),
                    &cache,
                )
                .unwrap(),
            0
        );
        assert_eq!(state.file_cache_bound, 1);
        assert_eq!(store.block_cache_capacity(), 81 << 20);
        assert_eq!(
            state
                .poll(
                    false,
                    0,
                    u64::MAX,
                    t3 + std::time::Duration::from_secs(6),
                    Some(&store),
                    &cache
                )
                .unwrap(),
            0
        );

        // Sustained headroom across `PRESSURE_GROW_COOLDOWN` steps caches back
        // up to their exact initial caps (`64 MiB`, `256 MiB`, `8` files) and
        // then becomes a quiet no-op.
        let mut t_grow = t3 + std::time::Duration::from_secs(7);
        assert_eq!(
            state
                .poll(false, 2 << 30, u64::MAX, t_grow, Some(&store), &cache)
                .unwrap(),
            0
        );
        for _ in 0..8 {
            t_grow += PRESSURE_GROW_COOLDOWN;
            assert_eq!(
                state
                    .poll(false, 2 << 30, u64::MAX, t_grow, Some(&store), &cache)
                    .unwrap(),
                0
            );
        }
        assert_eq!(store.cache_stats().unwrap().budget_bytes, 64 << 20);
        assert_eq!(store.block_cache_capacity(), 256 << 20);
        assert_eq!(state.file_cache_bound, 8);
        // Extra dwell once already at max is a quiet no-op.
        t_grow += PRESSURE_GROW_COOLDOWN;
        assert_eq!(
            state
                .poll(false, 2 << 30, u64::MAX, t_grow, Some(&store), &cache)
                .unwrap(),
            0
        );

        // With no store (`None`), file-LRU lever still shrinks down to floor 1
        // and recovers back up to max.
        let mut s2 = PressureState::new(3);
        assert_eq!(s2.poll(true, 0, u64::MAX, t0, None, &cache).unwrap(), 0);
        assert_eq!(s2.file_cache_bound, 2);
        assert_eq!(
            s2.poll(true, 0, u64::MAX, t0 + PRESSURE_RELIEF_COOLDOWN, None, &cache)
                .unwrap(),
            0
        );
        assert_eq!(s2.file_cache_bound, 1);
        assert_eq!(
            s2.poll(true, 0, u64::MAX, t0 + PRESSURE_RELIEF_COOLDOWN * 2, None, &cache)
                .unwrap(),
            0
        );
        assert_eq!(s2.file_cache_bound, 1);
        assert_eq!(s2.poll(false, 2 << 30, u64::MAX, t0, None, &cache).unwrap(), 0);
        assert_eq!(
            s2.poll(false, 2 << 30, u64::MAX, t0 + PRESSURE_GROW_COOLDOWN, None, &cache)
                .unwrap(),
            0
        );
        assert_eq!(s2.file_cache_bound, 2);

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&file_dir);
    }

    #[test]
    fn pressure_state_rev_cache_relief_shrinks_trims_and_recovers() {
        let rev_dir = std::env::temp_dir().join(format!(
            "bidx-rev-pressure-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&rev_dir);
        fs::create_dir_all(&rev_dir).unwrap();
        for file_id in 0..8u32 {
            fs::write(rev_dir.join(format!("rev{file_id:05}.dat")), b"rev").unwrap();
        }
        let file_dir = make_many_blk_files(8);
        let file_cache = ThreadFileCache::with_capacity(&file_dir, 4);
        let rev_cache = ThreadRevCache::new(&rev_dir, 4);
        for file_id in 0..4u32 {
            let _ = rev_cache.get_file(file_id).unwrap();
        }
        assert_eq!(rev_cache.inner.lock().0.len(), 4);

        let mut state = PressureState::with_rev_cache(4, 4);
        let t0 = std::time::Instant::now();
        // Rising edge with only the file cache supplied: file bound shrinks,
        // rev cache is untouched (proves the `None` arm).
        assert_eq!(
            state
                .poll_with_rev(true, 0, u64::MAX, t0, None, &file_cache, None)
                .unwrap(),
            0
        );
        assert_eq!(state.rev_cache_bound, 4);

        // With the rev cache supplied, the rising edge shrinks both LRUs.
        state = PressureState::with_rev_cache(4, 4);
        assert_eq!(
            state
                .poll_with_rev(true, 0, u64::MAX, t0, None, &file_cache, Some(&rev_cache))
                .unwrap(),
            0
        );
        assert_eq!(state.file_cache_bound, 3);
        assert_eq!(state.rev_cache_bound, 3);
        assert_eq!(rev_cache.capacity(), 3);
        assert_eq!(rev_cache.inner.lock().0.len(), 3);

        // Sustained pressure past the cooldown continues shrinking.
        let t1 = t0 + PRESSURE_RELIEF_COOLDOWN;
        assert_eq!(
            state
                .poll_with_rev(true, 0, u64::MAX, t1, None, &file_cache, Some(&rev_cache))
                .unwrap(),
            0
        );
        assert_eq!(state.file_cache_bound, 2);
        assert_eq!(state.rev_cache_bound, 2);
        assert_eq!(rev_cache.capacity(), 2);

        // Sustained headroom grows both bounds back toward the planned cap.
        let mut t = t1;
        assert_eq!(
            state
                .poll_with_rev(false, 2 << 30, u64::MAX, t, None, &file_cache, Some(&rev_cache))
                .unwrap(),
            0
        );
        for _ in 0..4 {
            t += PRESSURE_GROW_COOLDOWN;
            let _ = state
                .poll_with_rev(
                    false,
                    2 << 30,
                    u64::MAX,
                    t,
                    None,
                    &file_cache,
                    Some(&rev_cache),
                )
                .unwrap();
        }
        assert_eq!(state.file_cache_bound, 4);
        assert_eq!(state.rev_cache_bound, 4);
        assert_eq!(rev_cache.capacity(), 4);

        let _ = fs::remove_dir_all(&rev_dir);
        let _ = fs::remove_dir_all(&file_dir);
    }

    #[test]
    fn pressure_state_emergency_band_skips_cooldown_and_sheds_half() {
        // Real process RSS is always > 0 KiB, so an emergency threshold of
        // 1 KiB forces the emergency band deterministically without
        // depending on the host's current memory layout.
        let dir = tmp_utxo_dir("emergency");
        let store = UtxoStore::open_tuned(&dir, 256 << 20, 64 << 20).unwrap();
        let file_dir = make_many_blk_files(4);
        let cache = ThreadFileCache::with_capacity(&file_dir, 4);

        let mut state = PressureState::new(4);
        let t0 = std::time::Instant::now();
        // First rising edge: gentle file-LRU trim only.
        assert_eq!(
            state.poll(true, 0, u64::MAX, t0, Some(&store), &cache).unwrap(),
            0
        );
        assert_eq!(state.file_cache_bound, 3);
        assert_eq!(store.cache_stats().unwrap().budget_bytes, 64 << 20);

        // Emergency band: even 1 ms later (well inside the 2 s cooldown) the
        // controller sheds 50% of both UTXO caches instead of waiting.
        let freed = state
            .poll(
                true,
                0,
                1,
                t0 + std::time::Duration::from_millis(1),
                Some(&store),
                &cache,
            )
            .unwrap();
        assert_eq!(
            freed,
            ((64 << 20) - (64 << 20) / 2) + ((256 << 20) - (256 << 20) / 2)
        );
        assert_eq!(store.cache_stats().unwrap().budget_bytes, 32 << 20);
        assert_eq!(store.block_cache_capacity(), 128 << 20);
        assert_eq!(state.file_cache_bound, 1);

        // A second emergency poll immediately sheds another 50% of what
        // remains — the band intentionally outruns burst growth.
        let freed2 = state
            .poll(
                true,
                0,
                1,
                t0 + std::time::Duration::from_millis(2),
                Some(&store),
                &cache,
            )
            .unwrap();
        assert_eq!(freed2, (16 << 20) + (64 << 20));
        assert_eq!(store.cache_stats().unwrap().budget_bytes, 16 << 20);
        assert_eq!(store.block_cache_capacity(), 64 << 20);

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&file_dir);
    }

    #[test]
    fn wait_for_consumer_exempts_next_height_spins_until_caught_up_and_aborts_on_trip() {
        let next_h = AtomicU32::new(0);
        let reorder = AtomicUsize::new(0);
        let done = std::sync::atomic::AtomicBool::new(false);
        let quiet_wd = crate::bench::OomWatchdog::start(u64::MAX);

        // Within `reorder_high` window: returns immediately.
        wait_for_consumer(2, 4, &next_h, &reorder, &quiet_wd, &done).unwrap();

        // Even when `reorder > reorder_high`, the worker holding `next_h` is
        // exempt so the consumer can never deadlock.
        reorder.store(99, Ordering::Relaxed);
        wait_for_consumer(0, 4, &next_h, &reorder, &quiet_wd, &done).unwrap();
        reorder.store(0, Ordering::Relaxed);

        // Ahead of `next_h + reorder_high`: spins briefly until consumer
        // advances `next_h`.
        let next_h_arc = Arc::new(AtomicU32::new(0));
        let next_h_bg = Arc::clone(&next_h_arc);
        let advancer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            next_h_bg.store(10, Ordering::Relaxed);
        });
        wait_for_consumer(10, 2, &next_h_arc, &reorder, &quiet_wd, &done).unwrap();
        advancer.join().unwrap();

        // When `consumer_done` flips (`DoneGuard` dropped on consumer/worker
        // error), parked sibling workers wake immediately instead of spinning
        // forever.
        let done_arc = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_bg = Arc::clone(&done_arc);
        let aborter = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            let _g = DoneGuard(&done_bg);
        });
        let done_err =
            wait_for_consumer(50, 2, &next_h, &reorder, &quiet_wd, &done_arc).unwrap_err();
        aborter.join().unwrap();
        assert!(done_err.to_string().contains("aborted"), "got {done_err}");

        // When the watchdog trips while parked, returns the watchdog error
        // rather than spinning forever.
        let tripped_wd = crate::bench::OomWatchdog::start(1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !tripped_wd.is_tripped() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let err = wait_for_consumer(50, 2, &next_h, &reorder, &tripped_wd, &done).unwrap_err();
        assert!(err.to_string().contains("watchdog"));
    }

    #[test]
    fn send_work_item_surfaces_watchdog_cause_when_consumer_drops() {
        let quiet_wd = crate::bench::OomWatchdog::start(u64::MAX);
        let (tx, rx) = bounded::<WorkItem>(2);
        send_work_item(&tx, WorkItem::Skipped { height: 0 }, &quiet_wd).unwrap();
        drop(rx);

        // Consumer dropped without a watchdog trip: reports "consumer dropped".
        let e = send_work_item(&tx, WorkItem::Skipped { height: 1 }, &quiet_wd).unwrap_err();
        assert!(e.to_string().contains("consumer dropped"), "got {e}");

        // Consumer dropped because watchdog tripped: surfaces watchdog error.
        let tripped_wd = crate::bench::OomWatchdog::start(1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !tripped_wd.is_tripped() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let e2 = send_work_item(&tx, WorkItem::Skipped { height: 2 }, &tripped_wd).unwrap_err();
        assert!(e2.to_string().contains("watchdog"), "got {e2}");
    }

    #[test]
    fn consume_ordered_aborts_on_tripped_watchdog_and_early_channel_close() {
        let root = tmp_utxo_dir("consume-abort");
        let utxo_dir = root.join("utxo");
        let out_dir = root.join("out");
        std::fs::create_dir_all(&out_dir).unwrap();
        let store = UtxoBackend::Single(Arc::new(UtxoStore::open(&utxo_dir).unwrap()));
        let disk_cfg = DiskGuardConfig {
            checkpoint_file: root.join("checkpoints.txt"),
            network: bidx_core::Network::Regtest,
            index_root: root.clone(),
            tracked_dirs: vec![utxo_dir.clone(), out_dir.clone()],
        };
        let recorder = DiskRecorder::new(disk_cfg);
        let progress = ProgressBar::hidden();
        let missing = AtomicU64::new(0);
        let reorder = AtomicUsize::new(0);
        let next_h = AtomicU32::new(0);
        let file_cache = ThreadFileCache::with_capacity(&root, 2);

        // 1. Producer closes channel before delivering all heights: fails loudly.
        let (tx, rx) = bounded::<WorkItem>(2);
        drop(tx);
        let e1 = consume_ordered(
            rx,
            0,
            2,
            SinkBackend::Parquet {
                out_dir: out_dir.clone(),
                blocks_per_part: 10,
                start_part: 0,
                sink_cfg: SinkConfig::default(),
                part_tx: None,
            },
            &store,
            &progress,
            None,
            &missing,
            &recorder,
            &reorder,
            &next_h,
            None,
            &file_cache,
            None,
            2,
            None,
            None,
            0,
        )
        .unwrap_err();
        assert!(e1.to_string().contains("channel closed early"), "got {e1}");

        // 2. Tripped watchdog aborts cleanly on the next drained block.
        let tripped_wd = crate::bench::OomWatchdog::start(1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !tripped_wd.is_tripped() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let (tx2, rx2) = bounded::<WorkItem>(2);
        let dummy_block = FullBlock {
            block_row: bidx_core::BlockRow {
                height: 0,
                hash: [0u8; 32],
                prev_hash: [0u8; 32],
                merkle_root: [0u8; 32],
                time: 0,
                bits: 0,
                nonce: 0,
                version: 1,
                tx_count: 0,
                size: 80,
                weight: 320,
                total_fee: 0,
                coinbase_value: 0,
                blk_file_id: 0,
                blk_data_offset: 8,
            },
            txs: Vec::new(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            witnesses: Vec::new(),
        };
        tx2.send(WorkItem::Block {
            height: 0,
            block: dummy_block,
        })
        .unwrap();
        drop(tx2);
        let e2 = consume_ordered(
            rx2,
            0,
            1,
            SinkBackend::Parquet {
                out_dir: out_dir.clone(),
                blocks_per_part: 10,
                start_part: 0,
                sink_cfg: SinkConfig::default(),
                part_tx: None,
            },
            &store,
            &progress,
            None,
            &missing,
            &recorder,
            &reorder,
            &next_h,
            Some(&tripped_wd),
            &file_cache,
            None,
            2,
            None,
            None,
            0,
        )
        .unwrap_err();
        assert!(e2.to_string().contains("watchdog"), "got {e2}");

        // 3. Progress bar tracks cumulative raw blockchain bytes (applied + skipped).
        let byte_progress = ProgressBar::hidden();
        let idx = bidx_core::ChainIndex {
            by_height: vec![
                BlockLocation {
                    file_id: 0,
                    offset: 0,
                    record_len: 108, // 100 data bytes
                },
                BlockLocation {
                    file_id: 0,
                    offset: 108,
                    record_len: 258, // 250 data bytes (skipped orphan)
                },
                BlockLocation {
                    file_id: 0,
                    offset: 366,
                    record_len: 408, // 400 data bytes
                },
            ],
            block_hashes: vec![bidx_core::Hash32::ZERO; 3],
            hash_to_height: rustc_hash::FxHashMap::default(),
            file_data_end: vec![774],
            file_max_height: vec![2],
        };
        assert_eq!(idx.range_data_bytes(0, 3), 750);
        byte_progress.set_length(idx.range_data_bytes(0, 3));
        let (tx3, rx3) = bounded::<WorkItem>(4);
        let mk_blk = |h: u32, sz: u32| FullBlock {
            block_row: bidx_core::BlockRow {
                height: h,
                size: sz,
                weight: sz * 4,
                ..Default::default()
            },
            txs: Vec::new(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            witnesses: Vec::new(),
        };
        tx3.send(WorkItem::Block {
            height: 0,
            block: mk_blk(0, 100),
        })
        .unwrap();
        tx3.send(WorkItem::Skipped { height: 1 }).unwrap();
        tx3.send(WorkItem::Block {
            height: 2,
            block: mk_blk(2, 400),
        })
        .unwrap();
        drop(tx3);
        let next_h3 = AtomicU32::new(0);
        let reorder3 = AtomicUsize::new(0);
        consume_ordered(
            rx3,
            0,
            3,
            SinkBackend::Parquet {
                out_dir: out_dir.clone(),
                blocks_per_part: 10,
                start_part: 0,
                sink_cfg: SinkConfig::default(),
                part_tx: None,
            },
            &store,
            &byte_progress,
            None,
            &missing,
            &recorder,
            &reorder3,
            &next_h3,
            None,
            &file_cache,
            None,
            2,
            Some(&idx),
            None,
            0,
        )
        .unwrap();
        assert_eq!(
            byte_progress.position(),
            750,
            "progress position must equal total blockchain bytes parsed + skipped"
        );
        assert_eq!(byte_progress.length(), Some(750));

        let _ = std::fs::remove_dir_all(&root);
    }

    /// A unique temp dir for a UTXO store in a pipeline test.
    fn tmp_utxo_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "bidx-shed-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn thread_file_cache_shrink_to_lowers_the_bound_and_evicts() {
        // `shrink_to` is the relief lever: it must lower the resident bound and
        // evict down to it, and must never grow the bound back (a later, larger
        // request is ignored).
        let n = 8u32;
        let dir = make_many_blk_files(n);
        let cache = ThreadFileCache::with_capacity(&dir, 8);
        let loc = |file_id: u32| BlockLocation {
            file_id,
            offset: 0,
            record_len: (BLOCK_HEADER_LEN + 1 + 47 + 8) as u32,
        };
        for file_id in 0..n {
            cache.block_bytes(&loc(file_id)).unwrap();
        }
        assert_eq!(cache.resident(), 8);
        cache.shrink_to(3);
        assert!(cache.resident() <= 3, "shrink must evict to the new bound");
        // Opening more files now stays under the lowered bound.
        for file_id in 0..n {
            cache.block_bytes(&loc(file_id)).unwrap();
        }
        assert!(cache.resident() <= 3);
        // A grow request is a no-op, so relief is not silently undone.
        cache.shrink_to(16);
        cache.block_bytes(&loc(0)).unwrap();
        assert!(cache.resident() <= 3, "shrink_to must not grow the bound");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A transport that reports one stale `getchaintips` branch and serves the
    /// header chain for it, so `run_parse`'s disk pre-flight and orphan fetch
    /// run against scripted data instead of a live node.
    struct OrphanRpc {
        node_tip: u32,
        /// Stale tip hash (height node_tip); its parent is the next entry.
        branch: Vec<bidx_core::Hash32>,
    }

    impl bidx_live::RpcTransport for OrphanRpc {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, bidx_live::RpcError> {
            let method = body["method"].as_str().unwrap_or("");
            let result = match method {
                "getblockcount" => serde_json::json!(self.node_tip),
                "getchaintips" => serde_json::json!([{
                    "height": self.node_tip,
                    "hash": self.branch[0].to_hex(),
                    // Only the stale tip is orphaned; its ancestors are shared
                    // with the active chain.
                    "branchlen": 1,
                    "status": "valid-fork",
                }]),
                "getblockheader" => {
                    // The requested hash is params[0]; find it in the branch and
                    // return its parent (or null previous for the last entry).
                    let want = body["params"][0].as_str().unwrap_or("");
                    let idx = self
                        .branch
                        .iter()
                        .position(|h| h.to_hex() == want)
                        .unwrap_or(0);
                    let prev = self.branch.get(idx + 1).map(|h| h.to_hex());
                    serde_json::json!({
                        "hash": want,
                        "height": self.node_tip.saturating_sub(idx as u32),
                        "confirmations": 0,
                        "previousblockhash": prev,
                    })
                }
                _ => serde_json::Value::Null,
            };
            Ok(serde_json::json!({ "result": result, "error": null }))
        }
    }

    #[test]
    fn run_parse_pre_flight_skips_orphan_blocks_end_to_end() {
        // Build a 4-block chain, report block 1 as a stale (orphan) branch tip,
        // and confirm run_parse still succeeds while block 1 is skipped.
        let (blocks_dir, hashes) = make_chain(4);
        let out = std::env::temp_dir().join(format!("bidx-pf-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-pf-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();

        // Stale branch: block 1 (tip). branchlen=1 means only block 1 is
        // orphaned; block 0 is shared with the active chain.
        let transport = OrphanRpc {
            node_tip: 3,
            branch: vec![hashes[1], hashes[0]],
        };

        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(4),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: Some("http://unused".into()),
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: Some(Box::new(transport)),
        })
        .expect("run_parse with orphan skip");

        // The blocks table must contain heights 0, 2, 3 — never the orphan 1.
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let part = out.join("blocks/part-00000.parquet");
        let f = std::fs::File::open(&part).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .build()
            .unwrap();
        let mut heights = Vec::new();
        for b in reader {
            let b = b.unwrap();
            let col = b
                .column_by_name("height")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .unwrap();
            for i in 0..col.len() {
                heights.push(col.value(i));
            }
        }
        heights.sort_unstable();
        assert_eq!(heights, vec![0, 2, 3], "orphan height 1 must be skipped");

        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_parse_without_rpc_url_skips_pre_flight() {
        // The `else` branch (no rpc_url): the log line runs and parsing proceeds.
        // skip_disk_check=false forces entry into the block, with rpc_url None.
        let (blocks_dir, _) = make_chain(2);
        let out = std::env::temp_dir().join(format!("bidx-norpc-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-norpc-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(2),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("run_parse without rpc");
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_parse_builds_an_http_client_when_no_transport_injected() {
        // With rpc_url set and rpc_transport None, run_parse must construct a
        // real NodeClient from the URL (the production path). Pointing at a
        // dead endpoint with no cookie makes `NodeClient::new` fail, and the
        // `?` must attach the "init RPC client" context.
        let (blocks_dir, _) = make_chain(2);
        let out = std::env::temp_dir().join(format!("bidx-http-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-http-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        let e = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(2),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: Some("http://127.0.0.1:1".into()),
            rpc_cookie: Some(utxo.join("nonexistent.cookie")), // missing cookie → NodeClient::new errors
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect_err("missing credentials must fail");
        assert!(format!("{:#}", e).contains("init RPC client"), "got: {e:#}");
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    /// Transport that answers `getblockcount` but fails `getchaintips`, so the
    /// pre-flight succeeds and the orphan fetch hits its non-fatal error arm.
    struct TipsFailRpc {
        node_tip: u32,
    }

    impl bidx_live::RpcTransport for TipsFailRpc {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, bidx_live::RpcError> {
            match body["method"].as_str().unwrap_or("") {
                "getblockcount" => {
                    Ok(serde_json::json!({ "result": self.node_tip, "error": null }))
                }
                _ => Err(bidx_live::RpcError::BadResponse(
                    "getchaintips exploded".into(),
                )),
            }
        }
    }

    #[test]
    fn run_parse_continues_when_orphan_fetch_fails() {
        // The orphan fetch is best-effort: a failure logs a warning and parsing
        // proceeds with no orphan filter, so the run still writes its output.
        let (blocks_dir, _) = make_chain(2);
        let out = std::env::temp_dir().join(format!("bidx-tipfail-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-tipfail-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(2),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: Some("http://unused".into()),
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: Some(Box::new(TipsFailRpc { node_tip: 1 })),
        })
        .expect("orphan fetch failure must be non-fatal");
        // Both heights were indexed despite the failed orphan fetch.
        assert!(out.join("blocks/part-00000.parquet").exists());
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    /// A transport that reports a tip but whose `getchaintips` returns an empty
    /// list, so the pre-flight runs and the orphan arm takes its `Ok(_)` /
    /// "no orphaned blocks" branch.
    struct NoTipsRpc;

    impl bidx_live::RpcTransport for NoTipsRpc {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, bidx_live::RpcError> {
            let result = match body["method"].as_str().unwrap_or("") {
                "getblockcount" => serde_json::json!(1),
                "getchaintips" => serde_json::json!([]),
                _ => serde_json::Value::Null,
            };
            Ok(serde_json::json!({ "result": result, "error": null }))
        }
    }

    #[test]
    fn run_parse_auto_detects_network_and_defaults_checkpoint_path() {
        // Covers the three "not provided" fallbacks at the top of `run_parse`:
        //   * `network: None`  -> detect from the blk file's magic bytes;
        //   * `checkpoint_file: None` -> derive `<parent-of-utxo>/bidx-…txt`;
        //   * a checkpoint file that already holds an entry -> the
        //     `read_checkpoints(..).last().map(..)` arm is taken.
        // Also exercises the empty `getchaintips` (no-orphans) log branch.
        let (blocks_dir, _) = make_chain(2);
        // `make_chain` writes mainnet magic, so auto-detection must yield Mainnet.
        let out = std::env::temp_dir().join(format!("bidx-autonet-out-{}", std::process::id()));
        let utxo_parent =
            std::env::temp_dir().join(format!("bidx-autonet-parent-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo_parent);
        std::fs::create_dir_all(&utxo_parent).unwrap();
        let utxo = utxo_parent.join("utxo");
        std::fs::create_dir_all(&utxo).unwrap();
        // Pre-seed the *default* checkpoint file (derived from the utxo parent)
        // so `read_checkpoints` returns a non-empty history.
        let default_ckpt = utxo_parent.join(crate::diskguard::DEFAULT_CHECKPOINT_FILE_NAME);
        bidx_core::append_checkpoint(
            &default_ckpt,
            bidx_core::Network::Mainnet,
            bidx_core::DiskCheckpoint {
                height: 1,
                total_bytes: 1024,
            },
        )
        .unwrap();

        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(2),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: Some("http://unused".into()),
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: None,         // exercise auto-detect
            checkpoint_file: None, // exercise the default-path fallback
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: Some(Box::new(NoTipsRpc)),
        })
        .expect("run_parse with auto-detected network and default checkpoint path");

        assert!(out.join("blocks/part-00000.parquet").exists());
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo_parent);
    }

    #[test]
    fn run_parse_orphan_at_final_height_finishes_cleanly() {
        // The orphan is the last height in range, so the ordered consumer's
        // skip loop reaches `next == end` and must finish the sink and return
        // Ok (rather than falling through to the "channel closed early" bail).
        let (blocks_dir, hashes) = make_chain(3);
        let out = std::env::temp_dir().join(format!("bidx-lastorph-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-lastorph-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        // branchlen=1: only height 2 (the tip) is orphaned.
        let transport = OrphanRpc {
            node_tip: 2,
            branch: vec![hashes[2]],
        };
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(3),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: Some("http://unused".into()),
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: Some(Box::new(transport)),
        })
        .expect("orphan at final height must finish cleanly");

        // Heights 0 and 1 are present; the orphaned height 2 is absent.
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let part = out.join("blocks/part-00000.parquet");
        let f = std::fs::File::open(&part).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .build()
            .unwrap();
        let mut heights = Vec::new();
        for b in reader {
            let b = b.unwrap();
            let col = b
                .column_by_name("height")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .unwrap();
            for i in 0..col.len() {
                heights.push(col.value(i));
            }
        }
        heights.sort_unstable();
        assert_eq!(heights, vec![0, 1], "orphan height 2 must be skipped");
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    /// Transport whose `getchaintips` reports only an active tip, so
    /// `orphan_block_hashes` returns an empty set (the "no orphans" branch).
    struct NoOrphanRpc {
        node_tip: u32,
    }

    impl bidx_live::RpcTransport for NoOrphanRpc {
        fn roundtrip(
            &self,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, bidx_live::RpcError> {
            let result = match body["method"].as_str().unwrap_or("") {
                "getblockcount" => serde_json::json!(self.node_tip),
                "getchaintips" => serde_json::json!([{
                    "height": self.node_tip,
                    "hash": format!("{:064x}", self.node_tip),
                    "branchlen": 0u32,
                    "status": "active",
                }]),
                _ => serde_json::Value::Null,
            };
            Ok(serde_json::json!({ "result": result, "error": null }))
        }
    }

    #[test]
    fn run_parse_with_no_orphans_indexes_every_height() {
        // The node reports only an active tip, so the orphan set is empty and
        // every height in range is indexed (the "no orphaned blocks" branch).
        let (blocks_dir, _) = make_chain(3);
        let out = std::env::temp_dir().join(format!("bidx-noorph-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-noorph-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(3),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: Some("http://unused".into()),
            rpc_cookie: None,
            skip_disk_check: false,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: Some(Box::new(NoOrphanRpc { node_tip: 2 })),
        })
        .expect("run_parse with no orphans");

        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let part = out.join("blocks/part-00000.parquet");
        let f = std::fs::File::open(&part).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .build()
            .unwrap();
        let mut heights = Vec::new();
        for b in reader {
            let b = b.unwrap();
            let col = b
                .column_by_name("height")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .unwrap();
            for i in 0..col.len() {
                heights.push(col.value(i));
            }
        }
        heights.sort_unstable();
        assert_eq!(
            heights,
            vec![0, 1, 2],
            "all heights indexed when no orphans"
        );
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_parse_accounts_fees_for_non_coinbase_spends() {
        // Block 1 spends block 0's 100-sat coinbase output for a 60-sat output,
        // so its total_fee is 40. This exercises the coinbase-flag scan and the
        // fee summation in the ordered consumer (all other fixtures are
        // coinbase-only, so the non-coinbase branch never runs).
        let (blocks_dir, _) = make_spend_chain();
        let out = std::env::temp_dir().join(format!("bidx-fee-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-fee-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(2),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("run_parse with a spend");

        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let part = out.join("blocks/part-00000.parquet");
        let f = std::fs::File::open(&part).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .build()
            .unwrap();
        let mut fees = std::collections::HashMap::new();
        for b in reader {
            let b = b.unwrap();
            let heights = b
                .column_by_name("height")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .unwrap();
            let tf = b
                .column_by_name("total_fee")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .unwrap();
            for i in 0..heights.len() {
                fees.insert(heights.value(i), tf.value(i));
            }
        }
        assert_eq!(fees.get(&0), Some(&0), "coinbase-only block has zero fee");
        assert_eq!(
            fees.get(&1),
            Some(&40),
            "block 1 fee = 100 spent - 60 out; got {fees:?}"
        );
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
    }

    fn write_fake_ch_script(tag: &str, body: String) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!(
            "bidx-pipe-ch-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    #[test]
    fn run_parse_streams_parts_to_clickhouse_and_unlinks_when_configured() {
        let _g = crate::testlock::fork_guard();
        let (blocks_dir, _) = make_chain(3);
        let out = std::env::temp_dir().join(format!("bidx-streamch-out-{}", std::process::id()));
        let utxo = std::env::temp_dir().join(format!("bidx-streamch-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();

        let script = write_fake_ch_script(
            "ok",
            "#!/bin/sh\nq=''\nfor a in \"$@\"; do case \"$a\" in --query=*) q=\"$a\";; esac; done\n\
             cat >/dev/null\necho \"$q\" >> \"$0.log\"\nexit 0\n"
                .to_string(),
        );
        let ch_cfg = bidx_loader::ChConfig {
            database: "btc".into(),
            ..bidx_loader::ChConfig::default()
        };
        let loader = bidx_loader::ChLoader::with_client(ch_cfg, script.clone());

        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out.clone(),
            utxo: utxo.clone(),
            start: 0,
            end: Some(3),
            blocks_per_part: 2, // rotates: part 0 = [0,1], part 1 = [2]
            threads: Some(2),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader,
                mode: StreamChMode::ParquetUpload {
                    unlink_loaded_parts: true,
                },
                profile: bidx_loader::schema::IndexProfile::Full,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("streaming parse to ClickHouse");

        let log = std::fs::read_to_string(format!("{}.log", script.display())).unwrap();
        assert!(log.contains("DROP VIEW IF EXISTS btc.outputs_by_address_mv"));
        for entity in bidx_loader::schema::ENTITIES {
            assert!(log.contains(&format!("INSERT INTO btc.{entity} FORMAT Parquet")));
            assert!(
                !out.join(entity).join("part-00000.parquet").exists(),
                "part 0 must be unlinked for {entity}"
            );
            assert!(
                !out.join(entity).join("part-00001.parquet").exists(),
                "part 1 must be unlinked for {entity}"
            );
        }
        assert!(log.contains("INSERT INTO btc.utxos_by_address ("));
        assert!(log.contains("INSERT INTO btc.outputs_by_address "));
        assert!(log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS btc.outputs_by_address_mv"));

        // Direct RowBinary mode (`--direct-clickhouse`): bypasses Parquet files
        // completely and streams directly over `FORMAT RowBinary` pipes.
        let bin_row_path =
            std::env::temp_dir().join(format!("bidx-directch-row-{}.bin", std::process::id()));
        let mut raw_33 = vec![2u8];
        raw_33.extend_from_slice(&[0x11; 32]);
        std::fs::write(&bin_row_path, &raw_33).unwrap();
        let direct_script = write_fake_ch_script(
            "direct-ok",
            format!(
                "#!/bin/sh\nq=''\nfor a in \"$@\"; do case \"$a\" in --query=*) q=\"$a\";; esac; done\n\
                 case \"$q\" in *SELECT*DISTINCT*script_type*) cat '{}'; exit 0;; esac\n\
                 cat >/dev/null\necho \"$q\" >> \"$0.log\"\nexit 0\n",
                bin_row_path.display()
            ),
        );
        let direct_loader = bidx_loader::ChLoader::with_client(
            bidx_loader::ChConfig {
                database: "btc".into(),
                ..bidx_loader::ChConfig::default()
            },
            direct_script.clone(),
        );
        let out_direct =
            std::env::temp_dir().join(format!("bidx-directch-out-{}", std::process::id()));
        let utxo_direct =
            std::env::temp_dir().join(format!("bidx-directch-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out_direct);
        let _ = fs::remove_dir_all(&utxo_direct);
        std::fs::create_dir_all(&utxo_direct).unwrap();
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out_direct.clone(),
            utxo: utxo_direct.clone(),
            start: 1, // exercises non-genesis `skip_utxos_by_address = false` branch
            end: Some(3),
            blocks_per_part: 2,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo_direct.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: true,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: direct_loader,
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .expect("direct RowBinary parse to ClickHouse");
        assert!(
            !out_direct.exists(),
            "direct RowBinary mode must write zero Parquet files"
        );
        let dlog = std::fs::read_to_string(format!("{}.log", direct_script.display())).unwrap();
        assert!(dlog.contains("INSERT INTO btc.blocks ("));
        assert!(dlog.contains("INSERT INTO btc.inputs ("));
        assert!(!dlog.contains("INSERT INTO btc.outputs_by_address "));
        let _ = fs::remove_dir_all(&utxo_direct);
        let _ = fs::remove_file(&bin_row_path);
        let _ = fs::remove_file(format!("{}.log", direct_script.display()));
        let _ = fs::remove_file(&direct_script);

        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&out);
        let _ = fs::remove_dir_all(&utxo);
        let _ = fs::remove_file(format!("{}.log", script.display()));
        let _ = fs::remove_file(&script);
    }

    #[test]
    fn run_parse_surfaces_consumer_and_clickhouse_streaming_failures() {
        let _g = crate::testlock::fork_guard();
        let (blocks_dir, _) = make_chain(8);
        let utxo = std::env::temp_dir().join(format!("bidx-cherr-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();

        // 1) Consumer fails without ClickHouse streaming (`out/blocks` is a regular
        //    file, so pre-flight passes on `out` itself while ParquetSink fails inside
        //    the consumer thread).
        let bad_out = std::env::temp_dir().join(format!("bidx-cherr-file-{}", std::process::id()));
        let _ = fs::remove_dir_all(&bad_out);
        std::fs::create_dir_all(&bad_out).unwrap();
        std::fs::write(bad_out.join("blocks"), "not-a-dir").unwrap();
        assert!(run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: bad_out.clone(),
            utxo: utxo.join("u1"),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c1")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .is_err());
        let _ = fs::remove_dir_all(&bad_out);

        // 2) `begin_streaming_load` fails before RocksDB opens (`SELECT 1` and
        //    `system.tables` pass pre-flight, `DROP VIEW` fails).
        let fail_all = write_fake_ch_script(
            "begin-fail",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *system.tables*) echo 1; exit 0;; *DROP*) echo 'ch down' >&2; exit 1;; esac; done\nexit 0\n".to_string(),
        );
        let out2 = std::env::temp_dir().join(format!("bidx-cherr-o2-{}", std::process::id()));
        let e2 = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out2.clone(),
            utxo: utxo.join("u2"),
            start: 0,
            end: Some(2),
            blocks_per_part: 1,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c2")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: bidx_loader::ChLoader::with_client(
                    bidx_loader::ChConfig::default(),
                    fail_all.clone(),
                ),
                mode: StreamChMode::ParquetServerFile {
                    unlink_loaded_parts: false,
                },
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(format!("{e2:#}").contains("prepare ClickHouse"), "{e2:#}");
        let _ = fs::remove_file(&fail_all);

        // 3) `load_part` fails across 8 parts (`blocks_per_part: 1`), forcing
        //    the sink to hit `part_tx.send` error and surfacing the underlying
        //    ClickHouse part-load error; also test 1-part failure where
        //    `consumer` finishes cleanly before `ch_handle.join()` surfaces it.
        let fail_insert = write_fake_ch_script(
            "part-fail",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in --query=*INSERT*) echo 'part boom' >&2; exit 1;; esac; done\nexit 0\n"
                .to_string(),
        );
        for (end_h, tag) in [(8u32, "many"), (1u32, "one")] {
            let out_p =
                std::env::temp_dir().join(format!("bidx-cherr-{tag}-{}", std::process::id()));
            let ep = run_parse(ParseConfig {
                blocks_dir: blocks_dir.clone(),
                out: out_p.clone(),
                utxo: utxo.join(format!("u-{tag}")),
                start: 0,
                end: Some(end_h),
                blocks_per_part: 1,
                threads: Some(1),
                rpc_url: None,
                rpc_cookie: None,
                skip_disk_check: true,
                skip_preflight: false,
                network: Some(bidx_core::Network::Mainnet),
                checkpoint_file: Some(utxo.join(format!("c-{tag}"))),
                orphan_blocks: None,
                capture_witness: false,
                block_cache_mb: Some(16),
                utxo_cache_mb: Some(4),
                stats_interval: 0,
                stream_clickhouse: Some(StreamClickHouseConfig {
                    loader: bidx_loader::ChLoader::with_client(
                        bidx_loader::ChConfig::default(),
                        fail_insert.clone(),
                    ),
                    mode: StreamChMode::ParquetServerFile {
                        unlink_loaded_parts: false,
                    },
                    profile: bidx_loader::schema::IndexProfile::Serving,
                }),
                use_rev_files: false,
                sharded_utxo: false,
                flat_utxo: false,
                partition_workers: None,
            memory_budget_mb: None,
                prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
                rpc_transport: None,
            })
            .unwrap_err();
            assert!(
                format!("{ep:#}").contains("ClickHouse load of part"),
                "{ep:#}"
            );
            let _ = fs::remove_dir_all(&out_p);
        }
        let _ = fs::remove_file(&fail_insert);

        // 4) `finish_streaming_load_with` fails on backfill (`MATERIALIZE PROJECTION`).
        let fail_finish = write_fake_ch_script(
            "finish-fail",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *MATERIALIZE*PROJECTION*) echo 'backfill boom' >&2; exit 1;; esac; done\ncat >/dev/null\nexit 0\n"
                .to_string(),
        );
        let out4 = std::env::temp_dir().join(format!("bidx-cherr-o4-{}", std::process::id()));
        let e4 = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out4.clone(),
            utxo: utxo.join("u4"),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c4")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: bidx_loader::ChLoader::with_client(
                    bidx_loader::ChConfig::default(),
                    fail_finish.clone(),
                ),
                mode: StreamChMode::ParquetServerFile {
                    unlink_loaded_parts: false,
                },
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(format!("{e4:#}").contains("finalize ClickHouse"), "{e4:#}");
        let _ = fs::remove_file(&fail_finish);

        // 5) `stream_utxos_by_address` fails on live UTXO export (`INSERT INTO ... utxos_by_address`).
        let fail_utxo_export = write_fake_ch_script(
            "utxo-export-fail",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *INSERT*utxos_by_address*) echo 'utxo export boom' >&2; exit 1;; esac; done\ncat >/dev/null\nexit 0\n"
                .to_string(),
        );
        let out5 = std::env::temp_dir().join(format!("bidx-cherr-o5-{}", std::process::id()));
        let e5 = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: out5.clone(),
            utxo: utxo.join("u5"),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c5")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: bidx_loader::ChLoader::with_client(
                    bidx_loader::ChConfig::default(),
                    fail_utxo_export.clone(),
                ),
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(format!("{e5:#}").contains("export live UTXOs"), "{e5:#}");
        let _ = fs::remove_file(&fail_utxo_export);
        let _ = fs::remove_dir_all(&out5);

        // 6) `direct_sink_thread_main` fails on `writer.finish()` when a RowBinary pipe exits non-zero.
        let fail_direct_pipe = write_fake_ch_script(
            "direct-pipe-fail",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *FORMAT*RowBinary*) cat >/dev/null; echo 'pipe boom' >&2; exit 1;; esac; done\nexit 0\n"
                .to_string(),
        );
        let e6 = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: PathBuf::new(),
            utxo: utxo.join("u6"),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c6")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: bidx_loader::ChLoader::with_client(
                    bidx_loader::ChConfig::default(),
                    fail_direct_pipe.clone(),
                ),
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(
            format!("{e6:#}").contains("ClickHouse direct RowBinary finish failed"),
            "{e6:#}"
        );
        let _ = fs::remove_file(&fail_direct_pipe);

        // 7) `rebuild_address_and_scripthash_par` fails after `finish_streaming_load_with`.
        let fail_addr_rebuild = write_fake_ch_script(
            "addr-rebuild-fail",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *SELECT*DISTINCT*script_type*) echo 'addr rebuild boom' >&2; exit 1;; esac; done\ncat >/dev/null\nexit 0\n"
                .to_string(),
        );
        let e7 = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: PathBuf::new(),
            utxo: utxo.join("u7"),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(utxo.join("c7")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: bidx_loader::ChLoader::with_client(
                    bidx_loader::ChConfig::default(),
                    fail_addr_rebuild.clone(),
                ),
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(
            format!("{e7:#}").contains("rebuild address_prefix and scripthash_map"),
            "{e7:#}"
        );
        let _ = fs::remove_file(&fail_addr_rebuild);
        let _ = fs::remove_dir_all(&out2);
        let _ = fs::remove_dir_all(&out4);
        let _ = fs::remove_dir_all(&blocks_dir);
        let _ = fs::remove_dir_all(&utxo);
    }

    #[test]
    fn sink_thread_surfaces_dropped_part_channel_on_rotate_and_finish() {
        let out_rot =
            std::env::temp_dir().join(format!("bidx-sink-pdrop-rot-{}", std::process::id()));
        let (tx, rx) = bounded::<SinkMsg>(4);
        let (ptx, prx) = bounded::<u32>(1);
        drop(prx);
        tx.send(SinkMsg::Block {
            block: synthetic_full_block(0),
        })
        .unwrap();
        tx.send(SinkMsg::Block {
            block: synthetic_full_block(2),
        })
        .unwrap();
        drop(tx);
        let sink_ns = AtomicU64::new(0);
        let e_rot = sink_thread_main(
            rx,
            &out_rot,
            2,
            0,
            SinkConfig::default(),
            Some(ptx),
            None,
            &sink_ns,
        )
        .unwrap_err();
        assert!(e_rot.to_string().contains("stopped early"));
        let _ = fs::remove_dir_all(&out_rot);

        let out_fin =
            std::env::temp_dir().join(format!("bidx-sink-pdrop-fin-{}", std::process::id()));
        let (tx2, rx2) = bounded::<SinkMsg>(4);
        let (ptx2, prx2) = bounded::<u32>(1);
        drop(prx2);
        tx2.send(SinkMsg::Finish).unwrap();
        let e_fin = sink_thread_main(
            rx2,
            &out_fin,
            2,
            0,
            SinkConfig::default(),
            Some(ptx2),
            None,
            &sink_ns,
        )
        .unwrap_err();
        assert!(e_fin.to_string().contains("stopped early"));
        let _ = fs::remove_dir_all(&out_fin);

        // Also cover `direct_sink_thread_main` writing witness rows + recycling buffers.
        let _g = crate::testlock::fork_guard();
        let w_script =
            write_fake_ch_script("direct-wit", "#!/bin/sh\ncat >/dev/null\nexit 0\n".into());
        let writer = bidx_loader::live_insert::LiveChWriter::open_bulk(
            &bidx_loader::ChConfig::default(),
            w_script.clone(),
            true,
        )
        .unwrap();
        let (dtx, drx) = bounded::<SinkMsg>(4);
        let (rtx, rrx) = bounded::<FullBlock>(4);
        let mut blk = synthetic_full_block(0);
        blk.witnesses.push(bidx_core::WitnessRow {
            height: 0,
            tx_index: 0,
            input_index: 0,
            item_index: 0,
            item_len: 2,
            item_bytes: vec![0xAA, 0xBB],
        });
        dtx.send(SinkMsg::Block { block: blk }).unwrap();
        dtx.send(SinkMsg::Finish).unwrap();
        direct_sink_thread_main(drx, writer, Some(rtx), &sink_ns).unwrap();
        assert!(sink_ns.load(Ordering::Relaxed) > 0);
        assert!(rrx.try_recv().is_ok());
        let _ = fs::remove_file(&w_script);

        // Exercise `ExportLiveUtxoErr` conversions on both `Load` and `Utxo` variants.
        let ue = ExportLiveUtxoErr::from(bidx_store::UtxoError::NoTip);
        let le_from_utxo: bidx_loader::LoadError = ue.into();
        assert!(le_from_utxo.to_string().contains("tip state missing"));
        let le_from_load: bidx_loader::LoadError =
            ExportLiveUtxoErr::Load(bidx_loader::LoadError::NoClient).into();
        assert!(matches!(le_from_load, bidx_loader::LoadError::NoClient));

        // Exercise worker parse-error abort path in `run_parse`: block 1 has a
        // truncated body (valid 80-byte header for `build_chain_index`, invalid
        // tx count / body for `parse_block_full_into`), so `r.is_err()` sets
        // `consumer_done_w` and returns the parse error cleanly.
        let bad_dir = std::env::temp_dir().join(format!("bidx-parse-werr-{}", std::process::id()));
        let bad_out =
            std::env::temp_dir().join(format!("bidx-parse-werr-out-{}", std::process::id()));
        let bad_utxo =
            std::env::temp_dir().join(format!("bidx-parse-werr-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&bad_dir);
        let _ = fs::remove_dir_all(&bad_out);
        let _ = fs::remove_dir_all(&bad_utxo);
        fs::create_dir_all(&bad_dir).unwrap();
        fs::create_dir_all(&bad_utxo).unwrap();
        let mut hdr = [0u8; BLOCK_HEADER_LEN];
        hdr[0] = 1;
        let mut raw = Vec::new();
        // Record payload = 81 bytes: 80-byte header + tx_count=2 with 0 tx bytes!
        raw.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        raw.extend_from_slice(&(81u32).to_le_bytes());
        raw.extend_from_slice(&hdr);
        raw.push(2u8); // non-zero trailing byte + claims 2 txs with none present
        fs::write(bad_dir.join("blk00000.dat"), &raw).unwrap();
        let werr = run_parse(ParseConfig {
            blocks_dir: bad_dir.clone(),
            out: bad_out.clone(),
            utxo: bad_utxo.clone(),
            start: 0,
            end: Some(1),
            blocks_per_part: 10,
            threads: Some(2),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            network: Some(bidx_core::Network::Mainnet),
            checkpoint_file: Some(bad_utxo.join("ckpts.txt")),
            orphan_blocks: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: false,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
            rpc_transport: None,
        })
        .unwrap_err();
        assert!(!werr.to_string().is_empty());
        let _ = fs::remove_dir_all(&bad_dir);
        let _ = fs::remove_dir_all(&bad_out);
        let _ = fs::remove_dir_all(&bad_utxo);

        // Exercise `record_worker_error` and `resolve_pipeline_error` on every
        // `(primary, secondary)` combination so secondary worker wakeups never
        // mask a consumer/sink root-cause error or a primary parse error.
        let slot: parking_lot::Mutex<Option<anyhow::Error>> = parking_lot::Mutex::new(None);
        let cd = std::sync::atomic::AtomicBool::new(false);
        record_worker_error(
            &slot,
            &cd,
            SecondaryWorkerAbort("pipeline aborted while waiting on consumer").into(),
        );
        assert!(cd.load(Ordering::Relaxed));
        assert!(is_secondary_worker_abort(slot.lock().as_ref().unwrap()));
        // Another secondary abort does not overwrite.
        record_worker_error(&slot, &cd, SecondaryWorkerAbort("consumer dropped").into());
        assert_eq!(
            slot.lock().as_ref().unwrap().to_string(),
            "pipeline aborted while waiting on consumer"
        );
        // A primary worker error DOES overwrite an earlier secondary abort.
        record_worker_error(&slot, &cd, anyhow::anyhow!("corrupt block at h=42"));
        assert_eq!(
            slot.lock().as_ref().unwrap().to_string(),
            "corrupt block at h=42"
        );
        // Once a primary error is recorded, a subsequent error does not overwrite it.
        record_worker_error(&slot, &cd, anyhow::anyhow!("later worker error"));
        assert_eq!(
            slot.lock().as_ref().unwrap().to_string(),
            "corrupt block at h=42"
        );

        assert!(resolve_pipeline_error(None, None).is_none());
        assert_eq!(
            resolve_pipeline_error(Some(anyhow::anyhow!("w-only")), None)
                .unwrap()
                .to_string(),
            "w-only"
        );
        assert_eq!(
            resolve_pipeline_error(None, Some(anyhow::anyhow!("c-only")))
                .unwrap()
                .to_string(),
            "c-only"
        );
        assert_eq!(
            resolve_pipeline_error(
                Some(SecondaryWorkerAbort("pipeline aborted while waiting on consumer").into()),
                Some(anyhow::anyhow!("No space left on device")),
            )
            .unwrap()
            .to_string(),
            "No space left on device"
        );
        assert_eq!(
            resolve_pipeline_error(
                Some(anyhow::anyhow!("corrupt varint")),
                Some(anyhow::anyhow!("channel closed early")),
            )
            .unwrap()
            .to_string(),
            "corrupt varint"
        );

        // deterministically exercise `consume_ordered`'s `sink_tx.send.is_err()`
        // -> `reap_dead_sink` branch by making `out_dir` a regular file so
        // `ParquetSink::create` fails immediately on `sink_thread` startup,
        // then feeding `SINK_CHANNEL_DEPTH + 2` blocks through `consume_ordered`.
        let n_dead = (SINK_CHANNEL_DEPTH + 2) as u32;
        let dead_utxo_dir =
            std::env::temp_dir().join(format!("bidx-dead-sink-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dead_utxo_dir);
        fs::create_dir_all(&dead_utxo_dir).unwrap();
        let dead_utxo = UtxoBackend::Single(Arc::new(UtxoStore::open(&dead_utxo_dir).unwrap()));
        let dead_out_file = dead_utxo_dir.join("not-a-dir");
        fs::write(&dead_out_file, b"regular file").unwrap();
        let (dead_tx, dead_rx) = bounded::<WorkItem>(n_dead as usize);
        for h in 0..n_dead {
            dead_tx
                .send(WorkItem::Block {
                    height: h,
                    block: synthetic_full_block(h),
                })
                .unwrap();
        }
        drop(dead_tx);
        let dead_err = consume_ordered(
            dead_rx,
            0,
            n_dead,
            SinkBackend::Parquet {
                out_dir: dead_out_file,
                blocks_per_part: 100,
                start_part: 0,
                sink_cfg: SinkConfig::default(),
                part_tx: None,
            },
            &dead_utxo,
            &ProgressBar::hidden(),
            None,
            &AtomicU64::new(0),
            &DiskRecorder::new(DiskGuardConfig {
                tracked_dirs: Vec::new(),
                index_root: dead_utxo_dir.clone(),
                checkpoint_file: dead_utxo_dir.join("ckpts"),
                network: bidx_core::Network::Mainnet,
            }),
            &AtomicUsize::new(0),
            &AtomicU32::new(0),
            None,
            &ThreadFileCache::with_capacity(&dead_utxo_dir, 2),
            None,
            2,
            None,
            None,
            0,
        )
        .unwrap_err();
        assert!(
            format!("{dead_err:#}").contains("sink thread failed"),
            "{dead_err:#}"
        );
        drop(dead_utxo);
        let _ = fs::remove_dir_all(&dead_utxo_dir);

        // Exercise `WINDOW_COALESCE_WAIT` out-of-order window coalescing inside
        // `consume_ordered`: deliver height 1 first so `buffer` holds a future
        // block while height 0 is missing, then stream a `Skipped` item, height 0,
        // and a burst of ready + skipped items on `rx` while `recv_timeout` waits.
        let coal_dir =
            std::env::temp_dir().join(format!("bidx-coalesce-utxo-{}", std::process::id()));
        let _ = fs::remove_dir_all(&coal_dir);
        fs::create_dir_all(&coal_dir).unwrap();
        let coal_utxo = UtxoBackend::Single(Arc::new(UtxoStore::open(&coal_dir).unwrap()));
        let coal_out = coal_dir.join("out");
        let (coal_tx, coal_rx) = bounded::<WorkItem>(16);
        let producer = std::thread::spawn(move || {
            // Send `Skipped(0)` first so `window.is_empty() && buffer.is_empty()`
            // exits at height 1, then send `Block(3)` so `buffer` is non-empty
            // while height 1 is missing.
            coal_tx.send(WorkItem::Skipped { height: 0 }).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(2));
            coal_tx
                .send(WorkItem::Block {
                    height: 3,
                    block: synthetic_full_block(3),
                })
                .unwrap();
            // Send `Skipped(2)` within 60µs (< `WINDOW_COALESCE_WAIT`) so
            // `recv_timeout` receives `Ok(WorkItem::Skipped)` directly! Then
            // wait 2ms so the next `recv_timeout` hits `Err(Timeout) => break`.
            std::thread::sleep(std::time::Duration::from_micros(60));
            coal_tx.send(WorkItem::Skipped { height: 2 }).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(2));
            // Queue `Block(1)` + `Skipped(4)` + `Block(5)` together so
            // `recv_timeout` gets `Block(1)` and its inner `try_recv` loop
            // drains both `Skipped(4)` and `Block(5)`.
            coal_tx
                .send(WorkItem::Block {
                    height: 1,
                    block: synthetic_full_block(1),
                })
                .unwrap();
            coal_tx.send(WorkItem::Skipped { height: 4 }).unwrap();
            coal_tx
                .send(WorkItem::Block {
                    height: 5,
                    block: synthetic_full_block(5),
                })
                .unwrap();
            drop(coal_tx);
        });
        consume_ordered(
            coal_rx,
            0,
            6,
            SinkBackend::Parquet {
                out_dir: coal_out,
                blocks_per_part: 100,
                start_part: 0,
                sink_cfg: SinkConfig::default(),
                part_tx: None,
            },
            &coal_utxo,
            &ProgressBar::hidden(),
            None,
            &AtomicU64::new(0),
            &DiskRecorder::new(DiskGuardConfig {
                tracked_dirs: Vec::new(),
                index_root: coal_dir.clone(),
                checkpoint_file: coal_dir.join("ckpts"),
                network: bidx_core::Network::Mainnet,
            }),
            &AtomicUsize::new(0),
            &AtomicU32::new(0),
            None,
            &ThreadFileCache::with_capacity(&coal_dir, 2),
            None,
            2,
            None,
            None,
            0,
        )
        .unwrap();
        producer.join().unwrap();
        drop(coal_utxo);
        let _ = fs::remove_dir_all(&coal_dir);
    }

    #[test]
    fn run_parse_use_rev_files_and_sharded_utxo_end_to_end_and_error_paths() {
        let _g = crate::testlock::fork_guard();
        let dir = tmp_utxo_dir("rev_and_sharded");
        let blocks_dir = dir.join("blocks");
        fs::create_dir_all(&blocks_dir).unwrap();

        // Build a 3-block chain spread across two files (`blk00000.dat` for h=0,1 and
        // `blk00001.dat` for h=2) so `ThreadRevCache::evict_file` is exercised on rollover!
        // Also test `ThreadRevCache` LRU eviction (`capacity = 1`).
        let mut spk = vec![0x76, 0xa9, 0x14];
        spk.extend_from_slice(&[0x33u8; 20]);
        spk.extend_from_slice(&[0x88, 0xac]);

        let cb0 = {
            let mut tx = Vec::new();
            tx.extend_from_slice(&1i32.to_le_bytes());
            tx.push(1);
            tx.extend_from_slice(&[0u8; 32]);
            tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
            tx.push(0);
            tx.extend_from_slice(&0u32.to_le_bytes());
            tx.push(1);
            tx.extend_from_slice(&50_0000_0000u64.to_le_bytes());
            tx.push(spk.len() as u8);
            tx.extend_from_slice(&spk);
            tx.extend_from_slice(&0x1111_2222u32.to_le_bytes());
            tx
        };
        let cb0_txid = bidx_core::dsha256(&cb0);

        let mut hdr0 = [0u8; BLOCK_HEADER_LEN];
        hdr0[0] = 1;
        hdr0[68..72].copy_from_slice(&1000u32.to_le_bytes());
        hdr0[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());
        let h0_hash = bidx_core::dsha256(&hdr0);

        let cb1 = synth_coinbase(25_0000_0000);
        let spend1 = {
            let mut tx = Vec::new();
            tx.extend_from_slice(&1i32.to_le_bytes());
            tx.push(1);
            tx.extend_from_slice(cb0_txid.as_bytes());
            tx.extend_from_slice(&0u32.to_le_bytes());
            tx.push(0);
            tx.extend_from_slice(&0u32.to_le_bytes());
            tx.push(1);
            tx.extend_from_slice(&49_9999_0000u64.to_le_bytes()); // fee = 10_000 sat
            tx.push(spk.len() as u8);
            tx.extend_from_slice(&spk);
            tx.extend_from_slice(&0x3333_4444u32.to_le_bytes());
            tx
        };
        let spend1_txid = bidx_core::dsha256(&spend1);

        let mut hdr1 = [0u8; BLOCK_HEADER_LEN];
        hdr1[0] = 2;
        hdr1[4..36].copy_from_slice(h0_hash.as_bytes());
        hdr1[68..72].copy_from_slice(&1001u32.to_le_bytes());
        hdr1[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());
        let h1_hash = bidx_core::dsha256(&hdr1);

        let cb2 = synth_coinbase(25_0000_0000);
        let spend2 = synth_spend(&spend1_txid, 0, 49_9998_0000); // fee = 10_000 sat
        let mut hdr2 = [0u8; BLOCK_HEADER_LEN];
        hdr2[0] = 3;
        hdr2[4..36].copy_from_slice(h1_hash.as_bytes());
        hdr2[68..72].copy_from_slice(&1002u32.to_le_bytes());
        hdr2[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());

        // Write `blk00000.dat` (h=0, h=1) and `blk00001.dat` (h=2).
        let mut blk0 = Vec::new();
        let p0_len = (BLOCK_HEADER_LEN + 1 + cb0.len()) as u32;
        blk0.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        blk0.extend_from_slice(&p0_len.to_le_bytes());
        blk0.extend_from_slice(&hdr0);
        blk0.push(1);
        blk0.extend_from_slice(&cb0);

        let p1_len = (BLOCK_HEADER_LEN + 1 + cb1.len() + spend1.len()) as u32;
        blk0.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        blk0.extend_from_slice(&p1_len.to_le_bytes());
        blk0.extend_from_slice(&hdr1);
        blk0.push(2);
        blk0.extend_from_slice(&cb1);
        blk0.extend_from_slice(&spend1);
        fs::write(blocks_dir.join("blk00000.dat"), &blk0).unwrap();

        let mut blk1 = Vec::new();
        let p2_len = (BLOCK_HEADER_LEN + 1 + cb2.len() + spend2.len()) as u32;
        blk1.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        blk1.extend_from_slice(&p2_len.to_le_bytes());
        blk1.extend_from_slice(&hdr2);
        blk1.push(2);
        blk1.extend_from_slice(&cb2);
        blk1.extend_from_slice(&spend2);
        fs::write(blocks_dir.join("blk00001.dat"), &blk1).unwrap();

        // Write matching `rev00000.dat` (genesis skipped -> 1 record for h=1) and `rev00001.dat` (h=2).
        let mut rev0 = Vec::new();
        bidx_parser::encode_rev_record(
            bidx_core::BLOCK_MAGIC,
            &h0_hash,
            &[vec![(0, true, 50_0000_0000, spk.clone())]],
            &mut rev0,
        );
        fs::write(blocks_dir.join("rev00000.dat"), &rev0).unwrap();

        let mut rev1 = Vec::new();
        bidx_parser::encode_rev_record(
            bidx_core::BLOCK_MAGIC,
            &h1_hash,
            &[vec![(1, false, 49_9999_0000, spk.clone())]],
            &mut rev1,
        );
        fs::write(blocks_dir.join("rev00001.dat"), &rev1).unwrap();

        // Exercise `ThreadRevCache` LRU eviction (`capacity = 1`), cache hit, and concurrent race branch.
        let rcache = ThreadRevCache::new(&blocks_dir, 1);
        assert!(Arc::ptr_eq(&rcache.get_file(0).unwrap(), &rcache.get_file(0).unwrap()));
        let _ = rcache.get_file(1).unwrap(); // evicts file 0 when capacity == 1
        let _ = rcache.get_file(0).unwrap();

        // 1) Conflicting `--use-rev-files` + `--sharded-utxo` fails immediately.
        let conflict = run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: dir.join("out_conflict"),
            utxo: PathBuf::new(),
            start: 0,
            end: None,
            blocks_per_part: 10,
            threads: Some(1),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: true,
            checkpoint_file: None,
            network: Some(bidx_core::Network::Mainnet),
            orphan_blocks: None,
            rpc_transport: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: true,
            sharded_utxo: true,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
        });
        assert!(conflict.is_err());

        // 2) `--use-rev-files` with empty `utxo` + `DirectRowBinary` ClickHouse streaming
        //    resolves fees in parallel on Rayon workers with zero RocksDB directory created!
        let bin_row_path = dir.join("addr_row.bin");
        let mut raw_33 = vec![2u8];
        raw_33.extend_from_slice(&[0x33; 32]);
        fs::write(&bin_row_path, &raw_33).unwrap();
        let ch_script = write_fake_ch_script(
            "rev-direct",
            format!(
                "#!/bin/sh\nq=''\nfor a in \"$@\"; do case \"$a\" in --query=*) q=\"$a\";; esac; done\n\
                 case \"$q\" in *SELECT*DISTINCT*script_type*) cat '{}'; exit 0;; esac\n\
                 cat >/dev/null\nexit 0\n",
                bin_row_path.display()
            ),
        );
        let ch_loader = bidx_loader::ChLoader::with_client(
            bidx_loader::ChConfig {
                database: "btc".into(),
                ..bidx_loader::ChConfig::default()
            },
            ch_script.clone(),
        );
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: PathBuf::new(),
            utxo: PathBuf::new(),
            start: 0,
            end: None,
            blocks_per_part: 10,
            threads: Some(2),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            checkpoint_file: Some(dir.join("ckpts_rev.txt")),
            network: Some(bidx_core::Network::Mainnet),
            orphan_blocks: None,
            rpc_transport: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 1,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: ch_loader.clone(),
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: true,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
        })
        .expect("use_rev_files direct parse");

        // 3) `--sharded-utxo` full run with `DirectRowBinary` exports live UTXOs from flushed shards!
        let sharded_utxo_dir = dir.join("utxo_sharded");
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: PathBuf::new(),
            utxo: sharded_utxo_dir.clone(),
            start: 0,
            end: None,
            blocks_per_part: 10,
            threads: Some(2),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: false,
            checkpoint_file: Some(dir.join("ckpts_sharded.txt")),
            network: Some(bidx_core::Network::Mainnet),
            orphan_blocks: None,
            rpc_transport: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 1,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: ch_loader,
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: false,
            sharded_utxo: true,
            flat_utxo: false,
            partition_workers: None,
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
        })
        .expect("sharded_utxo direct parse");

        // 3b) Project 12: `--use-rev-files` parallel partition workers (`blocks_per_part = 1`,
        //     `partition_workers = Some(3)` across 3 partitions) for both Parquet & DirectRowBinary!
        let par_parquet_out = dir.join("out_par_partitions");
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: par_parquet_out.clone(),
            utxo: PathBuf::new(),
            start: 0,
            end: None,
            blocks_per_part: 1, // 3 blocks -> 3 independent parallel partitions (part 0, 1, 2)
            threads: Some(3),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: true,
            checkpoint_file: Some(dir.join("ckpts_par_parquet.txt")),
            network: Some(bidx_core::Network::Mainnet),
            orphan_blocks: None,
            rpc_transport: None,
            capture_witness: true,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: None,
            use_rev_files: true,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: Some(3),
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
        })
        .expect("parallel partition parquet parse");

        for part_idx in 0..3 {
            assert!(
                par_parquet_out
                    .join("blocks")
                    .join(format!("part-{part_idx:05}.parquet"))
                    .is_file(),
                "expected part-{part_idx:05}.parquet from parallel partition worker"
            );
        }

        // Parallel partition DirectRowBinary mode
        let ch_loader_par = bidx_loader::ChLoader::with_client(
            bidx_loader::ChConfig {
                database: "btc".into(),
                ..bidx_loader::ChConfig::default()
            },
            ch_script.clone(),
        );
        run_parse(ParseConfig {
            blocks_dir: blocks_dir.clone(),
            out: PathBuf::new(),
            utxo: PathBuf::new(),
            start: 0,
            end: None,
            blocks_per_part: 1,
            threads: Some(2),
            rpc_url: None,
            rpc_cookie: None,
            skip_disk_check: true,
            skip_preflight: true,
            checkpoint_file: Some(dir.join("ckpts_par_ch.txt")),
            network: Some(bidx_core::Network::Mainnet),
            orphan_blocks: None,
            rpc_transport: None,
            capture_witness: false,
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(4),
            stats_interval: 0,
            stream_clickhouse: Some(StreamClickHouseConfig {
                loader: ch_loader_par,
                mode: StreamChMode::DirectRowBinary,
                profile: bidx_loader::schema::IndexProfile::Serving,
            }),
            use_rev_files: true,
            sharded_utxo: false,
            flat_utxo: false,
            partition_workers: Some(2),
            memory_budget_mb: None,
            prebuilt_utxo_export: None,
            prebuilt_chain_index: None,
            prebuilt_rev_index: None,
        })
        .expect("parallel partition DirectRowBinary parse");

        // 4) Unit-test `resolve_block_from_rev` error branches: missing rev entry & bad checksum.
        let mut fake_blk = synthetic_full_block(1);
        fake_blk.txs.push(bidx_core::TxRow::default()); // >1 tx so non-coinbase path runs
        let missing_err = resolve_block_from_rev(1, &h0_hash, &mut fake_blk, &rcache, &[None, None])
            .unwrap_err();
        assert!(missing_err.to_string().contains("missing rev*.dat undo record"));

        // Corrupt checksum in `rev00000.dat` and verify checksum rejection!
        let (chain_idx, _) = bidx_parser::build_chain_index(&blocks_dir).unwrap();
        let rev_idx = bidx_parser::build_rev_height_index(&blocks_dir, &chain_idx).unwrap();
        let bad_hash = bidx_core::Hash32([0xFF; 32]);
        let csum_err = resolve_block_from_rev(1, &bad_hash, &mut fake_blk, &rcache, &rev_idx)
            .unwrap_err();
        assert!(csum_err.to_string().contains("checksum mismatch"));

        let _ = fs::remove_file(&ch_script);
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn utxo_key_ranges_partition_the_full_outpoint_space() {
        for workers in [1usize, 2, 3, 4, 8, 16, 256] {
            let ranges = utxo_key_ranges(workers);
            assert_eq!(ranges.len(), workers);
            assert!(ranges[0].0.is_none());
            assert!(ranges.last().unwrap().1.is_none());
            for pair in ranges.windows(2) {
                assert_eq!(pair[0].1, pair[1].0, "ranges must be contiguous");
            }
            for (start, end) in &ranges {
                if let (Some(s), Some(e)) = (start, end) {
                    assert!(s < e);
                    assert_eq!(s[0], (ranges.iter().position(|r| r == &(Some(*s), Some(*e))).unwrap()
                        * 256
                        / workers) as u8);
                }
            }
        }
        assert_eq!(utxo_key_ranges(0).len(), 1);
        assert_eq!(utxo_key_ranges(999).len(), 256);
    }

    #[test]
    fn parallel_live_utxo_export_matches_sequential_range_partition() {
        let base = std::env::temp_dir().join(format!(
            "bidx-utxo-par-export-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        let store = UtxoStore::open_cached(&base, 1 << 20).unwrap();
        let mut expected = Vec::new();
        let entries: Vec<([u8; 36], bidx_store::utxo::UtxoValue)> = (0..64u32)
            .map(|i| {
                let mut key = [0u8; 36];
                key[0] = (i.wrapping_mul(37) & 0xff) as u8;
                key[1] = (i >> 8) as u8;
                key[32..36].copy_from_slice(&i.to_le_bytes());
                let val = bidx_store::utxo::UtxoValue {
                    value_sat: 1_000 + i as u64,
                    script_type: 4,
                    height: i,
                    address_hash: [i as u8; 32],
                };
                expected.push((key, val));
                (key, val)
            })
            .collect();
        store.write_utxo_batch(&entries).unwrap();

        let script = write_fake_ch_script(
            "utxo-par",
            "#!/bin/sh\n\
             for a in \"$@\"; do case \"$a\" in --query=*TRUNCATE*utxos_by_address*) echo truncate >> \"$0.log\"; exit 0;; esac; done\n\
             for a in \"$@\"; do case \"$a\" in --query=*INSERT*utxos_by_address*) cat >> \"$0.utxo.bin\"; exit 0;; esac; done\n\
             cat >/dev/null\n\
             exit 0\n"
                .to_string(),
        );
        let loader = bidx_loader::ChLoader::with_client(
            bidx_loader::ChConfig {
                database: "btc".into(),
                ..bidx_loader::ChConfig::default()
            },
            script.clone(),
        );

        let n1 = export_live_utxos_with_workers(&store, &loader, 1).unwrap();
        let raw1 = fs::read(format!("{}.utxo.bin", script.display())).unwrap();
        fs::remove_file(format!("{}.utxo.bin", script.display())).unwrap();
        let n4 = export_live_utxos_with_workers(&store, &loader, 4).unwrap();
        let raw4 = fs::read(format!("{}.utxo.bin", script.display())).unwrap();
        assert_eq!(n1, 64);
        assert_eq!(n4, 64);
        assert_eq!(raw1.len(), raw4.len());
        let mut rows1: Vec<&[u8]> = raw1.as_chunks::<86>().0.iter().map(|c| &c[..]).collect();
        let mut rows4: Vec<&[u8]> = raw4.as_chunks::<86>().0.iter().map(|c| &c[..]).collect();
        rows1.sort();
        rows4.sort();
        assert_eq!(rows1, rows4, "parallel ranges must export the same rows");
        let log = fs::read_to_string(format!("{}.log", script.display())).unwrap();
        assert_eq!(log.matches("truncate").count(), 2, "one truncate per export call");
        let _ = fs::remove_file(format!("{}.log", script.display()));
        let _ = fs::remove_file(format!("{}.utxo.bin", script.display()));
        let _ = fs::remove_file(&script);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn prebuilt_chain_and_rev_indexes_are_reused_without_rebuilding() {
        // ChainIndex hash map dropped when the Arc is unique.
        let (dir, _) = make_chain(2);
        let (mut idx, _) = bidx_parser::build_chain_index(&dir).unwrap();
        idx.hash_to_height.insert(bidx_core::Hash32([0xAA; 32]), 7);
        let mut arc = Arc::new(idx);
        assert!(drop_chain_hash_index_if_unique(&mut arc));
        assert!(arc.hash_to_height.is_empty());

        // Shared Arc keeps its map (daemon still owns a reference).
        let mut shared_map = rustc_hash::FxHashMap::default();
        shared_map.insert(bidx_core::Hash32([0xBB; 32]), 1);
        let mut shared = Arc::new(bidx_core::ChainIndex {
            by_height: Vec::new(),
            block_hashes: Vec::new(),
            hash_to_height: shared_map,
            file_data_end: Vec::new(),
            file_max_height: Vec::new(),
        });
        let _holder = Arc::clone(&shared);
        assert!(!drop_chain_hash_index_if_unique(&mut shared));
        assert_eq!(shared.hash_to_height.len(), 1);

        // Prebuilt rev index short-circuits the builder (no rev files needed).
        let prebuilt = Arc::new(vec![None, None]);
        let got = resolve_rev_index(&dir, arc.as_ref(), Some(Arc::clone(&prebuilt))).unwrap();
        assert!(Arc::ptr_eq(&got, &prebuilt));
        // No prebuilt index: builder runs. Here no rev files exist, so every
        // non-genesis height resolves to `None` (same length as the chain).
        let built = resolve_rev_index(&dir, arc.as_ref(), None).unwrap();
        assert_eq!(built.len(), arc.by_height.len());
        assert!(built.iter().all(Option::is_none));
        // A missing blocks dir surfaces the builder error with context.
        let missing = dir.join("does-not-exist");
        let err = resolve_rev_index(&missing, arc.as_ref(), None).unwrap_err();
        assert!(format!("{err:#}").contains("rev"), "{err:#}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn direct_utxo_export_allowed_with_orphans_but_not_rev_resolved() {
        let base = std::env::temp_dir().join(format!("bidx-export-gate-{}", std::process::id()));
        let single = UtxoBackend::Single(Arc::new(
            UtxoStore::open_cached(&base.join("single"), 1 << 20).unwrap(),
        ));
        let sharded = UtxoBackend::Sharded(Arc::new(
            ShardedUtxoEngine::open_planned(
                &base.join("sharded"),
                &bidx_core::plan_memory_for_host(),
            )
            .unwrap(),
        ));
        let flat = UtxoBackend::Flat(Arc::new(
            FlatUtxoEngine::open(&base.join("flat")).unwrap(),
        ));
        let rev = UtxoBackend::RevResolved;
        let mut orphans = FxHashSet::default();
        orphans.insert(bidx_core::Hash32([0x11; 32]));

        for backend in [&single, &sharded, &flat] {
            assert!(should_export_live_utxos(0, backend, Some(&orphans)));
            assert!(!should_export_live_utxos(1, backend, Some(&orphans)));
            assert!(should_export_live_utxos(0, backend, None));
        }
        assert!(!should_export_live_utxos(0, &rev, None));
        assert!(!should_export_live_utxos(0, &rev, Some(&orphans)));

        // Interval telemetry gauge: Single/Sharded report their store and
        // write-back caches; Flat/RevResolved have no RocksDB gauge.
        assert!(single.quick_gauge().is_some());
        let shard_gauge = sharded.quick_gauge().expect("sharded gauge");
        let expected_budget = match &sharded {
            UtxoBackend::Sharded(engine) => engine.cache_budget_bytes(),
            _ => 0,
        };
        assert_eq!(shard_gauge.recent_cache_budget_bytes, expected_budget);
        assert!(flat.quick_gauge().is_none());
        assert!(rev.quick_gauge().is_none());
        let _ = fs::remove_dir_all(&base);
    }

}
