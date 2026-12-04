//! `bidx bench` — benchmark the ingest pipeline against a blocks directory.
//!
//! The bench reuses the *exact* pipeline stages from production — header
//! pass, parallel full parse, ordered UTXO apply, Parquet sink — and times
//! each stage with wall-clock, CPU-time, and RSS sampling so we can see
//! where the bottleneck is for a given dataset.
//!
//! Modes (orthogonal stage toggles — not a single linear benchmark):
//!   full   — header pass + parallel parse + ordered UTXO apply + Parquet sink.
//!   headers— header pass only (chain index construction).
//!   parse  — header pass + parallel parse only; sink and UTXO are skipped.
//!   drain  — header pass + parallel parse, but the consumer thread receives
//!            and drops every block without touching UTXO or Parquet. This is
//!            the *pure parse ceiling*: `parse` still runs a consumer that
//!            reorders and enriches, which hides backpressure effects.
//!   utxo   — full stages but Parquet sink writes to /dev/null equivalent
//!            (rows constructed but discarded) — isolates UTXO cost.
//!   sink   — full stages but UTXO apply skipped (no spend/fee enrichment) —
//!            isolates Parquet encoding + I/O cost.
//!
//! Comparing modes against a given dataset answers:
//!   "Is the bottleneck parallel parse, sequential UTXO apply, or sink I/O?"
//!
//! Watch `missing_utxos` in every trial: a nonzero count means `apply_block`
//! could not find a spent outpoint, so the run is measuring a *cold* UTXO
//! store. That is the cheapest possible version of the apply path and will
//! make `utxo_apply` look artificially fast. The bench fails a trial in
//! `full`/`utxo` mode when the count is nonzero unless `--allow-missing-utxos`
//! is passed.
//!
//! Note: bench runs deliberately do *not* write disk checkpoints — use
//! `bidx parse` for real runs that train the disk-space model.

pub mod metrics;

use anyhow::{Context, Result};
use bidx_store::{
    FlatUtxoEngine, ParquetSink, SinkConfig, UtxoStore, WindowBlock,
    DEFAULT_UTXO_WINDOW_BLOCKS,
};
use indicatif::{ProgressBar, ProgressStyle};
use metrics::{peak_rss_kb, ResourceSample, StageTimer};
use rayon::prelude::*;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

use crate::interval_stats::{CheckpointReport, IntervalStatsTracker, DEFAULT_STATS_INTERVAL};
use crate::pipeline::ThreadFileCache;
use crate::pipeline::WorkItem;

#[derive(Debug, Clone, clap::Args)]
pub struct BenchConfig {
    /// Bitcoin Core blocks directory (auto-resolved from `bitcoin.conf` /
    /// `~/.bitcoin` if omitted).
    #[arg(long)]
    pub blocks_dir: Option<PathBuf>,

    /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf` or `<datadir>/bitcoin.conf`).
    #[arg(long)]
    pub bitcoin_conf: Option<PathBuf>,

    /// Bench mode.
    #[arg(long, value_enum, default_value_t = BenchMode::Full)]
    pub mode: BenchMode,

    /// Start height (inclusive). Default 0.
    #[arg(long, default_value_t = 0)]
    pub start: u32,

    /// End height (exclusive). Default: chain tip.
    #[arg(long)]
    pub end: Option<u32>,

    /// Parser worker threads. Default: num_cpus.
    #[arg(long)]
    pub threads: Option<usize>,

    /// UTXO store path. Default: a tempdir under --utxo-dir, deleted after run.
    #[arg(long)]
    pub utxo: Option<PathBuf>,

    /// Directory to create the throwaway UTXO store in when `--utxo` is not
    /// given. Defaults to `./bidx-perf` in the current working directory.
    ///
    /// The CWD default matters: the previous default was the system temp dir,
    /// which on many machines is tmpfs (RAM-backed) and therefore flatters
    /// RocksDB's write path by hiding the stalls this benchmark exists to
    /// find. A project-local directory lands on the same filesystem as the
    /// data being indexed.
    #[arg(long)]
    pub utxo_dir: Option<PathBuf>,

    /// Directory for Parquet part files in sink/full/utxo modes. Defaults to
    /// `./bidx-perf` in the current working directory (see `--utxo-dir` for
    /// why the temp dir is a bad default). The directory is created if
    /// missing and its contents are left in place so they can be inspected;
    /// nothing is deleted unless it was auto-created.
    #[arg(long)]
    pub out_dir: Option<PathBuf>,

    /// Blocks per Parquet part file. Only relevant for full/sink modes.
    #[arg(long, default_value_t = 10_000)]
    pub blocks_per_part: u32,

    /// Rows per Parquet record batch. Default 250_000 (the production value).
    #[arg(long)]
    pub sink_batch_rows: Option<usize>,

    /// Reorder-buffer high watermark. Workers sleep while the consumer holds
    /// more than this many parsed blocks. Default 32 (production value).
    #[arg(long)]
    pub reorder_high: Option<usize>,

    /// Worker -> consumer channel depth. Default 64 (production value).
    #[arg(long)]
    pub channel_depth: Option<usize>,

    /// Number of trial runs to repeat. Results are reported per-trial and
    /// aggregated (min / median / max). Default 1.
    #[arg(long, default_value_t = 1)]
    pub repeat: u32,

    /// Fail a trial if `apply_block` could not resolve a spent outpoint.
    /// On by default; pass this flag to accept a cold/dirty UTXO store (for
    /// example when deliberately measuring a partial re-index).
    #[arg(long, default_value_t = false)]
    pub allow_missing_utxos: bool,

    /// In-memory recent-UTXO cache budget in MiB. Omitted (the default) sizes
    /// it from the host's available memory, matching `bidx parse`; pass `0` to
    /// disable it for an A/B baseline, or an explicit MiB to pin it. The cache
    /// keeps the most recently created outputs in memory so a spend of a recent
    /// output is answered without a RocksDB lookup. Bulk (non-undo) mode only.
    #[arg(long)]
    pub utxo_cache_mb: Option<usize>,

    /// UTXO engine to benchmark. `rocksdb` is the production single-store
    /// baseline; `flat` is the 64-shard mmap Robin-Hood [`FlatUtxoEngine`]
    /// (Project/Improvement 10), measured with the same parse/consumer
    /// pipeline so the two are directly comparable. Only meaningful for
    /// `full`/`utxo` modes.
    #[arg(long, value_enum, default_value_t = BenchUtxoEngine::Rocksdb)]
    pub utxo_engine: BenchUtxoEngine,

    /// Emit a RocksDB internal-properties snapshot per trial. Off by default
    /// because reading some properties can block briefly on a running DB.
    #[arg(long, default_value_t = false)]
    pub rocksdb_stats: bool,

    /// Emit a periodic performance & RocksDB snapshot every N blocks (`0`
    /// disables periodic output; default `100000`).
    #[arg(long, default_value_t = DEFAULT_STATS_INTERVAL)]
    pub stats_interval: u32,

    /// Write per-trial results as JSON to this path. Use "-" for stdout.
    #[arg(long)]
    pub csv: Option<PathBuf>,

    /// Skip the 1.3x blockchain disk-space pre-flight check on destination volumes.
    #[arg(long, default_value_t = false)]
    pub skip_disk_check: bool,

    /// Skip the *entire* startup pre-flight suite (nofile, directory
    /// writability, and the disk-space checks) for this bench run. Intended for
    /// containers/CI; production benches should leave this `false`.
    #[arg(long, default_value_t = false)]
    pub skip_preflight: bool,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BenchMode {
    Full,
    Headers,
    Parse,
    Drain,
    Utxo,
    Sink,
}

impl std::fmt::Display for BenchMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", format!("{:?}", self).to_lowercase())
    }
}

impl BenchMode {
    /// True when the ordered consumer should open a UTXO store and call
    /// `apply_block`. Single source of truth for the mode -> stage mask, so
    /// `run_trial`, `needs_utxo` and the tests cannot drift apart.
    fn needs_utxo(self) -> bool {
        matches!(self, BenchMode::Full | BenchMode::Utxo)
    }
}

/// UTXO engine selector for `--utxo-engine`.
#[derive(Debug, Clone, Copy, clap::ValueEnum, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum BenchUtxoEngine {
    /// Production RocksDB `UtxoStore` with the planned bulk caches.
    #[default]
    Rocksdb,
    /// 64-shard mmap Robin-Hood [`bidx_store::FlatUtxoEngine`].
    Flat,
}

impl BenchUtxoEngine {
    /// True when this engine has RocksDB-specific telemetry
    /// (perf properties, statistics counters, stall reports).
    fn has_rocksdb_telemetry(self) -> bool {
        matches!(self, BenchUtxoEngine::Rocksdb)
    }

}

impl std::fmt::Display for BenchUtxoEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                BenchUtxoEngine::Rocksdb => "rocksdb",
                BenchUtxoEngine::Flat => "flat",
            }
        )
    }
}

impl BenchMode {
    /// True when the ordered consumer should build Parquet rows.
    fn needs_sink(self) -> bool {
        matches!(self, BenchMode::Full | BenchMode::Sink)
    }

    /// True when the ordered consumer should enrich blocks with fees, which
    /// requires the UTXO result. `sink` mode writes rows without fees.
    fn needs_fee_enrichment(self) -> bool {
        self.needs_utxo()
    }
}

#[derive(Debug, Clone, Serialize)]
struct StageReport {
    name: &'static str,
    wall_secs: f64,
    cpu_util: f64,
    peak_rss_mb: f64,
}

/// Wall-clock latency distribution for a stage that runs once per block.
///
/// The aggregate stage timers above only sum durations, so a single
/// pathological block (a compaction stall, a reorder-buffer spin, an XOR
/// cache miss on a 128 MiB file) is invisible. These percentiles surface it.
#[derive(Debug, Clone, Default, Serialize)]
struct LatencyReport {
    /// Number of samples the percentiles were computed from.
    n: u64,
    p50_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    /// Total of all samples in seconds; should track the stage wall clock.
    sum_secs: f64,
}

impl LatencyReport {
    fn from_samples(mut samples: Vec<u64>) -> Self {
        if samples.is_empty() {
            return LatencyReport::default();
        }
        samples.sort_unstable();
        let n = samples.len() as u64;
        let pick = |q: f64| -> f64 {
            let idx = ((n as f64 - 1.0) * q).round() as usize;
            samples[idx] as f64 / 1e6
        };
        let sum: u64 = samples.iter().sum();
        LatencyReport {
            n,
            p50_ms: pick(0.50),
            p99_ms: pick(0.99),
            max_ms: samples[samples.len() - 1] as f64 / 1e6,
            sum_secs: sum as f64 / 1e9,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct TrialReport {
    trial: u32,
    mode: BenchMode,
    /// UTXO engine measured by this trial (`rocksdb` or `flat`).
    utxo_engine: BenchUtxoEngine,
    blocks: u64,
    /// Blocks per second across the pipeline stages only. Excludes the header
    /// pass, which is a fixed whole-corpus scan and would otherwise dominate
    /// short ranges.
    blocks_per_sec: f64,
    /// Blocks per second including the header pass. This is the number that
    /// corresponds to end-to-end wall clock, so it is the one to quote for a
    /// full-corpus run.
    blocks_per_sec_ex_header: f64,
    user_cpu_secs: f64,
    peak_rss_mb: f64,
    /// Non-coinbase inputs whose outpoint was absent from the UTXO set. Must
    /// be 0 for a trustworthy apply-path measurement.
    missing_utxos: u64,
    /// H2 instrumentation. `db_lookups` is the number of non-coinbase inputs
    /// that had to be read from RocksDB (i.e. were not resolved from the
    /// in-block/window `pending` map or `RecentUtxoCache`). `db_nanos` is the
    /// time spent inside those RocksDB `batched_multi_get_cf_opt` reads.
    db_lookups: u64,
    db_nanos: u64,
    pending_hits: u64,
    /// Inputs resolved from the in-memory recent-UTXO cache (0 when disabled).
    cache_hits: u64,
    /// Detailed `utxo_apply` sub-phase breakdown and cache/window telemetry.
    #[serde(default)]
    lookup_nanos: u64,
    #[serde(default)]
    commit_cache_nanos: u64,
    #[serde(default)]
    db_write_nanos: u64,
    #[serde(default)]
    cache_inserts: u64,
    #[serde(default)]
    cache_evictions: u64,
    #[serde(default)]
    cache_bypasses: u64,
    /// Pass-3 enrichment + fee finalization (window engine only).
    #[serde(default)]
    enrich_nanos: u64,
    /// Sparse resolved-slot clear cost (window engine only).
    #[serde(default)]
    resolved_clear_nanos: u64,
    /// Sharded engine: slowest shard parallel-pass wall time.
    #[serde(default)]
    shard_max_nanos: u64,
    /// Sharded engine: sum of shard parallel-pass wall times.
    #[serde(default)]
    shard_total_nanos: u64,
    #[serde(default)]
    shard_max_inputs: u64,
    #[serde(default)]
    shard_total_inputs: u64,
    #[serde(default)]
    apply_windows: u64,
    /// Live UTXOs observed after the final flush/scan. For `flat` this is the
    /// engine's shard length; for `rocksdb` it is a full-table scan count.
    live_utxos: usize,
    /// Seconds spent flushing the UTXO engine at end of trial.
    utxo_flush_secs: f64,
    /// Seconds spent iterating the full live UTXO set (handoff cost proxy).
    utxo_scan_secs: f64,
    stages: Vec<StageReport>,
    parse_latency: LatencyReport,
    utxo_latency: LatencyReport,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    rocksdb: Vec<RocksDbProperty>,
    /// Periodic interval snapshots captured every `stats_interval` blocks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    checkpoints: Vec<CheckpointReport>,
    /// Whether the trial ran to completion. A run that aborts mid-pipeline
    /// (the RSS watchdog, a parse failure) still produces a report — with
    /// `complete: false` and `error` set — so the live counters from the run
    /// that died are not lost. See `run_bench`'s per-trial flush.
    complete: bool,
    /// The abort reason when `complete` is false, omitted on a clean run so a
    /// healthy report never carries a stray `error: null`.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// Height the pipeline had reached (exclusive) when it stopped. Equals
    /// `blocks` on a clean run (every block was applied), and is the first
    /// block *not* applied on an aborted one.
    last_height: u32,
    /// Total blocks the trial intended to process. `last_height - start` is
    /// the completed count, so progress through the range is explicit even
    /// for a trial that never finished.
    planned_blocks: u64,
}

#[derive(Debug, Clone, Serialize)]
struct RocksDbProperty {
    name: String,
    value: String,
}

/// Serialize the trials completed so far to `path` (pretty JSON).
///
/// Called after every trial so a run that dies part-way still leaves the
/// trials that did finish on disk. `std::fs::write` truncates and rewrites,
/// so each call replaces the previous snapshot rather than appending.
fn write_report(path: &Path, trials: &[TrialReport]) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating report directory {}", parent.display()))?;
        }
    }
    let json = serde_json::to_string_pretty(trials)?;
    std::fs::write(path, json).with_context(|| format!("writing report to {}", path.display()))?;
    Ok(())
}

/// Remove a scratch directory created by `run_bench` / `run_trial` on scope
/// exit (including early `?` returns after pre-flight or trial aborts).
struct CleanupGuard(Option<PathBuf>);

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_dir_all(&p);
        }
    }
}

fn resolve_bench_blocks_dir(
    blocks_dir: Option<PathBuf>,
    bitcoin_conf: Option<&Path>,
    default_datadir: Option<&Path>,
    home_dir: Option<&Path>,
) -> Result<PathBuf> {
    if let Some(d) = blocks_dir {
        return Ok(d);
    }
    let conf = bidx_core::BitcoinCoreConf::load_or_default(bitcoin_conf, default_datadir)?;
    if default_datadir.is_none()
        && conf.get_global_or_net(conf.configured_network(), "datadir").is_none()
        && conf.get_global_or_net(conf.configured_network(), "blocksdir").is_none()
    {
        anyhow::bail!(
            "could not determine blocks directory (pass --blocks-dir or set blocksdir/datadir in bitcoin.conf)"
        );
    }
    let fallback = default_datadir.unwrap_or_else(|| Path::new(".bitcoin"));
    let params = conf.resolve(None, fallback, home_dir);
    Ok(params.blocks_dir)
}

pub fn run_bench(mut cfg: BenchConfig) -> Result<()> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let def_dir = bidx_core::default_bitcoin_datadir();
    let blocks_dir = resolve_bench_blocks_dir(
        cfg.blocks_dir.take(),
        cfg.bitcoin_conf.as_deref(),
        def_dir.as_deref(),
        home.as_deref(),
    )?;
    cfg.blocks_dir = Some(blocks_dir.clone());

    if cfg.skip_preflight {
        info!("--skip-preflight: bypassing all startup pre-flight checks (nofile, disk space)");
    } else {
        crate::preflight::check_and_raise_nofile()?;
    }
    if blocks_dir.read_dir()?.next().is_none() {
        anyhow::bail!("{} has no block files", blocks_dir.display());
    }

    // Default UTXO dir: under `--utxo-dir`, which itself defaults to the
    // project-local `./bidx-perf` root (see `default_perf_dir` for why not
    // temp). We can delete it on drop without the `tempfile` crate, which
    // currently can't be fetched offline.
    let mut utxo_cleanup = CleanupGuard(None);
    let utxo_path = match (&cfg.utxo, cfg.mode) {
        (Some(p), _) => p.clone(),
        (None, m) if m.needs_utxo() => {
            let root = cfg.utxo_dir.clone().unwrap_or_else(default_perf_dir);
            // The root may not exist yet (first run in a fresh checkout), so
            // create it before the per-run subdirectory.
            std::fs::create_dir_all(&root)?;
            let p = root.join(format!(
                "bidx-bench-utxo-{}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
                next_scratch_id(),
            ));
            std::fs::create_dir_all(&p)?;
            utxo_cleanup.0 = Some(p.clone());
            p
        }
        _ => PathBuf::from("/dev/null"),
    };

    if !cfg.skip_disk_check && !cfg.skip_preflight {
        let mut targets: Vec<(&str, &Path)> = Vec::new();
        if cfg.mode.needs_utxo() {
            targets.push(("--utxo", &utxo_path));
        }
        let out_probe;
        if cfg.mode.needs_sink() {
            out_probe = match &cfg.out_dir {
                Some(d) => {
                    std::fs::create_dir_all(d)?;
                    d.clone()
                }
                None => {
                    let p = cfg.utxo_dir.clone().unwrap_or_else(default_perf_dir);
                    std::fs::create_dir_all(&p)?;
                    p
                }
            };
            targets.push(("--out-dir", &out_probe));
        }
        if !targets.is_empty() {
            crate::preflight::check_chain_disk_space(&blocks_dir, &targets)?;
        }
    }

    let mut trials = Vec::with_capacity(cfg.repeat as usize);
    for trial in 0..cfg.repeat {
        // `run_trial` never propagates an abort as `Err`: it captures the
        // failure into a `complete: false` report so a run that dies (the RSS
        // watchdog, a parse error) still yields the live counters from the
        // point it died. Only a pre-pipeline failure (header pass, empty
        // range) is fatal, and that has no counters to report.
        let report = run_trial(&cfg, &utxo_path, trial)?;
        print_trial(&report);
        trials.push(report);
        // Flush after every trial so a later trial's abort cannot discard an
        // earlier trial's completed numbers. Overwrites the file each time
        // with the trials so far — a `--repeat` run that dies on trial 2
        // leaves trial 1's numbers on disk rather than nothing at all.
        //
        // The "-" (stdout) target is written once, after the loop, so a
        // multi-trial run does not spew N JSON blobs to the terminal.
        if let Some(path) = &cfg.csv {
            if path.as_os_str() != "-" {
                write_report(path, &trials)?;
            }
        }
        // NOTE: between trials on the same data, RocksDB UTXO state carries
        // forward, so apply_block cost changes (fewer "missing" spends on
        // later trials). For pipelines == trial count > 1 we recommend
        // passing `--utxo` with a fresh dir per run, or accept the drift.
    }

    if cfg.repeat > 1 {
        print_aggregate(&trials);
    }

    if let Some(path) = &cfg.csv {
        if path.as_os_str() == "-" {
            println!("{}", serde_json::to_string_pretty(&trials)?);
        }
    }

    drop(utxo_cleanup);

    // Surface the first aborted trial as the process error, *after* the report
    // has been flushed. This keeps `bidx bench` failing loudly on an aborted
    // run (a non-zero exit still means "did not complete") while the JSON on
    // disk holds the partial numbers — the whole point of the per-trial flush.
    if let Some(e) = trials.iter().find_map(|t| t.error.as_deref()) {
        anyhow::bail!("bench did not complete: {e}");
    }

    Ok(())
}

/// Shared atomic counters updated by [`bench_consume`] during a trial.
#[derive(Default)]
struct BenchCounters {
    blocks_done: AtomicU64,
    missing_utxos: AtomicU64,
    db_lookups: AtomicU64,
    db_nanos: AtomicU64,
    pending_hits: AtomicU64,
    cache_hits: AtomicU64,
    lookup_nanos: AtomicU64,
    commit_cache_nanos: AtomicU64,
    db_write_nanos: AtomicU64,
    cache_inserts: AtomicU64,
    cache_evictions: AtomicU64,
    cache_bypasses: AtomicU64,
    enrich_nanos: AtomicU64,
    resolved_clear_nanos: AtomicU64,
    shard_max_nanos: AtomicU64,
    shard_total_nanos: AtomicU64,
    shard_max_inputs: AtomicU64,
    shard_total_inputs: AtomicU64,
    apply_windows: AtomicU64,
    sink_wall: AtomicU64,
    utxo_wall: AtomicU64,
}

impl BenchCounters {
    fn record_window(&self, stats: &bidx_store::WindowStats, dt_nanos: u64) {
        self.utxo_wall.fetch_add(dt_nanos, Ordering::Relaxed);
        self.missing_utxos
            .fetch_add(stats.missing, Ordering::Relaxed);
        self.db_lookups
            .fetch_add(stats.db_lookups, Ordering::Relaxed);
        self.db_nanos.fetch_add(stats.db_nanos, Ordering::Relaxed);
        self.pending_hits
            .fetch_add(stats.pending_hits, Ordering::Relaxed);
        self.cache_hits
            .fetch_add(stats.cache_hits, Ordering::Relaxed);
        self.lookup_nanos
            .fetch_add(stats.lookup_nanos, Ordering::Relaxed);
        self.commit_cache_nanos
            .fetch_add(stats.commit_cache_nanos, Ordering::Relaxed);
        self.db_write_nanos
            .fetch_add(stats.db_write_nanos, Ordering::Relaxed);
        self.cache_inserts
            .fetch_add(stats.cache_inserts, Ordering::Relaxed);
        self.cache_evictions
            .fetch_add(stats.cache_evictions, Ordering::Relaxed);
        self.cache_bypasses
            .fetch_add(stats.cache_bypasses, Ordering::Relaxed);
        self.enrich_nanos
            .fetch_add(stats.enrich_nanos, Ordering::Relaxed);
        self.resolved_clear_nanos
            .fetch_add(stats.resolved_clear_nanos, Ordering::Relaxed);
        self.shard_max_nanos
            .fetch_max(stats.shard_max_nanos, Ordering::Relaxed);
        self.shard_total_nanos
            .fetch_add(stats.shard_total_nanos, Ordering::Relaxed);
        self.shard_max_inputs
            .fetch_max(stats.shard_max_inputs, Ordering::Relaxed);
        self.shard_total_inputs
            .fetch_add(stats.shard_total_inputs, Ordering::Relaxed);
        self.apply_windows.fetch_add(1, Ordering::Relaxed);
    }
}

/// Runtime-tunable copy of the production pipeline constants, so the bench can
/// sweep them without a rebuild. Defaults mirror `pipeline.rs`.
#[derive(Debug, Clone, Copy)]
struct Tuning {
    reorder_high: usize,
    channel_depth: usize,
    sink_batch_rows: usize,
}

impl Tuning {
    fn from_cfg(cfg: &BenchConfig) -> Self {
        Tuning {
            reorder_high: cfg.reorder_high.unwrap_or(crate::pipeline::REORDER_HIGH),
            channel_depth: cfg.channel_depth.unwrap_or(crate::pipeline::CHANNEL_DEPTH),
            sink_batch_rows: cfg
                .sink_batch_rows
                .unwrap_or_else(|| SinkConfig::default().batch_size),
        }
    }

    fn sink_config(&self) -> SinkConfig {
        SinkConfig {
            batch_size: self.sink_batch_rows,
            capture_witness: false,
        }
    }
}

/// Open the UTXO store for a trial, selecting the statistics and block-cache
/// variants from the two opt-in flags. Split out so the four-way `(stats,
/// cache)` matrix is unit-testable without running a whole trial.
///
/// The plan is passed in (rather than re-derived here) so the store's caches,
/// the memtable cap, and the watchdog ceiling the trial uses are all the same
/// number — the property that keeps `caches + memtables + file LRU` under the
/// ceiling. An explicit `cache_mb` (including 0, the A/B baseline) overrides the
/// plan's recent cache only; the block cache always comes from the plan.
fn open_utxo_for_bench(
    path: &Path,
    rocksdb_stats: bool,
    cache_mb: Option<usize>,
    plan: &bidx_core::MemoryPlan,
) -> Result<UtxoStore, bidx_store::UtxoError> {
    let mut planned = *plan;
    if let Some(mb) = cache_mb {
        planned.recent_cache_bytes = mb << 20;
    }
    if rocksdb_stats {
        UtxoStore::open_planned_bulk_statistics(path, &planned)
    } else {
        UtxoStore::open_planned_bulk(path, &planned)
    }
}

/// Engine-erased UTXO backend for one bench trial.
///
/// Both variants expose the same surface the bench needs: open, window apply
/// (returning the shared [`WindowStats`]), flush, live-UTXO count, and the
/// RocksDB-only telemetry/pressure hooks the bench reports when available.
#[allow(clippy::large_enum_variant)]
enum BenchUtxo<'a> {
    Rocks(UtxoStore),
    /// Borrowed RocksDB store for tests that already own a `UtxoStore`.
    #[cfg_attr(not(test), allow(dead_code))]
    RocksRef(&'a UtxoStore),
    Flat(FlatUtxoEngine),
}

impl<'a> BenchUtxo<'a> {
    fn open(
        engine: BenchUtxoEngine,
        path: &Path,
        rocksdb_stats: bool,
        cache_mb: Option<usize>,
        plan: &bidx_core::MemoryPlan,
    ) -> Result<Self, bidx_store::UtxoError> {
        Ok(match engine {
            BenchUtxoEngine::Rocksdb => {
                BenchUtxo::Rocks(open_utxo_for_bench(path, rocksdb_stats, cache_mb, plan)?)
            }
            BenchUtxoEngine::Flat => BenchUtxo::Flat(FlatUtxoEngine::open(path)?),
        })
    }

    /// Apply one lookahead window in place, returning shared stats.
    fn apply_window(
        &self,
        window: &mut [WindowBlock<'_>],
    ) -> Result<bidx_store::WindowStats, bidx_store::UtxoError> {
        match self {
            BenchUtxo::Rocks(store) => store.apply_window_in_place(window),
            BenchUtxo::RocksRef(store) => store.apply_window_in_place(window),
            BenchUtxo::Flat(engine) => engine.apply_window_parallel(window),
        }
    }

    /// Persist mmap/WAL state. The RocksDB store is called out separately by
    /// the bench's finalization path; the flat engine must flush all 64 shards.
    fn flush(&self) -> Result<(), bidx_store::UtxoError> {
        match self {
            BenchUtxo::Rocks(_) | BenchUtxo::RocksRef(_) => Ok(()),
            BenchUtxo::Flat(engine) => engine.flush(),
        }
    }

    /// Final live-UTXO iteration throughput is part of the handoff cost, so
    /// measure a full scan and return live count + elapsed seconds.
    fn scan_live_utxos(&self) -> (usize, f64) {
        let t0 = std::time::Instant::now();
        let n = match self {
            BenchUtxo::Rocks(store) => store
                .for_each_live_utxo(|_, _, _| Ok::<(), bidx_store::UtxoError>(()))
                .unwrap_or(0) as usize,
            BenchUtxo::RocksRef(store) => store
                .for_each_live_utxo(|_, _, _| Ok::<(), bidx_store::UtxoError>(()))
                .unwrap_or(0) as usize,
            BenchUtxo::Flat(engine) => engine
                .for_each_live_utxo(|_, _, _| Ok::<(), bidx_store::UtxoError>(()))
                .unwrap_or(0),
        };
        (n, t0.elapsed().as_secs_f64())
    }

    /// `None` when this engine has no RocksDB-style pressure-relief hook.
    fn as_rocks(&self) -> Option<&UtxoStore> {
        match self {
            BenchUtxo::Rocks(store) => Some(store),
            BenchUtxo::RocksRef(store) => Some(*store),
            BenchUtxo::Flat(_) => None,
        }
    }

    /// Cache-bearing backend for the adaptive pressure controller.
    fn as_pressure_relief(&self) -> Option<&dyn crate::pipeline::PressureRelief> {
        self.as_rocks()
            .map(|s| s as &dyn crate::pipeline::PressureRelief)
    }

    fn perf_properties(&self) -> Vec<(String, String)> {
        match self {
            BenchUtxo::Rocks(store) => store.perf_properties(),
            BenchUtxo::RocksRef(store) => store.perf_properties(),
            BenchUtxo::Flat(_) => Vec::new(),
        }
    }

    fn statistics_counters(&self) -> Vec<(String, String)> {
        match self {
            BenchUtxo::Rocks(store) => store.statistics_counters(),
            BenchUtxo::RocksRef(store) => store.statistics_counters(),
            BenchUtxo::Flat(_) => Vec::new(),
        }
    }

    fn stall_report(&self) -> Vec<String> {
        match self {
            BenchUtxo::Rocks(store) => store.stall_report(),
            BenchUtxo::RocksRef(store) => store.stall_report(),
            BenchUtxo::Flat(_) => Vec::new(),
        }
    }
}

/// Build the trial engine from `cfg.utxo_engine`.
fn open_bench_utxo(
    cfg: &BenchConfig,
    path: &Path,
    plan: &bidx_core::MemoryPlan,
) -> Result<BenchUtxo<'static>, bidx_store::UtxoError> {
    BenchUtxo::open(
        cfg.utxo_engine,
        path,
        cfg.rocksdb_stats,
        cfg.utxo_cache_mb,
        plan,
    )
}

/// Render the `stall_lines` property: `"none"` when statistics were enabled but
/// no stall lines were recorded, otherwise the joined lines. Distinguishing the
/// two is the point — an empty vector here means "measured, saw none", not "not
/// measured".
fn stall_lines_value(stalls: &[String]) -> String {
    if stalls.is_empty() {
        "none".to_string()
    } else {
        stalls.join(" | ")
    }
}

/// The cold-store guard: a run that reports missing spent outpoints measured a
/// UTXO store that was not seeded for the block range, so its `utxo_apply`
/// figure is meaningless. Returns the loud error to surface (unless the
/// operator opted out with `--allow-missing-utxos`). Split out so both the
/// failing and the opt-out branches are unit-testable.
fn cold_store_error(
    trial: u32,
    do_utxo: bool,
    missing: u64,
    allow_missing: bool,
) -> Option<anyhow::Error> {
    if do_utxo && missing > 0 && !allow_missing {
        Some(anyhow::anyhow!(
            "trial {trial}: {missing} spent outpoints were missing from the UTXO store — \
             this run measured a cold store and its `utxo_apply` number is not meaningful. \
             Use a fresh `--utxo` dir seeded from genesis, or pass --allow-missing-utxos \
             to accept it."
        ))
    } else {
        None
    }
}

fn run_trial(cfg: &BenchConfig, utxo_path: &Path, trial: u32) -> Result<TrialReport> {
    let blocks_dir = cfg.blocks_dir.as_deref().unwrap_or_else(|| Path::new(""));
    let mut stages: Vec<StageReport> = Vec::new();

    // --- Stage 1: header pass ---
    let t = StageTimer::start();
    let (index, stats) =
        bidx_parser::build_chain_index(blocks_dir).context("header pass failed")?;
    let header_m = t.stop();
    stages.push(report_stage("header_pass", &header_m, cfg.threads));
    if cfg.mode == BenchMode::Headers {
        let tip = index.tip_height().unwrap_or(0);
        return Ok(TrialReport {
            trial,
            mode: cfg.mode,
            utxo_engine: cfg.utxo_engine,
            blocks: tip as u64 + 1,
            blocks_per_sec: (tip as f64 + 1.0) / header_m.wall_secs().max(1e-6),
            blocks_per_sec_ex_header: (tip as f64 + 1.0) / header_m.wall_secs().max(1e-6),
            user_cpu_secs: jiffies_to_secs(header_m.cpu_jiffies),
            peak_rss_mb: header_m.peak_rss_kb as f64 / 1024.0,
            missing_utxos: 0,
            db_lookups: 0,
            db_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            lookup_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 0,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages,
            parse_latency: LatencyReport::default(),
            utxo_latency: LatencyReport::default(),
            rocksdb: Vec::new(),
            checkpoints: Vec::new(),
            // The header pass is the whole trial in this mode, so it is
            // complete by construction.
            complete: true,
            error: None,
            last_height: tip + 1,
            planned_blocks: tip as u64 + 1,
        });
    }

    let tip = index.tip_height().context("empty chain")?;
    let start = cfg.start.min(tip);
    let end = cfg.end.unwrap_or(tip + 1).min(tip + 1);
    if start >= end {
        anyhow::bail!("empty range");
    }
    let total = (end - start) as u64;
    let total_bytes = index.range_data_bytes(start, end);
    let tuning = Tuning::from_cfg(cfg);
    // One memory plan for the whole trial: caches, memtable cap, file-LRU bound,
    // and the watchdog ceiling all derive from it, so a run cannot be sized past
    // the ceiling it will abort at. `--utxo-cache-mb` overrides only the recent
    // cache (see `open_utxo_for_bench`); the plan is the default.
    let plan = bidx_core::plan_memory_for_host();
    println!(
        "bench trial {}: {} blocks (heights {}..{}) mode={} utxo_engine={} threads={} \
         reorder_high={} channel_depth={} sink_batch_rows={}",
        trial,
        total,
        start,
        end,
        cfg.mode,
        cfg.utxo_engine,
        cfg.threads.unwrap_or(num_cpus()),
        tuning.reorder_high,
        tuning.channel_depth,
        tuning.sink_batch_rows,
    );

    let index = Arc::new(index);
    let do_utxo = cfg.mode.needs_utxo();
    let do_sink = cfg.mode.needs_sink();
    // `drain` and `parse` both need the consumer thread to exist: drain's
    // whole purpose is to measure the parse stage with a consumer that does
    // no work, so skipping the consumer would measure nothing at all.
    let do_parse_stages =
        do_utxo || do_sink || matches!(cfg.mode, BenchMode::Parse | BenchMode::Drain);

    // Stage accumulators, shared across worker + consumer threads.
    let parse_wall = Arc::new(AtomicU64::new(0)); // ns
    let counters = Arc::new(BenchCounters::default());
    // Per-block samples for the latency distribution. Only populated on the
    // consumer thread, so a plain Vec behind a mutex would do; we keep them
    // in the closure and return them with the join handle.
    let mut parse_samples: Vec<u64> = Vec::new();
    // Filled from the consumer on a clean join; left empty when the trial
    // aborts before the consumer returns its samples, so the report always
    // has a value to serialize.
    let mut utxo_samples: Vec<u64> = Vec::new();
    let checkpoints_shared: Arc<parking_lot::Mutex<Vec<CheckpointReport>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));

    // UTXO engine, opened before parse so workers don't wait on the consumer.
    //
    // `--rocksdb-stats` implies a statistics-enabled RocksDB open, because
    // the stall counters live in `rocksdb.stats` and are only populated when
    // statistics are on. That open has slightly higher per-op overhead, so
    // it is opt-in and the flag is reported alongside the numbers. Flat
    // ignores the RocksDB-only knobs.
    let utxo = if do_utxo {
        let engine = open_bench_utxo(cfg, utxo_path, &plan);
        Some(Arc::new(engine.context(
            "open utxo (delete existing dir to reset between different start heights)",
        )?))
    } else {
        None
    };

    let progress = ProgressBar::new(total_bytes);
    progress.set_style(
        ProgressStyle::with_template(
            "{spinner} [{elapsed}] {bytes}/{total_bytes} ({binary_bytes_per_sec}, ETA {eta})",
        )
        .unwrap(),
    );

    let pipeline_start = std::time::Instant::now();
    let pipeline_start_res = ResourceSample::now();
    // Shared reorder-buffer watermark, exactly as `pipeline::run_parse` uses
    // it. The bench consumer MUST enforce the same bound as production or the
    // BTreeMap grows without limit: on signet, blocks ≥200k arrive faster than
    // the consumer drains them, and an unbounded buffer held 28k+ parsed
    // blocks (~10 GiB) before the watchdog fired. That is a harness artifact,
    // not a property of the pipeline being measured.
    let reorder_depth = Arc::new(AtomicUsize::new(0));
    // The consumer publishes the height it is waiting for. Workers must never
    // park while holding that height: if they did, nobody would produce the
    // block that lets the consumer drain, and the pipeline would deadlock. So
    // the worker whose `height` equals this is exempt from backpressure.
    let next_height = Arc::new(AtomicU32::new(start));
    let watchdog = Arc::new(crate::bench::OomWatchdog::start(plan.ceiling_kb));
    let file_cache = ThreadFileCache::with_capacity_and_hints(
        blocks_dir,
        plan.file_cache_files,
        &index.file_data_end,
    );
    // Clean up auto-generated throwaway Parquet directories (`cfg.out_dir == None`)
    // once the trial finishes, just as `utxo_cleanup` removes auto-generated
    // UTXO scratch directories. Explicit `--out-dir` paths are preserved.
    let mut out_cleanup = CleanupGuard(None);
    // `Some(abort)` when a consumer ran, carrying the captured failure (if
    // any); `None` when this mode spawns no consumer thread at all.
    let abort: Option<anyhow::Error> = if do_parse_stages {
        let (tx, rx) = crossbeam_channel::bounded::<WorkItem>(tuning.channel_depth);
        let counters_c = Arc::clone(&counters);
        let utxo_c = utxo.clone();
        // Only allocate an output directory when a sink will actually write
        // into it. `parse`/`drain`/`utxo` never push rows, and creating a
        // throwaway directory for them would litter the perf root on every run.
        let out_dir = if do_sink {
            let d = out_dir_for(cfg)?;
            if cfg.out_dir.is_none() {
                out_cleanup.0 = Some(d.clone());
            }
            d
        } else {
            PathBuf::new()
        };
        let blocks_per_part = cfg.blocks_per_part;
        let progress_c = progress.clone();
        let do_sink_c = do_sink;
        let do_fees_c = cfg.mode.needs_fee_enrichment();
        let do_utxo_c = do_utxo;
        let sink_cfg = tuning.sink_config();
        let watchdog_c = Arc::clone(&watchdog);
        let reorder_c = Arc::clone(&reorder_depth);
        let next_h_c = Arc::clone(&next_height);
        let file_cache_c = file_cache.clone();
        let file_cache_start = plan.file_cache_files;
        let index_c = Arc::clone(&index);
        let stats_interval = cfg.stats_interval;
        let checkpoints_c = Arc::clone(&checkpoints_shared);
        let consumer_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let consumer_done_c = Arc::clone(&consumer_done);
        let (block_recycle_tx, block_recycle_rx) = crossbeam_channel::bounded::<
            bidx_parser::FullBlock,
        >(crate::pipeline::RECYCLE_POOL_DEPTH);
        let consumer = std::thread::spawn(move || -> Result<Vec<u64>> {
            let _done = crate::pipeline::DoneGuard(&consumer_done_c);
            bench_consume(
                rx,
                start,
                end,
                blocks_per_part,
                do_sink_c,
                do_utxo_c,
                do_fees_c,
                sink_cfg,
                &out_dir,
                utxo_c.as_deref(),
                &counters_c,
                &progress_c,
                Some(&reorder_c),
                Some(&next_h_c),
                Some(watchdog_c.as_ref()),
                &file_cache_c,
                file_cache_start,
                Some(index_c.as_ref()),
                stats_interval,
                Some(&checkpoints_c),
                Some(block_recycle_tx),
            )
        });

        // Worker pool. `map_init` lets each worker accumulate per-block parse
        // durations in thread-local state and return them as items, so the
        // hot path stays lock-free (no shared sample buffer) while we still
        // get a per-block latency distribution.
        //
        // The file cache is created ONCE and cloned into each worker, exactly
        // as `pipeline::run_parse` does. Creating a fresh cache per worker
        // would give every thread its own 16-file LRU instead of one shared
        // 16-file LRU — i.e. 16x the decoded-file memory and none of the
        // cross-worker eviction contention that production actually has.
        let index_w = Arc::clone(&index);
        let parse_wall_w = Arc::clone(&parse_wall);
        let watchdog_w = Arc::clone(&watchdog);
        let reorder_w = Arc::clone(&reorder_depth);
        let next_h_w = Arc::clone(&next_height);
        let consumer_done_w = Arc::clone(&consumer_done);
        let recycle_rx_w = block_recycle_rx;
        let reorder_high_w = tuning.reorder_high;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(cfg.threads.unwrap_or(0))
            .build()?;
        let height_cursor = AtomicU32::new(start);
        let num_workers = pool.current_num_threads();
        let first_worker_err: parking_lot::Mutex<Option<anyhow::Error>> =
            parking_lot::Mutex::new(None);
        // The worker pool's result is captured, not propagated: an abort here
        // (a parse failure, or the watchdog tripping a worker's spin loop) must
        // still leave a report with the live counters. Heights are claimed in
        // strict ascending order from `height_cursor`, matching production.
        let worker_samples_res: anyhow::Result<Vec<u64>> = pool.install(|| {
            let chunks: anyhow::Result<Vec<Vec<u64>>> = (0..num_workers)
                .into_par_iter()
                .map(|_| -> anyhow::Result<Vec<u64>> {
                    let cache = file_cache.clone();
                    let tx = tx.clone();
                    let recycle_rx = recycle_rx_w.clone();
                    let mut local_samples = Vec::new();
                    let r = (|| -> anyhow::Result<Vec<u64>> {
                        loop {
                            let height = height_cursor.fetch_add(1, Ordering::Relaxed);
                            if height >= end {
                                return Ok(local_samples);
                            }
                            crate::pipeline::wait_for_consumer(
                                height,
                                reorder_high_w,
                                &next_h_w,
                                &reorder_w,
                                &watchdog_w,
                                &consumer_done_w,
                            )?;
                            let t = std::time::Instant::now();
                            let loc = &index_w.by_height[height as usize];
                            let bytes = cache.block_bytes(loc)?;
                            let mut header_raw = [0u8; 80];
                            header_raw.copy_from_slice(&bytes[..80]);
                            let header = bidx_core::BlockHeader::parse(&header_raw);
                            let hash = bidx_core::dsha256(&header_raw);
                            let mut block = recycle_rx.try_recv().unwrap_or_default();
                            bidx_parser::parse_block_full_into(
                                &bytes,
                                height,
                                hash,
                                &header,
                                bidx_parser::ParseOptions::default(),
                                &mut block,
                            )?;
                            drop(bytes);
                            let dt = t.elapsed().as_nanos() as u64;
                            parse_wall_w.fetch_add(dt, Ordering::Relaxed);
                            crate::pipeline::send_work_item(
                                &tx,
                                WorkItem::Block { height, block },
                                &watchdog_w,
                            )?;
                            local_samples.push(dt);
                        }
                    })();
                    match r {
                        Ok(s) => Ok(s),
                        Err(e) => {
                            crate::pipeline::record_worker_error(
                                &first_worker_err,
                                &consumer_done_w,
                                e,
                            );
                            Err(crate::pipeline::SecondaryWorkerAbort("worker aborted").into())
                        }
                    }
                })
                .collect();
            chunks.map(|vv| vv.into_iter().flatten().collect())
        });
        // Close the channel so the consumer drains what is buffered and then
        // exits its `recv` loop, even after a worker error. This is what lets
        // the join below return the consumer's own result (or a clean exit)
        // rather than blocking on a channel that no worker will ever feed.
        drop(tx);
        drop(recycle_rx_w);
        let worker_result = match worker_samples_res {
            Ok(samples) => Ok(samples),
            Err(fallback) => Err(first_worker_err.into_inner().unwrap_or(fallback)),
        };
        let us = match consumer.join() {
            Ok(r) => r,
            // coverage-exempt: consumer only returns Err by panicking (not in fixtures)
            Err(_) => Err(anyhow::anyhow!("consumer panicked")),
        };
        // Capture whichever root-cause failed: primary worker failures beat
        // downstream consumer starvation, whereas consumer/sink failures beat
        // secondary worker wakeups ("pipeline aborted while waiting on consumer").
        match resolve_results(worker_result, us) {
            Ok((p, u)) => {
                parse_samples = p;
                utxo_samples = u;
                None
            }
            Err(e) => Some(e),
        }
    } else {
        None // coverage-exempt: unreachable — every mode that reaches here spawns the consumer (do_parse_stages is true; Headers returns early)
    };
    drop(out_cleanup);
    let pipeline_wall = pipeline_start.elapsed();
    let pipeline_end_res = ResourceSample::now();

    progress.finish_and_clear();

    let parse_ns = parse_wall.load(Ordering::Relaxed);
    let utxo_ns = counters.utxo_wall.load(Ordering::Relaxed);
    let sink_ns = counters.sink_wall.load(Ordering::Relaxed);
    let blocks = counters.blocks_done.load(Ordering::Relaxed);
    let missing = counters.missing_utxos.load(Ordering::Relaxed);

    // Parse runs on N workers in parallel and is interleaved with the
    // ordered consumer. We therefore report parse as the *sum of per-block
    // parse durations across all workers* (a CPU-effort proxy), and the
    // pipeline total as the wall-clock block. Sequential stages (UTXO apply,
    // sink) run on the consumer thread so their sums are true wall-time.
    stages.push(StageReport {
        name: "parse (Σ worker CPU-ish)",
        wall_secs: Duration::from_nanos(parse_ns).as_secs_f64(),
        cpu_util: 0.0,
        peak_rss_mb: 0.0,
    });
    if do_utxo {
        stages.push(StageReport {
            name: "utxo_apply (sequential)",
            wall_secs: Duration::from_nanos(utxo_ns).as_secs_f64(),
            cpu_util: 0.0,
            peak_rss_mb: 0.0,
        });
    }
    if do_sink {
        stages.push(StageReport {
            name: "parquet_sink",
            wall_secs: Duration::from_nanos(sink_ns).as_secs_f64(),
            cpu_util: 0.0,
            peak_rss_mb: 0.0,
        });
    }

    let pipeline_secs = pipeline_wall.as_secs_f64();
    let blocks_per_sec = blocks as f64 / pipeline_secs.max(1e-6);
    // The header pass is a fixed cost that runs before the pipeline proper.
    // It dominates short ranges (a full-corpus scan regardless of `--start`
    // /`--end`), so the throughput figure that compares cleanly across
    // ranges and modes is the one that excludes it.
    let header_secs = header_m.wall_secs();
    let blocks_per_sec_ex_header = blocks as f64 / (pipeline_secs + header_secs).max(1e-6);

    // Add a pipeline-level wall measurement.
    stages.push(StageReport {
        name: "pipeline_wall_total",
        wall_secs: pipeline_secs,
        cpu_util: jiffies_to_secs(
            pipeline_end_res
                .cpu_jiffies()
                .saturating_sub(pipeline_start_res.cpu_jiffies()),
        ) / pipeline_secs.max(1e-6)
            / cfg.threads.unwrap_or(num_cpus()) as f64,
        // Process high-water mark, not the instantaneous sample: the pipeline
        // stage is exactly where a reorder buffer balloons and drains, so the
        // two-sample max would report a comfortable number while the box OOMs.
        peak_rss_mb: peak_rss_kb() as f64 / 1024.0,
    });

    // Silence unused-variable warnings for the header stats we don't use.
    let _ = stats.files_scanned;

    // A cold UTXO store makes apply_block look free, which is the single most
    // misleading result this tool can produce. It is detected here and folded
    // into the report's `error` rather than returned immediately, so the trial
    // is still flushed before `run_bench` fails it.
    let cold = cold_store_error(trial, do_utxo, missing, cfg.allow_missing_utxos);

    // An abort anywhere in the pipeline still yields a report: the live
    // counters at the point of death are exactly what a post-mortem needs, and
    // they are reachable nowhere else. `complete` marks the throughput numbers
    // as not covering the full range; `error` carries the root cause.
    let complete = abort.is_none();
    let error = abort.or(cold).map(|e| e.to_string());

    let rocksdb = if cfg.rocksdb_stats && cfg.utxo_engine.has_rocksdb_telemetry() {
        utxo.as_ref()
            .map(|u| {
                let mut props: Vec<RocksDbProperty> = u
                    .perf_properties()
                    .into_iter()
                    .map(|(name, value)| RocksDbProperty { name, value })
                    .collect();
                // Parsed counter breakdown from `rocksdb.options-statistics`
                // (block cache data/index/filter hits, bloom usefulness, LSM
                // level hits, bytes read/written).
                for (name, value) in u.statistics_counters() {
                    props.push(RocksDbProperty { name, value });
                }
                // Statistics were enabled by open_statistics, so any stall
                // lines are real. Surface them as their own entry so the
                // report distinguishes "no stalls" from "not measured".
                let stalls = u.stall_report();
                props.push(RocksDbProperty {
                    name: "stall_lines".to_string(),
                    value: stall_lines_value(&stalls),
                });
                props
            })
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    // Finalize + measure the live-UTXO handoff the way `bidx run` pays for it:
    // flush the engine, then iterate the entire live set once. Flat flushes 64
    // mmap shards; the RocksDB store is already durable.
    let (live_utxos, utxo_scan_secs, utxo_flush_secs) = if let Some(u) = utxo.as_ref() {
        let t_flush = std::time::Instant::now();
        let flush_res = u.flush();
        let flush_secs = t_flush.elapsed().as_secs_f64();
        let (n, scan_secs) = u.scan_live_utxos();
        if let Err(e) = flush_res {
            return Err(anyhow::anyhow!("flush utxo engine: {e}"));
        }
        (n, scan_secs, flush_secs)
    } else {
        (0, 0.0, 0.0)
    };

    let checkpoints = std::mem::take(&mut *checkpoints_shared.lock());

    Ok(TrialReport {
        trial,
        mode: cfg.mode,
        utxo_engine: cfg.utxo_engine,
        blocks,
        blocks_per_sec,
        blocks_per_sec_ex_header,
        user_cpu_secs: jiffies_to_secs(
            pipeline_end_res
                .cpu_jiffies()
                .saturating_sub(pipeline_start_res.cpu_jiffies()),
        ),
        peak_rss_mb: peak_rss_kb() as f64 / 1024.0,
        missing_utxos: missing,
        db_lookups: counters.db_lookups.load(Ordering::Relaxed),
        db_nanos: counters.db_nanos.load(Ordering::Relaxed),
        pending_hits: counters.pending_hits.load(Ordering::Relaxed),
        cache_hits: counters.cache_hits.load(Ordering::Relaxed),
        lookup_nanos: counters.lookup_nanos.load(Ordering::Relaxed),
        commit_cache_nanos: counters.commit_cache_nanos.load(Ordering::Relaxed),
        db_write_nanos: counters.db_write_nanos.load(Ordering::Relaxed),
        cache_inserts: counters.cache_inserts.load(Ordering::Relaxed),
        cache_evictions: counters.cache_evictions.load(Ordering::Relaxed),
        cache_bypasses: counters.cache_bypasses.load(Ordering::Relaxed),
        enrich_nanos: counters.enrich_nanos.load(Ordering::Relaxed),
        resolved_clear_nanos: counters.resolved_clear_nanos.load(Ordering::Relaxed),
        shard_max_nanos: counters.shard_max_nanos.load(Ordering::Relaxed),
        shard_total_nanos: counters.shard_total_nanos.load(Ordering::Relaxed),
        shard_max_inputs: counters.shard_max_inputs.load(Ordering::Relaxed),
        shard_total_inputs: counters.shard_total_inputs.load(Ordering::Relaxed),
        apply_windows: counters.apply_windows.load(Ordering::Relaxed),
        stages,
        parse_latency: LatencyReport::from_samples(parse_samples),
        utxo_latency: LatencyReport::from_samples(utxo_samples),
        live_utxos,
        utxo_scan_secs,
        utxo_flush_secs,
        rocksdb,
        checkpoints,
        complete,
        error,
        last_height: next_height.load(Ordering::Relaxed),
        planned_blocks: total,
    })
}

fn report_stage(
    name: &'static str,
    m: &metrics::StageMeasure,
    threads: Option<usize>,
) -> StageReport {
    StageReport {
        name,
        wall_secs: m.wall_secs(),
        cpu_util: m.cpu_utilization(threads.unwrap_or_else(num_cpus) as f64),
        peak_rss_mb: m.peak_rss_kb as f64 / 1024.0,
    }
}

fn jiffies_to_secs(jiffies: u64) -> f64 {
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    jiffies as f64 / hz
}

fn num_cpus() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
}

/// Default root for benchmark scratch output: `./bidx-perf` under the current
/// working directory.
///
/// Deliberately NOT `std::env::temp_dir()`. On many machines (including the
/// dev box this was written on) `/tmp` is tmpfs, i.e. RAM-backed, which
/// flatters RocksDB's write path by absorbing writes at memory speed and
/// hides exactly the compaction stalls the benchmark is meant to surface.
/// A CWD-relative directory also keeps results next to the project instead of
/// somewhere the user has to go hunting for them.
///
/// Falls back to `std::env::temp_dir()` only if the CWD cannot be determined,
/// which in practice means the process was started in a deleted directory.
pub(crate) fn default_perf_dir() -> PathBuf {
    perf_dir_from(std::env::current_dir(), std::env::temp_dir())
}

/// The pure half of [`default_perf_dir`], with the CWD and temp-dir lookups
/// injected so both the success and the CWD-gone fallback are testable.
fn perf_dir_from(cwd: std::io::Result<PathBuf>, temp: PathBuf) -> PathBuf {
    match cwd {
        Ok(cwd) => cwd.join("bidx-perf"),
        // CWD is gone (deleted underneath us). Temp is the only sane fallback;
        // the caller still gets a usable path rather than a hard error.
        Err(_) => temp.join("bidx-perf"),
    }
}

fn next_scratch_id() -> u64 {
    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

fn out_dir_for(cfg: &BenchConfig) -> Result<PathBuf> {
    // Explicit --out-dir is used as-is and left in place so the Parquet can
    // be inspected with parquet-tools / DuckDB.
    if let Some(d) = &cfg.out_dir {
        std::fs::create_dir_all(d)?;
        return Ok(d.clone());
    }
    // Sink modes: write Parquet to a per-trial unique dir under the
    // project-local perf root (or `--utxo-dir` when overridden, keeping scratch
    // I/O on the selected benchmark filesystem).
    let root = cfg.utxo_dir.clone().unwrap_or_else(default_perf_dir);
    let p = root.join(format!(
        "bidx-bench-out-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        next_scratch_id(),
    ));
    std::fs::create_dir_all(&p)?;
    Ok(p)
}

#[allow(clippy::too_many_arguments)]
/// Watchdog that trips when RSS grows past `max_rss_kb`, and separately reports
/// when RSS crosses a lower *soft* threshold.
///
/// Runs on a dedicated thread and only sets flags; it cannot itself abort the
/// pipeline, because unwinding from an arbitrary thread would leave RocksDB
/// and the Parquet writers in an unknown state. Instead the two ordered
/// consumers (`pipeline::consume_ordered` and `bench::bench_consume`) poll the
/// flags once per block: on the soft flag they shed cache memory
/// (`UtxoStore::relieve_pressure`) so the hard limit is never reached, and on
/// the hard flag they return a clean error.
///
/// This is the user's safety net against one slow early height blowing up the
/// consumer's reorder buffer into GB-sized territory before our backpressure
/// counter kicks in — and against the kernel's OOM killer, which kills the
/// process with no explanation at all. The soft/hard split is what makes it
/// *preventive*: the previous single-threshold form aborted exactly at the
/// point where an allocation could already have failed, which is why a run
/// could segfault (RocksDB does not handle allocation failure) instead of
/// returning the clean error the watchdog exists to produce.
pub(crate) struct OomWatchdog {
    tripped: Arc<std::sync::atomic::AtomicBool>,
    /// Set while RSS is above the soft threshold and cleared once it falls back
    /// below the recovery threshold. Hysteresis, not a one-way latch: the
    /// consumer sheds on the rising edge, so a run that dips back under the
    /// threshold does not keep shedding on every block (which would floor the
    /// caches and wreck throughput for the rest of the run).
    pressured: Arc<std::sync::atomic::AtomicBool>,
    /// Safe byte budget available for cache re-expansion when RSS stays below
    /// [`grow_rss_kb`] and host `MemAvailable` leaves headroom above the
    /// runtime + OS reserve (`0` whenever no growth headroom is present).
    headroom_bytes: Arc<std::sync::atomic::AtomicUsize>,
    max_rss_kb: u64,
    handle: Option<std::thread::JoinHandle<()>>,
}

/// Soft threshold in KiB for a given ceiling, sourced from [`bidx_core::mem`]
/// so the planner and watchdog agree on the exact soft/recovery split. Divided
/// before multiplying so a `u64::MAX` ceiling (used in tests) cannot overflow.
fn soft_rss_kb(max_rss_kb: u64) -> u64 {
    max_rss_kb / 100 * bidx_core::mem::SOFT_PCT
}

/// Recovery threshold in KiB for a given ceiling (see [`soft_rss_kb`]).
fn recover_rss_kb(max_rss_kb: u64) -> u64 {
    max_rss_kb / 100 * bidx_core::mem::RECOVER_PCT
}

/// Growth threshold in KiB for a given ceiling: below this line, previously
/// shed caches may gradually expand back toward their planned caps.
fn grow_rss_kb(max_rss_kb: u64) -> u64 {
    max_rss_kb / 100 * bidx_core::mem::GROW_PCT
}

/// Emergency band as a percentage of the *effective* hard ceiling. Above this
/// line relief skips the normal cooldown and sheds 50% per step: the process is
/// one compaction burst away from the hard limit, so gentle 25% steps are too
/// slow to matter.
pub(crate) const EMERGENCY_PCT: u64 = 95;

/// Emergency threshold in KiB for a given effective ceiling.
fn emergency_rss_kb(max_rss_kb: u64) -> u64 {
    max_rss_kb / 100 * EMERGENCY_PCT
}

/// Absolute floor for the live dynamic ceiling.
///
/// The dynamic ceiling (`rss + MemAvailable - reserve`) collapses toward zero
/// on a host that is genuinely OOM, which would otherwise make the watchdog
/// abort at a tiny RSS and produce a misleading "limit 0 MiB" message. Below
/// this floor the run is already doomed, so clamp rather than thrash.
pub(crate) const MIN_DYNAMIC_CEILING_KB: u64 = 512 * 1024;

/// Compute safe byte headroom for growing previously shed caches from a live
/// `(rss_kb, max_rss_kb, host_available_kb, host_total_kb)` sample.
///
/// Requires *both*:
/// 1. Process `rss_kb < grow_rss_kb(max_rss_kb)` (`74%` of ceiling), leaving a
///    buffer below the `78%` recovery line and `86%` soft-shedding line; and
/// 2. Host `MemAvailable` exceeding the planner's OS + runtime reserve
///    (`total / 16 + RUNTIME_RESERVE_KB`), so concurrent processes on the same
///    box (e.g. `clickhouse-server` during `--direct-clickhouse`) are never
///    crowded into swap or OOM.
///
/// Half of `min(recover_kb - rss_kb, host_headroom_kb)` is offered per step so
/// growth converges smoothly without overshooting into `SOFT_PCT`.
pub(crate) fn compute_headroom_bytes(
    rss_kb: u64,
    max_rss_kb: u64,
    host_available_kb: u64,
    host_total_kb: u64,
) -> usize {
    let grow_kb = grow_rss_kb(max_rss_kb);
    if rss_kb >= grow_kb {
        return 0;
    }
    let reserve_kb = (host_total_kb / 16).saturating_add(bidx_core::mem::RUNTIME_RESERVE_KB);
    let host_slack_kb = host_available_kb.saturating_sub(reserve_kb);
    if host_slack_kb == 0 {
        return 0;
    }
    let rss_slack_kb = recover_rss_kb(max_rss_kb).saturating_sub(rss_kb);
    let safe_kb = rss_slack_kb.min(host_slack_kb) / 2;
    safe_kb.saturating_mul(1024).min(usize::MAX as u64) as usize
}

/// Effective hard ceiling for the current sample.
///
/// The static plan ceiling is a *startup* estimate; `MemAvailable` includes
/// reclaimable page cache, so RSS can legitimately exceed it while the host
/// still has ample free RAM (the height-839000 failure mode). The live ceiling
/// `rss + MemAvailable - reserve` tracks the actual distance to OOM, so the
/// watchdog aborts only when continuing would genuinely risk the kernel OOM
/// killer.
///
/// The static plan is the upper bound, not a floor: the ceiling falls when a
/// co-resident `bitcoind`/`clickhouse` process grows and consumes RAM, and can
/// recover toward the static cap as `MemAvailable` improves. The previous
/// `dynamic.max(static_ceiling_kb)` meant the ceiling could never drop below
/// the startup plan — exactly the failure mode where bidx kept its 23 GiB
/// budget while bitcoind and ClickHouse grew into the remaining RAM and the
/// kernel OOM killer fired first. It never drops below
/// `MIN_DYNAMIC_CEILING_KB`.
#[cfg(test)]
pub(crate) fn effective_ceiling_kb(
    rss_kb: u64,
    static_ceiling_kb: u64,
    host_available_kb: u64,
    host_total_kb: u64,
) -> u64 {
    effective_ceiling_kb_with_co_resident(
        rss_kb,
        static_ceiling_kb,
        host_available_kb,
        host_total_kb,
        0,
    )
}

pub(crate) fn effective_ceiling_kb_with_co_resident(
    rss_kb: u64,
    static_ceiling_kb: u64,
    host_available_kb: u64,
    host_total_kb: u64,
    co_resident_rss_kb: u64,
) -> u64 {
    // Sub-floor ceilings are synthetic test limits, not production plans: the
    // planner never emits one (`MIN_CEILING_KB`). Keep them fully deterministic
    // so a 1 KiB test limit trips immediately instead of being rescued by the
    // live host headroom.
    if static_ceiling_kb < MIN_DYNAMIC_CEILING_KB {
        return static_ceiling_kb;
    }
    let dynamic = bidx_core::mem::dynamic_ceiling_kb_with_co_resident(
        rss_kb,
        host_available_kb,
        host_total_kb,
        co_resident_rss_kb,
    );
    // The static plan is a cap, not a floor: external consumers of RAM lower
    // the effective ceiling. The only hard floor is the absolute minimum.
    dynamic.min(static_ceiling_kb).max(MIN_DYNAMIC_CEILING_KB)
}

/// Decide whether an RSS sample exceeds the ceiling, logging the trip once at
/// the moment it happens (so the message is present even if the caller is slow
/// to observe the flag). Split out so the trip branch — including its log line
/// — is exercised by a direct unit test rather than only by a live over-limit
/// process.
fn rss_trips(rss_kb: u64, max_rss_kb: u64) -> bool {
    if rss_kb > max_rss_kb {
        // coverage-exempt: 1007-1011 — the `tracing::error!` field expressions
        // are only evaluated when a subscriber is installed; the unit tests
        // run without one, so only the macro's target line is instrumented.
        // The branch itself is covered by `rss_trips_logs_and_trips_only_over_the_limit`.
        tracing::error!(
            rss_mb = rss_kb / 1024,
            limit_mb = max_rss_kb / 1024,
            "watchdog: RSS exceeded limit; aborting pipeline"
        );
        true
    } else {
        false
    }
}

/// Swap threshold (KiB) above which the watchdog treats the process as under
/// memory pressure (blocking cache growth and triggering gentle shedding) even
/// if `VmRSS` alone sits below `soft_kb`, because anonymous pages have already
/// been forced out to swap.
const SWAP_PRESSURE_KB: u64 = 512 * 1024; // 512 MiB

/// Swap budget that still permits cache recovery.
///
/// `VmSwap` is cumulative and can remain nonzero long after the pressure event
/// that caused it. Requiring exactly zero left the 32 GiB run at 89–196 MiB of
/// swap for hours, which permanently blocked cache regrowth even though RSS was
/// far below the recovery threshold. Use half the pressure threshold so the
/// observed residual plateau can recover, while still blocking growth when
/// swap is approaching the level that latches pressure.
const SWAP_RECOVERY_KB: u64 = SWAP_PRESSURE_KB / 2; // 256 MiB

#[inline]
fn swap_allows_recovery(swap_kb: u64) -> bool {
    swap_kb <= SWAP_RECOVERY_KB
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn poll_watchdog_sample(
    rss_kb: u64,
    swap_kb: u64,
    max_rss_kb: u64,
    soft_kb: u64,
    recover_kb: u64,
    grow_kb: u64,
    host_total_kb: u64,
    pressured: &std::sync::atomic::AtomicBool,
    headroom_bytes: &std::sync::atomic::AtomicUsize,
) -> bool {
    let footprint_kb = rss_kb.saturating_add(swap_kb);
    if footprint_kb > soft_kb || swap_kb > SWAP_PRESSURE_KB {
        pressured.store(true, Ordering::SeqCst);
        headroom_bytes.store(0, Ordering::Relaxed);
    } else {
        if footprint_kb < recover_kb {
            pressured.store(false, Ordering::SeqCst);
        }
        if footprint_kb < grow_kb && swap_allows_recovery(swap_kb) {
            let avail = bidx_core::mem::mem_available_kb();
            let hb = compute_headroom_bytes(footprint_kb, max_rss_kb, avail, host_total_kb);
            headroom_bytes.store(hb, Ordering::Relaxed);
        } else {
            headroom_bytes.store(0, Ordering::Relaxed);
        }
    }
    rss_trips(rss_kb, max_rss_kb)
}

/// Live form of [`poll_watchdog_sample`] used by the production watchdog
/// thread.
///
/// The hard ceiling is recomputed every poll from `rss + MemAvailable` rather
/// than frozen at startup, because `MemAvailable` includes reclaimable page
/// cache that the indexer itself evicts as it reads `blk*.dat`/SST files. A
/// static ceiling derived once at startup aborted a healthy run at height
/// 839000 with 25% of RAM still free; the live ceiling only trips when the
/// kernel's own available-memory estimate says the process is genuinely about
/// to OOM.
///
/// Soft/recover/grow thresholds stay anchored to the static plan so cache
/// growth remains conservative; only the hard trip line floats.
#[allow(clippy::too_many_arguments)]
fn poll_watchdog_live(
    rss_kb: u64,
    swap_kb: u64,
    static_ceiling_kb: u64,
    soft_kb: u64,
    recover_kb: u64,
    grow_kb: u64,
    host_available_kb: u64,
    host_total_kb: u64,
    co_resident_rss_kb: u64,
    pressured: &std::sync::atomic::AtomicBool,
    headroom_bytes: &std::sync::atomic::AtomicUsize,
) -> bool {
    let footprint_kb = rss_kb.saturating_add(swap_kb);
    if footprint_kb > soft_kb || swap_kb > SWAP_PRESSURE_KB {
        pressured.store(true, Ordering::SeqCst);
        headroom_bytes.store(0, Ordering::Relaxed);
    } else {
        if footprint_kb < recover_kb {
            pressured.store(false, Ordering::SeqCst);
        }
        if footprint_kb < grow_kb && swap_allows_recovery(swap_kb) {
            // Growth is capped by the same co-resident-aware ceiling; a
            // static-budget headroom calculation would let caches regrow into
            // memory that bitcoind/ClickHouse now owns.
            let live_ceiling = effective_ceiling_kb_with_co_resident(
                rss_kb,
                static_ceiling_kb,
                host_available_kb,
                host_total_kb,
                co_resident_rss_kb,
            );
            let hb = compute_headroom_bytes(
                footprint_kb,
                live_ceiling,
                host_available_kb,
                host_total_kb,
            );
            headroom_bytes.store(hb, Ordering::Relaxed);
        } else {
            headroom_bytes.store(0, Ordering::Relaxed);
        }
    }
    let ceiling = effective_ceiling_kb_with_co_resident(
        rss_kb,
        static_ceiling_kb,
        host_available_kb,
        host_total_kb,
        co_resident_rss_kb,
    );
    rss_trips(rss_kb, ceiling)
}

impl OomWatchdog {
    /// Start a watchdog that aborts above `max_rss_kb`, signals pressure above
    /// `SOFT_PCT` (or `>512 MiB` `VmSwap`), and computes safe cache-recovery
    /// headroom below `GROW_PCT` when swap is zero.
    pub(crate) fn start(max_rss_kb: u64) -> Self {
        let tripped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pressured = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let headroom_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let soft_kb = soft_rss_kb(max_rss_kb);
        let recover_kb = recover_rss_kb(max_rss_kb);
        let grow_kb = grow_rss_kb(max_rss_kb);
        let host_total_kb = bidx_core::mem::mem_total_kb();
        let t2 = Arc::clone(&tripped);
        let p2 = Arc::clone(&pressured);
        let h2 = Arc::clone(&headroom_bytes);
        let handle = std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(200));
            let rss = ResourceSample::now().rss_kb;
            let swap = metrics::vm_swap_kb();
            // Read `MemAvailable` once per poll: the live ceiling and the
            // growth-headroom estimate must come from the same sample.
            let avail = bidx_core::mem::mem_available_kb();
            // Co-resident bitcoind/ClickHouse RSS is sampled every poll so the
            // ceiling tracks their growth (bitcoind dbcache warmup, ClickHouse
            // merges) rather than only bidx's own footprint.
            let co_resident = bidx_core::mem::detect_process_rss_kb("bitcoind")
                .saturating_add(bidx_core::mem::detect_process_rss_kb("clickhouse"));
            if poll_watchdog_live(
                rss,
                swap,
                max_rss_kb,
                soft_kb,
                recover_kb,
                grow_kb,
                avail,
                host_total_kb,
                co_resident,
                &p2,
                &h2,
            ) {
                t2.store(true, Ordering::SeqCst);
                return;
            }
        });
        OomWatchdog {
            tripped,
            pressured,
            headroom_bytes,
            max_rss_kb,
            handle: Some(handle),
        }
    }

    pub(crate) fn is_tripped(&self) -> bool {
        self.tripped.load(Ordering::SeqCst)
    }

    /// True while RSS is above the soft threshold; clears once it recovers
    /// below the hysteresis band.
    pub(crate) fn is_pressured(&self) -> bool {
        self.pressured.load(Ordering::SeqCst)
    }

    /// Safe byte headroom available for growing previously shed caches (`0`
    /// unless RSS is below `GROW_PCT` and host `MemAvailable` has slack).
    pub(crate) fn headroom_bytes(&self) -> usize {
        self.headroom_bytes.load(Ordering::Relaxed)
    }

    /// The soft (pressure) threshold for this watchdog's ceiling.
    #[cfg(test)]
    pub(crate) fn soft_rss_kb(&self) -> u64 {
        soft_rss_kb(self.max_rss_kb)
    }

    /// The recovery threshold for this watchdog's ceiling.
    #[cfg(test)]
    pub(crate) fn recover_rss_kb(&self) -> u64 {
        recover_rss_kb(self.max_rss_kb)
    }

    /// Emergency threshold (KiB) for the *live* effective ceiling.
    ///
    /// The production watchdog floats its hard ceiling with `MemAvailable`, so
    /// the emergency band must be computed from the same live ceiling each
    /// call; the consumer passes this to `PressureState` to decide when to skip
    /// the normal relief cooldown. Sub-floor (test) ceilings are returned as-is
    /// to stay consistent with [`effective_ceiling_kb`].
    pub(crate) fn emergency_rss_kb(&self) -> u64 {
        if self.max_rss_kb < MIN_DYNAMIC_CEILING_KB {
            return self.max_rss_kb;
        }
        let rss = crate::bench::metrics::ResourceSample::now().rss_kb;
        let avail = bidx_core::mem::mem_available_kb();
        let total = bidx_core::mem::mem_total_kb();
        let co_resident = bidx_core::mem::detect_process_rss_kb("bitcoind")
            .saturating_add(bidx_core::mem::detect_process_rss_kb("clickhouse"));
        emergency_rss_kb(effective_ceiling_kb_with_co_resident(
            rss,
            self.max_rss_kb,
            avail,
            total,
            co_resident,
        ))
    }

    /// Error to return once tripped. Names the caches and the thread count as
    /// the levers, because those are what `relieve_pressure` and `--threads`
    /// act on.
    pub(crate) fn tripped_error(&self) -> anyhow::Error {
        anyhow::anyhow!(
            "watchdog: RSS exceeded {} MiB even after shedding cache memory — \
             reduce --threads (or lower --block-cache-mb/--utxo-cache-mb) and re-run",
            self.max_rss_kb / 1024
        )
    }
}

impl Drop for OomWatchdog {
    fn drop(&mut self) {
        // Don't wait if watchdog is still alive — just detach.
        let _ = self.handle.take();
    }
}

/// The ordered consumer.
///
/// Mirrors `pipeline::consume_ordered`: drains contiguous ready blocks into a
/// lookahead window up to [`DEFAULT_UTXO_WINDOW_BLOCKS`] and applies the whole
/// window via [`UtxoStore::apply_window_in_place`], so cross-block spends
/// within the window cancel in RAM and all DB lookups across the window share a
/// single sorted `batched_multi_get_cf_opt` call and one RocksDB `WriteBatch`.
///
/// Returns per-block `apply_window` durations (amortized across the window) in
/// nanoseconds, so the caller can report percentiles. `do_utxo` controls
/// whether the store is consulted; `do_fees` whether fees are written back into
/// the rows (requires `do_utxo`); `do_sink` whether Parquet rows are built.
/// `reorder_depth` is the shared watermark counter the workers spin on; the
/// consumer owns the increment/decrement side of that contract.
#[allow(clippy::too_many_arguments)]
fn bench_consume(
    rx: crossbeam_channel::Receiver<WorkItem>,
    start: u32,
    end: u32,
    blocks_per_part: u32,
    do_sink: bool,
    do_utxo: bool,
    do_fees: bool,
    sink_cfg: SinkConfig,
    out_dir: &Path,
    utxo: Option<&BenchUtxo<'_>>,
    counters: &BenchCounters,
    progress: &ProgressBar,
    // Shared reorder-buffer depth. The consumer increments it on insert and
    // decrements on drain; workers spin while it exceeds `reorder_high`. This
    // is the same backpressure contract as `pipeline::consume_ordered`, and
    // without it the buffer is unbounded.
    reorder_depth: Option<&AtomicUsize>,
    // Height the consumer is currently waiting for. Workers compare against
    // this to exempt themselves from backpressure (see the spin loop), which
    // is what keeps the pipeline deadlock-free.
    next_height: Option<&AtomicU32>,
    watchdog: Option<&crate::bench::OomWatchdog>,
    // The shared decoded-file LRU and its starting bound, so the consumer can
    // shrink it under memory pressure and proactively evict finished `BlkFile`s
    // exactly as `pipeline::consume_ordered`.
    file_cache: &ThreadFileCache,
    file_cache_start: usize,
    chain_index: Option<&bidx_core::ChainIndex>,
    stats_interval: u32,
    checkpoints_out: Option<&parking_lot::Mutex<Vec<CheckpointReport>>>,
    block_recycle_tx: Option<crossbeam_channel::Sender<bidx_parser::FullBlock>>,
) -> Result<Vec<u64>> {
    let mut buffer: std::collections::BTreeMap<u32, bidx_parser::FullBlock> =
        std::collections::BTreeMap::new();
    let mut pressure = crate::pipeline::PressureState::new(file_cache_start);
    let mut interval_stats = IntervalStatsTracker::new(start, stats_interval);
    let mut next = start;
    if let Some(n) = next_height {
        n.store(next, Ordering::Relaxed);
    }
    let start_part = start / blocks_per_part;
    let mut prev_sink_ns = 0u64;
    // Latency samples: one entry per block, nanoseconds. Pre-sized to the
    // block range so the consumer never reallocates on the hot path.
    let cap = (end.saturating_sub(start)) as usize;
    let mut utxo_samples: Vec<u64> = Vec::with_capacity(cap);
    let mut window: Vec<(u32, bidx_parser::FullBlock)> =
        Vec::with_capacity(DEFAULT_UTXO_WINDOW_BLOCKS);

    std::thread::scope(|scope| -> Result<Vec<u64>> {
        // Mirror production `pipeline::consume_ordered`: run `ParquetSink` on a
        // dedicated background thread fed via a bounded channel so UTXO apply
        // and Parquet compression overlap instead of serializing on one thread.
        let (mut sink_tx, mut sink_handle, consumer_recycle_tx) = if do_sink {
            let (stx, srx) = crossbeam_channel::bounded::<Option<bidx_parser::FullBlock>>(
                crate::pipeline::SINK_CHANNEL_DEPTH,
            );
            let out_dir_s = out_dir.to_path_buf();
            let recycle_for_sink = block_recycle_tx;
            let sink_wall = &counters.sink_wall;
            let handle = scope.spawn(move || -> Result<()> {
                bench_sink_thread(
                    srx,
                    &out_dir_s,
                    blocks_per_part,
                    start_part,
                    sink_cfg,
                    recycle_for_sink,
                    sink_wall,
                )
            });
            (Some(stx), Some(handle), None)
        } else {
            (None, None, block_recycle_tx)
        };

        let finish_sink =
            |stx: &mut Option<crossbeam_channel::Sender<Option<bidx_parser::FullBlock>>>,
             sh: &mut Option<std::thread::ScopedJoinHandle<'_, Result<()>>>|
             -> Result<()> {
                if let Some(tx) = stx.take() {
                    let _ = tx.send(None);
                    drop(tx);
                }
                if let Some(h) = sh.take() {
                    return h
                        .join()
                        // coverage-exempt: bench sink thread only panics on a bug, not in fixtures
                        .unwrap_or_else(|_| Err(anyhow::anyhow!("bench sink thread panicked")));
                }
                Ok(())
            };

        'consume: while let Ok(first_item) = rx.recv() {
            let mut cur = Some(first_item);
            while let Some(item) = cur.take() {
                match item {
                    WorkItem::Block { height, block } => {
                        buffer.insert(height, block);
                        if let Some(d) = reorder_depth {
                            d.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    WorkItem::Skipped { height } => {
                        let _ = finish_sink(&mut sink_tx, &mut sink_handle);
                        anyhow::bail!("bench did not expect a skipped height {height}");
                    }
                }
                // Drain any additional parsed blocks already queued in the
                // channel before forming the UTXO window so
                // `apply_window_in_place` runs on full contiguous windows.
                if buffer.len() < DEFAULT_UTXO_WINDOW_BLOCKS * 2 {
                    cur = rx.try_recv().ok();
                }
            }
            loop {
                window.clear();
                while window.len() < DEFAULT_UTXO_WINDOW_BLOCKS
                    && (next + window.len() as u32) < end
                {
                    let target_h = next + window.len() as u32;
                    if let Some(block) = buffer.remove(&target_h) {
                        window.push((target_h, block));
                        continue;
                    }
                    if window.is_empty() && buffer.is_empty() {
                        break;
                    }
                    match rx.recv_timeout(crate::pipeline::WINDOW_COALESCE_WAIT) {
                        Ok(WorkItem::Block { height, block }) => {
                            buffer.insert(height, block);
                            if let Some(d) = reorder_depth {
                                d.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Ok(WorkItem::Skipped { height }) => {
                            let _ = finish_sink(&mut sink_tx, &mut sink_handle);
                            anyhow::bail!("bench did not expect a skipped height {height}");
                        }
                        Err(_) => break,
                    }
                }
                if window.is_empty() {
                    break;
                }
                let drained_n = window.len();
                // Drained from the reorder buffer — release the watermark so
                // workers blocked in their spin loop can produce the next
                // blocks.
                if let Some(d) = reorder_depth {
                    d.fetch_sub(drained_n, Ordering::Relaxed);
                }
                // Poll the RSS watchdog once per window (a relaxed atomic
                // load). Soft stage first, on the rising edge only: shed cache
                // memory so the hard ceiling is not reached. Hard stage second:
                // abort only if it was anyway.
                if let Some(w) = watchdog {
                    // coverage-exempt: `pressure.poll` only returns `Err` on a
                    // hardware/disk RocksDB write fault during write-back shedding;
                    // `relieve_pressure` itself is unit-tested in `bidx_store::utxo`.
                    if let Err(e) = pressure.poll(
                        w.is_pressured(),
                        w.headroom_bytes(),
                        w.emergency_rss_kb(),
                        std::time::Instant::now(),
                        utxo.and_then(BenchUtxo::as_pressure_relief),
                        file_cache,
                    ) {
                        let _ = finish_sink(&mut sink_tx, &mut sink_handle);
                        return Err(e);
                    }
                    if w.is_tripped() {
                        let _ = finish_sink(&mut sink_tx, &mut sink_handle);
                        return Err(w.tripped_error());
                    }
                }

                if let Some(idx) = chain_index {
                    for &(h, _) in &window {
                        let loc = &idx.by_height[h as usize];
                        if idx.is_last_height_in_file(h, loc.file_id) {
                            file_cache.evict_file(loc.file_id);
                        }
                    }
                }

                if do_utxo {
                    if let Some(u) = utxo {
                        let t0 = std::time::Instant::now();
                        let stats = {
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
                            u.apply_window(&mut refs)?
                        };
                        let dt = t0.elapsed().as_nanos() as u64;
                        counters.record_window(&stats, dt);
                        interval_stats.record_apply(&stats, dt);
                        let per_block_dt = dt / (drained_n as u64).max(1);
                        for _ in 0..drained_n {
                            utxo_samples.push(per_block_dt);
                        }
                        if !do_fees {
                            for (_, block) in &mut window {
                                for tx in &mut block.txs {
                                    tx.fee = 0;
                                }
                                block.block_row.total_fee = 0;
                            }
                        }
                    }
                }

                let mut window_bytes = 0u64;
                for (h, mut block) in window.drain(..) {
                    window_bytes += block.block_row.size as u64;
                    if let Some(ref stx) = sink_tx {
                        if stx.send(Some(block)).is_err() {
                            finish_sink(&mut sink_tx, &mut sink_handle)?;
                            // coverage-exempt: unreachable — sink thread only drops rx on Err
                            anyhow::bail!("bench sink thread stopped early");
                        }
                    } else if let Some(ref rtx) = consumer_recycle_tx {
                        block.clear_keep_capacity();
                        let _ = rtx.try_send(block);
                    }

                    counters.blocks_done.fetch_add(1, Ordering::Relaxed);
                    next = h + 1;
                    // Publish the new target so the worker that produces it
                    // stops being parked (and any worker parked on the old
                    // target resumes once the buffer drains below the
                    // watermark).
                    if let Some(n) = next_height {
                        n.store(next, Ordering::Relaxed);
                    }
                }
                progress.inc(window_bytes);
                let cur_sink_ns = counters.sink_wall.load(Ordering::Relaxed);
                let sink_delta = cur_sink_ns.saturating_sub(prev_sink_ns);
                prev_sink_ns = cur_sink_ns;
                interval_stats.record_blocks(drained_n as u64, sink_delta);
                interval_stats.maybe_emit(next, utxo.and_then(BenchUtxo::as_rocks), progress);
                if next >= end {
                    break 'consume;
                }
            }
        }

        let sink_res = finish_sink(&mut sink_tx, &mut sink_handle);
        if let Some(out) = checkpoints_out {
            *out.lock() = interval_stats.into_reports();
        }
        sink_res?;
        finalize_consume(next, end)?;
        Ok(utxo_samples)
    })
}

/// Dedicated background Parquet sink thread for [`bench_consume`], matching
/// production `pipeline::sink_thread_main` so `bidx bench` overlaps UTXO apply
/// with Parquet encoding and recycles `FullBlock` buffers back to workers.
fn bench_sink_thread(
    rx: crossbeam_channel::Receiver<Option<bidx_parser::FullBlock>>,
    out_dir: &Path,
    blocks_per_part: u32,
    start_part: u32,
    sink_cfg: SinkConfig,
    block_recycle_tx: Option<crossbeam_channel::Sender<bidx_parser::FullBlock>>,
    sink_wall: &AtomicU64,
) -> Result<()> {
    let mut part_id = start_part;
    let mut sink = ParquetSink::create(out_dir, part_id, sink_cfg)?;
    while let Ok(Some(mut block)) = rx.recv() {
        let t0 = std::time::Instant::now();
        let wanted_part = block.block_row.height / blocks_per_part;
        if wanted_part != part_id {
            sink.finish()?;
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
        sink_wall.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if let Some(ref rtx) = block_recycle_tx {
            block.clear_keep_capacity();
            let _ = rtx.try_send(block);
        }
    }
    sink.finish()?;
    Ok(())
}

/// The consumer's completion check: once the channel closes, a run that did not
/// reach `end` has been truncated by a producer/worker abort and must fail
/// loudly rather than silently writing a partial index. Split out so the
/// truncated-run branch is unit-testable without provoking a real abort.
fn finalize_consume(next: u32, end: u32) -> Result<()> {
    if next < end {
        anyhow::bail!("channel closed early at height {next}");
    }
    Ok(())
}

/// Combine the worker pool's result with the consumer's, returning the samples
/// on a clean run or the root-cause error on an abort.
///
/// Primary worker errors (corrupt block / `BlkFile` I/O failure) beat consumer
/// starvation errors, whereas consumer/sink root-cause errors beat secondary
/// worker wakeups (`SecondaryWorkerAbort`, e.g. `"pipeline aborted while waiting
/// on consumer"` / `"consumer dropped"`).
fn resolve_results(
    worker: Result<Vec<u64>>,
    consumer: Result<Vec<u64>>,
) -> Result<(Vec<u64>, Vec<u64>)> {
    match (worker, consumer) {
        (Ok(p), Ok(u)) => Ok((p, u)),
        (Err(w), Ok(_)) => Err(w),
        (Ok(_), Err(c)) => Err(c),
        (Err(w), Err(c)) => {
            if crate::pipeline::is_secondary_worker_abort(&w) {
                Err(c)
            } else {
                Err(w)
            }
        }
    }
}

/// The db/pending share of UTXO lookups, as a percentage. Zero when there were
/// no lookups at all, so the report never divides by zero.
fn db_share(db_lookups: u64, pending_hits: u64) -> f64 {
    let total = db_lookups + pending_hits;
    if total > 0 {
        100.0 * db_lookups as f64 / total as f64
    } else {
        0.0
    }
}

/// The optional cache-hits line: `Some` only when the cache was actually used,
/// so a store without a block cache does not print a misleading zero.
fn cache_hits_line(cache_hits: u64) -> Option<String> {
    if cache_hits > 0 {
        Some(format!("utxo cache hits: {cache_hits}"))
    } else {
        None
    }
}

/// Format the `utxo_apply` sub-phase breakdown line when any sub-phase timing
/// was recorded (so `headers`/`parse`/`drain` modes do not print noisy zeros).
fn apply_breakdown_line(r: &TrialReport, apply_ns: u64) -> Option<String> {
    if apply_ns == 0 || (r.lookup_nanos == 0 && r.commit_cache_nanos == 0 && r.db_write_nanos == 0)
    {
        return None;
    }
    let pct = |ns: u64| 100.0 * ns as f64 / apply_ns as f64;
    let avg_us = if r.db_lookups > 0 {
        (r.db_nanos as f64 / r.db_lookups as f64) / 1e3
    } else {
        0.0
    };
    let avg_win = if r.apply_windows > 0 {
        r.blocks as f64 / r.apply_windows as f64
    } else {
        0.0
    };
    let cpu_other_ns = apply_ns.saturating_sub(
        r.lookup_nanos
            .saturating_add(r.db_nanos)
            .saturating_add(r.commit_cache_nanos)
            .saturating_add(r.db_write_nanos),
    );
    Some(format!(
        "utxo apply breakdown: lookup {:.3}s ({:.1}%)  db_get {:.3}s ({:.1}%, {:.1}us/key)  \
         commit_cache {:.3}s ({:.1}%)  db_write {:.3}s ({:.1}%)  other {:.3}s ({:.1}%)  \
         avg_window {:.1} blks ({} windows)",
        r.lookup_nanos as f64 / 1e9,
        pct(r.lookup_nanos),
        r.db_nanos as f64 / 1e9,
        pct(r.db_nanos),
        avg_us,
        r.commit_cache_nanos as f64 / 1e9,
        pct(r.commit_cache_nanos),
        r.db_write_nanos as f64 / 1e9,
        pct(r.db_write_nanos),
        cpu_other_ns as f64 / 1e9,
        pct(cpu_other_ns),
        avg_win,
        r.apply_windows,
    ))
}

/// Format the recent-UTXO cache activity line (hits, hit rate of all
/// non-coinbase inputs, inserts, evictions, and bypasses). Returns `None` when
/// no cache activity occurred.
fn cache_activity_line(r: &TrialReport) -> Option<String> {
    if r.cache_hits == 0 && r.cache_inserts == 0 && r.cache_evictions == 0 && r.cache_bypasses == 0
    {
        return None;
    }
    let total_inputs = r.db_lookups + r.pending_hits + r.cache_hits;
    let total_hit_pct = if total_inputs > 0 {
        100.0 * r.cache_hits as f64 / total_inputs as f64
    } else {
        0.0
    };
    let post_pending = r.db_lookups + r.cache_hits;
    let cache_eff_pct = if post_pending > 0 {
        100.0 * r.cache_hits as f64 / post_pending as f64
    } else {
        0.0
    };
    Some(format!(
        "utxo cache: hits {} ({:.1}% of all inputs, {:.1}% of non-pending)  inserts {}  evictions {}  bypasses {}",
        r.cache_hits,
        total_hit_pct,
        cache_eff_pct,
        r.cache_inserts,
        r.cache_evictions,
        r.cache_bypasses,
    ))
}

fn print_trial(r: &TrialReport) {
    println!("\n=== trial {} ({}) ===", r.trial, r.mode);
    if !r.complete {
        println!(
            "!! INCOMPLETE — stopped at height {} ({} of {} planned blocks done)",
            r.last_height, r.blocks, r.planned_blocks
        );
        if let Some(e) = &r.error {
            println!("   cause: {e}");
        }
        println!("   throughput below covers only the completed blocks");
    }
    println!("blocks: {}", r.blocks);
    println!("blocks/s: {:.1}", r.blocks_per_sec);
    println!(
        "blocks/s incl. header pass: {:.1}",
        r.blocks_per_sec_ex_header
    );
    println!(
        "user cpu: {:.1}s peak rss: {:.1} MB",
        r.user_cpu_secs, r.peak_rss_mb
    );
    println!("utxo engine: {}", r.utxo_engine);
    println!("missing utxos: {}", r.missing_utxos);
    if r.utxo_engine != BenchUtxoEngine::Rocksdb || r.live_utxos > 0 {
        println!(
            "live utxos: {}  flush {:.3}s  scan {:.3}s",
            r.live_utxos, r.utxo_flush_secs, r.utxo_scan_secs
        );
    }
    // H2 instrumentation. Read this before considering a batched prefetch:
    // `db_lookups` is the only set a prefetch could cover, and `db_nanos` is
    // the ceiling on what removing it could save. The share is against the
    // apply stage, which is where those lookups live.
    let apply_ns = r
        .stages
        .iter()
        .find(|s| s.name.starts_with("utxo_apply"))
        .map(|s| (s.wall_secs * 1e9) as u64)
        .unwrap_or(0);
    let share = if apply_ns > 0 {
        100.0 * r.db_nanos as f64 / apply_ns as f64
    } else {
        0.0
    };
    println!(
        "utxo lookups: {} db / {} pending ({:.2}% db)  db_time: {:.3}s ({:.1}% of apply)",
        r.db_lookups,
        r.pending_hits,
        db_share(r.db_lookups, r.pending_hits),
        r.db_nanos as f64 / 1e9,
        share,
    );
    if let Some(line) = cache_hits_line(r.cache_hits) {
        println!("{line}");
    }
    if let Some(line) = cache_activity_line(r) {
        println!("{line}");
    }
    if let Some(line) = apply_breakdown_line(r, apply_ns) {
        println!("{line}");
    }
    println!("stages:");
    for s in &r.stages {
        println!(
            "  {:>30}  wall {:>7.3}s  cpu_util {:.0}%  peak_rss {:>8.0} MB",
            s.name,
            s.wall_secs,
            s.cpu_util * 100.0,
            s.peak_rss_mb
        );
    }
    if r.parse_latency.n > 0 {
        println!(
            "per-block parse   p50 {:>7.2}ms  p99 {:>8.2}ms  max {:>8.2}ms  (n={})",
            r.parse_latency.p50_ms,
            r.parse_latency.p99_ms,
            r.parse_latency.max_ms,
            r.parse_latency.n
        );
    }
    if r.utxo_latency.n > 0 {
        println!(
            "per-block apply   p50 {:>7.2}ms  p99 {:>8.2}ms  max {:>8.2}ms  (n={})",
            r.utxo_latency.p50_ms, r.utxo_latency.p99_ms, r.utxo_latency.max_ms, r.utxo_latency.n
        );
    }
    if !r.rocksdb.is_empty() {
        println!("rocksdb:");
        for p in &r.rocksdb {
            println!("  {:>28}  {}", p.name, p.value);
        }
    }
}

fn print_aggregate(trials: &[TrialReport]) {
    let mut by_stage: std::collections::BTreeMap<&'static str, Vec<f64>> =
        std::collections::BTreeMap::new();
    for t in trials {
        for s in &t.stages {
            by_stage.entry(s.name).or_default().push(s.wall_secs);
        }
    }
    println!("\n=== aggregate over {} trials ===", trials.len());
    for (name, mut v) in by_stage {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let (_, med, _) = median(&v);
        println!(
            "  {:>30}  min {:>7.3}s  med {:>7.3}s  max {:>7.3}s",
            name,
            v.first().unwrap(),
            med,
            v.last().unwrap()
        );
    }
}

fn median(v: &[f64]) -> (f64, f64, f64) {
    let mut v = v.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mid = v.len() / 2;
    let med = if v.len().is_multiple_of(2) {
        (v[mid - 1] + v[mid]) / 2.0
    } else {
        v[mid]
    };
    (v[0], med, v[v.len() - 1])
}

/// Test-only alias so the mode->stage mask tests read as a table. The logic
/// lives on `BenchMode::needs_utxo`.
#[cfg(test)]
fn needs_utxo_alias(mode: BenchMode) -> bool {
    mode.needs_utxo()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg(mode: BenchMode) -> BenchConfig {
        BenchConfig {
            blocks_dir: Some(PathBuf::from("/tmp")),
            bitcoin_conf: None,
            mode,
            start: 0,
            end: None,
            threads: None,
            utxo: None,
            utxo_dir: None,
            out_dir: None,
            blocks_per_part: 1,
            sink_batch_rows: None,
            reorder_high: None,
            channel_depth: None,
            repeat: 1,
            allow_missing_utxos: false,
            utxo_cache_mb: Some(4),
            utxo_engine: BenchUtxoEngine::Rocksdb,
            rocksdb_stats: false,
            stats_interval: 0,
            skip_disk_check: false,
            skip_preflight: false,
            csv: None,
        }
    }

    #[test]
    fn bench_mode_display_is_lowercase() {
        assert_eq!(BenchMode::Full.to_string(), "full");
        assert_eq!(BenchMode::Headers.to_string(), "headers");
        assert_eq!(BenchMode::Parse.to_string(), "parse");
        assert_eq!(BenchMode::Drain.to_string(), "drain");
        assert_eq!(BenchMode::Utxo.to_string(), "utxo");
        assert_eq!(BenchMode::Sink.to_string(), "sink");
    }

    #[test]
    fn needs_utxo_toggle_by_mode() {
        assert!(needs_utxo_alias(BenchMode::Full));
        assert!(needs_utxo_alias(BenchMode::Utxo));
        assert!(!needs_utxo_alias(BenchMode::Headers));
        assert!(!needs_utxo_alias(BenchMode::Parse));
        assert!(!needs_utxo_alias(BenchMode::Drain));
        assert!(!needs_utxo_alias(BenchMode::Sink));
    }

    #[test]
    fn needs_sink_toggle_by_mode() {
        assert!(BenchMode::Full.needs_sink());
        assert!(BenchMode::Sink.needs_sink());
        assert!(!BenchMode::Headers.needs_sink());
        assert!(!BenchMode::Parse.needs_sink());
        assert!(!BenchMode::Drain.needs_sink());
        assert!(!BenchMode::Utxo.needs_sink());
    }

    #[test]
    fn needs_fee_enrichment_follows_utxo() {
        // Fees come out of the apply result, so any mode that applies UTXO
        // must also enrich; any mode that doesn't must not touch fees.
        for m in [
            BenchMode::Full,
            BenchMode::Headers,
            BenchMode::Parse,
            BenchMode::Drain,
            BenchMode::Utxo,
            BenchMode::Sink,
        ] {
            assert_eq!(m.needs_fee_enrichment(), m.needs_utxo(), "mode {m}");
        }
    }

    #[test]
    fn tuning_defaults_match_production_pipeline() {
        // The bench must measure production defaults unless told otherwise.
        let t = Tuning::from_cfg(&test_cfg(BenchMode::Full));
        assert_eq!(t.reorder_high, crate::pipeline::REORDER_HIGH);
        assert_eq!(t.channel_depth, crate::pipeline::CHANNEL_DEPTH);
        assert_eq!(t.sink_batch_rows, SinkConfig::default().batch_size);
    }

    #[test]
    fn tuning_overrides_are_honoured() {
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.reorder_high = Some(4);
        cfg.channel_depth = Some(16);
        cfg.sink_batch_rows = Some(1_000);
        let t = Tuning::from_cfg(&cfg);
        assert_eq!(t.reorder_high, 4);
        assert_eq!(t.channel_depth, 16);
        assert_eq!(t.sink_config().batch_size, 1_000);
    }

    #[test]
    fn median_picks_center_and_averages_even_sizes() {
        let (lo, med, hi) = median(&[1.0, 2.0, 3.0]);
        assert_eq!((lo, med, hi), (1.0, 2.0, 3.0));
        let (_, med, _) = median(&[1.0, 2.0, 3.0, 4.0]);
        assert_eq!(med, 2.5);
        let (_, med, _) = median(&[5.0]);
        assert_eq!(med, 5.0);
        // Unsorted input must be sorted first.
        let (_, med, _) = median(&[9.0, 1.0, 5.0, 2.0]);
        assert_eq!(med, (2.0 + 5.0) / 2.0);
    }

    #[test]
    fn latency_report_empty_is_all_zero() {
        let r = LatencyReport::from_samples(Vec::new());
        assert_eq!(r.n, 0);
        assert_eq!(r.p50_ms, 0.0);
        assert_eq!(r.p99_ms, 0.0);
        assert_eq!(r.max_ms, 0.0);
        assert_eq!(r.sum_secs, 0.0);
    }

    #[test]
    fn latency_report_percentiles_and_sum() {
        // 100 samples of 1 ms plus one 500 ms outlier: p50 must sit on the
        // bulk, p99 must stay off the outlier, max must catch it.
        let mut samples = vec![1_000_000u64; 100];
        samples.push(500_000_000);
        let r = LatencyReport::from_samples(samples);
        assert_eq!(r.n, 101);
        assert!((r.p50_ms - 1.0).abs() < 1e-9);
        assert!(
            (r.p99_ms - 1.0).abs() < 1e-9,
            "p99 {} should be 1ms",
            r.p99_ms
        );
        assert!((r.max_ms - 500.0).abs() < 1e-9);
        // 100 * 1ms + 500ms = 0.6s
        assert!((r.sum_secs - 0.6).abs() < 1e-6, "sum {}", r.sum_secs);
    }

    #[test]
    fn latency_report_single_sample_is_all_that_sample() {
        let r = LatencyReport::from_samples(vec![2_500_000]);
        assert_eq!(r.n, 1);
        assert!((r.p50_ms - 2.5).abs() < 1e-9);
        assert!((r.p99_ms - 2.5).abs() < 1e-9);
        assert!((r.max_ms - 2.5).abs() < 1e-9);
    }

    #[test]
    fn out_dir_for_creates_unique_dir_under_perf_root() {
        let dir1 = out_dir_for(&test_cfg(BenchMode::Full)).unwrap();
        assert!(dir1.exists());
        // The default root is project-local, not the system temp dir: temp is
        // often tmpfs, which flatters RocksDB and hides write stalls.
        assert!(
            dir1.starts_with(default_perf_dir()),
            "generated dir {dir1:?} not under {:?}",
            default_perf_dir()
        );
        let _ = std::fs::remove_dir_all(&dir1);
    }

    #[test]
    fn default_perf_dir_is_bidx_perf_under_cwd() {
        // The whole point of the change: output lands in `./bidx-perf` in the
        // current working directory, not somewhere in $HOME or /tmp.
        let d = default_perf_dir();
        assert_eq!(d.file_name().unwrap(), "bidx-perf");
        assert_eq!(d.parent().unwrap(), std::env::current_dir().unwrap());
    }

    #[test]
    fn parse_mode_does_not_create_an_out_dir() {
        // Non-sink modes never write Parquet, so they must not litter the perf
        // root with throwaway directories on every run. We prove this by
        // pointing --out-dir at a path that does not exist and asserting it is
        // still absent afterwards.
        let (dir, _) = make_chain(3);
        let never = std::env::temp_dir().join(format!(
            "bidx-bench-nosink-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&never);
        let mut cfg = test_cfg(BenchMode::Parse);
        cfg.blocks_dir = Some(dir.clone());
        cfg.out_dir = Some(never.clone());
        cfg.threads = Some(1);
        run_bench(cfg).unwrap();
        assert!(
            !never.exists(),
            "parse mode created an out dir it never writes to: {never:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn out_dir_for_honours_explicit_out_dir() {
        let explicit =
            std::env::temp_dir().join(format!("bidx-bench-explicit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&explicit);
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.out_dir = Some(explicit.clone());
        let got = out_dir_for(&cfg).unwrap();
        assert_eq!(got, explicit);
        assert!(got.exists());
        // Must not have been replaced by a generated name.
        assert!(!got
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("bidx-bench-out-"));
        let _ = std::fs::remove_dir_all(&explicit);
    }

    #[test]
    fn out_dir_for_reuses_existing_explicit_dir() {
        let explicit =
            std::env::temp_dir().join(format!("bidx-bench-reuse-{}", std::process::id()));
        std::fs::create_dir_all(&explicit).unwrap();
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.out_dir = Some(explicit.clone());
        assert_eq!(out_dir_for(&cfg).unwrap(), explicit);
        assert_eq!(out_dir_for(&cfg).unwrap(), explicit);
        let _ = std::fs::remove_dir_all(&explicit);
    }

    #[test]
    fn run_bench_rejects_empty_blocks_dir() {
        let empty =
            std::env::temp_dir().join(format!("bidx-bench-empty-blocks-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.blocks_dir = Some(empty.clone());
        let e = run_bench(cfg).unwrap_err();
        assert!(e.to_string().contains("has no block files"), "got {e}");
        let _ = std::fs::remove_dir_all(&empty);
    }

    #[test]
    fn run_bench_rejects_missing_blocks_dir() {
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.blocks_dir = Some(PathBuf::from("/nonexistent/bidx/blocks"));
        assert!(run_bench(cfg).is_err());
    }

    #[test]
    fn run_bench_headers_mode_reports_tip_and_stages() {
        let (dir, _) = make_chain(3);
        let mut cfg = test_cfg(BenchMode::Headers);
        cfg.blocks_dir = Some(dir.clone());
        run_bench(cfg).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_headers_mode_empty_chain_reports_error_not_panic() {
        // A blocks dir with a single empty blk file: the header pass finds no
        // records. That must surface as a clean error, never a panic on an
        // `expect("no blocks found")` inside the chain builder.
        let dir = std::env::temp_dir().join(format!("bidx-bench-hdrempty-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("blk00000.dat"), b"").unwrap();
        let mut cfg = test_cfg(BenchMode::Headers);
        cfg.blocks_dir = Some(dir.clone());
        let e = run_bench(cfg).unwrap_err();
        assert!(
            format!("{:#}", e).contains("no block records"),
            "expected a NoRecords error, got {e:#}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The body a synthetic block record carries.
    #[derive(Clone, Copy)]
    enum Body {
        /// A single coinbase tx: applies cleanly, resolves every input.
        Coinbase,
        /// A coinbase tx plus one non-coinbase tx spending an outpoint that
        /// does not exist, so `apply_block` reports `missing == 1`.
        MissingSpend,
        /// A declared tx count of 255 with no txs behind it, so the *body*
        /// fails to parse while the 80-byte header (all the header pass reads)
        /// stays valid.
        Corrupt,
    }

    /// The coinbase tx used by every synthetic record.
    fn coinbase_tx() -> Vec<u8> {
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
        // Non-zero locktime: `BlkFile::open` trims trailing zero padding,
        // so a synthetic record ending in 0 would lose its final bytes and
        // the header pass would then reject it as a bad record length.
        tx.extend_from_slice(&0x1122_3344u32.to_le_bytes());
        tx
    }

    /// A non-coinbase tx spending a non-existent outpoint (`prev_txid` all
    /// `0xAB`, vout 0). `is_coinbase` is false because neither the prev txid is
    /// zero nor the vout is `0xffff_ffff`, so `apply_block` looks the outpoint
    /// up, misses, and counts one `missing_utxos`.
    fn missing_spend_tx() -> Vec<u8> {
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes()); // version
        tx.push(1u8); // input count
        tx.extend_from_slice(&[0xABu8; 32]); // prev txid (non-zero)
        tx.extend_from_slice(&0u32.to_le_bytes()); // prev vout (not 0xffff_ffff)
        tx.push(0u8); // script_sig_len
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // sequence
        tx.push(1u8); // output count
        tx.extend_from_slice(&100u64.to_le_bytes()); // value
        tx.push(0u8); // script_pubkey_len
        tx.extend_from_slice(&0x1122_3344u32.to_le_bytes()); // locktime
        tx
    }

    /// Append one synthetic block record (`magic || len || header || tx_count
    /// || txs`) for block `i`, chained to `prev`. Returns the block hash
    /// (dsha256 of the header).
    fn push_record(
        data: &mut Vec<u8>,
        i: u32,
        prev: bidx_core::Hash32,
        body: Body,
    ) -> bidx_core::Hash32 {
        let mut hdr = [0u8; bidx_core::BLOCK_HEADER_LEN];
        hdr[0] = (1 + i) as u8;
        hdr[4..36].copy_from_slice(prev.as_bytes());
        for j in 0..32 {
            hdr[36 + j] = (i as u8).wrapping_add(j as u8);
        }
        hdr[68..72].copy_from_slice(&(1000u32 + i).to_le_bytes());
        hdr[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());
        hdr[76..80].copy_from_slice(&i.to_le_bytes());

        let mut payload = Vec::new();
        payload.extend_from_slice(&hdr);
        match body {
            Body::Coinbase => {
                payload.push(1u8); // tx count
                payload.extend_from_slice(&coinbase_tx());
            }
            Body::MissingSpend => {
                payload.push(2u8); // tx count
                payload.extend_from_slice(&coinbase_tx());
                payload.extend_from_slice(&missing_spend_tx());
            }
            Body::Corrupt => {
                payload.push(0xFF); // 255 txs that are not present
                payload.extend_from_slice(&coinbase_tx());
            }
        }

        let payload_len = payload.len() as u32;
        data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        data.extend_from_slice(&payload_len.to_le_bytes());
        data.extend_from_slice(&payload);
        bidx_core::dsha256(&hdr)
    }

    /// Build a synthetic blocks dir with a single blk file containing N
    /// coinbase-only blocks, mirroring the pipeline test helper.
    fn make_chain(n: u32) -> (PathBuf, Vec<bidx_core::Hash32>) {
        make_chain_with(n, |_| Body::Coinbase)
    }

    /// Like `make_chain`, but the block at `bad_height` carries a body that
    /// `parse_block_full` rejects. The header pass still sees a well-formed
    /// chain (it reads headers only), so `run_trial` gets far enough to spawn
    /// the parse workers and the consumer — the abort happens mid-pipeline,
    /// which is exactly the "died part-way" case the report must survive.
    fn make_chain_with_bad_body(n: u32, bad_height: u32) -> (PathBuf, Vec<bidx_core::Hash32>) {
        make_chain_with(n, move |i| {
            if i == bad_height {
                Body::Corrupt
            } else {
                Body::Coinbase
            }
        })
    }

    /// Like `make_chain`, but every block carries a non-coinbase spend of a
    /// missing outpoint, so `apply_block` reports `missing > 0` and the
    /// cold-store guard fires.
    fn make_chain_with_missing_spends(n: u32) -> (PathBuf, Vec<bidx_core::Hash32>) {
        make_chain_with(n, |_| Body::MissingSpend)
    }

    fn make_chain_with(
        n: u32,
        body_for: impl Fn(u32) -> Body,
    ) -> (PathBuf, Vec<bidx_core::Hash32>) {
        let tmp = std::env::temp_dir().join(format!(
            "bidx-bench-chain-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        let blk_path = tmp.join("blk00000.dat");

        let mut data = Vec::new();
        let mut prev = bidx_core::Hash32::ZERO;
        let mut hashes = Vec::new();
        for i in 0..n {
            prev = push_record(&mut data, i, prev, body_for(i));
            hashes.push(prev);
        }
        std::fs::write(&blk_path, &data).unwrap();
        (tmp, hashes)
    }

    /// Synthetic block with `tx_count` distinct non-coinbase-spending
    /// transactions, for exercising the fee-enrichment and missing-UTXO paths.
    fn synth_block(height: u32) -> bidx_parser::FullBlock {
        use bidx_core::types::{BlockRow, InputRow, OutputRow, TxRow};
        let h = [height as u8; 32];
        let txid = [(height as u8).wrapping_mul(7); 32];
        bidx_parser::FullBlock {
            block_row: BlockRow {
                height,
                hash: h,
                prev_hash: [0u8; 32],
                merkle_root: h,
                time: 1_609_459_200 + height,
                bits: 0x1d00_ffff,
                nonce: 0,
                version: 1,
                tx_count: 1,
                size: 100,
                weight: 400,
                total_fee: 0,
                coinbase_value: 5_000_000_000,
                blk_file_id: 0,
                blk_data_offset: 8,
            },
            txs: vec![TxRow {
                height,
                tx_index: 0,
                txid,
                version: 1,
                locktime: 0,
                size: 10,
                weight: 40,
                fee: 0,
                input_count: 1,
                output_count: 1,
                has_witness: false,
                tx_offset: 81,
            }],
            inputs: vec![InputRow {
                height,
                tx_index: 0,
                input_index: 0,
                prev_txid: [0u8; 32],
                prev_vout: 0xffff_ffff,
                script_sig_len: 0,
                sequence: 0xffff_ffff,
                witness_items: 0,
                witness_bytes: 0,
                is_coinbase: true,
                spent_value_sat: 0,
                spent_script_type: 0,
                spent_address_hash: [0u8; 32],
                spent_height: 0,
            }],
            outputs: vec![OutputRow {
                height,
                tx_index: 0,
                output_index: 0,
                value_sat: 5_000_000_000,
                script_pubkey_len: 0,
                script_type: 0,
                address_hash: [0u8; 32],
            }],
            witnesses: vec![],
        }
    }

    /// Drive `bench_consume` directly with synthetic blocks. Returns the
    /// counter atomics for assertions.
    struct ConsumeOutcome {
        blocks_done: u64,
        missing: u64,
        sink_wall: u64,
        utxo_wall: u64,
        utxo_samples: Vec<u64>,
    }

    #[allow(clippy::too_many_arguments)] // mirrors the `consume_ordered` config surface under test.
    fn drive_consume_with(
        blocks: Vec<(u32, bidx_parser::FullBlock)>,
        end: u32,
        blocks_per_part: u32,
        do_sink: bool,
        do_utxo: bool,
        do_fees: bool,
        utxo: Option<&BenchUtxo<'_>>,
        out_dir: &Path,
    ) -> ConsumeOutcome {
        use crossbeam_channel::bounded;
        let (tx, rx) = bounded::<WorkItem>(blocks.len().max(4));
        for (h, b) in blocks {
            tx.send(WorkItem::Block {
                height: h,
                block: b,
            })
            .unwrap();
        }
        drop(tx);

        let counters = BenchCounters::default();
        let progress = ProgressBar::new(end as u64);
        // These tests exercise `bench_consume`'s bookkeeping, not the decoded-
        // file path, so the cache points at a throwaway dir and is never read.
        let file_cache = ThreadFileCache::with_capacity(&std::env::temp_dir(), 2);
        let us = bench_consume(
            rx,
            0,
            end,
            blocks_per_part,
            do_sink,
            do_utxo,
            do_fees,
            SinkConfig::default(),
            out_dir,
            utxo,
            &counters,
            &progress,
            None,
            None,
            None,
            &file_cache,
            2,
            None,
            0,
            None,
            None,
        )
        .unwrap();
        ConsumeOutcome {
            blocks_done: counters.blocks_done.load(Ordering::Relaxed),
            missing: counters.missing_utxos.load(Ordering::Relaxed),
            sink_wall: counters.sink_wall.load(Ordering::Relaxed),
            utxo_wall: counters.utxo_wall.load(Ordering::Relaxed),
            utxo_samples: us,
        }
    }

    #[allow(clippy::too_many_arguments)] // mirrors the `consume_ordered` config surface under test.
    fn drive_consume(
        blocks: Vec<(u32, bidx_parser::FullBlock)>,
        end: u32,
        blocks_per_part: u32,
        do_sink: bool,
        do_utxo: bool,
        do_fees: bool,
        utxo: Option<&UtxoStore>,
        out_dir: &Path,
    ) -> ConsumeOutcome {
        let bench_utxo = utxo.map(BenchUtxo::RocksRef);
        drive_consume_with(
            blocks,
            end,
            blocks_per_part,
            do_sink,
            do_utxo,
            do_fees,
            bench_utxo.as_ref(),
            out_dir,
        )
    }

    fn consume_out_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bidx-bench-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn bench_consume_thread_counts_blocks_and_rolls_part_files() {
        let out_dir = consume_out_dir("consume");
        let blocks: Vec<(u32, _)> = [0u32, 1].into_iter().map(|h| (h, synth_block(h))).collect();
        // blocks_per_part=1 forces Part rotation after the first block.
        let got = drive_consume(blocks, 2, 1, false, false, false, None, &out_dir);
        assert_eq!(got.blocks_done, 2);
        // No sink ⇒ sink_wall stays 0; no utxo ⇒ utxo_wall stays 0.
        assert_eq!(got.sink_wall, 0);
        assert_eq!(got.utxo_wall, 0);
        assert!(got.utxo_samples.is_empty());

        // Exercise `do_utxo = true` with `do_fees = false` so fees are zeroed out.
        let utxo_dir = consume_out_dir("consume-utxo-nofees");
        let utxo_store = UtxoStore::open(&utxo_dir).unwrap();
        let blocks2: Vec<(u32, _)> = [0u32, 1].into_iter().map(|h| (h, synth_block(h))).collect();
        let got2 = drive_consume(
            blocks2,
            2,
            10,
            false,
            true,
            false,
            Some(&utxo_store),
            &out_dir,
        );
        assert_eq!(got2.blocks_done, 2);
        assert_eq!(got2.utxo_samples.len(), 2);
        drop(utxo_store);
        let _ = std::fs::remove_dir_all(utxo_dir);
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_tracks_reorder_depth_and_publishes_next_height() {
        // The consumer owns the increment/decrement side of the backpressure
        // contract: if it stops updating these two counters, the workers'
        // spin loop either never engages (unbounded buffer -> OOM) or never
        // releases (deadlock). Assert both explicitly.
        use crossbeam_channel::bounded;
        let out_dir = consume_out_dir("reorder");
        let (tx, rx) = bounded::<WorkItem>(4);
        for h in 0..3u32 {
            tx.send(WorkItem::Block {
                height: h,
                block: synth_block(h),
            })
            .unwrap();
        }
        drop(tx);

        let counters = BenchCounters::default();
        let progress = ProgressBar::new(3);
        let reorder = AtomicUsize::new(0);
        // Deliberately start "waiting" somewhere wrong to prove the consumer
        // publishes its real target.
        let next_h = AtomicU32::new(999);

        bench_consume(
            rx,
            0,
            3,
            1000,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_dir,
            None,
            &counters,
            &progress,
            Some(&reorder),
            Some(&next_h),
            None,
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            0,
            None,
            None,
        )
        .unwrap();

        assert_eq!(counters.blocks_done.load(Ordering::Relaxed), 3);
        // Progress advances by raw block bytes (`synth_block` has size == 100), not height count.
        assert_eq!(progress.position(), 300);
        // Every inserted block was drained, so the counter must be back at 0.
        assert_eq!(
            reorder.load(Ordering::Relaxed),
            0,
            "reorder depth not decremented to zero"
        );
        // The consumer finished, so it is waiting for height 3 (== end).
        assert_eq!(next_h.load(Ordering::Relaxed), 3);
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_bails_when_channel_closes_early() {
        use crossbeam_channel::bounded;
        let (tx, rx) = bounded::<WorkItem>(4);
        drop(tx); // Close immediately.

        let counters = BenchCounters::default();
        let progress = ProgressBar::new(1);
        let out_dir = consume_out_dir("empty");

        let e = bench_consume(
            rx,
            0,
            5,
            1,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_dir,
            None,
            &counters,
            &progress,
            None,
            None,
            None,
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            0,
            None,
            None,
        )
        .unwrap_err();
        assert!(e.to_string().contains("channel closed early"));
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_finishes_cleanly_when_the_range_is_empty() {
        // start == end: the channel closes with nothing to drain, so the
        // consumer takes the tail path — flush the sink, then `finalize_consume`
        // succeeds and the samples vector is returned. (The mid-loop
        // `next >= end` early return is not taken because no block arrives.)
        let out_dir = consume_out_dir("empty-range");
        let got = drive_consume(Vec::new(), 0, 1, true, false, false, None, &out_dir);
        assert_eq!(got.blocks_done, 0);
        assert!(got.utxo_samples.is_empty());
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_rejects_skipped_height() {
        use crossbeam_channel::bounded;
        let (tx, rx) = bounded::<WorkItem>(4);
        tx.send(WorkItem::Skipped { height: 0 }).unwrap();
        drop(tx);

        let counters = BenchCounters::default();
        let progress = ProgressBar::new(1);
        let out_dir = consume_out_dir("skipped");

        let e = bench_consume(
            rx,
            0,
            1,
            1,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_dir,
            None,
            &counters,
            &progress,
            None,
            None,
            None,
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            0,
            None,
            None,
        )
        .unwrap_err();
        assert!(e.to_string().contains("did not expect a skipped height"));
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_utxo_mode_records_samples_and_missing() {
        // A block whose single input spends an outpoint that does not exist
        // must count as missing, and the apply latency must be sampled.
        let dir = std::env::temp_dir().join(format!("bidx-bench-utxodb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = UtxoStore::open(&dir).unwrap();

        let mut b = synth_block(0);
        b.inputs[0].is_coinbase = false; // now a real spend of a missing outpoint
        let out_dir = consume_out_dir("utxomode");
        let got = drive_consume(
            vec![(0, b)],
            1,
            1,
            false,
            true,
            true,
            Some(&store),
            &out_dir,
        );
        assert_eq!(got.blocks_done, 1);
        assert_eq!(got.missing, 1);
        assert_eq!(got.utxo_samples.len(), 1);
        assert!(got.utxo_wall > 0);

        drop(store);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_sink_mode_writes_rows_without_fees() {
        // sink-only: no UTXO, so fees must stay zero even though the row is
        // written. Exercises the do_sink && !do_utxo branch.
        let out_dir = consume_out_dir("sinkmode");
        let got = drive_consume(
            vec![(0, synth_block(0))],
            1,
            1,
            true,
            false,
            false,
            None,
            &out_dir,
        );
        assert_eq!(got.blocks_done, 1);
        assert!(got.sink_wall > 0);
        assert_eq!(got.missing, 0);
        // All four entity files exist for part 0.
        for entity in ["blocks", "transactions", "inputs", "outputs"] {
            let p = out_dir.join(entity).join("part-00000.parquet");
            assert!(p.exists(), "missing {}", p.display());
        }
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_consume_returns_samples_only_for_enabled_stages() {
        // UTXO on, sink off: utxo samples present, and blocks counted.
        let dir = std::env::temp_dir().join(format!("bidx-bench-samples-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = UtxoStore::open(&dir).unwrap();
        let out_dir = consume_out_dir("samples");

        let blocks: Vec<(u32, _)> = [0u32, 1, 2]
            .into_iter()
            .map(|h| (h, synth_block(h)))
            .collect();
        let got = drive_consume(blocks, 3, 10, false, true, true, Some(&store), &out_dir);
        assert_eq!(got.blocks_done, 3);
        assert_eq!(got.utxo_samples.len(), 3);

        drop(store);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn bench_utxo_engine_selection_and_flat_window_apply_match_rocksdb() {
        use bidx_core::types::{InputRow, OutputRow};
        let base = std::env::temp_dir().join(format!(
            "bidx-bench-flat-vs-rocks-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();

        // Engine selection routes each variant to its backend.
        let rocks = open_bench_utxo(
            &test_cfg(BenchMode::Utxo),
            &base.join("rocks"),
            &bidx_core::plan_memory_for_host(),
        )
        .unwrap();
        assert!(matches!(rocks, BenchUtxo::Rocks(_)));
        assert!(rocks.as_rocks().is_some());
        // RocksDB exposes perf properties after bulk open.
        assert!(!rocks.perf_properties().is_empty());

        let flat = BenchUtxo::open(
            BenchUtxoEngine::Flat,
            &base.join("flat"),
            false,
            None,
            &bidx_core::plan_memory_for_host(),
        )
        .unwrap();
        assert!(matches!(flat, BenchUtxo::Flat(_)));
        assert!(flat.as_rocks().is_none());
        assert!(flat.perf_properties().is_empty());
        assert!(flat.statistics_counters().is_empty());
        assert!(flat.stall_report().is_empty());

        // Build one block funding an output, then one block spending it.
        let fund_txid = {
            let mut fund = synth_block(0);
            fund.outputs[0].value_sat = 123_456_789;
            fund.outputs[0].script_type = 2;
            fund.outputs[0].address_hash = [7u8; 32];
            fund.txs[0].txid
        };
        let make_spend = || {
            let mut spend = synth_block(1);
            spend.inputs = vec![InputRow {
                height: 1,
                tx_index: 0,
                input_index: 0,
                prev_txid: fund_txid,
                prev_vout: 0,
                script_sig_len: 0,
                sequence: 0xffff_fffe,
                witness_items: 0,
                witness_bytes: 0,
                is_coinbase: false,
                spent_value_sat: 0,
                spent_script_type: 0,
                spent_address_hash: [0u8; 32],
                spent_height: 0,
            }];
            spend.outputs = vec![OutputRow {
                height: 1,
                tx_index: 0,
                output_index: 0,
                value_sat: 123_456_000,
                script_pubkey_len: 0,
                script_type: 2,
                address_hash: [9u8; 32],
            }];
            spend.txs[0].input_count = 1;
            spend.txs[0].output_count = 1;
            spend
        };
        let make_fund = || {
            let mut fund = synth_block(0);
            fund.outputs[0].value_sat = 123_456_789;
            fund.outputs[0].script_type = 2;
            fund.outputs[0].address_hash = [7u8; 32];
            fund
        };

        // Apply the same window through both engines.
        let apply = |engine: &BenchUtxo<'_>| {
            let mut b0 = make_fund();
            let mut b1 = make_spend();
            let mut window = [
                WindowBlock {
                    height: 0,
                    block_row: &mut b0.block_row,
                    txs: &mut b0.txs,
                    inputs: &mut b0.inputs,
                    outputs: &b0.outputs,
                },
                WindowBlock {
                    height: 1,
                    block_row: &mut b1.block_row,
                    txs: &mut b1.txs,
                    inputs: &mut b1.inputs,
                    outputs: &b1.outputs,
                },
            ];
            let stats = engine.apply_window(&mut window).unwrap();
            assert_eq!(stats.missing, 0, "both engines must resolve the spend");
            assert_eq!(b0.txs[0].fee, 0);
            assert_eq!(b1.txs[0].fee, 789);
            let (live, _) = engine.scan_live_utxos();
            assert_eq!(live, 1, "only the change output remains");
            engine.flush().unwrap();
        };
        apply(&rocks);
        apply(&flat);

        // Flat's own stats vocabulary is exposed through the shared path.
        let mut b = make_spend();
        let mut window = [WindowBlock {
            height: 1,
            block_row: &mut b.block_row,
            txs: &mut b.txs,
            inputs: &mut b.inputs,
            outputs: &b.outputs,
        }];
        let stats = flat.apply_window(&mut window).unwrap();
        assert_eq!(stats.missing, 1, "spent outpoint is gone after the first run");

        // Enum telemetry helpers and display are covered for both variants.
        assert_eq!(BenchUtxoEngine::Rocksdb.to_string(), "rocksdb");
        assert_eq!(BenchUtxoEngine::Flat.to_string(), "flat");
        assert!(BenchUtxoEngine::Rocksdb.has_rocksdb_telemetry());
        assert!(!BenchUtxoEngine::Flat.has_rocksdb_telemetry());
        assert_eq!(BenchUtxoEngine::default(), BenchUtxoEngine::Rocksdb);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn run_bench_full_mode_writes_parquet_and_fails_on_missing_utxo() {
        // Coinbase-only blocks: every input is coinbase, so apply_block
        // reports missing == 0 and the trial must succeed.
        let (dir, _) = make_chain(3);
        let utxo =
            std::env::temp_dir().join(format!("bidx-bench-full-utxo-{}", std::process::id()));
        let out = std::env::temp_dir().join(format!("bidx-bench-full-out-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&utxo);
        let _ = std::fs::remove_dir_all(&out);
        std::fs::create_dir_all(&utxo).unwrap();
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo = Some(utxo.clone());
        cfg.out_dir = Some(out.clone());
        cfg.threads = Some(2);
        run_bench(cfg).unwrap();
        assert!(out.join("blocks").join("part-00000.parquet").exists());
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&utxo);
        let _ = std::fs::remove_dir_all(&out);
    }

    #[test]
    fn run_bench_parse_mode_skips_utxo_and_sink() {
        let (dir, _) = make_chain(4);
        let mut cfg = test_cfg(BenchMode::Parse);
        cfg.blocks_dir = Some(dir.clone());
        cfg.threads = Some(2);
        run_bench(cfg).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_drain_mode_parses_and_discards() {
        // Drain must run the parse stages AND spawn a consumer that discards
        // results; without the consumer nothing would be received and the run
        // would report zero blocks.
        let (dir, _) = make_chain(4);
        let report =
            std::env::temp_dir().join(format!("bidx-bench-drain-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&report);
        let mut cfg = test_cfg(BenchMode::Drain);
        cfg.blocks_dir = Some(dir.clone());
        cfg.threads = Some(2);
        cfg.csv = Some(report.clone());
        run_bench(cfg).unwrap();
        let body = std::fs::read_to_string(&report).unwrap();
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v[0]["blocks"], 4, "drain must count every block: {body}");
        assert_eq!(v[0]["missing_utxos"], 0);
        // No UTXO store, so no apply samples.
        assert_eq!(v[0]["utxo_latency"]["n"], 0);
        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_skip_preflight_bypasses_the_nofile_and_disk_checks() {
        // `--skip-preflight` must let a full/sink bench run without the
        // disk-space pre-flight even when `skip_disk_check` is left off.
        let (dir, _) = make_chain(3);
        let report = std::env::temp_dir().join(format!(
            "bidx-bench-skip-pf-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&report);
        let mut cfg = test_cfg(BenchMode::Drain);
        cfg.blocks_dir = Some(dir.clone());
        cfg.threads = Some(2);
        cfg.csv = Some(report.clone());
        cfg.skip_disk_check = false; // rely solely on the umbrella bypass
        cfg.skip_preflight = true;
        run_bench(cfg).unwrap();
        let body = std::fs::read_to_string(&report).unwrap();
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v[0]["blocks"], 3,
            "skip_preflight run must still parse: {body}"
        );
        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_utxo_mode_without_out_dir_uses_temp() {
        let (dir, _) = make_chain(3);
        let utxo =
            std::env::temp_dir().join(format!("bidx-bench-utxo-only-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        let mut cfg = test_cfg(BenchMode::Utxo);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo = Some(utxo.clone());
        cfg.threads = Some(2);
        run_bench(cfg).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&utxo);
    }

    #[test]
    fn run_bench_rejects_empty_range() {
        let (dir, _) = make_chain(3);
        let mut cfg = test_cfg(BenchMode::Parse);
        cfg.blocks_dir = Some(dir.clone());
        // start clamps to tip=2, end=0 stays → start(2) >= end(0).
        cfg.start = 10;
        cfg.end = Some(0);
        let e = run_bench(cfg).unwrap_err();
        assert!(e.to_string().contains("empty range"), "got {e}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_repeat_aggregates_without_panicking() {
        let (dir, _) = make_chain(3);
        let mut cfg = test_cfg(BenchMode::Parse);
        cfg.blocks_dir = Some(dir.clone());
        cfg.threads = Some(2);
        cfg.repeat = 2;
        run_bench(cfg).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn watchdog_trips_when_limit_is_below_current_rss() {
        // A limit of 1 KiB is certainly below this process's RSS, so the
        // watchdog must observe it on its next poll.
        let w = OomWatchdog::start(1);
        assert!(!w.is_tripped(), "must not be tripped before the poll runs");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !w.is_tripped() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(w.is_tripped(), "watchdog never tripped on a 1 KiB limit");
        let msg = w.tripped_error().to_string();
        assert!(msg.contains("watchdog"), "got {msg}");
        assert!(
            msg.contains("--threads"),
            "error must name the remedy: {msg}"
        );
    }

    #[test]
    fn watchdog_stays_quiet_under_a_generous_limit() {
        // u64::MAX KiB is unreachable, so it must never trip.
        let w = OomWatchdog::start(u64::MAX);
        std::thread::sleep(std::time::Duration::from_millis(400));
        assert!(!w.is_tripped());
        // Nor report pressure: the soft threshold is 80% of an unreachable
        // ceiling, so the relief path stays dormant.
        assert!(!w.is_pressured());
        let _ = w.headroom_bytes();
        assert_eq!(w.soft_rss_kb(), soft_rss_kb(u64::MAX));
        assert_eq!(w.recover_rss_kb(), recover_rss_kb(u64::MAX));
        assert!(
            w.recover_rss_kb() < w.soft_rss_kb(),
            "hysteresis band required"
        );
    }

    #[test]
    fn compute_headroom_and_poll_watchdog_sample_cover_all_bands() {
        let ceiling_kb = 26 * 1024 * 1024; // 26 GiB ceiling on a 32 GiB host
        let total_kb = 32 * 1024 * 1024;
        let soft_kb = soft_rss_kb(ceiling_kb);
        let recover_kb = recover_rss_kb(ceiling_kb);
        let grow_kb = grow_rss_kb(ceiling_kb);

        // 1. RSS at or above `grow_kb` (e.g. 70% of ceiling) -> 0 headroom.
        assert_eq!(
            compute_headroom_bytes(grow_kb, ceiling_kb, 16 * 1024 * 1024, total_kb),
            0
        );
        // 2. RSS well below `grow_kb` (e.g. 50% = 13 GiB), but host `MemAvailable`
        //    is tight (<= 2 GiB + 1 GiB = 3 GiB reserve, e.g. ClickHouse using RAM) -> 0 headroom.
        assert_eq!(
            compute_headroom_bytes(13 * 1024 * 1024, ceiling_kb, 3 * 1024 * 1024, total_kb),
            0
        );
        // 3. RSS at 50% (13 GiB) AND host `MemAvailable` is 16 GiB (13 GiB above 3 GiB reserve):
        //    `rss_slack = recover_kb - 13 GiB`, `safe_kb = min(rss_slack, 13 GiB) / 2 > 0`.
        let hb = compute_headroom_bytes(13 * 1024 * 1024, ceiling_kb, 16 * 1024 * 1024, total_kb);
        assert!(hb > (2 << 30), "expected multi-GiB safe headroom, got {hb}");

        // Exercise every band of `poll_watchdog_sample` deterministically:
        let p = std::sync::atomic::AtomicBool::new(false);
        let h = std::sync::atomic::AtomicUsize::new(999);
        // Over soft threshold, below ceiling -> pressured = true, headroom = 0, not tripped.
        assert!(!poll_watchdog_sample(
            soft_kb + 100,
            0,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            total_kb,
            &p,
            &h,
        ));
        assert!(p.load(Ordering::SeqCst));
        assert_eq!(h.load(Ordering::Relaxed), 0);

        // Between `recover_kb` and `soft_kb` -> stays pressured (hysteresis), headroom = 0.
        assert!(!poll_watchdog_sample(
            recover_kb + 100,
            0,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            total_kb,
            &p,
            &h,
        ));
        assert!(p.load(Ordering::SeqCst));
        assert_eq!(h.load(Ordering::Relaxed), 0);

        // Between `grow_kb` and `recover_kb` -> clears pressure, headroom still 0.
        assert!(!poll_watchdog_sample(
            grow_kb + 100,
            0,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            total_kb,
            &p,
            &h,
        ));
        assert!(!p.load(Ordering::SeqCst));
        assert_eq!(h.load(Ordering::Relaxed), 0);

        // Below `grow_kb` with zero swap -> updates headroom via host `mem_available_kb()`.
        assert!(!poll_watchdog_sample(
            1024, 0, ceiling_kb, soft_kb, recover_kb, grow_kb, 1024, &p, &h,
        ));
        assert!(!p.load(Ordering::SeqCst));

        // Low RSS but heavy swap (> SWAP_PRESSURE_KB) -> pressured = true, headroom = 0.
        assert!(!poll_watchdog_sample(
            1024,
            SWAP_PRESSURE_KB + 1024,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            total_kb,
            &p,
            &h,
        ));
        assert!(p.load(Ordering::SeqCst));
        assert_eq!(h.load(Ordering::Relaxed), 0);

        // Over ceiling -> trips.
        assert!(poll_watchdog_sample(
            ceiling_kb + 1,
            0,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            total_kb,
            &p,
            &h,
        ));
    }

    #[test]
    fn watchdog_swap_recovery_allows_residual_pages_but_blocks_growth() {
        let ceiling_kb = 26 * 1024 * 1024;
        let total_kb = 32 * 1024 * 1024;
        let soft_kb = soft_rss_kb(ceiling_kb);
        let recover_kb = recover_rss_kb(ceiling_kb);
        let grow_kb = grow_rss_kb(ceiling_kb);

        // Unit-level threshold: residual swap (≤256 MiB) permits recovery;
        // active swap (>256 MiB) does not. The 89–196 MiB plateau observed
        // in the 32 GiB run must be inside the recovery budget.
        assert!(swap_allows_recovery(0));
        assert!(swap_allows_recovery(196 * 1024));
        assert!(swap_allows_recovery(SWAP_RECOVERY_KB));
        assert!(!swap_allows_recovery(SWAP_RECOVERY_KB + 1));
        assert!(!swap_allows_recovery(SWAP_PRESSURE_KB));

        // The LIVE watchdog path uses the same residual-swap rule. This is
        // the regression test for the 32 GiB run: 89–196 MiB of residual swap
        // left `headroom_bytes` at 0 for hours because the production path
        // required `swap_kb == 0` even though the test-only sample path had
        // already been relaxed.
        let p = std::sync::atomic::AtomicBool::new(false);
        let h = std::sync::atomic::AtomicUsize::new(0);
        // Keep rss + swap strictly under `grow_kb` so the live-path headroom
        // gate fires rather than being masked by the pressure branch.
        let rss_kb = grow_kb / 2;
        let residual_swap = SWAP_RECOVERY_KB / 2;
        assert!(!poll_watchdog_live(
            rss_kb,
            residual_swap,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            16 * 1024 * 1024,
            total_kb,
            0,
            &p,
            &h,
        ));
        assert!(!p.load(Ordering::SeqCst));
        assert!(
            h.load(Ordering::Relaxed) > 0,
            "residual swap must not permanently block cache regrowth"
        );

        // Same low footprint but swap above the recovery budget: still no
        // cache growth, and above the pressure threshold it latches pressure.
        h.store(0, Ordering::Relaxed);
        assert!(!poll_watchdog_live(
            rss_kb,
            SWAP_RECOVERY_KB + 1024,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            16 * 1024 * 1024,
            total_kb,
            0,
            &p,
            &h,
        ));
        assert_eq!(h.load(Ordering::Relaxed), 0);
        assert!(!poll_watchdog_live(
            rss_kb,
            SWAP_PRESSURE_KB + 1024,
            ceiling_kb,
            soft_kb,
            recover_kb,
            grow_kb,
            16 * 1024 * 1024,
            total_kb,
            0,
            &p,
            &h,
        ));
        assert!(p.load(Ordering::SeqCst));
        assert_eq!(h.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn effective_ceiling_is_two_way_and_tracks_co_resident_growth() {
        let total = 32 * 1024 * 1024;
        let static_ceiling = 23 * 1024 * 1024;
        let rss = 10 * 1024 * 1024;

        // Reclaimable page cache returns the live ceiling to the static startup
        // cap, never above it.
        let roomy = effective_ceiling_kb(rss, static_ceiling, 20 * 1024 * 1024, total);
        assert_eq!(roomy, static_ceiling);

        // Once bitcoind + ClickHouse hold 12 GiB, the effective ceiling must
        // fall below the static plan instead of being floored at it.
        let co_resident = 12 * 1024 * 1024;
        let crowded = effective_ceiling_kb_with_co_resident(
            rss,
            static_ceiling,
            8 * 1024 * 1024,
            total,
            co_resident,
        );
        assert!(crowded < static_ceiling);
        assert!(crowded >= MIN_DYNAMIC_CEILING_KB);

        // Sub-floor synthetic test limits stay deterministic.
        assert_eq!(
            effective_ceiling_kb(rss, 1, total, total),
            1
        );
        assert_eq!(
            effective_ceiling_kb_with_co_resident(rss, 1, total, total, co_resident),
            1
        );
    }

    #[test]
    fn watchdog_reports_pressure_before_it_trips() {
        // A limit of 1 KiB is below current RSS, so both flags are observable.
        // Pressure must latch: the consumer's relief path keys off it, and a
        // flag that cleared itself would make relief fire intermittently.
        let w = OomWatchdog::start(1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !w.is_tripped() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(
            w.is_pressured(),
            "a tripped watchdog must also be pressured"
        );
    }

    #[test]
    fn watchdog_drop_does_not_block() {
        // Drop must detach rather than join, so a live watchdog thread cannot
        // stall shutdown. If it joined, this test would block for ~200ms+.
        let w = OomWatchdog::start(u64::MAX);
        let t0 = std::time::Instant::now();
        drop(w);
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(100),
            "drop blocked for {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn consume_ordered_aborts_when_watchdog_is_tripped() {
        // End-to-end: a pre-tripped watchdog must make the consumer return an
        // error rather than processing the whole range. We drive it with no
        // blocks at all, so the only way it can fail is via the watchdog poll
        // on the first drained block — hence we send one block.
        let out_dir = consume_out_dir("watchdog");
        let dir = std::env::temp_dir().join(format!("bidx-bench-wd-utxo-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = UtxoStore::open(&dir).unwrap();

        let (tx, rx) = crossbeam_channel::bounded::<WorkItem>(4);
        tx.send(WorkItem::Block {
            height: 0,
            block: synth_block(0),
        })
        .unwrap();
        drop(tx);

        let counters = BenchCounters::default();
        let progress = ProgressBar::new(1);
        // Limit of 1 KiB guarantees it trips on its first poll.
        let watchdog = OomWatchdog::start(1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !watchdog.is_tripped() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(watchdog.is_tripped());

        let bench_utxo = BenchUtxo::RocksRef(&store);
        let e = bench_consume(
            rx,
            0,
            1,
            1,
            false,
            true,
            true,
            SinkConfig::default(),
            &out_dir,
            Some(&bench_utxo),
            &counters,
            &progress,
            None,
            None,
            Some(&watchdog),
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            0,
            None,
            None,
        )
        .unwrap_err();
        assert!(e.to_string().contains("watchdog"), "got {e}");
        assert_eq!(
            counters.blocks_done.load(Ordering::Relaxed),
            0,
            "must abort before applying"
        );

        drop(store);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn max_rss_kb_is_positive_and_below_total_memory() {
        // The ceiling must be usable (not zero) and must leave headroom under
        // MemTotal, since exceeding it is what gets the process OOM-killed.
        let ceiling = crate::pipeline::max_rss_kb();
        assert!(ceiling > 0);
        if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
            let total_kb = meminfo
                .lines()
                .find(|l| l.starts_with("MemTotal:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|n| n.parse::<u64>().ok());
            if let Some(total) = total_kb {
                assert!(
                    ceiling < total,
                    "ceiling {ceiling} KiB must be below MemTotal {total} KiB"
                );
            }
        }
    }

    #[test]
    fn run_bench_writes_json_report_and_stdout_variant() {
        let (dir, _) = make_chain(3);
        let report =
            std::env::temp_dir().join(format!("bidx-bench-report-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&report);
        let mut cfg = test_cfg(BenchMode::Headers);
        cfg.blocks_dir = Some(dir.clone());
        cfg.csv = Some(report.clone());
        run_bench(cfg).unwrap();
        let body = std::fs::read_to_string(&report).unwrap();
        assert!(body.contains("\"mode\": \"headers\""), "got {body}");
        assert!(body.contains("\"missing_utxos\""));
        assert!(body.contains("\"blocks_per_sec_ex_header\""));

        // The "-" variant prints to stdout and writes no file.
        let mut cfg = test_cfg(BenchMode::Headers);
        cfg.blocks_dir = Some(dir.clone());
        cfg.csv = Some(PathBuf::from("-"));
        run_bench(cfg).unwrap();

        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_flushes_an_incomplete_trial_report_then_fails() {
        // The regression this guards: a run that dies mid-pipeline used to
        // write *nothing* to --csv, because the write happened only after the
        // whole loop succeeded. Now the report is flushed with the live
        // counters and `complete: false`, and the process still exits non-zero.
        let (dir, _) = make_chain_with_bad_body(3, 1);
        let report =
            std::env::temp_dir().join(format!("bidx-bench-partial-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&report);
        let mut cfg = test_cfg(BenchMode::Parse);
        cfg.blocks_dir = Some(dir.clone());
        cfg.threads = Some(1);
        cfg.csv = Some(report.clone());

        // Still an error — the run did not complete — but the file exists.
        let e = run_bench(cfg).unwrap_err();
        assert!(e.to_string().contains("did not complete"), "got {e}");

        let body = std::fs::read_to_string(&report).unwrap();
        assert!(body.contains("\"complete\": false"), "got {body}");
        assert!(body.contains("\"error\":"), "got {body}");
        assert!(body.contains("\"planned_blocks\": 3"), "got {body}");
        // The completed-block count must be below the planned range, and the
        // throughput fields must still be present (not a bare error object).
        assert!(body.contains("\"blocks_per_sec\""), "got {body}");

        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_flushes_a_completed_trial_before_a_later_one_aborts() {
        // With --repeat 2 the first trial succeeds and the second aborts. The
        // per-trial flush must leave trial 0's numbers on disk, proving a later
        // failure cannot discard an earlier success.
        let (dir, _) = make_chain_with_bad_body(3, 1);
        let report =
            std::env::temp_dir().join(format!("bidx-bench-prefix-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&report);
        let mut cfg = test_cfg(BenchMode::Parse);
        cfg.blocks_dir = Some(dir.clone());
        cfg.threads = Some(1);
        cfg.repeat = 2;
        cfg.csv = Some(report.clone());

        let e = run_bench(cfg).unwrap_err();
        assert!(e.to_string().contains("did not complete"), "got {e}");

        let body = std::fs::read_to_string(&report).unwrap();
        // Both trials are present: the clean one and the aborted one.
        assert!(body.contains("\"trial\": 0"), "got {body}");
        assert!(body.contains("\"trial\": 1"), "got {body}");
        assert!(body.contains("\"complete\": false"), "got {body}");

        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_cold_store_still_flushes_the_report() {
        // A cold-store failure is detected *after* the pipeline finishes, so
        // the trial reaches the report-assembly tail rather than aborting
        // mid-pipeline. The report must still be written (with `error` set to
        // the cold-store message) before the process fails.
        let (dir, _) = make_chain_with_missing_spends(2);
        let utxo = std::env::temp_dir().join(format!("bidx-bench-cold-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        let report =
            std::env::temp_dir().join(format!("bidx-bench-coldrep-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&report);
        let mut cfg = test_cfg(BenchMode::Utxo);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo = Some(utxo.clone());
        cfg.threads = Some(1);
        cfg.csv = Some(report.clone());

        let e = run_bench(cfg).unwrap_err();
        assert!(e.to_string().contains("did not complete"), "got {e}");

        let body = std::fs::read_to_string(&report).unwrap();
        assert!(body.contains("\"planned_blocks\""), "got {body}");
        // The captured error is the cold-store guard's message, not a generic
        // "did not complete".
        assert!(body.contains("cold store"), "got {body}");

        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&utxo);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn print_trial_marks_an_incomplete_report() {
        // The INCOMPLETE banner and its cause line are the human-readable half
        // of the partial-report change; assert both branches run without panic
        // and that a clean report prints neither.
        let mut t = TrialReport {
            trial: 7,
            mode: BenchMode::Parse,
            utxo_engine: BenchUtxoEngine::Rocksdb,
            blocks: 4,
            blocks_per_sec: 2.0,
            blocks_per_sec_ex_header: 1.5,
            user_cpu_secs: 0.2,
            peak_rss_mb: 16.0,
            missing_utxos: 0,
            db_lookups: 0,
            db_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            lookup_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 0,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages: vec![],
            parse_latency: LatencyReport::default(),
            utxo_latency: LatencyReport::default(),
            rocksdb: Vec::new(),
            checkpoints: Vec::new(),
            complete: false,
            error: Some("boom".to_string()),
            last_height: 4,
            planned_blocks: 10,
        };
        print_trial(&t);
        // The clean variant prints no banner; the `error: None` branch must be
        // reachable too (it is the `if let Some` miss).
        t.complete = true;
        t.error = None;
        print_trial(&t);
    }

    #[test]
    fn resolve_results_prefers_the_worker_error_and_returns_samples_clean() {
        // Clean: both sides yield their samples, paired.
        let (p, u) = resolve_results(Ok(vec![1, 2]), Ok(vec![3])).unwrap();
        assert_eq!(p, vec![1, 2]);
        assert_eq!(u, vec![3]);
        // Worker fails with a primary parse error: its (root-cause) error wins
        // even if the consumer also failed due to downstream starvation.
        let e = resolve_results(
            Err(anyhow::anyhow!("parse boom")),
            Err(anyhow::anyhow!("consumer boom")),
        )
        .unwrap_err();
        assert!(e.to_string().contains("parse boom"), "got {e}");
        // Worker fails with a secondary wakeup abort ("pipeline aborted while
        // waiting on consumer") after the consumer/sink failed: the consumer's
        // root-cause error MUST win instead of being masked!
        let e = resolve_results(
            Err(crate::pipeline::SecondaryWorkerAbort(
                "pipeline aborted while waiting on consumer",
            )
            .into()),
            Err(anyhow::anyhow!("No space left on device")),
        )
        .unwrap_err();
        assert!(e.to_string().contains("No space left on device"), "got {e}");
        // Consumer fails, worker clean: the consumer's error surfaces (this is
        // the watchdog-trip / sink-error shape).
        let e = resolve_results(Ok(vec![]), Err(anyhow::anyhow!("watchdog trip"))).unwrap_err();
        assert!(e.to_string().contains("watchdog trip"), "got {e}");
        // Worker fails, consumer clean: the worker error still surfaces.
        let e = resolve_results(Err(anyhow::anyhow!("worker only")), Ok(vec![])).unwrap_err();
        assert!(e.to_string().contains("worker only"), "got {e}");
    }

    #[test]
    fn write_report_serializes_the_trials_it_is_given() {
        let path = std::env::temp_dir().join(format!("bidx-bench-wr-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let t = TrialReport {
            trial: 0,
            mode: BenchMode::Headers,
            utxo_engine: BenchUtxoEngine::Rocksdb,
            blocks: 1,
            blocks_per_sec: 1.0,
            blocks_per_sec_ex_header: 1.0,
            user_cpu_secs: 0.0,
            peak_rss_mb: 1.0,
            missing_utxos: 0,
            db_lookups: 0,
            db_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            lookup_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 0,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages: vec![],
            parse_latency: LatencyReport::default(),
            utxo_latency: LatencyReport::default(),
            rocksdb: Vec::new(),
            checkpoints: Vec::new(),
            complete: true,
            error: None,
            last_height: 1,
            planned_blocks: 1,
        };
        write_report(&path, std::slice::from_ref(&t)).unwrap();
        let first = std::fs::read_to_string(&path).unwrap();
        assert!(first.contains("\"complete\": true"), "got {first}");
        // A second call with two trials overwrites (not appends).
        write_report(&path, &[t.clone(), t]).unwrap();
        let second = std::fs::read_to_string(&path).unwrap();
        assert_eq!(second.matches("\"trial\": 0").count(), 2, "got {second}");
        let _ = std::fs::remove_file(&path);

        // Writing to a path that is a directory fails; the error must carry the
        // path context rather than being a bare io error.
        let dir = std::env::temp_dir().join(format!("bidx-bench-wr-dir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let e = write_report(&dir, &[]).unwrap_err();
        assert!(e.to_string().contains("writing report to"), "got {e}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_utxo_dir_override_controls_throwaway_location() {
        // With --utxo-dir set and no explicit --utxo, the throwaway store is
        // created under that dir and removed afterwards.
        let (dir, _) = make_chain(2);
        let root = std::env::temp_dir().join(format!("bidx-bench-utxoroot-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let mut cfg = test_cfg(BenchMode::Utxo);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo_dir = Some(root.clone());
        cfg.threads = Some(1);
        run_bench(cfg).unwrap();
        // The generated subdir must be gone; the root itself remains.
        let leftovers: Vec<_> = std::fs::read_dir(&root).unwrap().flatten().collect();
        assert!(
            leftovers.is_empty(),
            "expected cleanup, found {:?}",
            leftovers
        );
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_rocksdb_stats_flag_populates_properties() {
        let (dir, _) = make_chain(2);
        let utxo = std::env::temp_dir().join(format!("bidx-bench-rdbstats-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        let report =
            std::env::temp_dir().join(format!("bidx-bench-rdbstats-{}.json", std::process::id()));
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo = Some(utxo.clone());
        cfg.threads = Some(1);
        cfg.rocksdb_stats = true;
        cfg.csv = Some(report.clone());
        run_bench(cfg).unwrap();
        let body = std::fs::read_to_string(&report).unwrap();
        assert!(body.contains("stall_lines"), "got {body}");
        assert!(body.contains("cur_size_all_mem_tables"));
        assert!(body.contains("block_cache_capacity"));
        // With statistics enabled the stall section must be a real reading,
        // not the "not measured" placeholder.
        assert!(!body.contains("stall_lines\": \"none"), "got {body}");
        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&utxo);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_backpressure_and_batch_overrides_are_accepted() {
        let (dir, _) = make_chain(3);
        let utxo = std::env::temp_dir().join(format!("bidx-bench-tune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&utxo);
        std::fs::create_dir_all(&utxo).unwrap();
        let mut cfg = test_cfg(BenchMode::Full);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo = Some(utxo.clone());
        cfg.threads = Some(2);
        cfg.reorder_high = Some(2);
        cfg.channel_depth = Some(16);
        cfg.sink_batch_rows = Some(1);
        run_bench(cfg).unwrap();
        let _ = std::fs::remove_dir_all(&utxo);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn print_trial_and_aggregate_do_not_panic() {
        // Build a two-trial aggregate with two stages, exercise the formatter.
        let t0 = TrialReport {
            trial: 0,
            mode: BenchMode::Full,
            utxo_engine: BenchUtxoEngine::Rocksdb,
            blocks: 100,
            blocks_per_sec: 5.0,
            blocks_per_sec_ex_header: 4.5,
            user_cpu_secs: 1.5,
            peak_rss_mb: 128.0,
            missing_utxos: 0,
            db_lookups: 0,
            db_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            lookup_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 0,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages: vec![
                StageReport {
                    name: "header_pass",
                    wall_secs: 0.5,
                    cpu_util: 0.9,
                    peak_rss_mb: 64.0,
                },
                StageReport {
                    name: "pipeline_wall_total",
                    wall_secs: 20.0,
                    cpu_util: 0.8,
                    peak_rss_mb: 128.0,
                },
            ],
            parse_latency: LatencyReport::from_samples(vec![1_000_000, 2_000_000]),
            utxo_latency: LatencyReport::from_samples(vec![3_000_000]),
            rocksdb: vec![RocksDbProperty {
                name: "stall_micros".into(),
                value: "0".into(),
            }],
            checkpoints: Vec::new(),
            complete: true,
            error: None,
            last_height: 100,
            planned_blocks: 100,
        };
        let mut t1 = t0.clone();
        t1.trial = 1;
        // Just call them; they print to stdout. We assert here that nothing
        // panics — printing correctness is verified visually in CI logs.
        print_trial(&t0);
        print_aggregate(&[t0.clone(), t1]);
        let _ = t0; // silence unused
    }

    #[test]
    fn print_trial_handles_report_with_no_latency_or_rocksdb() {
        // Headers-mode reports have empty latency and rocksdb vectors; the
        // formatter must skip those sections rather than print zeros.
        let t = TrialReport {
            trial: 0,
            mode: BenchMode::Headers,
            utxo_engine: BenchUtxoEngine::Rocksdb,
            blocks: 10,
            blocks_per_sec: 1.0,
            blocks_per_sec_ex_header: 0.9,
            user_cpu_secs: 0.1,
            peak_rss_mb: 8.0,
            missing_utxos: 0,
            db_lookups: 0,
            db_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            lookup_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 0,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages: vec![StageReport {
                name: "header_pass",
                wall_secs: 1.0,
                cpu_util: 0.5,
                peak_rss_mb: 8.0,
            }],
            parse_latency: LatencyReport::default(),
            utxo_latency: LatencyReport::default(),
            rocksdb: Vec::new(),
            checkpoints: Vec::new(),
            complete: true,
            error: None,
            last_height: 10,
            planned_blocks: 10,
        };
        print_trial(&t);
    }

    fn bulk_test_plan_small() -> bidx_core::MemoryPlan {
        bidx_core::MemoryPlan {
            ceiling_kb: 2 * 1024 * 1024,
            block_cache_bytes: 64 << 20,
            recent_cache_bytes: 4 << 20,
            memtable_budget_bytes: 64 << 20,
            file_cache_files: 4,
        }
    }

    #[test]
    fn open_utxo_for_bench_selects_variant_by_flags() {
        // The (statistics, cache) matrix must pick the matching `open*`
        // variant. Each arm opens a real store in its own dir so the branch is
        // genuinely executed; `statistics_enabled` distinguishes the statistics
        // axis, and the recent-cache axis is checked via `cache_stats`.
        for (stats, mb) in [
            (true, None),
            (false, None),
            (true, Some(0usize)),
            (false, Some(4usize)),
        ] {
            let dir = std::env::temp_dir().join(format!(
                "bidx-bench-open-{}-{}-{}",
                std::process::id(),
                stats as u8,
                mb.map(|m| m as i64).unwrap_or(-1)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let plan = bulk_test_plan_small();
            let store = open_utxo_for_bench(&dir, stats, mb, &plan).unwrap();
            assert_eq!(store.statistics_enabled(), stats, "stats={stats} mb={mb:?}");
            // `Some(0)` disables the cache; `None` auto-sizes it (non-zero on
            // any host with usable memory); `Some(4)` enables it.
            match mb {
                Some(0) => assert!(store.cache_stats().is_none(), "explicit 0 disables"),
                _ => assert!(store.cache_stats().is_some(), "cache expected for {mb:?}"),
            }
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn cached_open_answers_a_recent_output_from_memory() {
        use bidx_core::types::{InputRow, OutputRow, TxRow};

        // Build a two-block sequence: block 0 creates output X:0, block 1
        // spends it. With a block cache the spend is answered from memory
        // (cache_hits == 1, no DB lookup); without one it falls through to the
        // database (cache_hits == 0, one lookup). This is the observable
        // difference the (stats, cache) match arms select between.
        fn run(cache_mb: Option<usize>) -> bidx_store::WindowStats {
            let dir = std::env::temp_dir().join(format!(
                "bidx-bench-cache-{}-{}",
                std::process::id(),
                cache_mb.map(|m| m as i64).unwrap_or(-1)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let plan = bulk_test_plan_small();
            let store = open_utxo_for_bench(&dir, false, cache_mb, &plan).unwrap();

            let txid0 = [0x11u8; 32];
            let mut tx0 = [TxRow {
                height: 0,
                tx_index: 0,
                txid: txid0,
                version: 1,
                locktime: 0,
                size: 0,
                weight: 0,
                fee: 0,
                input_count: 1,
                output_count: 1,
                has_witness: false,
                tx_offset: 81,
            }];
            let out0 = OutputRow {
                height: 0,
                tx_index: 0,
                output_index: 0,
                value_sat: 1000,
                script_pubkey_len: 25,
                script_type: bidx_core::ScriptType::P2PKH as u8,
                address_hash: [0u8; 32],
            };
            let mut blk0 = bidx_core::types::BlockRow {
                height: 0,
                hash: [0; 32],
                prev_hash: [0; 32],
                merkle_root: [0; 32],
                time: 0,
                bits: 0,
                nonce: 0,
                version: 1,
                tx_count: 1,
                size: 0,
                weight: 0,
                total_fee: 0,
                coinbase_value: 1000,
                blk_file_id: 0,
                blk_data_offset: 8,
            };
            store
                .apply_block_in_place(0, &mut blk0, &mut tx0, &mut [], &[out0])
                .unwrap();

            let txid1 = [0x22u8; 32];
            let mut tx1 = [TxRow {
                height: 1,
                tx_index: 0,
                txid: txid1,
                version: 1,
                locktime: 0,
                size: 0,
                weight: 0,
                fee: 0,
                input_count: 1,
                output_count: 0,
                has_witness: false,
                tx_offset: 81,
            }];
            let mut inp1 = [InputRow {
                height: 1,
                tx_index: 0,
                input_index: 0,
                prev_txid: txid0,
                prev_vout: 0,
                script_sig_len: 0,
                sequence: 0,
                witness_items: 0,
                witness_bytes: 0,
                is_coinbase: false,
                spent_value_sat: 0,
                spent_script_type: 0,
                spent_address_hash: [0u8; 32],
                spent_height: 0,
            }];
            let mut blk1 = bidx_core::types::BlockRow {
                height: 1,
                hash: [1; 32],
                prev_hash: [0; 32],
                merkle_root: [0; 32],
                time: 0,
                bits: 0,
                nonce: 0,
                version: 1,
                tx_count: 1,
                size: 0,
                weight: 0,
                total_fee: 0,
                coinbase_value: 0,
                blk_file_id: 0,
                blk_data_offset: 8,
            };
            let res = store
                .apply_block_in_place(1, &mut blk1, &mut tx1, &mut inp1, &[])
                .unwrap();
            assert_eq!(inp1[0].spent_value_sat, 1000);
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
            res
        }

        let cached = run(Some(1));
        assert_eq!(
            cached.cache_hits, 1,
            "a recent output must be served from the cache"
        );
        assert_eq!(cached.db_lookups, 0, "cache hit must not touch the DB");

        let uncached = run(Some(0));
        assert_eq!(uncached.cache_hits, 0, "no cache means no cache hits");
        assert_eq!(uncached.db_lookups, 1, "no cache means a DB lookup");
    }

    #[test]
    fn cold_store_error_reports_a_cold_store_and_honours_opt_out() {
        // A missing-spend run with the guard on must produce the loud error.
        let e = cold_store_error(3, true, 7, false).expect("cold store must error");
        let msg = e.to_string();
        assert!(msg.contains("trial 3"), "got {msg}");
        assert!(msg.contains('7'), "got {msg}");
        assert!(msg.contains("--allow-missing-utxos"), "got {msg}");
        // Opt-out silences it, as does a run with no missing spends or no UTXO.
        assert!(cold_store_error(0, true, 7, true).is_none());
        assert!(cold_store_error(0, true, 0, false).is_none());
        assert!(cold_store_error(0, false, 7, false).is_none());
    }

    #[test]
    fn stall_lines_value_renders_none_and_joined_lines() {
        assert_eq!(stall_lines_value(&[]), "none");
        assert_eq!(
            stall_lines_value(&["a".to_string(), "b".to_string()]),
            "a | b"
        );
    }

    #[test]
    fn perf_dir_from_falls_back_to_temp_when_cwd_is_gone() {
        // Normal CWD: scratch goes under it.
        let got = perf_dir_from(Ok(PathBuf::from("/work")), PathBuf::from("/tmp"));
        assert_eq!(got, PathBuf::from("/work/bidx-perf"));
        // Deleted CWD: the temp dir is the only sane fallback.
        let err = std::io::Error::new(std::io::ErrorKind::NotFound, "cwd gone");
        let got = perf_dir_from(Err(err), PathBuf::from("/tmp"));
        assert_eq!(got, PathBuf::from("/tmp/bidx-perf"));
    }

    #[test]
    fn rss_trips_logs_and_trips_only_over_the_limit() {
        // Over the ceiling trips; at or under it does not (the comparison is
        // strict, so a sample exactly at the limit is not a trip).
        assert!(rss_trips(2000, 1000));
        assert!(!rss_trips(1000, 1000));
        assert!(!rss_trips(999, 1000));
    }

    #[test]
    fn finalize_consume_fails_on_a_truncated_run_and_passes_on_completion() {
        assert!(finalize_consume(5, 5).is_ok());
        // Over-shooting `end` (defensive) is also fine; only short is an error.
        assert!(finalize_consume(6, 5).is_ok());
        let e = finalize_consume(3, 5).unwrap_err();
        assert!(
            e.to_string().contains("channel closed early at height 3"),
            "got {e}"
        );
    }

    #[test]
    fn db_share_is_zero_without_lookups_and_percentage_otherwise() {
        assert_eq!(db_share(0, 0), 0.0);
        assert_eq!(db_share(1, 0), 100.0);
        assert_eq!(db_share(0, 1), 0.0);
        assert_eq!(db_share(1, 3), 25.0);
    }

    #[test]
    fn cache_hits_line_is_none_without_hits_and_some_with_them() {
        assert!(cache_hits_line(0).is_none());
        assert_eq!(cache_hits_line(12).unwrap(), "utxo cache hits: 12");
    }

    #[test]
    fn bench_consume_sink_mode_enriches_spent_inputs_when_utxo_present() {
        // do_sink && do_utxo: block 0's coinbase output becomes a UTXO, and
        // block 1 spends it in-place on `inputs`.
        let dir = std::env::temp_dir().join(format!("bidx-bench-spends-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = UtxoStore::open(&dir).unwrap();

        let b0 = synth_block(0); // coinbase output: txid [0;32], vout 0
        let mut b1 = synth_block(1);
        b1.inputs[0].is_coinbase = false;
        b1.inputs[0].prev_txid = [0u8; 32];
        b1.inputs[0].prev_vout = 0;

        let out_dir = consume_out_dir("spends");
        let got = drive_consume(
            vec![(0, b0), (1, b1)],
            2,
            10,
            true,
            true,
            true,
            Some(&store),
            &out_dir,
        );
        assert_eq!(got.blocks_done, 2);
        assert_eq!(
            got.missing, 0,
            "block 1 spends block 0's output, so none missing"
        );
        assert!(got.sink_wall > 0);
        assert!(out_dir.join("inputs").join("part-00000.parquet").exists());

        drop(store);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn print_trial_prints_lookups_and_cache_hits_when_nonzero() {
        // Nonzero db/pending lookups and cache hits must take the reporting
        // branches; a `utxo_apply` stage makes the `% of apply` share nonzero.
        let t = TrialReport {
            trial: 0,
            mode: BenchMode::Utxo,
            utxo_engine: BenchUtxoEngine::Rocksdb,
            blocks: 10,
            blocks_per_sec: 1.0,
            blocks_per_sec_ex_header: 0.9,
            user_cpu_secs: 0.1,
            peak_rss_mb: 8.0,
            missing_utxos: 0,
            db_lookups: 3,
            db_nanos: 500,
            pending_hits: 1,
            cache_hits: 5,
            lookup_nanos: 100,
            commit_cache_nanos: 200,
            db_write_nanos: 300,
            cache_inserts: 10,
            cache_evictions: 2,
            cache_bypasses: 1,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 2,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages: vec![StageReport {
                name: "utxo_apply",
                wall_secs: 0.5,
                cpu_util: 0.5,
                peak_rss_mb: 8.0,
            }],
            parse_latency: LatencyReport::default(),
            utxo_latency: LatencyReport::default(),
            rocksdb: Vec::new(),
            checkpoints: Vec::new(),
            complete: true,
            error: None,
            last_height: 10,
            planned_blocks: 10,
        };
        print_trial(&t);
    }

    #[test]
    fn breakdown_and_cache_activity_lines_handle_zero_and_nonzero_cases() {
        let mut t = TrialReport {
            trial: 0,
            mode: BenchMode::Utxo,
            utxo_engine: BenchUtxoEngine::Rocksdb,
            blocks: 16,
            blocks_per_sec: 1.0,
            blocks_per_sec_ex_header: 1.0,
            user_cpu_secs: 0.1,
            peak_rss_mb: 8.0,
            missing_utxos: 0,
            db_lookups: 0,
            db_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            lookup_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            apply_windows: 0,
            live_utxos: 0,
            utxo_scan_secs: 0.0,
            utxo_flush_secs: 0.0,
            stages: vec![],
            parse_latency: LatencyReport::default(),
            utxo_latency: LatencyReport::default(),
            rocksdb: Vec::new(),
            checkpoints: Vec::new(),
            complete: true,
            error: None,
            last_height: 16,
            planned_blocks: 16,
        };
        assert!(apply_breakdown_line(&t, 0).is_none());
        assert!(apply_breakdown_line(&t, 1_000).is_none());
        assert!(cache_activity_line(&t).is_none());

        // Nonzero timing with 0 db_lookups and 0 apply_windows exercises the
        // zero-denominator fallbacks inside `apply_breakdown_line`.
        t.lookup_nanos = 200;
        let line0 = apply_breakdown_line(&t, 1_000).unwrap();
        assert!(line0.contains("0.0us/key"), "got {line0}");
        assert!(line0.contains("avg_window 0.0 blks"), "got {line0}");

        // Nonzero inserts with 0 inputs exercises the zero-denominator
        // fallbacks inside `cache_activity_line`.
        t.cache_inserts = 5;
        let cline0 = cache_activity_line(&t).unwrap();
        assert!(cline0.contains("inserts 5"), "got {cline0}");
        assert!(cline0.contains("0.0% of all inputs"), "got {cline0}");

        // Nonzero pending_hits only (post_pending == 0, total_inputs > 0).
        t.pending_hits = 4;
        let cline1 = cache_activity_line(&t).unwrap();
        assert!(cline1.contains("0.0% of non-pending"), "got {cline1}");

        // Full populated case.
        t.db_lookups = 2;
        t.db_nanos = 4_000;
        t.cache_hits = 6;
        t.commit_cache_nanos = 300;
        t.db_write_nanos = 100;
        t.cache_evictions = 2;
        t.cache_bypasses = 1;
        t.apply_windows = 2;
        let line1 = apply_breakdown_line(&t, 10_000).unwrap();
        assert!(line1.contains("2.0us/key"), "got {line1}");
        assert!(
            line1.contains("avg_window 8.0 blks (2 windows)"),
            "got {line1}"
        );
        let cline2 = cache_activity_line(&t).unwrap();
        assert!(cline2.contains("50.0% of all inputs"), "got {cline2}");
        assert!(cline2.contains("75.0% of non-pending"), "got {cline2}");
    }

    #[test]
    fn bench_consume_records_interval_checkpoints_on_normal_and_empty_runs() {
        use crossbeam_channel::bounded;

        // 1. Non-empty run with stats_interval = 2 emits a checkpoint at height 2.
        let (tx, rx) = bounded::<WorkItem>(4);
        for h in 0..2u32 {
            tx.send(WorkItem::Block {
                height: h,
                block: synth_block(h),
            })
            .unwrap();
        }
        drop(tx);
        let counters = BenchCounters::default();
        let progress = ProgressBar::hidden();
        let out_dir = consume_out_dir("ckpt-nonempty");
        let ckpts = parking_lot::Mutex::new(Vec::new());
        let (rtx, rrx) = bounded::<bidx_parser::FullBlock>(4);
        bench_consume(
            rx,
            0,
            2,
            10,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_dir,
            None,
            &counters,
            &progress,
            None,
            None,
            None,
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            2,
            Some(&ckpts),
            Some(rtx),
        )
        .unwrap();
        assert_eq!(rrx.len(), 2);
        let emitted = ckpts.lock();
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].height_start, 0);
        assert_eq!(emitted[0].height_end, 2);
        assert_eq!(emitted[0].blocks, 2);
        drop(emitted);
        let _ = std::fs::remove_dir_all(&out_dir);

        // 2. Empty range hits the tail `checkpoints_out` flush branch.
        let (tx2, rx2) = bounded::<WorkItem>(2);
        drop(tx2);
        let ckpts2 = parking_lot::Mutex::new(Vec::new());
        let out_dir2 = consume_out_dir("ckpt-empty");
        bench_consume(
            rx2,
            0,
            0,
            10,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_dir2,
            None,
            &BenchCounters::default(),
            &ProgressBar::hidden(),
            None,
            None,
            None,
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            2,
            Some(&ckpts2),
            None,
        )
        .unwrap();
        assert!(ckpts2.lock().is_empty());
        let _ = std::fs::remove_dir_all(&out_dir2);

        // 3. Sink thread failure (invalid out_dir is a regular file) surfaces
        //    cleanly through `bench_consume` even when sending more blocks than
        //    `SINK_CHANNEL_DEPTH` so `stx.send(Some(block)).is_err()` fires.
        let n_fail = (crate::pipeline::SINK_CHANNEL_DEPTH + 4) as u32;
        let (tx3, rx3) = bounded::<WorkItem>(n_fail as usize);
        for h in 0..n_fail {
            tx3.send(WorkItem::Block {
                height: h,
                block: synth_block(h),
            })
            .unwrap();
        }
        drop(tx3);
        let bad_parent = consume_out_dir("bad-sink-file");
        let bad_dir = bad_parent.join("not-a-dir");
        std::fs::write(&bad_dir, b"not a dir").unwrap();
        let err = bench_consume(
            rx3,
            0,
            n_fail,
            10,
            true,
            false,
            false,
            SinkConfig::default(),
            &bad_dir,
            None,
            &BenchCounters::default(),
            &ProgressBar::hidden(),
            None,
            None,
            None,
            &ThreadFileCache::with_capacity(&std::env::temp_dir(), 2),
            2,
            None,
            0,
            None,
            None,
        )
        .unwrap_err();
        assert!(!err.to_string().is_empty());
        let _ = std::fs::remove_dir_all(&bad_parent);
    }

    #[test]
    fn write_report_creates_nested_parent_dirs_and_run_bench_cleans_up_auto_out_dir() {
        let nested_root =
            std::env::temp_dir().join(format!("bidx-bench-nested-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&nested_root);
        let nested_csv = nested_root.join("sub1").join("sub2").join("bench.json");
        write_report(&nested_csv, &[]).unwrap();
        assert!(nested_csv.exists());
        // Parent path blocked by an existing regular file surfaces contextual error.
        let file_parent = nested_root.join("blocking_file");
        std::fs::write(&file_parent, b"file").unwrap();
        let bad_csv = file_parent.join("bench.json");
        let bad_err = write_report(&bad_csv, &[]).unwrap_err().to_string();
        assert!(
            bad_err.contains("creating report directory"),
            "got {bad_err}"
        );
        // Bare filename (`parent == ""`) also works without trying to create `""`.
        let bare = PathBuf::from(format!("bidx-bare-{}.json", std::process::id()));
        write_report(&bare, &[]).unwrap();
        let _ = std::fs::remove_file(&bare);
        let _ = std::fs::remove_dir_all(&nested_root);

        // Full sink trial with `out_dir: None` creates a throwaway Parquet dir
        // during the trial and automatically removes it on exit, while explicit
        // `--skip-disk-check` bypasses the preflight check cleanly. Use an
        // isolated `utxo_dir` root so parallel test threads cannot race.
        let (dir, _) = make_chain(3);
        let iso_root =
            std::env::temp_dir().join(format!("bidx-bench-iso-sink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&iso_root);
        std::fs::create_dir_all(&iso_root).unwrap();
        let mut cfg = test_cfg(BenchMode::Sink);
        cfg.blocks_dir = Some(dir.clone());
        cfg.utxo_dir = Some(iso_root.clone());
        cfg.threads = Some(2);
        cfg.skip_disk_check = true;
        run_bench(cfg).unwrap();
        let leftovers: Vec<_> = std::fs::read_dir(&iso_root).unwrap().flatten().collect();
        assert!(
            leftovers.is_empty(),
            "auto-generated bench Parquet out_dir leaked: {leftovers:?}"
        );
        let _ = std::fs::remove_dir_all(&iso_root);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_bench_surfaces_consumer_sink_error_instead_of_secondary_worker_abort() {
        // Reproduce the exact height-881602 failure topology: multiple parse
        // workers run ahead into `wait_for_consumer` (`reorder_high = 1`,
        // `channel_depth = 1`) while the sink/consumer fails mid-stream on part
        // rotation (`part-00001.parquet` blocked by a pre-existing directory).
        let (dir, _) = make_chain(12);
        let out_dir =
            std::env::temp_dir().join(format!("bidx-bench-sinkfail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&out_dir);
        std::fs::create_dir_all(&out_dir).unwrap();
        // Make `blocks/part-00001.parquet` a non-empty directory so part 0
        // succeeds and part 1 fails inside `bench_sink_thread` while workers
        // are parked in `wait_for_consumer`!
        let blocker = out_dir.join("blocks").join("part-00001.parquet");
        std::fs::create_dir_all(blocker.join("child")).unwrap();

        let report =
            std::env::temp_dir().join(format!("bidx-bench-sinkfail-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&report);

        let mut cfg = test_cfg(BenchMode::Sink);
        cfg.blocks_dir = Some(dir.clone());
        cfg.out_dir = Some(out_dir.clone());
        cfg.blocks_per_part = 1;
        cfg.reorder_high = Some(1);
        cfg.channel_depth = Some(1);
        cfg.threads = Some(4);
        cfg.csv = Some(report.clone());

        let err = run_bench(cfg).unwrap_err().to_string();
        assert!(
            !err.contains("pipeline aborted while waiting on consumer"),
            "root-cause sink error was masked by secondary worker wakeup: {err}"
        );
        assert!(
            !err.contains("consumer dropped"),
            "root-cause sink error was masked by consumer dropped: {err}"
        );
        let body = std::fs::read_to_string(&report).unwrap();
        assert!(
            !body.contains("pipeline aborted while waiting on consumer"),
            "JSON report recorded masked worker error instead of root cause: {body}"
        );

        let _ = std::fs::remove_file(&report);
        let _ = std::fs::remove_dir_all(&out_dir);
        let _ = std::fs::remove_dir_all(&dir);

        // Exercise `bench_consume` window coalescing (`recv_timeout` + `try_recv`)
        // including unexpected `Skipped` items on both the `recv_timeout` path
        // and the inner `try_recv` drain path.
        use crossbeam_channel::bounded;
        let file_cache = ThreadFileCache::with_capacity(&std::env::temp_dir(), 2);

        // Case A: `recv_timeout` receives `Skipped { height: 0 }` while height 1 is buffered.
        let (tx_a, rx_a) = bounded::<WorkItem>(8);
        let prod_a = std::thread::spawn(move || {
            tx_a.send(WorkItem::Block {
                height: 1,
                block: synth_block(1),
            })
            .unwrap();
            std::thread::sleep(std::time::Duration::from_micros(60));
            tx_a.send(WorkItem::Skipped { height: 0 }).unwrap();
        });
        let out_a = consume_out_dir("coal-skip-a");
        let err_a = bench_consume(
            rx_a,
            0,
            2,
            10,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_a,
            None,
            &BenchCounters::default(),
            &ProgressBar::hidden(),
            None,
            None,
            None,
            &file_cache,
            2,
            None,
            2,
            None,
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_a.contains("bench did not expect a skipped height 0"),
            "{err_a}"
        );
        prod_a.join().unwrap();
        let _ = std::fs::remove_dir_all(&out_a);

        // Case B: `recv_timeout` receives `Block(0)` and completes the window cleanly.
        let (tx_b, rx_b) = bounded::<WorkItem>(8);
        let prod_b = std::thread::spawn(move || {
            tx_b.send(WorkItem::Block {
                height: 1,
                block: synth_block(1),
            })
            .unwrap();
            std::thread::sleep(std::time::Duration::from_micros(60));
            tx_b.send(WorkItem::Block {
                height: 0,
                block: synth_block(0),
            })
            .unwrap();
        });
        let out_b = consume_out_dir("coal-ok-b");
        bench_consume(
            rx_b,
            0,
            2,
            10,
            false,
            false,
            false,
            SinkConfig::default(),
            &out_b,
            None,
            &BenchCounters::default(),
            &ProgressBar::hidden(),
            None,
            None,
            None,
            &file_cache,
            2,
            None,
            2,
            None,
            None,
        )
        .unwrap();
        prod_b.join().unwrap();
        let _ = std::fs::remove_dir_all(&out_b);
    }

    #[test]
    fn resolve_bench_blocks_dir_uses_explicit_bitcoin_conf_or_errors_when_absent() {
        let dir = consume_out_dir("resolve-bench");
        let conf_path = dir.join("bitcoin.conf");
        std::fs::write(&conf_path, "blocksdir=/mnt/fast/blocks\n").unwrap();

        // Explicit --blocks-dir wins.
        assert_eq!(
            resolve_bench_blocks_dir(
                Some(PathBuf::from("/explicit")),
                Some(&conf_path),
                None,
                None
            )
            .unwrap(),
            PathBuf::from("/explicit")
        );

        // From bitcoin.conf blocksdir (appends `/blocks` per Bitcoin Core semantics).
        assert_eq!(
            resolve_bench_blocks_dir(None, Some(&conf_path), None, None).unwrap(),
            PathBuf::from("/mnt/fast/blocks/blocks")
        );

        // No default_datadir and no datadir/blocksdir in empty conf -> error.
        let empty_conf = dir.join("empty.conf");
        std::fs::write(&empty_conf, "").unwrap();
        assert!(resolve_bench_blocks_dir(None, Some(&empty_conf), None, None).is_err());

        // run_bench with blocks_dir = None + bitcoin_conf pointing to non-existent conf fails cleanly.
        let mut cfg = test_cfg(BenchMode::Headers);
        cfg.blocks_dir = None;
        cfg.bitcoin_conf = Some(dir.join("missing.conf"));
        assert!(run_bench(cfg).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
