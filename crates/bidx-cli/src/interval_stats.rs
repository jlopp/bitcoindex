//! Periodic interval checkpoint telemetry shared by `bidx bench` and `bidx parse`.
//!
//! Emits a compact delta + gauge summary every `stats_interval` blocks (default
//! `100_000`, `0` to disable) so long bulk loads expose how throughput, UTXO
//! lookup latency, cache hit rates, RSS, and RocksDB LSM shape evolve across
//! chain eras (pre-SegWit, SegWit, Ordinals/Runes).

use crate::bench::metrics::{peak_rss_kb, vm_swap_kb, ResourceSample};
use bidx_store::{RocksDbGauge, UtxoStore, WindowStats};
use indicatif::ProgressBar;
use serde::Serialize;
use std::time::Instant;

/// Default height interval between periodic performance snapshots.
pub const DEFAULT_STATS_INTERVAL: u32 = 100_000;

/// Serializable interval snapshot captured at each checkpoint height.
#[derive(Debug, Clone, Serialize)]
pub struct CheckpointReport {
    pub height_start: u32,
    pub height_end: u32,
    pub blocks: u64,
    pub wall_secs: f64,
    pub blocks_per_sec: f64,
    pub apply_secs: f64,
    pub lookup_secs: f64,
    pub db_get_secs: f64,
    pub db_us_per_key: f64,
    pub commit_cache_secs: f64,
    pub db_write_secs: f64,
    pub sink_secs: f64,
    pub avg_window_blocks: f64,
    pub pending_hits: u64,
    pub cache_hits: u64,
    pub db_lookups: u64,
    pub missing_utxos: u64,
    pub cache_hit_all_pct: f64,
    pub cache_hit_non_pending_pct: f64,
    pub cache_inserts: u64,
    pub cache_evictions: u64,
    pub cache_bypasses: u64,
    /// Pass-3 input enrichment + fee finalization (window engine).
    #[serde(default)]
    pub enrich_secs: f64,
    /// Resolved-slot clear cost (sparse clear; previously a full memset).
    #[serde(default)]
    pub resolved_clear_secs: f64,
    /// Sharded engine only: slowest-shard parallel pass wall time.
    #[serde(default)]
    pub shard_max_secs: f64,
    /// Sharded engine only: mean shard busy fraction (total/max).
    #[serde(default)]
    pub shard_parallel_efficiency: f64,
    /// Sharded engine only: busiest shard's input share (skew).
    #[serde(default)]
    pub shard_max_input_pct: f64,
    pub rss_mb: f64,
    pub peak_rss_mb: f64,
    #[serde(default)]
    pub swap_mb: f64,
    pub recent_cache_mb: f64,
    pub recent_cache_budget_mb: f64,
    pub recent_cache_entries: usize,
    pub block_cache_usage_mb: f64,
    pub block_cache_capacity_mb: f64,
    pub block_cache_pinned_mb: f64,
    pub estimate_num_keys: u64,
    pub total_sst_mb: f64,
    pub pending_compaction_mb: f64,
    pub level_files: [u64; 7],
    pub running_compactions: u64,
}

impl CheckpointReport {
    /// Render a compact two-line human-readable checkpoint summary suitable
    /// for `ProgressBar::println`.
    pub fn format_lines(&self) -> String {
        let mib_pct = if self.recent_cache_budget_bytes_nonzero() {
            100.0 * self.recent_cache_mb / self.recent_cache_budget_mb
        } else {
            0.0
        };
        let levels = format!(
            "L0:{}/L1:{}/L2:{}/L3:{}/L4:{}/L5:{}/L6:{}",
            self.level_files[0],
            self.level_files[1],
            self.level_files[2],
            self.level_files[3],
            self.level_files[4],
            self.level_files[5],
            self.level_files[6],
        );
        format!(
            "[stats h={}..{}] {:>6.1} blk/s ({:.1}s) | apply {:.1}s (lkp {:.1}s db {:.1}s {:.1}us/k cmt {:.1}s wr {:.1}s win {:.1} enr {:.1}s clr {:.2}s) sink {:.1}s | \
             hits: pend {} cache {} ({:.1}%/{:.1}%) db {} (ins {} ev {} byp {})\n\
             [stats h={}..{}] rss {:.0}MB (peak {:.0}MB, swap {:.0}MB) | ucache {:.0}/{:.0}MB ({:.0}%, {}k) bcache {:.0}/{:.0}MB (pin {:.0}MB) | \
             sst {:.0}MB keys {:.1}M pend_cmp {:.0}MB comp {} {} | shard max {:.1}s eff {:.0}% skew {:.1}%",
            self.height_start,
            self.height_end,
            self.blocks_per_sec,
            self.wall_secs,
            self.apply_secs,
            self.lookup_secs,
            self.db_get_secs,
            self.db_us_per_key,
            self.commit_cache_secs,
            self.db_write_secs,
            self.avg_window_blocks,
            self.enrich_secs,
            self.resolved_clear_secs,
            self.sink_secs,
            self.pending_hits,
            self.cache_hits,
            self.cache_hit_all_pct,
            self.cache_hit_non_pending_pct,
            self.db_lookups,
            self.cache_inserts,
            self.cache_evictions,
            self.cache_bypasses,
            self.height_start,
            self.height_end,
            self.rss_mb,
            self.peak_rss_mb,
            self.swap_mb,
            self.recent_cache_mb,
            self.recent_cache_budget_mb,
            mib_pct,
            self.recent_cache_entries / 1_000,
            self.block_cache_usage_mb,
            self.block_cache_capacity_mb,
            self.block_cache_pinned_mb,
            self.total_sst_mb,
            self.estimate_num_keys as f64 / 1e6,
            self.pending_compaction_mb,
            self.running_compactions,
            levels,
            self.shard_max_secs,
            self.shard_parallel_efficiency * 100.0,
            self.shard_max_input_pct,
        )
    }

    fn recent_cache_budget_bytes_nonzero(&self) -> bool {
        self.recent_cache_budget_mb > 0.0
    }
}

/// Zero-hot-path-overhead tracker polled once per applied window on the
/// ordered consumer thread.
pub struct IntervalStatsTracker {
    interval: u32,
    next_emit_height: u32,
    window_start_height: u32,
    window_start_time: Instant,
    blocks: u64,
    windows: u64,
    apply_nanos: u64,
    lookup_nanos: u64,
    db_nanos: u64,
    commit_cache_nanos: u64,
    db_write_nanos: u64,
    sink_nanos: u64,
    pending_hits: u64,
    cache_hits: u64,
    db_lookups: u64,
    missing_utxos: u64,
    cache_inserts: u64,
    cache_evictions: u64,
    cache_bypasses: u64,
    enrich_nanos: u64,
    resolved_clear_nanos: u64,
    shard_max_nanos: u64,
    shard_total_nanos: u64,
    shard_max_inputs: u64,
    shard_total_inputs: u64,
    reports: Vec<CheckpointReport>,
}

impl IntervalStatsTracker {
    /// Create a tracker starting at `start_height` that emits a checkpoint
    /// every `interval` blocks (`interval == 0` disables checkpoint emission).
    pub fn new(start_height: u32, interval: u32) -> Self {
        let next_emit_height = if interval == 0 {
            u32::MAX
        } else {
            start_height.saturating_add(interval)
        };
        Self {
            interval,
            next_emit_height,
            window_start_height: start_height,
            window_start_time: Instant::now(),
            blocks: 0,
            windows: 0,
            apply_nanos: 0,
            lookup_nanos: 0,
            db_nanos: 0,
            commit_cache_nanos: 0,
            db_write_nanos: 0,
            sink_nanos: 0,
            pending_hits: 0,
            cache_hits: 0,
            db_lookups: 0,
            missing_utxos: 0,
            cache_inserts: 0,
            cache_evictions: 0,
            cache_bypasses: 0,
            enrich_nanos: 0,
            resolved_clear_nanos: 0,
            shard_max_nanos: 0,
            shard_total_nanos: 0,
            shard_max_inputs: 0,
            shard_total_inputs: 0,
            reports: Vec::new(),
        }
    }

    /// Record one applied window's UTXO metrics.
    #[inline]
    pub fn record_apply(&mut self, stats: &WindowStats, apply_dt_nanos: u64) {
        self.windows += 1;
        self.apply_nanos += apply_dt_nanos;
        self.lookup_nanos += stats.lookup_nanos;
        self.db_nanos += stats.db_nanos;
        self.commit_cache_nanos += stats.commit_cache_nanos;
        self.db_write_nanos += stats.db_write_nanos;
        self.pending_hits += stats.pending_hits;
        self.cache_hits += stats.cache_hits;
        self.db_lookups += stats.db_lookups;
        self.missing_utxos += stats.missing;
        self.cache_inserts += stats.cache_inserts;
        self.cache_evictions += stats.cache_evictions;
        self.cache_bypasses += stats.cache_bypasses;
        self.enrich_nanos += stats.enrich_nanos;
        self.resolved_clear_nanos += stats.resolved_clear_nanos;
        self.shard_max_nanos = self.shard_max_nanos.max(stats.shard_max_nanos);
        self.shard_total_nanos = self.shard_total_nanos.saturating_add(stats.shard_total_nanos);
        self.shard_max_inputs = self.shard_max_inputs.max(stats.shard_max_inputs);
        self.shard_total_inputs = self
            .shard_total_inputs
            .saturating_add(stats.shard_total_inputs);
    }

    /// Record blocks processed (and optional sink time) for the current window.
    #[inline]
    pub fn record_blocks(&mut self, blocks: u64, sink_dt_nanos: u64) {
        self.blocks += blocks;
        self.sink_nanos += sink_dt_nanos;
    }

    /// If `next_height` has reached or crossed the next checkpoint boundary,
    /// snapshot gauges, emit formatted lines to stderr (suspending any active
    /// progress bar so interactive TTY rendering is not corrupted while
    /// redirected/piped logs still receive every checkpoint), reset interval
    /// deltas, and store the report.
    #[inline]
    pub fn maybe_emit(
        &mut self,
        next_height: u32,
        utxo: Option<&UtxoStore>,
        progress: &ProgressBar,
    ) {
        self.maybe_emit_gauge(next_height, utxo.map(UtxoStore::quick_gauge), progress);
    }

    /// Sharded-engine variant: the 64 write-back caches live outside the
    /// backing `UtxoStore`, so the caller supplies an already-combined gauge
    /// (`ShardedUtxoEngine::quick_gauge`). Keeps the regular `UtxoStore` path
    /// allocation-free and avoids probing RocksDB twice.
    #[inline]
    pub fn maybe_emit_gauge(
        &mut self,
        next_height: u32,
        gauge: Option<RocksDbGauge>,
        progress: &ProgressBar,
    ) {
        if self.interval == 0 || next_height < self.next_emit_height {
            return;
        }
        let report = self.snapshot_and_reset(next_height, gauge);
        let msg = report.format_lines();
        progress.suspend(|| {
            eprintln!("{msg}");
        });
        self.reports.push(report);
    }

    fn snapshot_and_reset(
        &mut self,
        height_end: u32,
        gauge: Option<RocksDbGauge>,
    ) -> CheckpointReport {
        let now = Instant::now();
        let wall_secs = now
            .saturating_duration_since(self.window_start_time)
            .as_secs_f64();
        let blocks_per_sec = self.blocks as f64 / wall_secs.max(1e-6);
        let db_us_per_key = if self.db_lookups > 0 {
            (self.db_nanos as f64 / self.db_lookups as f64) / 1e3
        } else {
            0.0
        };
        let avg_window_blocks = if self.windows > 0 {
            self.blocks as f64 / self.windows as f64
        } else {
            0.0
        };
        let total_inputs = self.pending_hits + self.cache_hits + self.db_lookups;
        let cache_hit_all_pct = if total_inputs > 0 {
            100.0 * self.cache_hits as f64 / total_inputs as f64
        } else {
            0.0
        };
        let non_pending = self.cache_hits + self.db_lookups;
        let cache_hit_non_pending_pct = if non_pending > 0 {
            100.0 * self.cache_hits as f64 / non_pending as f64
        } else {
            0.0
        };
        let rss_mb = ResourceSample::now().rss_kb as f64 / 1024.0;
        let peak_rss_mb = peak_rss_kb() as f64 / 1024.0;
        let swap_mb = vm_swap_kb() as f64 / 1024.0;
        let gauge = gauge.unwrap_or_default();
        const MIB: f64 = 1024.0 * 1024.0;

        let report = CheckpointReport {
            height_start: self.window_start_height,
            height_end,
            blocks: self.blocks,
            wall_secs,
            blocks_per_sec,
            apply_secs: self.apply_nanos as f64 / 1e9,
            lookup_secs: self.lookup_nanos as f64 / 1e9,
            db_get_secs: self.db_nanos as f64 / 1e9,
            db_us_per_key,
            commit_cache_secs: self.commit_cache_nanos as f64 / 1e9,
            db_write_secs: self.db_write_nanos as f64 / 1e9,
            sink_secs: self.sink_nanos as f64 / 1e9,
            avg_window_blocks,
            pending_hits: self.pending_hits,
            cache_hits: self.cache_hits,
            db_lookups: self.db_lookups,
            missing_utxos: self.missing_utxos,
            cache_hit_all_pct,
            cache_hit_non_pending_pct,
            cache_inserts: self.cache_inserts,
            cache_evictions: self.cache_evictions,
            cache_bypasses: self.cache_bypasses,
            enrich_secs: self.enrich_nanos as f64 / 1e9,
            resolved_clear_secs: self.resolved_clear_nanos as f64 / 1e9,
            shard_max_secs: self.shard_max_nanos as f64 / 1e9,
            shard_parallel_efficiency: if self.shard_max_nanos > 0 {
                self.shard_total_nanos as f64 / (self.shard_max_nanos as f64 * 64.0)
            } else {
                0.0
            },
            shard_max_input_pct: if self.shard_total_inputs > 0 {
                100.0 * self.shard_max_inputs as f64 / self.shard_total_inputs as f64
            } else {
                0.0
            },
            rss_mb,
            peak_rss_mb,
            swap_mb,
            recent_cache_mb: gauge.recent_cache_bytes as f64 / MIB,
            recent_cache_budget_mb: gauge.recent_cache_budget_bytes as f64 / MIB,
            recent_cache_entries: gauge.recent_cache_entries,
            block_cache_usage_mb: gauge.block_cache_usage as f64 / MIB,
            block_cache_capacity_mb: gauge.block_cache_capacity as f64 / MIB,
            block_cache_pinned_mb: gauge.block_cache_pinned_usage as f64 / MIB,
            estimate_num_keys: gauge.estimate_num_keys,
            total_sst_mb: gauge.total_sst_bytes as f64 / MIB,
            pending_compaction_mb: gauge.pending_compaction_bytes as f64 / MIB,
            level_files: gauge.level_files,
            running_compactions: gauge.running_compactions,
        };

        // Advance next boundary past `height_end` even if a window crossed it.
        self.window_start_height = height_end;
        self.window_start_time = now;
        while self.next_emit_height <= height_end {
            self.next_emit_height = self.next_emit_height.saturating_add(self.interval);
        }
        self.blocks = 0;
        self.windows = 0;
        self.apply_nanos = 0;
        self.lookup_nanos = 0;
        self.db_nanos = 0;
        self.commit_cache_nanos = 0;
        self.db_write_nanos = 0;
        self.sink_nanos = 0;
        self.pending_hits = 0;
        self.cache_hits = 0;
        self.db_lookups = 0;
        self.missing_utxos = 0;
        self.cache_inserts = 0;
        self.cache_evictions = 0;
        self.cache_bypasses = 0;
        self.enrich_nanos = 0;
        self.resolved_clear_nanos = 0;
        self.shard_max_nanos = 0;
        self.shard_total_nanos = 0;
        self.shard_max_inputs = 0;
        self.shard_total_inputs = 0;

        report
    }

    /// Consume the tracker and return all emitted checkpoint snapshots.
    pub fn into_reports(self) -> Vec<CheckpointReport> {
        self.reports
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_tracker_never_emits() {
        let mut tracker = IntervalStatsTracker::new(0, 0);
        let progress = ProgressBar::hidden();
        tracker.record_blocks(10, 500);
        tracker.maybe_emit(100_000, None, &progress);
        assert!(tracker.into_reports().is_empty());
    }

    #[test]
    fn tracker_emits_deltas_resets_and_handles_zero_and_nonzero_denominators() {
        let progress = ProgressBar::hidden();
        let mut tracker = IntervalStatsTracker::new(0, 10);

        // Before reaching the threshold, nothing is emitted.
        tracker.record_blocks(5, 1_000);
        tracker.maybe_emit(5, None, &progress);
        assert_eq!(tracker.reports.len(), 0);

        // First checkpoint at height 10 with no apply windows and no UTXO store
        // exercises zero-denominator fallbacks (db_us_per_key, avg_window,
        // cache_hit percentages, recent_cache_budget == 0).
        tracker.record_blocks(5, 2_000);
        tracker.maybe_emit(10, None, &progress);
        assert_eq!(tracker.reports.len(), 1);
        let r0 = &tracker.reports[0];
        assert_eq!(r0.height_start, 0);
        assert_eq!(r0.height_end, 10);
        assert_eq!(r0.blocks, 10);
        assert_eq!(r0.db_us_per_key, 0.0);
        assert_eq!(r0.avg_window_blocks, 0.0);
        assert_eq!(r0.cache_hit_all_pct, 0.0);
        assert_eq!(r0.cache_hit_non_pending_pct, 0.0);
        let text0 = r0.format_lines();
        assert!(text0.contains("[stats h=0..10]"), "got {text0}");

        // Second checkpoint with only pending_hits (non_pending == 0,
        // total_inputs > 0) and a cached UtxoStore so recent_cache_budget > 0.
        let dir = std::env::temp_dir().join(format!("bidx-istats-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = UtxoStore::open_cached(&dir, 4 * 1024 * 1024).unwrap();

        tracker.record_apply(
            &WindowStats {
                pending_hits: 4,
                lookup_nanos: 1_000,
                commit_cache_nanos: 2_000,
                db_write_nanos: 3_000,
                ..Default::default()
            },
            10_000,
        );
        tracker.record_blocks(10, 5_000);
        tracker.maybe_emit(20, Some(&store), &progress);
        assert_eq!(tracker.reports.len(), 2);
        let r1 = &tracker.reports[1];
        assert_eq!(r1.height_start, 10);
        assert_eq!(r1.height_end, 20);
        assert_eq!(r1.pending_hits, 4);
        assert_eq!(r1.cache_hit_non_pending_pct, 0.0);
        assert!(r1.recent_cache_budget_mb > 0.0);
        let text1 = r1.format_lines();
        assert!(text1.contains("[stats h=10..20]"), "got {text1}");

        // Third checkpoint with full populated stats including db_lookups +
        // cache_hits + eviction/bypass counters, crossing >1 interval step.
        tracker.record_apply(
            &WindowStats {
                missing: 1,
                db_lookups: 2,
                db_nanos: 4_000,
                pending_hits: 2,
                cache_hits: 6,
                lookup_nanos: 5_000,
                commit_cache_nanos: 6_000,
                db_write_nanos: 7_000,
                cache_inserts: 12,
                cache_evictions: 3,
                cache_bypasses: 1,
                ..WindowStats::default()
            },
            25_000,
        );
        tracker.record_blocks(16, 8_000);
        tracker.maybe_emit(36, Some(&store), &progress);
        let reports = tracker.into_reports();
        assert_eq!(reports.len(), 3);
        let r2 = &reports[2];
        assert_eq!(r2.height_start, 20);
        assert_eq!(r2.height_end, 36);
        assert_eq!(r2.blocks, 16);
        assert_eq!(r2.db_us_per_key, 2.0);
        assert_eq!(r2.avg_window_blocks, 16.0);
        assert_eq!(r2.cache_hit_all_pct, 60.0);
        assert_eq!(r2.cache_hit_non_pending_pct, 75.0);
        assert_eq!(r2.cache_inserts, 12);
        assert_eq!(r2.cache_evictions, 3);
        assert_eq!(r2.cache_bypasses, 1);
        let text2 = r2.format_lines();
        assert!(text2.contains("2.0us/k"), "got {text2}");
        assert!(text2.contains("60.0%/75.0%"), "got {text2}");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
