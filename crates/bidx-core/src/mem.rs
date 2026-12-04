//! Host memory detection and cache-budget planning.
//!
//! The indexer's ingest throughput is dominated by the RocksDB UTXO read path:
//! `apply_block` performs one point lookup per spent input, and on mainnet the
//! UTXO set is far larger than the block cache, so most lookups fault a data
//! block off disk. The fix is to spend the machine's *idle* RAM on caches — a
//! larger RocksDB block cache and an in-memory recent-UTXO cache — rather than
//! leaving it unused.
//!
//! This module owns the policy for how much RAM to hand out. It is deliberately
//! pure (the `/proc/meminfo` read is a thin wrapper) so the split is unit
//! testable without a live machine.
//!
//! # One plan, not two budgets
//!
//! There used to be *two* independent numbers derived from `/proc/meminfo`: the
//! cache budget (a fraction of available) and the watchdog ceiling (available
//! minus a reserve). Neither knew about the other, and neither accounted for the
//! heap that is *not* a cache but is still ours: RocksDB memtables, the decoded
//! blk-file LRU, the reorder buffer, the sink buffers, and RocksDB's own
//! index/filter/iterator allocations. The result was that `caches + overhead`
//! could reach the ceiling, so the watchdog tripped exactly at the point where a
//! RocksDB allocation could fail — and RocksDB does not handle allocation
//! failure, it segfaults.
//!
//! [`plan_memory`] fixes that by deriving everything from one number and
//! enforcing the invariant:
//!
//! ```text
//! block_cache + recent_cache + memtables + file_lru + fixed_runtime
//!     <= ceiling * (1 - spike_margin)
//! ```
//!
//! where `ceiling` is the same watchdog limit the runtime aborts at. The caches
//! are sized *last*, as whatever is left over, so they can never push the total
//! past the ceiling.

use std::path::Path;

/// One sixteenth of `MemAvailable` (~6.25%) is reserved for the kernel page
/// cache (which backs `blk*.dat`, SST, and Parquet I/O) and against
/// `MemAvailable` being optimistic (cgroup limits, memory fragmentation, or
/// competing host processes).
pub const RESERVE_FRACTION_DENOM: u64 = 16;

/// Explicit memory-budget profile: how much RAM this `bidx` process may plan
/// for, and how much it must leave for co-resident services.
///
/// `bidx run` commonly shares a 32 GiB host with `bitcoind` (multi-GiB
/// `dbcache` + mempool) and a native ClickHouse server. Planning from
/// `MemAvailable` as if bidx were the sole occupant let the three processes
/// overcommit the machine and the kernel OOM killer terminated both bitcoind
/// and bidx. The auto default is therefore conservative; explicit
/// `--memory-budget-mb` / `BIDX_MEMORY_BUDGET_MB` remains the escape hatch for
/// dedicated hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryBudget {
    /// Explicit ceiling for bidx, in MiB.
    AbsoluteMb(u64),
    /// Share of `MemAvailable`, in percent (`1..=100`).
    Percent(u64),
    /// Automatic: reserve memory for detected co-resident bitcoind/ClickHouse.
    Auto,
}

impl MemoryBudget {
    /// Resolve the profile against a fresh host snapshot.
    pub fn resolve(self, available_kb: u64, total_kb: u64) -> MemoryPlan {
        match self {
            MemoryBudget::AbsoluteMb(mb) => {
                let available = mb.saturating_mul(1024).min(total_kb);
                plan_memory(available, total_kb)
            }
            MemoryBudget::Percent(pct) => {
                let pct = pct.clamp(1, 100);
                let available = available_kb.saturating_mul(pct) / 100;
                plan_memory(available, total_kb)
            }
            MemoryBudget::Auto => {
                let reserve_kb = co_resident_reserve_kb(
                    detect_process_rss_kb("bitcoind"),
                    detect_process_rss_kb("clickhouse"),
                    total_kb,
                );
                plan_memory_with_co_resident_reserve(available_kb, total_kb, reserve_kb)
            }
        }
    }
}

/// Default memory profile for `bidx run` (auto co-resident reserve).
pub const DEFAULT_MEMORY_BUDGET: MemoryBudget = MemoryBudget::Auto;

/// Baseline RAM reserved for a co-resident `bitcoind` when no process snapshot
/// is available (conservative mainnet `dbcache` + mempool + flush bursts).
pub const BITCOIND_BASELINE_RESERVE_KB: u64 = 4 * 1024 * 1024; // 4 GiB
/// Baseline RAM reserved for a co-resident ClickHouse server.
pub const CLICKHOUSE_BASELINE_RESERVE_KB: u64 = 4 * 1024 * 1024; // 4 GiB
/// Extra headroom reserved whenever a co-resident service is detected.
pub const CORESIDENT_HEADROOM_KB: u64 = 1024 * 1024; // 1 GiB

/// Sum the RAM that must stay available for co-resident services.
///
/// A detected process contributes at least its current RSS and its baseline;
/// a missing process contributes the baseline anyway in auto mode because
/// `bidx run` may start native ClickHouse later and Bitcoin Core is the normal
/// source of blk/rev files.
pub fn co_resident_reserve_kb(bitcoind_rss_kb: u64, clickhouse_rss_kb: u64, total_kb: u64) -> u64 {
    let bitcoind = bitcoind_rss_kb.max(BITCOIND_BASELINE_RESERVE_KB);
    let clickhouse = clickhouse_rss_kb.max(CLICKHOUSE_BASELINE_RESERVE_KB);
    let extra = if bitcoind_rss_kb > 0 || clickhouse_rss_kb > 0 {
        CORESIDENT_HEADROOM_KB
    } else {
        0
    };
    bitcoind
        .saturating_add(clickhouse)
        .saturating_add(extra)
        .min(total_kb / 2)
}

/// Sum the RSS of all processes whose `comm` contains `needle` (case-insensitive).
/// Reads `/proc/*/stat`; returns `0` when `/proc` is unavailable or no match.
pub fn detect_process_rss_kb(needle: &str) -> u64 {
    detect_process_rss_kb_from_proc_root(Path::new("/proc"), needle)
}

fn detect_process_rss_kb_from_proc_root(proc_root: &Path, needle: &str) -> u64 {
    let needle = needle.to_ascii_lowercase();
    let Ok(entries) = std::fs::read_dir(proc_root) else {
        return 0;
    };
    let page_kb = (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as u64) / 1024;
    let mut total = 0u64;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(pid) = name.to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let stat_path = proc_root.join(pid.to_string()).join("stat");
        let Ok(stat) = std::fs::read_to_string(&stat_path) else {
            continue;
        };
        let Some(rparen) = stat.rfind(')') else {
            continue;
        };
        let comm = stat[stat.find('(').map(|i| i + 1).unwrap_or(0)..rparen].to_ascii_lowercase();
        if !comm.contains(&needle) {
            continue;
        }
        // `rparen + 2` skips the `) ` separator. A malformed/truncated synthetic
        // stat line may not have it, so treat the field list as empty rather
        // than slicing past the end of the string and panicking the watchdog.
        let rest = stat.get(rparen + 2..).unwrap_or("");
        let fields: Vec<&str> = rest.split_whitespace().collect();
        if fields.len() > 21 {
            if let Ok(pages) = fields[21].parse::<u64>() {
                total = total.saturating_add(pages.saturating_mul(page_kb));
            }
        }
    }
    total
}

/// Plan with an explicit co-resident reserve subtracted from `MemAvailable`
/// before the normal cache/ceiling split. The reserve is capped at half of
/// physical RAM so a bogus value cannot collapse the plan.
pub fn plan_memory_with_co_resident_reserve(
    available_kb: u64,
    total_kb: u64,
    co_resident_reserve_kb: u64,
) -> MemoryPlan {
    let cap = if total_kb == 0 { available_kb } else { total_kb };
    let reserve = co_resident_reserve_kb.min(cap / 2);
    plan_memory(available_kb.saturating_sub(reserve), total_kb)
}

/// OS safety cushion kept below `MemAvailable` when deriving the watchdog
/// ceiling (`ceiling_kb = available - available/16 - RUNTIME_RESERVE_KB`).
/// Runtime heap structures (memtables, decoded blk files, fixed runtime) are
/// accounted for *inside* `ceiling_kb` via `MEMTABLE_BUDGET_KB`,
/// `FIXED_RUNTIME_RESERVE_KB`, and `file_cache_kb`, so this constant only needs
/// to protect the kernel/host from OOM rather than double-reserving our own
/// heap. Kept in KiB to match `/proc/meminfo`.
pub const RUNTIME_RESERVE_KB: u64 = 1024 * 1024; // 1 GiB

/// RocksDB memtable budget: `write_buffer_size (512 MiB) *
/// max_write_buffer_number (4)` for the UTXO family, plus the two small aux
/// families. Capped across all families via `set_db_write_buffer_size` so this
/// is a hard ceiling, not a per-family one.
pub const MEMTABLE_BUDGET_KB: u64 = 2 * 1024 * 1024; // 2 GiB

/// Heap that is not a cache and does not scale with the block cache: the
/// `ChainIndex` built by the header pass, the reorder/channel buffers, the
/// `pending` map, `ParquetSink`'s column builders and Zstd encoders, RocksDB's
/// background compaction buffers and `TableReader` handles, and multi-thread
/// allocator arena slack.
pub const FIXED_RUNTIME_RESERVE_KB: u64 = 1536 * 1024; // 1.5 GiB

/// Decoded size of one blk file held by the file LRU. Bitcoin Core v28 stores
/// blk files XOR-obfuscated, so opening one allocates a full decoded buffer of
/// the file's length (~128 MiB for mainnet).
pub const DECODED_FILE_KB: u64 = 128 * 1024; // 128 MiB

/// Upper bound on resident files in the decoded-blk LRU. Because parse workers
/// pull heights from a sequential cursor, all workers stay within a small
/// window of heights (typically 1-2 `blk*.dat` files, occasionally 3-4 when
/// Bitcoin Core wrote blocks slightly out of order), so 6 files (768 MiB) keeps
/// hit rates near 100% while freeing 256 MiB for UTXO caches.
pub const MAX_FILE_CACHE_FILES: usize = 6;

/// Fraction of the post-overhead ceiling the caches may occupy. The remaining
/// 10% (plus the watchdog's soft-shedding band at `SOFT_PCT`% of `ceiling_kb`)
/// absorbs RocksDB compaction bursts and allocator arena slack without leaving
/// ~10 GiB of RAM idle on 32 GiB hosts.
pub const CACHE_FRACTION_PCT: u64 = 90;

/// Soft-threshold percentage of `ceiling_kb`: cache-shedding starts here,
/// leaving a 14% runway before the hard ceiling for progressive 25% relief
/// steps to take effect without artificially pinning RSS at 50-60% of RAM.
pub const SOFT_PCT: u64 = 86;

/// Hysteresis recovery percentage of `ceiling_kb`: pressure clears once RSS
/// drops back below this band.
pub const RECOVER_PCT: u64 = 78;

/// Low-utilization percentage of `ceiling_kb`: when RSS stays below this band
/// and free host RAM confirms headroom, previously shed caches grow back toward
/// their initial planned caps so transient bursts (e.g. heavy compaction waves)
/// do not permanently strand the machine at half capacity.
pub const GROW_PCT: u64 = 74;

/// Multiplicative shed factor (`num / denom = 3/4`, i.e. 25% per relief step)
/// applied under soft memory pressure instead of cliff-edge halving.
pub const SHED_NUM: usize = 3;
pub const SHED_DENOM: usize = 4;

/// Multiplicative recovery factor (`num / denom = 5/4`, i.e. +25% per recovery
/// step) applied when RSS and host `MemAvailable` sustain ample headroom.
pub const GROW_NUM: usize = 5;
pub const GROW_DENOM: usize = 4;

/// Plan for `--use-rev-files` partition ingestion.
///
/// Rev-file mode never opens the RocksDB UTXO store, so the normal
/// `block_cache + recent_cache + memtable` reserves are dead weight. Instead
/// the budget is dominated by per-worker decoded blk/rev buffers and the
/// Parquet/ClickHouse sink. We keep the same host-safe ceiling but zero the
/// RocksDB allocations and cap the shared file LRUs to a small fixed window.
pub fn plan_memory_for_rev_files(available_kb: u64, total_kb: u64) -> MemoryPlan {
    let base = plan_memory(available_kb, total_kb);
    rev_plan_from_base(base)
}

/// Budget-aware variant of [`plan_memory_for_rev_files`].
pub fn plan_memory_for_rev_files_with_budget(
    available_kb: u64,
    total_kb: u64,
    budget: MemoryBudget,
) -> MemoryPlan {
    rev_plan_from_base(budget.resolve(available_kb, total_kb))
}

fn rev_plan_from_base(mut base: MemoryPlan) -> MemoryPlan {
    let file_cache_files = ((base.ceiling_kb / 32) / DECODED_FILE_KB)
        .clamp(1, REV_PARTITION_MAX_FILE_CACHE_FILES as u64) as usize;
    base.block_cache_bytes = 0;
    base.recent_cache_bytes = 0;
    base.memtable_budget_bytes = 0;
    base.file_cache_files = file_cache_files;
    base
}

/// Upper bound on decoded blk/rev files cached by the rev partition path.
/// Each worker also holds its in-use files outside the LRU, so this is a
/// shared-cache cap, not a per-worker multiplier.
pub const REV_PARTITION_MAX_FILE_CACHE_FILES: usize = 4;

/// Conservative RAM charged per rev partition worker when auto-sizing
/// concurrency: one decoded blk file + one decoded rev file + parse/sink
/// overhead. 384 MiB keeps eight workers inside ~3 GiB on a 32 GiB host.
pub const REV_PARTITION_WORKER_KB: u64 = 384 * 1024;

/// Hard ceiling on auto-selected rev partition workers. Explicit
/// `--partition-workers` still wins; this only bounds the default.
pub const MAX_AUTO_PARTITION_WORKERS: usize = 8;

/// Auto-select partition worker count from memory remaining after the
/// co-resident reserve and one fixed runtime reserve. Explicit
/// `--partition-workers` bypasses this.
pub fn auto_partition_workers(available_kb: u64, total_kb: u64, cpus: usize) -> usize {
    let reserve = co_resident_reserve_kb(0, 0, total_kb);
    let usable = available_kb
        .saturating_sub(reserve)
        .saturating_sub(FIXED_RUNTIME_RESERVE_KB);
    let by_mem = (usable / REV_PARTITION_WORKER_KB) as usize;
    cpus.min(by_mem).clamp(1, MAX_AUTO_PARTITION_WORKERS)
}

/// Live "distance to OOM" ceiling in KiB.
///
/// The static [`MemoryPlan::ceiling_kb`] is derived from `MemAvailable` once at
/// startup, but `MemAvailable` is not consumed 1:1 by our RSS: as the indexer
/// reads `blk*.dat`/SST files, reclaimable page cache is dropped, so the host
/// can still report many GiB available while our RSS is above the static plan.
/// Aborting on the static number alone killed runs with 25% of RAM free.
///
/// `rss + MemAvailable` is the kernel's own estimate of the most this process
/// could still occupy before the OOM killer fires. Subtracting the OS/runtime
/// reserve (`total/16 + RUNTIME_RESERVE_KB`) gives a live ceiling that tracks
/// reality: it rises when page cache is reclaimable and falls when another
/// process eats RAM.
pub fn dynamic_ceiling_kb(rss_kb: u64, available_kb: u64, total_kb: u64) -> u64 {
    let reserve_kb = (total_kb / RESERVE_FRACTION_DENOM).saturating_add(RUNTIME_RESERVE_KB);
    rss_kb
        .saturating_add(available_kb)
        .saturating_sub(reserve_kb)
}

/// Co-resident-aware live ceiling.
///
/// `dynamic_ceiling_kb` assumes the whole machine belongs to bidx. When a
/// co-resident bitcoind/ClickHouse has already eaten `co_resident_rss_kb`,
/// subtract that from the headroom so the ceiling falls as those processes
/// grow. The caller still supplies `available_kb` from the same sample.
pub fn dynamic_ceiling_kb_with_co_resident(
    rss_kb: u64,
    available_kb: u64,
    total_kb: u64,
    co_resident_rss_kb: u64,
) -> u64 {
    let reserve_kb = (total_kb / RESERVE_FRACTION_DENOM)
        .saturating_add(RUNTIME_RESERVE_KB)
        .saturating_add(co_resident_rss_kb);
    rss_kb
        .saturating_add(available_kb)
        .saturating_sub(reserve_kb)
}

/// Percentage of the *cache* budget given to the recent-UTXO cache.
///
/// Set to `52%` (leaving `48%` for RocksDB's shared `HyperClockCache`) so on
/// 32 GiB hosts `HyperClockCache` holds ~8.2–10.7 GiB of SST blocks — large
/// enough to keep the entire ~8.4–8.7 GiB mainnet L5/L6 SST set warm in RAM
/// during the height 800k..977k Ordinals/Runes wave instead of faulting ~52M
/// 4 KiB data blocks off NVMe, while `RecentUtxoCache` still absorbs ~90–99.9%
/// of non-pending spends in RAM.
pub const RECENT_SHARE_PCT: u64 = 52;

/// Smallest ceiling we will ever hand out. Below this the process cannot make
/// useful progress, so clamping here (rather than returning a near-zero limit
/// that trips instantly) keeps the failure mode a clear error, not a hang.
pub const MIN_CEILING_KB: u64 = 512 * 1024; // 512 MiB

/// Fallback used when `/proc/meminfo` is unreadable (non-Linux, or a fault).
/// Small enough to be safe on any host: a small block cache and no recent
/// cache, i.e. exactly the pre-existing behaviour.
const FALLBACK_AVAILABLE_KB: u64 = 3 * 1024 * 1024; // 3 GiB

/// A planned split of RAM between the two caches. Kept as the public cache-only
/// view for callers that only care about the caches (e.g. the bench harness);
/// [`MemoryPlan`] is the full picture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheBudget {
    /// RocksDB block-cache capacity, shared by every column family.
    pub block_cache_bytes: usize,
    /// Recent-UTXO cache capacity. `0` disables it.
    pub recent_cache_bytes: usize,
}

/// The complete memory plan for a bulk parse run: the watchdog ceiling plus
/// every budget that must fit beneath it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryPlan {
    /// Hard RSS ceiling in KiB. The runtime aborts when RSS exceeds this; the
    /// soft threshold (a fraction of it) triggers relief first.
    pub ceiling_kb: u64,
    /// RocksDB block-cache capacity, shared by every column family.
    pub block_cache_bytes: usize,
    /// Recent-UTXO cache capacity. `0` disables it.
    pub recent_cache_bytes: usize,
    /// Cap passed to `set_db_write_buffer_size`, bounding all memtables.
    pub memtable_budget_bytes: usize,
    /// Maximum number of decoded blk files the shared LRU may hold.
    pub file_cache_files: usize,
}

impl MemoryPlan {
    /// The cache-only view, for callers that do not care about the rest.
    pub fn caches(&self) -> CacheBudget {
        CacheBudget {
            block_cache_bytes: self.block_cache_bytes,
            recent_cache_bytes: self.recent_cache_bytes,
        }
    }

    /// RSS (KiB) at which the consumer should start shedding memory rather than
    /// waiting for the hard ceiling. [`SOFT_PCT`]% leaves a 20% runway for
    /// progressive relief steps and compaction bursts before the hard limit.
    pub fn soft_kb(&self) -> u64 {
        self.ceiling_kb / 100 * SOFT_PCT
    }

    /// RSS (KiB) below which previously shed caches may gradually grow back
    /// toward their planned caps once host `MemAvailable` confirms headroom.
    pub fn grow_kb(&self) -> u64 {
        self.ceiling_kb / 100 * GROW_PCT
    }
}

/// Read a `name: <value> kB` field from `/proc/meminfo` content. `None` when
/// the content is absent, the field is missing, or the value does not parse.
///
/// Split out from the file read so every branch (present / missing / garbage)
/// is testable without a live `/proc`.
pub fn meminfo_field_kb(meminfo: Option<&str>, name: &str) -> Option<u64> {
    let meminfo = meminfo?;
    meminfo.lines().find_map(|l| {
        let rest = l.strip_prefix(name)?;
        rest.split_whitespace().next()?.parse::<u64>().ok()
    })
}

/// `MemAvailable` in KiB, or a conservative fallback when unavailable.
pub fn mem_available_kb() -> u64 {
    let raw = std::fs::read_to_string("/proc/meminfo").ok();
    meminfo_field_kb(raw.as_deref(), "MemAvailable:").unwrap_or(FALLBACK_AVAILABLE_KB)
}

/// `MemTotal` in KiB, or a conservative fallback when unavailable.
pub fn mem_total_kb() -> u64 {
    let raw = std::fs::read_to_string("/proc/meminfo").ok();
    meminfo_field_kb(raw.as_deref(), "MemTotal:").unwrap_or(FALLBACK_AVAILABLE_KB)
}

/// Plan the whole memory layout from the host's available and total memory.
///
/// The ceiling is `available - 10% - runtime_reserve` (the same number the
/// watchdog aborts at). Beneath it we account, in order, for the memtable
/// budget, the decoded-file LRU (scaled to ~10% of the ceiling), and a runtime
/// reserve; the caches then take [`CACHE_FRACTION_PCT`] of what remains, so the
/// spike margin is guaranteed rather than hoped for.
///
/// Every overhead is *capped by a fraction of the ceiling*, not just by its own
/// absolute constant. On a big box the caps never bind and the overheads are the
/// full `MEMTABLE_BUDGET_KB` / `FIXED_RUNTIME_RESERVE_KB`; on a small box they
/// scale down so the fixed reserves cannot themselves exceed the ceiling (which
/// is what the old fixed constants did — on a 4 GiB host the 2 GiB memtable
/// reserve alone was larger than the whole ceiling). `total` only bounds the
/// result so a bogus `MemAvailable` (some kernels report more available than
/// total) cannot produce a budget larger than the machine.
pub fn plan_memory(available_kb: u64, total_kb: u64) -> MemoryPlan {
    // A bogus `MemAvailable` above `MemTotal` (seen on some kernels) is clamped
    // to the physical machine. A zero `MemTotal` is ignored rather than used as
    // the cap, so a missing field cannot collapse the budget to nothing.
    let cap = if total_kb == 0 {
        available_kb
    } else {
        total_kb
    };
    let available_kb = available_kb.min(cap);

    let ceiling_kb = available_kb
        .saturating_sub(available_kb / RESERVE_FRACTION_DENOM)
        .saturating_sub(RUNTIME_RESERVE_KB)
        .max(MIN_CEILING_KB);

    // The file LRU is capped at ~1/16th of the ceiling and clamped to
    // `[1, MAX_FILE_CACHE_FILES]` so a tiny host still caches at least one file
    // and a large one does not pin gigabytes of decoded blk data.
    let file_cache_files =
        ((ceiling_kb / 16) / DECODED_FILE_KB).clamp(1, MAX_FILE_CACHE_FILES as u64) as usize;
    let file_cache_kb = file_cache_files as u64 * DECODED_FILE_KB;

    // Overheads: the absolute budget, but never more than a fraction of the
    // ceiling (see the doc comment). The fractions are chosen so the sum stays
    // below `ceiling - cache_margin` on every host size.
    let memtable_kb = MEMTABLE_BUDGET_KB.min(ceiling_kb / 4);
    let fixed_kb = FIXED_RUNTIME_RESERVE_KB.min(ceiling_kb / 8);
    let overhead_kb = memtable_kb + fixed_kb + file_cache_kb;

    let cache_kb = ceiling_kb.saturating_sub(overhead_kb) * CACHE_FRACTION_PCT / 100;
    let recent_kb = cache_kb * RECENT_SHARE_PCT / 100;
    let block_kb = cache_kb - recent_kb;

    MemoryPlan {
        ceiling_kb,
        block_cache_bytes: kb_to_bytes(block_kb),
        recent_cache_bytes: kb_to_bytes(recent_kb),
        memtable_budget_bytes: kb_to_bytes(memtable_kb),
        file_cache_files,
    }
}

/// Plan the cache split from the host's available and total memory.
///
/// Thin wrapper over [`plan_memory`] kept for callers that only need the two
/// cache sizes; it returns exactly the caches `plan_memory` would.
pub fn plan_cache_budget(available_kb: u64, total_kb: u64) -> CacheBudget {
    plan_memory(available_kb, total_kb).caches()
}

/// Advise the Linux kernel to drop cached page-cache pages for `file` so
/// one-shot bulk I/O (`blk*.dat` reads and finished Parquet part writes) does
/// not bloat the kernel page cache and push anonymous heap caches
/// (`RecentUtxoCache`, RocksDB `HyperClockCache`) into swap.
///
/// Best-effort no-op on non-Linux targets or filesystems that ignore `fadvise`.
pub fn drop_file_page_cache(file: &std::fs::File) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: `file.as_raw_fd()` is a live open file descriptor owned by
        // the borrow; `offset = 0, len = 0` advises the kernel for the whole
        // file without mutating file contents or cursor state.
        unsafe {
            let _ = libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
    }
}

/// Ask the system allocator to return unused heap pages to the OS.
///
/// Under multi-threaded workloads (Rayon parse workers + RocksDB background
/// flush/compaction threads), glibc's `ptmalloc2` retains freed chunks in
/// per-thread arenas rather than unmapping them, so `VmRSS` can stay gigabytes
/// above live Rust/C++ allocations even after caches evict or temporary
/// header-pass maps drop. Calling `malloc_trim(0)` at coarse lifecycle
/// boundaries (before planning memory after the header pass, between bench
/// trials, and when the watchdog sheds cache memory) forces `madvise` on free
/// arena pages so the kernel — and the RSS watchdog — see reclaimed RAM.
pub fn trim_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `malloc_trim(0)` is thread-safe in glibc and only releases
    // completely free pages from allocator arenas back to the kernel.
    unsafe {
        libc::malloc_trim(0);
    }
}

/// Plan the whole memory layout from the live host. Thin wrapper over
/// [`plan_memory`] so callers (the CLI) have one obvious entry point.
///
/// Trims allocator arenas first so any slack left behind by the preceding
/// header pass (or an earlier benchmark trial) is returned to `MemAvailable`
/// before the snapshot is read.
pub fn plan_memory_for_host() -> MemoryPlan {
    plan_memory_for_host_with_budget(DEFAULT_MEMORY_BUDGET)
}

/// Plan from the live host under an explicit [`MemoryBudget`] profile.
pub fn plan_memory_for_host_with_budget(budget: MemoryBudget) -> MemoryPlan {
    trim_allocator();
    budget.resolve(mem_available_kb(), mem_total_kb())
}

/// Convert KiB to bytes, saturating rather than overflowing on absurd inputs.
fn kb_to_bytes(kb: u64) -> usize {
    kb.saturating_mul(1024).min(usize::MAX as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meminfo_field_reads_the_named_field_only() {
        let blob = "MemTotal:       31617968 kB\nMemAvailable:   19306756 kB\nSwapTotal: 0 kB\n";
        assert_eq!(
            meminfo_field_kb(Some(blob), "MemAvailable:"),
            Some(19_306_756)
        );
        assert_eq!(meminfo_field_kb(Some(blob), "MemTotal:"), Some(31_617_968));
        // A field that is not present yields None.
        assert_eq!(meminfo_field_kb(Some(blob), "MemFree:"), None);
    }

    #[test]
    fn meminfo_field_rejects_garbage_and_missing_input() {
        // Non-numeric value.
        assert_eq!(
            meminfo_field_kb(Some("MemAvailable: lots kB\n"), "MemAvailable:"),
            None
        );
        // Value with no token after the name.
        assert_eq!(
            meminfo_field_kb(Some("MemAvailable:\n"), "MemAvailable:"),
            None
        );
        // No content at all.
        assert_eq!(meminfo_field_kb(None, "MemAvailable:"), None);
    }

    #[test]
    fn live_reads_are_positive() {
        // A running Linux host always reports both fields; the fallback keeps
        // them non-zero even if /proc is unavailable.
        assert!(mem_available_kb() > 0);
        assert!(mem_total_kb() > 0);
    }

    #[test]
    fn plan_splits_usable_memory_between_the_two_caches() {
        // 32 GiB available, 32 GiB total: ceiling = 32 - 2 - 1 = 29 GiB,
        // file LRU = clamp(29/16 GiB / 128 MiB, 1, 6) = 6 files = 0.75 GiB,
        // overhead = 2 + 1.5 + 0.75 = 4.25 GiB, cache = (29 - 4.25) * 90% =
        // 22.275 GiB, split RECENT_SHARE_PCT / (100 - RECENT_SHARE_PCT). Assert
        // the exact arithmetic rather than a range so a change to any constant
        // is caught.
        let avail = 32 * 1024 * 1024; // KiB
        let total = 32 * 1024 * 1024;
        let p = plan_memory(avail, total);
        let ceiling_kb = avail - avail / RESERVE_FRACTION_DENOM - RUNTIME_RESERVE_KB;
        assert_eq!(p.ceiling_kb, ceiling_kb);
        let file_kb = p.file_cache_files as u64 * DECODED_FILE_KB;
        // On a 32 GiB ceiling neither overhead cap binds, so the overheads are
        // the full constants.
        let memtable_kb = MEMTABLE_BUDGET_KB.min(ceiling_kb / 4);
        let fixed_kb = FIXED_RUNTIME_RESERVE_KB.min(ceiling_kb / 8);
        assert_eq!(memtable_kb, MEMTABLE_BUDGET_KB);
        assert_eq!(fixed_kb, FIXED_RUNTIME_RESERVE_KB);
        let cache_kb = (ceiling_kb - (memtable_kb + fixed_kb + file_kb)) * CACHE_FRACTION_PCT / 100;
        let recent_kb = cache_kb * RECENT_SHARE_PCT / 100;
        assert_eq!(p.recent_cache_bytes, (recent_kb * 1024) as usize);
        assert_eq!(
            p.block_cache_bytes,
            ((cache_kb - recent_kb) * 1024) as usize
        );
        // The recent cache gets the larger share by construction.
        assert!(p.recent_cache_bytes > p.block_cache_bytes);
        assert_eq!(
            p.memtable_budget_bytes,
            (MEMTABLE_BUDGET_KB * 1024) as usize
        );
        assert_eq!(p.file_cache_files, MAX_FILE_CACHE_FILES);
    }

    /// The load-bearing invariant: everything the plan budgets for must fit
    /// under the ceiling with the spike margin intact. This is the property
    /// whose absence let the watchdog trip at the allocation-failure point and
    /// segfault RocksDB.
    #[test]
    fn plan_fits_under_the_ceiling_with_a_spike_margin() {
        for avail_gib in [4u64, 8, 16, 24, 32, 64, 128] {
            let avail = avail_gib * 1024 * 1024;
            let p = plan_memory(avail, avail);
            let file_kb = p.file_cache_files as u64 * DECODED_FILE_KB;
            // Mirror the plan's own capped runtime reserve (it scales down on a
            // small host); the memtable cap is already in `memtable_budget_bytes`.
            let fixed_kb = FIXED_RUNTIME_RESERVE_KB.min(p.ceiling_kb / 8);
            let budgeted_kb = (p.block_cache_bytes as u64
                + p.recent_cache_bytes as u64
                + p.memtable_budget_bytes as u64)
                / 1024
                + file_kb
                + fixed_kb;
            assert!(
                budgeted_kb <= p.ceiling_kb,
                "avail={avail_gib}GiB: budgeted {budgeted_kb} KiB exceeds ceiling {} KiB",
                p.ceiling_kb
            );
            // And the margin is real, not a rounding artefact: at least 5% of
            // the ceiling stays unallocated.
            assert!(
                budgeted_kb <= p.ceiling_kb * 95 / 100,
                "avail={avail_gib}GiB: no spike margin"
            );
        }
    }

    #[test]
    fn plan_never_exceeds_available_and_is_zero_safe() {
        // A tiny machine: the ceiling clamps to the floor and the overheads
        // scale down with it, so the caches stay small rather than wrapping to a
        // huge number or the fixed reserves exceeding the ceiling.
        let p = plan_memory(256 * 1024, 256 * 1024);
        assert_eq!(p.ceiling_kb, MIN_CEILING_KB);
        assert!(p.block_cache_bytes < 256 * 1024 * 1024);
        assert!(p.recent_cache_bytes < 256 * 1024 * 1024);
        assert_eq!(p.file_cache_files, 1);

        // A bogus MemAvailable larger than MemTotal is clamped to MemTotal, so
        // the plan cannot exceed the physical machine; a zero MemTotal falls
        // back to MemAvailable rather than collapsing to 0.
        let bogus = plan_memory(999 * 1024 * 1024, 8 * 1024 * 1024);
        let clamped = plan_memory(8 * 1024 * 1024, 8 * 1024 * 1024);
        assert_eq!(bogus, clamped);
        assert_eq!(plan_memory(8 * 1024 * 1024, 0), clamped);
    }

    #[test]
    fn plan_scales_the_file_lru_with_the_ceiling() {
        // A small ceiling keeps a single decoded file...
        assert_eq!(
            plan_memory(4 * 1024 * 1024, 4 * 1024 * 1024).file_cache_files,
            1
        );
        // ...a medium ceiling scales proportionally...
        assert_eq!(
            plan_memory(12 * 1024 * 1024, 12 * 1024 * 1024).file_cache_files,
            5
        );
        // ...and a large one caps at MAX_FILE_CACHE_FILES rather than pinning gigabytes.
        assert_eq!(
            plan_memory(256 * 1024 * 1024, 256 * 1024 * 1024).file_cache_files,
            MAX_FILE_CACHE_FILES
        );
    }

    #[test]
    fn plan_at_the_default_fallback_is_conservative() {
        // The fallback (3 GiB available) must stay small: ceiling = 3 - 0.1875 - 1
        // = 1.8125 GiB, so the block cache stays well under the legacy 1 GiB default.
        let p = plan_memory(FALLBACK_AVAILABLE_KB, FALLBACK_AVAILABLE_KB);
        assert!(p.block_cache_bytes < 1024 * 1024 * 1024);
    }

    #[test]
    fn kb_to_bytes_saturates() {
        assert_eq!(kb_to_bytes(1), 1024);
        assert_eq!(kb_to_bytes(u64::MAX), usize::MAX);
    }

    #[test]
    fn soft_threshold_sits_below_the_ceiling() {
        let p = plan_memory(32 * 1024 * 1024, 32 * 1024 * 1024);
        assert!(p.soft_kb() < p.ceiling_kb);
        assert_eq!(p.soft_kb(), p.ceiling_kb / 100 * SOFT_PCT);
        assert_eq!(p.grow_kb(), p.ceiling_kb / 100 * GROW_PCT);
        assert!(p.grow_kb() < p.soft_kb());
        const { assert!(GROW_PCT < RECOVER_PCT && RECOVER_PCT < SOFT_PCT) };
        const { assert!(SHED_NUM < SHED_DENOM && GROW_NUM > GROW_DENOM) };
    }

    #[test]
    fn co_resident_reserve_uses_baselines_and_observed_rss() {
        let total = 32 * 1024 * 1024;
        // No process observed: both baselines still apply (8 GiB), no extra.
        assert_eq!(
            co_resident_reserve_kb(0, 0, total),
            BITCOIND_BASELINE_RESERVE_KB + CLICKHOUSE_BASELINE_RESERVE_KB
        );
        // Observed processes contribute max(RSS, baseline) plus 1 GiB headroom.
        assert_eq!(
            co_resident_reserve_kb(6 * 1024 * 1024, 2 * 1024 * 1024, total),
            6 * 1024 * 1024 + CLICKHOUSE_BASELINE_RESERVE_KB + CORESIDENT_HEADROOM_KB
        );
        // Capped at half of physical RAM so a bogus reading cannot collapse
        // the plan.
        assert_eq!(
            co_resident_reserve_kb(u64::MAX, u64::MAX, total),
            total / 2
        );
    }

    #[test]
    fn memory_budget_absolute_percent_and_auto_are_ordered() {
        let total = 32 * 1024 * 1024;
        let avail = 30 * 1024 * 1024;
        let abs = MemoryBudget::AbsoluteMb(8 * 1024).resolve(avail, total);
        assert_eq!(abs.ceiling_kb, 8 * 1024 * 1024 - 8 * 1024 * 1024 / 16 - RUNTIME_RESERVE_KB);

        let pct = MemoryBudget::Percent(50).resolve(avail, total);
        assert_eq!(pct, plan_memory(avail / 2, total));
        // Clamp out-of-range percentages.
        assert_eq!(
            MemoryBudget::Percent(0).resolve(avail, total),
            plan_memory(avail / 100, total)
        );
        assert_eq!(
            MemoryBudget::Percent(1000).resolve(avail, total),
            plan_memory(avail, total)
        );

        // Auto reserve must leave a strictly smaller plan than the no-reserve
        // path on a host where a process is "detected" (our own test process
        // does not match bitcoind/clickhouse, so baselines apply).
        let auto = MemoryBudget::Auto.resolve(avail, total);
        let plain = plan_memory(avail, total);
        assert!(auto.ceiling_kb < plain.ceiling_kb);
    }

    #[test]
    fn rev_file_plan_drops_rocksdb_reservations() {
        let avail = 32 * 1024 * 1024;
        let total = 32 * 1024 * 1024;
        let full = plan_memory(avail, total);
        let rev = plan_memory_for_rev_files(avail, total);
        assert_eq!(rev.ceiling_kb, full.ceiling_kb);
        assert_eq!(rev.block_cache_bytes, 0);
        assert_eq!(rev.recent_cache_bytes, 0);
        assert_eq!(rev.memtable_budget_bytes, 0);
        assert!(rev.file_cache_files >= 1);
        assert!(rev.file_cache_files <= REV_PARTITION_MAX_FILE_CACHE_FILES);

        // Budget-aware variant keeps the same rev-only shape.
        let rev_abs = plan_memory_for_rev_files_with_budget(
            avail,
            total,
            MemoryBudget::AbsoluteMb(8 * 1024),
        );
        assert_eq!(rev_abs.block_cache_bytes, 0);
        assert!(rev_abs.ceiling_kb < rev.ceiling_kb);
    }

    #[test]
    fn auto_partition_workers_are_ram_bounded_and_clamped() {
        let total = 32 * 1024 * 1024;
        // Plenty of RAM: bounded by CPU count.
        assert_eq!(auto_partition_workers(28 * 1024 * 1024, total, 4), 4);
        // CPU count above the hard auto ceiling.
        assert_eq!(
            auto_partition_workers(28 * 1024 * 1024, total, 64),
            MAX_AUTO_PARTITION_WORKERS
        );
        // Low RAM: memory bound dominates and always leaves at least one.
        let low = auto_partition_workers(10 * 1024 * 1024, total, 64);
        assert!((1..MAX_AUTO_PARTITION_WORKERS).contains(&low));
        assert_eq!(auto_partition_workers(0, total, 64), 1);
    }

    #[test]
    fn detect_process_rss_kb_parses_synthetic_proc() {
        let dir = std::env::temp_dir().join(format!("bidx-proc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("123")).unwrap();
        std::fs::create_dir_all(dir.join("456")).unwrap();
        std::fs::create_dir_all(dir.join("not-a-pid")).unwrap();
        // comm contains a space and parentheses to exercise rfind(')').
        std::fs::write(
            dir.join("123/stat"),
            "123 (bitcoind worker) S 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 4096 0 0",
        )
        .unwrap();
        std::fs::write(
            dir.join("456/stat"),
            "456 (clickhouse-server) S 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2048 0 0",
        )
        .unwrap();
        let page_kb = (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as u64) / 1024;
        assert_eq!(
            detect_process_rss_kb_from_proc_root(&dir, "bitcoind"),
            4096 * page_kb
        );
        assert_eq!(
            detect_process_rss_kb_from_proc_root(&dir, "clickhouse"),
            2048 * page_kb
        );
        assert_eq!(detect_process_rss_kb_from_proc_root(&dir, "absent"), 0);
        // Missing proc root is a safe zero.
        assert_eq!(
            detect_process_rss_kb_from_proc_root(&dir.join("does-not-exist"), "bitcoind"),
            0
        );
        // Malformed stat line is skipped, not panicked on.
        std::fs::write(dir.join("456/stat"), "garbage").unwrap();
        assert_eq!(detect_process_rss_kb_from_proc_root(&dir, "clickhouse"), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn co_resident_dynamic_ceiling_falls_as_neighbours_grow() {
        let total = 32 * 1024 * 1024;
        let rss = 8 * 1024 * 1024;
        let avail = 8 * 1024 * 1024;
        let plain = dynamic_ceiling_kb(rss, avail, total);
        let with_neighbours = dynamic_ceiling_kb_with_co_resident(rss, avail, total, 6 * 1024 * 1024);
        assert_eq!(with_neighbours, plain.saturating_sub(6 * 1024 * 1024));
        assert!(with_neighbours < plain);
        // Saturating, never underflow.
        assert_eq!(
            dynamic_ceiling_kb_with_co_resident(0, 0, total, u64::MAX),
            0
        );
    }

    #[test]
    fn drop_file_page_cache_preserves_file_contents() {
        use std::io::Write;
        let path = std::env::temp_dir().join(format!("bidx-fadvise-{}.tmp", std::process::id()));
        {
            let mut f = std::fs::File::create(&path).unwrap();
            f.write_all(b"bitcoin-page-cache-test").unwrap();
            f.flush().unwrap();
            drop_file_page_cache(&f);
        }
        assert_eq!(std::fs::read(&path).unwrap(), b"bitcoin-page-cache-test");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn trim_allocator_preserves_live_heap_allocations() {
        let live: Vec<u64> = (0..16_384).collect();
        let transient: Vec<u8> = vec![0xA5; 4 << 20];
        drop(transient);
        trim_allocator();
        assert_eq!(live.len(), 16_384);
        assert_eq!(live[0], 0);
        assert_eq!(live[16_383], 16_383);
    }

    #[test]
    fn cache_budget_wrapper_matches_the_plan() {
        let p = plan_memory(16 * 1024 * 1024, 16 * 1024 * 1024);
        assert_eq!(
            plan_cache_budget(16 * 1024 * 1024, 16 * 1024 * 1024),
            p.caches()
        );
    }

    #[test]
    fn dynamic_ceiling_tracks_live_distance_to_oom() {
        let total = 32 * 1024 * 1024; // 32 GiB
        let reserve = total / RESERVE_FRACTION_DENOM + RUNTIME_RESERVE_KB;

        // RSS above the static plan but the host still has plenty of
        // reclaimable/free RAM: the live ceiling keeps the run alive.
        let rss = 23 * 1024 * 1024; // 23 GiB
        let avail = 8 * 1024 * 1024; // 8 GiB (25% free)
        let live = dynamic_ceiling_kb(rss, avail, total);
        assert_eq!(live, rss + avail - reserve);
        assert!(live > rss, "live ceiling must leave room to keep running");

        // As another process eats RAM, the live ceiling collapses toward RSS.
        let tight = dynamic_ceiling_kb(rss, 1024 * 1024, total);
        assert!(tight < live);
        assert!(tight <= rss + 1024 * 1024);

        // Zero available memory never underflows into a bogus huge ceiling.
        assert_eq!(dynamic_ceiling_kb(rss, 0, total), rss.saturating_sub(reserve));
    }

    #[test]
    fn plan_for_host_returns_a_sane_split() {
        let p = plan_memory_for_host();
        // On any real host the ceiling is above the floor and the split is
        // ordered the same way as the pure function.
        assert!(p.ceiling_kb >= MIN_CEILING_KB);
        assert!(p.recent_cache_bytes >= p.block_cache_bytes);
        assert!(p.file_cache_files >= 1);
    }
}
